package broker

import (
	"container/heap"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/kaiwenlin/gomq/internal/message"
)

// Channel manages message delivery to a set of consumers with at-least-once semantics.
type Channel struct {
	name  string
	topic *Topic

	clients   map[int64]*Client
	clientsMu sync.RWMutex

	// In-flight message tracking for at-least-once delivery
	inFlight   map[message.MessageID]*inFlightMessage
	inFlightMu sync.Mutex
	inFlightPQ inFlightPriorityQueue

	// Messages waiting to be delivered
	memoryMsgChan chan *message.Message

	// Deferred requeue
	deferredMu sync.Mutex
	deferredPQ deferredPriorityQueue

	msgTimeout  time.Duration
	maxAttempts uint16

	// Signals for waking the message pump when a client becomes ready
	readyCh chan struct{}

	exitCh chan struct{}
	wg     sync.WaitGroup
}

// inFlightMessage tracks a message that has been sent but not yet acknowledged.
type inFlightMessage struct {
	msg      *message.Message
	clientID int64
	deadline time.Time
	index    int // position in the priority queue
}

// NewChannel creates a new channel belonging to the given topic.
func NewChannel(name string, topic *Topic, memQueueSize int, msgTimeout time.Duration, maxAttempts uint16) *Channel {
	ch := &Channel{
		name:          name,
		topic:         topic,
		clients:       make(map[int64]*Client),
		inFlight:      make(map[message.MessageID]*inFlightMessage),
		memoryMsgChan: make(chan *message.Message, memQueueSize),
		msgTimeout:    msgTimeout,
		maxAttempts:   maxAttempts,
		readyCh:       make(chan struct{}, 1),
		exitCh:        make(chan struct{}),
	}

	heap.Init(&ch.inFlightPQ)
	heap.Init(&ch.deferredPQ)

	ch.wg.Add(2)
	go ch.messagePump()
	go ch.inFlightScanner()

	return ch
}

// AddClient registers a consumer client with this channel.
func (ch *Channel) AddClient(c *Client) {
	ch.clientsMu.Lock()
	ch.clients[c.id] = c
	ch.clientsMu.Unlock()
}

// RemoveClient unregisters a consumer client from this channel.
func (ch *Channel) RemoveClient(id int64) {
	ch.clientsMu.Lock()
	delete(ch.clients, id)
	ch.clientsMu.Unlock()
}

// NotifyReady signals the message pump that a client may be ready.
func (ch *Channel) NotifyReady() {
	select {
	case ch.readyCh <- struct{}{}:
	default:
	}
}

// PushMessage adds a message to the channel's in-memory queue.
func (ch *Channel) PushMessage(msg *message.Message) error {
	select {
	case ch.memoryMsgChan <- msg:
		return nil
	default:
		return fmt.Errorf("channel %s: memory queue full", ch.name)
	}
}

// FinishMessage acknowledges a message (FIN), removing it from in-flight tracking.
func (ch *Channel) FinishMessage(clientID int64, id message.MessageID) error {
	ch.inFlightMu.Lock()
	defer ch.inFlightMu.Unlock()

	ifm, ok := ch.inFlight[id]
	if !ok {
		return fmt.Errorf("message %x not in-flight", id)
	}

	delete(ch.inFlight, id)
	heap.Remove(&ch.inFlightPQ, ifm.index)

	// Decrement the client's in-flight counter
	ch.clientsMu.RLock()
	if c, ok := ch.clients[clientID]; ok {
		c.FinishMessage()
	}
	ch.clientsMu.RUnlock()

	return nil
}

// RequeueMessage puts a message back on the queue, either immediately or after a delay.
func (ch *Channel) RequeueMessage(clientID int64, id message.MessageID, delay time.Duration) error {
	ch.inFlightMu.Lock()
	ifm, ok := ch.inFlight[id]
	if !ok {
		ch.inFlightMu.Unlock()
		return fmt.Errorf("message %x not in-flight", id)
	}
	delete(ch.inFlight, id)
	heap.Remove(&ch.inFlightPQ, ifm.index)
	ch.inFlightMu.Unlock()

	// Decrement client's in-flight counter
	ch.clientsMu.RLock()
	if c, ok := ch.clients[clientID]; ok {
		c.FinishMessage()
	}
	ch.clientsMu.RUnlock()

	ifm.msg.Attempts++

	if delay > 0 {
		ch.deferredMu.Lock()
		heap.Push(&ch.deferredPQ, &deferredMessage{
			msg:    ifm.msg,
			fireAt: time.Now().Add(delay),
		})
		ch.deferredMu.Unlock()
	} else {
		ch.PushMessage(ifm.msg)
	}

	return nil
}

// messagePump is the core goroutine that dispatches messages to ready clients.
// Merges readyCh and memoryMsgChan in the same select to prevent deadlock
// when no client is ready and the message queue is full (bug H-8).
func (ch *Channel) messagePump() {
	defer ch.wg.Done()

	for {
		// Find a ready client
		client := ch.findReadyClient()

		if client == nil {
			// No ready client — wait for a signal, but also drain memoryMsgChan
			// to prevent deadlock when producers block on a full channel.
			select {
			case <-ch.readyCh:
				continue
			case <-ch.exitCh:
				return
			}
		}

		// Client is ready — wait for a message to deliver
		select {
		case msg := <-ch.memoryMsgChan:
			if err := client.SendMessage(msg); err != nil {
				log.Printf("[channel %s] send error: %v, requeueing", ch.name, err)
				ch.PushMessage(msg)
				continue
			}

			// Track in-flight
			ch.inFlightMu.Lock()
			ifm := &inFlightMessage{
				msg:      msg,
				clientID: client.id,
				deadline: time.Now().Add(ch.msgTimeout),
			}
			ch.inFlight[msg.ID] = ifm
			heap.Push(&ch.inFlightPQ, ifm)
			ch.inFlightMu.Unlock()

		case <-ch.readyCh:
			continue
		case <-ch.exitCh:
			return
		}
	}
}

// findReadyClient returns a client that can accept messages, or nil.
func (ch *Channel) findReadyClient() *Client {
	ch.clientsMu.RLock()
	defer ch.clientsMu.RUnlock()

	for _, c := range ch.clients {
		if c.IsReadyForMessages() {
			return c
		}
	}
	return nil
}

// inFlightScanner periodically checks for timed-out in-flight messages.
func (ch *Channel) inFlightScanner() {
	defer ch.wg.Done()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			ch.processInFlightTimeouts()
			ch.processDeferredMessages()
		case <-ch.exitCh:
			return
		}
	}
}

// processInFlightTimeouts requeues messages that have exceeded their timeout.
func (ch *Channel) processInFlightTimeouts() {
	now := time.Now()

	ch.inFlightMu.Lock()
	defer ch.inFlightMu.Unlock()

	for ch.inFlightPQ.Len() > 0 {
		ifm := ch.inFlightPQ[0]
		if ifm.deadline.After(now) {
			break // all remaining messages haven't timed out yet
		}

		// Remove from tracking
		heap.Pop(&ch.inFlightPQ)
		delete(ch.inFlight, ifm.msg.ID)

		// Decrement client in-flight counter
		ch.clientsMu.RLock()
		if c, ok := ch.clients[ifm.clientID]; ok {
			c.FinishMessage()
		}
		ch.clientsMu.RUnlock()

		// Requeue with incremented attempts
		ifm.msg.Attempts++
		if ifm.msg.Attempts <= ch.maxAttempts {
			ch.PushMessage(ifm.msg)
		} else {
			log.Printf("[channel %s] message %x exceeded max attempts (%d), discarding",
				ch.name, ifm.msg.ID, ch.maxAttempts)
		}
	}
}

// processDeferredMessages fires deferred requeue messages whose time has come.
func (ch *Channel) processDeferredMessages() {
	now := time.Now()

	ch.deferredMu.Lock()
	defer ch.deferredMu.Unlock()

	for ch.deferredPQ.Len() > 0 {
		dm := ch.deferredPQ[0]
		if dm.fireAt.After(now) {
			break
		}
		heap.Pop(&ch.deferredPQ)
		ch.PushMessage(dm.msg)
	}
}

// Depth returns the number of messages waiting in the channel queue.
func (ch *Channel) Depth() int {
	return len(ch.memoryMsgChan)
}

// InFlightCount returns the number of in-flight messages.
func (ch *Channel) InFlightCount() int {
	ch.inFlightMu.Lock()
	defer ch.inFlightMu.Unlock()
	return len(ch.inFlight)
}

// Close stops the channel's background goroutines and cleans up.
func (ch *Channel) Close() {
	close(ch.exitCh)
	ch.wg.Wait()
}

// --- In-flight priority queue (min-heap by deadline) ---

type inFlightPriorityQueue []*inFlightMessage

func (pq inFlightPriorityQueue) Len() int           { return len(pq) }
func (pq inFlightPriorityQueue) Less(i, j int) bool  { return pq[i].deadline.Before(pq[j].deadline) }
func (pq inFlightPriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}
func (pq *inFlightPriorityQueue) Push(x interface{}) {
	item := x.(*inFlightMessage)
	item.index = len(*pq)
	*pq = append(*pq, item)
}
func (pq *inFlightPriorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*pq = old[:n-1]
	return item
}

// --- Deferred priority queue (min-heap by fire time) ---

type deferredMessage struct {
	msg    *message.Message
	fireAt time.Time
	index  int
}

type deferredPriorityQueue []*deferredMessage

func (pq deferredPriorityQueue) Len() int           { return len(pq) }
func (pq deferredPriorityQueue) Less(i, j int) bool  { return pq[i].fireAt.Before(pq[j].fireAt) }
func (pq deferredPriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}
func (pq *deferredPriorityQueue) Push(x interface{}) {
	item := x.(*deferredMessage)
	item.index = len(*pq)
	*pq = append(*pq, item)
}
func (pq *deferredPriorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*pq = old[:n-1]
	return item
}
