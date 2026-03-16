package broker

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/kaiwenlin/gomq/config"
	"github.com/kaiwenlin/gomq/pkg/client"
)

// getFreePort finds an available TCP port.
func getFreePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("get free port: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

// startTestBroker creates and starts a broker with a temp data directory.
func startTestBroker(t *testing.T) (*Broker, string) {
	t.Helper()
	addr := getFreePort(t)
	cfg := config.NewDefaultConfig()
	cfg.TCPAddr = addr
	cfg.DataDir = t.TempDir()
	cfg.HeartbeatInterval = 60 * time.Second // avoid heartbeat noise in tests
	cfg.MsgTimeout = 5 * time.Second
	cfg.BatchFlushMs = 10 // fast flush for tests

	b := NewBroker(cfg)
	if err := b.Start(); err != nil {
		t.Fatalf("start broker: %v", err)
	}
	t.Cleanup(b.Shutdown)

	// Give the listener a moment to start
	time.Sleep(50 * time.Millisecond)
	return b, addr
}

func TestPublishSubscribeAck(t *testing.T) {
	_, addr := startTestBroker(t)

	// Start a consumer in a goroutine
	received := make(chan *client.ConsumerMessage, 10)
	consumer, err := client.NewConsumer(addr, "test-topic", "test-channel", func(msg *client.ConsumerMessage) error {
		received <- msg
		return nil
	})
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}

	go func() {
		consumer.Start()
	}()
	defer consumer.Stop()

	// Give consumer time to subscribe and send RDY
	time.Sleep(100 * time.Millisecond)

	// Publish a message
	producer, err := client.NewProducer(addr)
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	defer producer.Close()

	if err := producer.Publish("test-topic", []byte("hello world")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	// Wait for the consumer to receive the message
	select {
	case msg := <-received:
		if string(msg.Body) != "hello world" {
			t.Errorf("body: got %q, want %q", msg.Body, "hello world")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

func TestMultipleMessagesOrdered(t *testing.T) {
	_, addr := startTestBroker(t)

	received := make(chan *client.ConsumerMessage, 100)
	consumer, err := client.NewConsumer(addr, "order-topic", "ch1", func(msg *client.ConsumerMessage) error {
		received <- msg
		return nil
	})
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	go consumer.Start()
	defer consumer.Stop()
	time.Sleep(100 * time.Millisecond)

	producer, err := client.NewProducer(addr)
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	defer producer.Close()

	count := 20
	for i := 0; i < count; i++ {
		if err := producer.Publish("order-topic", []byte(fmt.Sprintf("msg-%d", i))); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	for i := 0; i < count; i++ {
		select {
		case msg := <-received:
			expected := fmt.Sprintf("msg-%d", i)
			if string(msg.Body) != expected {
				t.Errorf("message %d: got %q, want %q", i, msg.Body, expected)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timeout waiting for message %d", i)
		}
	}
}

func TestFanOutToMultipleChannels(t *testing.T) {
	_, addr := startTestBroker(t)

	// Two consumers on different channels of the same topic
	received1 := make(chan *client.ConsumerMessage, 10)
	received2 := make(chan *client.ConsumerMessage, 10)

	c1, _ := client.NewConsumer(addr, "fanout-topic", "ch1", func(msg *client.ConsumerMessage) error {
		received1 <- msg
		return nil
	})
	c2, _ := client.NewConsumer(addr, "fanout-topic", "ch2", func(msg *client.ConsumerMessage) error {
		received2 <- msg
		return nil
	})

	go c1.Start()
	go c2.Start()
	defer c1.Stop()
	defer c2.Stop()
	time.Sleep(100 * time.Millisecond)

	producer, _ := client.NewProducer(addr)
	defer producer.Close()

	producer.Publish("fanout-topic", []byte("fanout-msg"))

	// Both channels should receive the message
	for i, ch := range []chan *client.ConsumerMessage{received1, received2} {
		select {
		case msg := <-ch:
			if string(msg.Body) != "fanout-msg" {
				t.Errorf("channel %d: got %q", i, msg.Body)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timeout on channel %d", i)
		}
	}
}

func TestConcurrentProducers(t *testing.T) {
	_, addr := startTestBroker(t)

	received := make(chan *client.ConsumerMessage, 1000)
	consumer, _ := client.NewConsumer(addr, "concurrent-topic", "ch1", func(msg *client.ConsumerMessage) error {
		received <- msg
		return nil
	})
	go consumer.Start()
	defer consumer.Stop()
	time.Sleep(100 * time.Millisecond)

	numProducers := 4
	msgsPerProducer := 25
	totalMsgs := numProducers * msgsPerProducer

	var wg sync.WaitGroup
	errCh := make(chan error, numProducers*msgsPerProducer)
	for i := 0; i < numProducers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p, err := client.NewProducer(addr)
			if err != nil {
				errCh <- fmt.Errorf("producer %d connect: %v", id, err)
				return
			}
			defer p.Close()

			for j := 0; j < msgsPerProducer; j++ {
				if err := p.Publish("concurrent-topic", []byte(fmt.Sprintf("p%d-m%d", id, j))); err != nil {
					errCh <- fmt.Errorf("producer %d publish %d: %v", id, j, err)
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}

	// Collect all messages
	for i := 0; i < totalMsgs; i++ {
		select {
		case <-received:
		case <-time.After(10 * time.Second):
			t.Fatalf("timeout waiting for message %d/%d", i, totalMsgs)
		}
	}
}
