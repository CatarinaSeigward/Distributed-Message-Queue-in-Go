package protocol

import (
	"bytes"
	"testing"
	"time"

	"github.com/kaiwenlin/gomq/internal/message"
)

func TestWriteReadFrame(t *testing.T) {
	var buf bytes.Buffer

	data := []byte("hello frame")
	if err := WriteFrame(&buf, FrameTypeResponse, data); err != nil {
		t.Fatalf("write frame: %v", err)
	}

	ft, body, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	if ft != FrameTypeResponse {
		t.Errorf("frame type: got %d, want %d", ft, FrameTypeResponse)
	}
	if !bytes.Equal(body, data) {
		t.Errorf("body: got %q, want %q", body, data)
	}
}

func TestWriteReadEmptyFrame(t *testing.T) {
	var buf bytes.Buffer
	WriteFrame(&buf, CmdNop, nil)
	ft, body, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if ft != CmdNop {
		t.Errorf("type: got %d, want %d", ft, CmdNop)
	}
	if len(body) != 0 {
		t.Errorf("expected empty body")
	}
}

func TestMultipleFrames(t *testing.T) {
	var buf bytes.Buffer
	for i := 0; i < 5; i++ {
		WriteFrame(&buf, FrameTypeResponse, []byte("msg"))
	}
	for i := 0; i < 5; i++ {
		ft, _, err := ReadFrame(&buf)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if ft != FrameTypeResponse {
			t.Errorf("unexpected type %d", ft)
		}
	}
}

func TestMessageFrameEncodeDecode(t *testing.T) {
	id := message.NewMessageID()
	ts := int64(1234567890)
	attempts := uint16(3)
	body := []byte("test message body")

	encoded := EncodeMessageFrame(ts, attempts, id, body)
	decTS, decAttempts, decID, decBody, err := DecodeMessageFrame(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decTS != ts {
		t.Errorf("timestamp mismatch")
	}
	if decAttempts != attempts {
		t.Errorf("attempts mismatch")
	}
	if decID != id {
		t.Errorf("ID mismatch")
	}
	if !bytes.Equal(decBody, body) {
		t.Errorf("body mismatch")
	}
}

func TestPublishCommandEncodeDecode(t *testing.T) {
	cmd := &PublishCommand{Topic: "events", Body: []byte("event data")}
	encoded := cmd.Encode()

	parsed, err := ParseCommand(CmdPublish, encoded)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	pub := parsed.(*PublishCommand)
	if pub.Topic != "events" {
		t.Errorf("topic: got %q, want %q", pub.Topic, "events")
	}
	if !bytes.Equal(pub.Body, cmd.Body) {
		t.Errorf("body mismatch")
	}
}

func TestSubscribeCommandEncodeDecode(t *testing.T) {
	cmd := &SubscribeCommand{Topic: "orders", Channel: "worker1"}
	encoded := cmd.Encode()

	parsed, err := ParseCommand(CmdSubscribe, encoded)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	sub := parsed.(*SubscribeCommand)
	if sub.Topic != "orders" || sub.Channel != "worker1" {
		t.Errorf("got topic=%q channel=%q", sub.Topic, sub.Channel)
	}
}

func TestReadyCommandEncodeDecode(t *testing.T) {
	cmd := &ReadyCommand{Count: 100}
	encoded := cmd.Encode()

	parsed, err := ParseCommand(CmdReady, encoded)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	rdy := parsed.(*ReadyCommand)
	if rdy.Count != 100 {
		t.Errorf("count: got %d, want 100", rdy.Count)
	}
}

func TestFinishCommandEncodeDecode(t *testing.T) {
	id := message.NewMessageID()
	cmd := &FinishCommand{ID: id}
	encoded := cmd.Encode()

	parsed, err := ParseCommand(CmdFinish, encoded)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	fin := parsed.(*FinishCommand)
	if fin.ID != id {
		t.Errorf("ID mismatch")
	}
}

func TestRequeueCommandEncodeDecode(t *testing.T) {
	id := message.NewMessageID()
	cmd := &RequeueCommand{ID: id, Delay: 5 * time.Second}
	encoded := cmd.Encode()

	parsed, err := ParseCommand(CmdRequeue, encoded)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	req := parsed.(*RequeueCommand)
	if req.ID != id {
		t.Errorf("ID mismatch")
	}
	if req.Delay != 5*time.Second {
		t.Errorf("delay: got %v, want 5s", req.Delay)
	}
}

func TestParseUnknownCommand(t *testing.T) {
	_, err := ParseCommand(999, nil)
	if err == nil {
		t.Fatal("expected error for unknown command")
	}
}

func TestNopAndCloseCommands(t *testing.T) {
	result, err := ParseCommand(CmdNop, nil)
	if err != nil || result != nil {
		t.Errorf("NOP: got result=%v, err=%v", result, err)
	}

	result, err = ParseCommand(CmdClose, nil)
	if err != nil || result != nil {
		t.Errorf("CLS: got result=%v, err=%v", result, err)
	}
}
