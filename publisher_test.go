package staffetta

import (
	"context"
	"testing"
	"time"
)

// publisherOnly implements Publisher and none of the Transport methods.
type publisherOnly struct {
	published []publishedMessage
	delayed   bool
}

func (p *publisherOnly) Publish(_ context.Context, queue string, envelope Envelope, delay time.Duration) error {
	p.published = append(p.published, publishedMessage{queue: queue, envelope: envelope, delay: delay})
	return nil
}

func (p *publisherOnly) Capabilities() Capabilities {
	return Capabilities{DelayedDelivery: p.delayed}
}

func TestNewSenderAcceptsPublisher(t *testing.T) {
	t.Parallel()

	publisher := &publisherOnly{delayed: true}
	var _ Publisher = publisher
	sender, err := NewSender(publisher, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewSender(publisher): %v", err)
	}
	command := Command[user, commandResult]("users.create", 1).OnQueue("commands")
	receipt, err := sender.Send(t.Context(), command, user{Name: "Alice"}, SendOptions{Delay: time.Second})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if len(publisher.published) != 1 {
		t.Fatalf("published %d messages, want 1", len(publisher.published))
	}
	if publisher.published[0].envelope.ID != receipt.ID || publisher.published[0].delay != time.Second {
		t.Errorf("published = %+v, receipt = %+v", publisher.published[0], receipt)
	}

	refusing := &publisherOnly{}
	sender, err = NewSender(refusing, DefaultEnvelopeOptions())
	if err != nil {
		t.Fatalf("NewSender(refusing): %v", err)
	}
	if _, delayErr := sender.Send(t.Context(), command, user{Name: "Alice"}, SendOptions{Delay: time.Second}); delayErr == nil {
		t.Error("Send with delay through a publisher without DelayedDelivery returned nil")
	}
}
