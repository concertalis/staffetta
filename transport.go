package staffetta

import (
	"context"
	"errors"
	"time"
)

// Transport errors.
var (
	// ErrLeaseLost reports that a lease is stale or expired.
	ErrLeaseLost = errors.New("staffetta: lease lost")
	// ErrQueueFull reports that a transport cannot accept more messages.
	ErrQueueFull = errors.New("staffetta: queue full")
	// ErrDuplicateMessage reports that the queue already holds a message with
	// this ID. The stored message is unchanged.
	ErrDuplicateMessage = errors.New("staffetta: duplicate message")
	// ErrClosed reports that a transport is closed.
	ErrClosed = errors.New("staffetta: transport closed")
)

// Reason is a fixed dead-letter reason. The worker never stores error text.
type Reason string

// Fixed dead-letter reasons.
const (
	ReasonAttempts        Reason = "attempts"
	ReasonPermanent       Reason = "permanent"
	ReasonInvalidEnvelope Reason = "invalid_envelope"
	ReasonDecode          Reason = "decode"
)

// Lease is one delivery's claim on a message.
type Lease struct {
	Token string
}

// Delivery is one received message and its lease.
type Delivery struct {
	Lease    Lease
	Queue    string
	Envelope Envelope
}

// Capabilities describes what a transport adapter supports.
//
// Durable reports whether messages survive when the process stops.
// LeaseExtension reports whether Extend can change the expiry of a live lease.
// DelayedDelivery covers only a positive delay passed to Publish. When it is
// false, Publish with a delay above zero must return an error and the sender
// refuses a delayed send. Retry must support a positive delay in every
// adapter, because the worker uses it to wait between attempts.
// MaxPayloadBytes bounds a payload when above zero. The conformance suite
// checks that a payload of that size is accepted and one byte more is refused.
type Capabilities struct {
	Durable         bool
	LeaseExtension  bool
	DelayedDelivery bool
	MaxPayloadBytes int
}

// Publisher is the part of a Transport that a Sender needs. A value returned
// by Queue.In implements it so a send can happen inside an application's
// transaction.
type Publisher interface {
	Publish(ctx context.Context, queue string, e Envelope, delay time.Duration) error
	Capabilities() Capabilities
}

// Transport is the non-generic queue boundary behind Sender and Worker.
//
// Every call must return soon after its context ends. A Receive that ends this
// way must not keep a message. A worker with more queues than free handlers
// may end a Receive after 50 ms, so an adapter must return a ready message
// faster than that. Publish must never replace a stored message: an adapter
// that recognises a repeated ID returns ErrDuplicateMessage.
type Transport interface {
	Publish(ctx context.Context, queue string, e Envelope, delay time.Duration) error
	Receive(ctx context.Context, queue string, lease time.Duration) (Delivery, error)
	// Extend replaces a live lease's expiry with now plus d, using the
	// transport's clock, and returns the new expiry. A shorter lease must
	// become available at the new expiry even to receivers already waiting.
	Extend(ctx context.Context, l Lease, d time.Duration) (time.Time, error)
	Ack(ctx context.Context, l Lease) error
	Retry(ctx context.Context, l Lease, delay time.Duration) error
	DeadLetter(ctx context.Context, l Lease, reason Reason) error
	Capabilities() Capabilities
	Close() error
}
