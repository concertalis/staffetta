package worker

import (
	"context"
	"slices"
	"sync"
	"time"
)

const (
	// receiveTurn is how long an empty queue may hold a handler slot while
	// another queue waits for one.
	receiveTurn = 50 * time.Millisecond
	// pauseFactor sets how long an empty queue then stands back, in turns for
	// each queue, so that empty queues use only a small part of a busy worker.
	pauseFactor = 5
	// spareDelay is how long a slot stays free before a queue that stands back
	// may use it. A busy queue asks again well within this time.
	spareDelay = 10 * time.Millisecond
)

// slotPool shares the handler slots between the queues of one worker. A queue
// needs a slot before it receives, so a message is never taken without a
// handler to run it. A queue that waits on an empty queue gives its slot up
// when another queue wants one.
type slotPool struct {
	spare   *time.Timer
	waiters []*slotRequest
	holders []*receiveHold
	free    int
	mu      sync.Mutex
}

// slotRequest waits for a slot. A request that is not due yet gets one only
// when a slot has been spare for spareDelay.
type slotRequest struct {
	due     time.Time
	ready   chan struct{}
	granted bool
}

// receiveHold is one Receive call that holds a slot without a message.
type receiveHold struct {
	started   time.Time
	timer     *time.Timer
	cancel    context.CancelFunc
	preempted bool
}

func newSlotPool(size int) *slotPool { return &slotPool{free: size} }

func (p *slotPool) request(due time.Time) *slotRequest {
	request := &slotRequest{due: due, ready: make(chan struct{})}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.waiters = append(p.waiters, request)
	p.assignLocked()
	return request
}

// wait returns false when ctx ends first. The request is then withdrawn.
func (p *slotPool) wait(ctx context.Context, request *slotRequest) bool {
	select {
	case <-request.ready:
		return true
	case <-ctx.Done():
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if request.granted {
		p.free++
	} else {
		p.waiters = slices.DeleteFunc(p.waiters, func(other *slotRequest) bool { return other == request })
	}
	p.assignLocked()
	return false
}

func (p *slotPool) release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.free++
	p.assignLocked()
}

// beginReceive marks the caller's slot as waiting for a message. The returned
// context ends when another queue needs the slot.
func (p *slotPool) beginReceive(ctx context.Context) (context.Context, *receiveHold) {
	receiveCtx, cancel := context.WithCancel(ctx)
	hold := &receiveHold{started: time.Now(), cancel: cancel}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.holders = append(p.holders, hold)
	hold.timer = time.AfterFunc(receiveTurn, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.preemptLocked()
	})
	return receiveCtx, hold
}

// endReceive reports whether the slot was asked back. The caller still has it.
func (p *slotPool) endReceive(hold *receiveHold) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	hold.timer.Stop()
	hold.cancel()
	p.holders = slices.DeleteFunc(p.holders, func(other *receiveHold) bool { return other == hold })
	p.preemptLocked()
	return hold.preempted
}

func (p *slotPool) assignLocked() {
	if p.spare != nil {
		p.spare.Stop()
		p.spare = nil
	}
	now := time.Now()
	for p.free > 0 && len(p.waiters) > 0 {
		index := slices.IndexFunc(p.waiters, func(request *slotRequest) bool { return !request.due.After(now) })
		if index < 0 {
			p.spare = time.AfterFunc(spareDelay, p.assignSpare)
			break
		}
		p.grantLocked(index)
	}
	p.preemptLocked()
}

// assignSpare gives the free slots to the queues that stand back.
func (p *slotPool) assignSpare() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.free > 0 && len(p.waiters) > 0 {
		p.grantLocked(0)
	}
}

func (p *slotPool) grantLocked(index int) {
	request := p.waiters[index]
	p.waiters = slices.Delete(p.waiters, index, index+1)
	p.free--
	request.granted = true
	close(request.ready)
}

// preemptLocked asks back one slot for each waiting request, oldest first,
// from the queues that have already had a full turn.
func (p *slotPool) preemptLocked() {
	needed := len(p.waiters) - p.free
	for _, hold := range p.holders {
		if hold.preempted {
			needed--
		}
	}
	for _, hold := range p.holders {
		if needed <= 0 {
			return
		}
		if hold.preempted || time.Since(hold.started) < receiveTurn {
			continue
		}
		hold.preempted = true
		hold.cancel()
		needed--
	}
}
