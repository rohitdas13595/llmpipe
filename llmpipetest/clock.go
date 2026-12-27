// Package llmpipetest is the end-to-end test harness for llmpipe pipelines.
// It provides fake STT/LLM/TTS/transport services, a virtual clock, and a
// small scenario DSL for scripted conversations.
package llmpipetest

import (
	"sync"
	"time"

	"github.com/benbjohnson/clock"
)

// Clock is a virtual clock used by harness scenarios and fake services.
// Prefer NewFakeClock in tests so time can advance without sleeping.
type Clock = clock.Clock

// FakeClock is an alias for clock.Mock.
type FakeClock = clock.Mock

// NewFakeClock returns a mock clock starting at t0 (Unix epoch when zero).
func NewFakeClock(t0 time.Time) *FakeClock {
	if t0.IsZero() {
		t0 = time.Unix(0, 0).UTC()
	}
	c := clock.NewMock()
	c.Set(t0)
	return c
}

// RealClock returns a wall-clock implementation.
func RealClock() Clock { return clock.New() }

// Waiter sleeps on clk. With a FakeClock, callers must Advance elsewhere;
// With real clocks it uses time.Sleep.
type Waiter struct {
	clk Clock
}

// NewWaiter builds a Waiter around clk (or the real clock when nil).
func NewWaiter(clk Clock) *Waiter {
	if clk == nil {
		clk = RealClock()
	}
	return &Waiter{clk: clk}
}

// Sleep blocks for d on the underlying clock.
func (w *Waiter) Sleep(d time.Duration) {
	if d <= 0 {
		return
	}
	if m, ok := w.clk.(*FakeClock); ok {
		// Cooperative: wait until the mock advances past the deadline.
		deadline := m.Now().Add(d)
		for m.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return
	}
	w.clk.Sleep(d)
}

// Advance moves a FakeClock forward. It is a no-op for real clocks.
func Advance(clk Clock, d time.Duration) {
	if m, ok := clk.(*FakeClock); ok {
		m.Add(d)
	}
}

// Barrier is a tiny sync helper used by scenarios to wait for conditions
// without spinning forever.
type Barrier struct {
	mu   sync.Mutex
	cond *sync.Cond
	ok   bool
}

// NewBarrier builds an unset barrier.
func NewBarrier() *Barrier {
	b := &Barrier{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// Set marks the barrier as ready and wakes waiters.
func (b *Barrier) Set() {
	b.mu.Lock()
	b.ok = true
	b.mu.Unlock()
	b.cond.Broadcast()
}

// Wait blocks until Set or until timeout elapses. Returns false on timeout.
func (b *Barrier) Wait(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	b.mu.Lock()
	defer b.mu.Unlock()
	for !b.ok {
		remain := time.Until(deadline)
		if remain <= 0 {
			return false
		}
		timer := time.AfterFunc(remain, func() { b.cond.Broadcast() })
		b.cond.Wait()
		timer.Stop()
		if !b.ok && time.Now().After(deadline) {
			return false
		}
	}
	return true
}
