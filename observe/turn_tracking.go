package observe

import (
	"sync"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/processor"
)

// TurnEvent is one turn boundary observed at the pipeline head.
type TurnEvent struct {
	Index    int
	Complete bool // meaningful for ended events
	Started  bool
}

// TurnTrackingObserver records TurnStartedFrame / TurnEndedFrame emitted by
// audio/turn.TrackingProcessor (or equivalent). It does not inject frames.
type TurnTrackingObserver struct {
	OnEvent func(TurnEvent)

	mu      sync.Mutex
	started int
	ended   int
	events  []TurnEvent
	once    *onceSet
}

// NewTurnTrackingObserver builds an empty observer.
func NewTurnTrackingObserver() *TurnTrackingObserver {
	return &TurnTrackingObserver{once: newOnceSet(4096)}
}

// OnFrame implements FrameObserver.
func (o *TurnTrackingObserver) OnFrame(p FramePushed) {
	if p.Direction != processor.Downstream {
		return
	}
	if o.once != nil && !o.once.FirstFrame(p.Frame) {
		return
	}
	switch fr := p.Frame.(type) {
	case *frames.TurnStartedFrame:
		o.mu.Lock()
		o.started++
		ev := TurnEvent{Index: fr.Index, Started: true}
		o.events = append(o.events, ev)
		cb := o.OnEvent
		o.mu.Unlock()
		if cb != nil {
			cb(ev)
		}
	case *frames.TurnEndedFrame:
		o.mu.Lock()
		o.ended++
		ev := TurnEvent{Index: fr.Index, Complete: fr.Complete}
		o.events = append(o.events, ev)
		cb := o.OnEvent
		o.mu.Unlock()
		if cb != nil {
			cb(ev)
		}
	}
}

// Started is the number of turn starts observed.
func (o *TurnTrackingObserver) Started() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.started
}

// Ended is the number of turn ends observed.
func (o *TurnTrackingObserver) Ended() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ended
}

// Events returns a copy of recorded events.
func (o *TurnTrackingObserver) Events() []TurnEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]TurnEvent(nil), o.events...)
}
