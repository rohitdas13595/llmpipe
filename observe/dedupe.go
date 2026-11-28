package observe

import (
	"sync"

	"github.com/rohitdas13595/llmpipe/frames"
)

// onceSet remembers recent frame Meta.IDs so observers can fire once per frame
// even though OnFrame is invoked at every processor.
type onceSet struct {
	mu   sync.Mutex
	seen map[uint64]struct{}
	order []uint64
	cap   int
}

func newOnceSet(cap int) *onceSet {
	if cap <= 0 {
		cap = 4096
	}
	return &onceSet{seen: map[uint64]struct{}{}, cap: cap}
}

// First reports whether this is the first time id was seen. id 0 always returns true
// (frames without meta are not deduped).
func (s *onceSet) First(id uint64) bool {
	if id == 0 || s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seen[id]; ok {
		return false
	}
	s.seen[id] = struct{}{}
	s.order = append(s.order, id)
	if len(s.order) > s.cap {
		old := s.order[0]
		s.order = s.order[1:]
		delete(s.seen, old)
	}
	return true
}

// FirstFrame is First(frames.MetaID(f)).
func (s *onceSet) FirstFrame(f frames.Frame) bool {
	return s.First(frames.MetaID(f))
}
