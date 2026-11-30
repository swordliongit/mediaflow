package server

import (
	"sync"

	"github.com/google/uuid"

	"github.com/swordliongit/mediaflow/internal/jobs"
)

// Hub fans job updates out to WatchJob streams in this process.
//
// Each watcher has a 1-slot buffer that always holds the latest state: a slow client skips
// intermediate progress values instead of blocking the event consumer or growing memory.
type Hub struct {
	mu       sync.Mutex
	watchers map[uuid.UUID]map[*watcher]struct{}
}

type watcher struct{ ch chan jobs.Job }

func NewHub() *Hub { return &Hub{watchers: map[uuid.UUID]map[*watcher]struct{}{}} }

func (h *Hub) Subscribe(id uuid.UUID) (<-chan jobs.Job, func()) {
	w := &watcher{ch: make(chan jobs.Job, 1)}
	h.mu.Lock()
	if h.watchers[id] == nil {
		h.watchers[id] = map[*watcher]struct{}{}
	}
	h.watchers[id][w] = struct{}{}
	h.mu.Unlock()

	return w.ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.watchers[id], w)
		if len(h.watchers[id]) == 0 {
			delete(h.watchers, id)
		}
	}
}

func (h *Hub) Publish(j jobs.Job) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for w := range h.watchers[j.ID] {
		select {
		case w.ch <- j:
		default:
			// Replace the stale value with the newest one; never block.
			select {
			case <-w.ch:
			default:
			}
			w.ch <- j
		}
	}
}

func (h *Hub) Watchers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, set := range h.watchers {
		n += len(set)
	}
	return n
}
