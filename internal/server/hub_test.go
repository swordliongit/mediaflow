package server

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/swordliongit/mediaflow/internal/jobs"
)

func TestSlowWatcherGetsLatestStateAndNeverBlocksPublisher(t *testing.T) {
	h := NewHub()
	id := uuid.New()
	ch, cancel := h.Subscribe(id)
	defer cancel()

	// The watcher reads nothing while 1000 updates arrive; Publish must not block.
	done := make(chan struct{})
	go func() {
		for p := 1; p <= 1000; p++ {
			h.Publish(jobs.Job{ID: id, ProgressPercent: p})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher blocked on a slow watcher")
	}
	if got := (<-ch).ProgressPercent; got != 1000 {
		t.Fatalf("watcher got progress %d, want the latest (1000)", got)
	}
}

func TestUnsubscribeRemovesWatcher(t *testing.T) {
	h := NewHub()
	_, cancel := h.Subscribe(uuid.New())
	cancel()
	if h.Watchers() != 0 {
		t.Fatal("watcher leaked")
	}
}

func TestHubIsSafeUnderConcurrency(t *testing.T) {
	h := NewHub()
	id := uuid.New()
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			ch, cancel := h.Subscribe(id)
			defer cancel()
			for range 100 {
				h.Publish(jobs.Job{ID: id})
				select {
				case <-ch:
				default:
				}
			}
		})
	}
	wg.Wait()
	if h.Watchers() != 0 {
		t.Fatal("watchers leaked")
	}
}

func BenchmarkHubPublish100Watchers(b *testing.B) {
	h := NewHub()
	id := uuid.New()
	for range 100 {
		_, cancel := h.Subscribe(id)
		b.Cleanup(cancel)
	}
	j := jobs.Job{ID: id}
	b.ReportAllocs()
	for b.Loop() {
		h.Publish(j)
	}
}
