package jobs

import (
	"testing"
	"time"
)

func BenchmarkApplyProgress(b *testing.B) {
	j, _ := New("a.mp4", []Output{OutputHLS}, "", t0)
	j, _ = Apply(j, Event{Kind: EventStarted, Attempt: 1, At: t0})
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		next, _ := Apply(j, Event{Kind: EventProgress, Attempt: 1, Progress: 1 + i%98, At: t0.Add(time.Duration(i))})
		_ = next
	}
}
