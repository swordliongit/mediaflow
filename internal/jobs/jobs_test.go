package jobs

import (
	"errors"
	"testing"
	"time"
)

var t0 = time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)

func TestNewValidatesAndNormalizes(t *testing.T) {
	j, err := New("  uploads/a.mp4 ", []Output{OutputHLS, OutputThumbnails, OutputHLS}, " key-1 ", t0)
	if err != nil {
		t.Fatal(err)
	}
	if j.SourceKey != "uploads/a.mp4" || j.IdempotencyKey != "key-1" || j.State != StateQueued {
		t.Fatalf("unexpected job %+v", j)
	}
	if len(j.Outputs) != 2 || j.Outputs[0] != OutputThumbnails || j.Outputs[1] != OutputHLS {
		t.Fatalf("outputs not de-duplicated and sorted: %v", j.Outputs)
	}
}

func TestNewRejectsBadInput(t *testing.T) {
	cases := map[string]struct {
		src     string
		outputs []Output
	}{
		"empty source":   {"", []Output{OutputHLS}},
		"path traversal": {"../etc/passwd", []Output{OutputHLS}},
		"no outputs":     {"a.mp4", nil},
		"unknown output": {"a.mp4", []Output{99}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := New(c.src, c.outputs, "", t0); !errors.Is(err, ErrInvalid) {
				t.Fatalf("want ErrInvalid, got %v", err)
			}
		})
	}
}

func queued(t *testing.T) Job {
	t.Helper()
	j, err := New("a.mp4", []Output{OutputHLS}, "", t0)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func mustApply(t *testing.T, j Job, e Event) Job {
	t.Helper()
	e.At = t0.Add(time.Second)
	out, changed := Apply(j, e)
	if !changed {
		t.Fatalf("event %+v did not change job in state %v", e, j.State)
	}
	return out
}

func TestHappyPath(t *testing.T) {
	j := queued(t)
	j = mustApply(t, j, Event{Kind: EventStarted, Attempt: 1})
	j = mustApply(t, j, Event{Kind: EventProgress, Attempt: 1, Progress: 40})
	j = mustApply(t, j, Event{Kind: EventSucceeded, Attempt: 1, Artifacts: []Artifact{{Output: OutputHLS, Key: "k"}}})
	if j.State != StateSucceeded || j.ProgressPercent != 100 || len(j.Artifacts) != 1 {
		t.Fatalf("unexpected final job %+v", j)
	}
}

func TestFinishedJobsNeverChange(t *testing.T) {
	j := mustApply(t, queued(t), Event{Kind: EventStarted, Attempt: 1})
	j = mustApply(t, j, Event{Kind: EventSucceeded, Attempt: 1})

	for _, e := range []Event{
		{Kind: EventStarted, Attempt: 2},
		{Kind: EventFailed, Attempt: 2, Error: "late failure"},
		{Kind: EventProgress, Attempt: 1, Progress: 50},
	} {
		if _, changed := Apply(j, e); changed {
			t.Fatalf("finished job changed by %+v", e)
		}
	}
}

func TestEventsFromAnOlderAttemptAreIgnored(t *testing.T) {
	// Worker A (attempt 1) stalls, its lease expires, worker B starts attempt 2.
	// A's late messages must not overwrite B's state.
	j := mustApply(t, queued(t), Event{Kind: EventStarted, Attempt: 1})
	j = mustApply(t, j, Event{Kind: EventRetrying, Attempt: 1, Error: "timeout"})
	j = mustApply(t, j, Event{Kind: EventStarted, Attempt: 2})

	for _, e := range []Event{
		{Kind: EventProgress, Attempt: 1, Progress: 90},
		{Kind: EventSucceeded, Attempt: 1},
		{Kind: EventFailed, Attempt: 1, Error: "a"},
	} {
		if _, changed := Apply(j, e); changed {
			t.Fatalf("stale event %+v changed the job", e)
		}
	}
}

func TestProgressOnlyMovesForwardAndStopsBelow100(t *testing.T) {
	j := mustApply(t, queued(t), Event{Kind: EventStarted, Attempt: 1})
	j = mustApply(t, j, Event{Kind: EventProgress, Attempt: 1, Progress: 60})
	if _, changed := Apply(j, Event{Kind: EventProgress, Attempt: 1, Progress: 30}); changed {
		t.Fatal("progress went backwards")
	}
	j = mustApply(t, j, Event{Kind: EventProgress, Attempt: 1, Progress: 100})
	if j.ProgressPercent != 99 {
		t.Fatalf("progress %d, want 99 until success", j.ProgressPercent)
	}
}

func TestDuplicateStartIsNoOp(t *testing.T) {
	j := mustApply(t, queued(t), Event{Kind: EventStarted, Attempt: 1})
	if _, changed := Apply(j, Event{Kind: EventStarted, Attempt: 1}); changed {
		t.Fatal("duplicate start changed the job")
	}
}

func TestRetryThenFinalFailure(t *testing.T) {
	j := mustApply(t, queued(t), Event{Kind: EventStarted, Attempt: 1})
	j = mustApply(t, j, Event{Kind: EventRetrying, Attempt: 1, Error: "ffmpeg exited 1"})
	if j.State != StateQueued || j.Error == "" {
		t.Fatalf("after retry: %+v", j)
	}
	j = mustApply(t, j, Event{Kind: EventStarted, Attempt: 2})
	if j.Error != "" {
		t.Fatal("error not cleared on new attempt")
	}
	j = mustApply(t, j, Event{Kind: EventFailed, Attempt: 2, Error: "corrupt input"})
	if j.State != StateFailed || j.Attempts != 2 {
		t.Fatalf("after final failure: %+v", j)
	}
}
