// Package jobs holds the job model and the rules for how a job's state may change.
// Nothing here talks to a database or a queue; the store and the workers call into it.
package jobs

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

type State int16

const (
	StateUnspecified State = 0
	StateQueued      State = 1
	StateRunning     State = 2
	StateSucceeded   State = 3
	StateFailed      State = 4
)

func (s State) Terminal() bool { return s == StateSucceeded || s == StateFailed }

func (s State) String() string {
	switch s {
	case StateQueued:
		return "queued"
	case StateRunning:
		return "running"
	case StateSucceeded:
		return "succeeded"
	case StateFailed:
		return "failed"
	}
	return "unspecified"
}

type Output int16

const (
	OutputThumbnails Output = 1
	OutputMP4_720p   Output = 2
	OutputMP4_480p   Output = 3
	OutputHLS        Output = 4
)

func (o Output) Valid() bool { return o >= OutputThumbnails && o <= OutputHLS }

func (o Output) String() string {
	switch o {
	case OutputThumbnails:
		return "thumbnails"
	case OutputMP4_720p:
		return "mp4-720p"
	case OutputMP4_480p:
		return "mp4-480p"
	case OutputHLS:
		return "hls"
	}
	return fmt.Sprintf("output(%d)", o)
}

type Artifact struct {
	Output    Output
	Key       string
	SizeBytes int64
}

type Job struct {
	ID              uuid.UUID
	SourceKey       string
	Outputs         []Output
	State           State
	ProgressPercent int
	Attempts        int
	Error           string
	IdempotencyKey  string
	Artifacts       []Artifact
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// ErrInvalid marks errors caused by the caller's input; the API maps it to InvalidArgument.
var ErrInvalid = errors.New("invalid job")

const (
	MaxSourceKeyLen      = 512
	MaxIdempotencyKeyLen = 128
)

// New validates a submission and returns a queued job. Outputs are de-duplicated and sorted
// so that two submissions asking for the same work look the same.
func New(sourceKey string, outputs []Output, idempotencyKey string, now time.Time) (Job, error) {
	sourceKey = strings.TrimSpace(sourceKey)
	switch {
	case sourceKey == "":
		return Job{}, fmt.Errorf("%w: source key is required", ErrInvalid)
	case len(sourceKey) > MaxSourceKeyLen:
		return Job{}, fmt.Errorf("%w: source key longer than %d bytes", ErrInvalid, MaxSourceKeyLen)
	case strings.Contains(sourceKey, ".."):
		return Job{}, fmt.Errorf("%w: source key must not contain '..'", ErrInvalid)
	case len(idempotencyKey) > MaxIdempotencyKeyLen:
		return Job{}, fmt.Errorf("%w: idempotency key longer than %d bytes", ErrInvalid, MaxIdempotencyKeyLen)
	case len(outputs) == 0:
		return Job{}, fmt.Errorf("%w: at least one output is required", ErrInvalid)
	}

	clean := make([]Output, 0, len(outputs))
	for _, o := range outputs {
		if !o.Valid() {
			return Job{}, fmt.Errorf("%w: unknown output %d", ErrInvalid, o)
		}
		if !slices.Contains(clean, o) {
			clean = append(clean, o)
		}
	}
	slices.Sort(clean)

	return Job{
		ID:             uuid.New(),
		SourceKey:      sourceKey,
		Outputs:        clean,
		State:          StateQueued,
		IdempotencyKey: strings.TrimSpace(idempotencyKey),
		CreatedAt:      now,
		UpdatedAt:      now,
	}, nil
}

// EventKind is what a worker reports about a job. Workers never write job rows themselves;
// they publish events and the API service applies them, so the database has a single writer.
type EventKind string

const (
	EventStarted   EventKind = "started"
	EventProgress  EventKind = "progress"
	EventSucceeded EventKind = "succeeded"
	EventRetrying  EventKind = "retrying" // attempt failed, the queue will redeliver
	EventFailed    EventKind = "failed"   // attempt failed and no attempts are left
)

type Event struct {
	JobID     uuid.UUID  `json:"job_id"`
	Kind      EventKind  `json:"kind"`
	Attempt   int        `json:"attempt"`
	Progress  int        `json:"progress,omitempty"`
	Error     string     `json:"error,omitempty"`
	Artifacts []Artifact `json:"artifacts,omitempty"`
	At        time.Time  `json:"at"`
}

// Apply returns the job after the event, and whether anything changed.
//
// Events can arrive late, twice, or out of order (redelivery, a slow worker that lost its lease
// while a second worker picked the job up). The rules below make every one of those cases safe:
// a finished job never changes again, and an event from an older attempt is ignored.
func Apply(j Job, e Event) (Job, bool) {
	if j.State.Terminal() || e.Attempt < j.Attempts {
		return j, false
	}

	current := e.Attempt == j.Attempts && j.State == StateRunning

	switch e.Kind {
	case EventStarted:
		if e.Attempt <= j.Attempts {
			return j, false // duplicate, or a start from an attempt that already ended
		}
		j.State, j.Attempts, j.ProgressPercent, j.Error = StateRunning, e.Attempt, 0, ""
	case EventProgress:
		if !current || e.Progress <= j.ProgressPercent {
			return j, false // stale or going backwards
		}
		j.ProgressPercent = min(e.Progress, 99) // 100 is reserved for success
	case EventSucceeded:
		if !current {
			return j, false
		}
		j.State, j.ProgressPercent, j.Error = StateSucceeded, 100, ""
		j.Artifacts = e.Artifacts
	case EventRetrying:
		if !current {
			return j, false
		}
		j.State, j.Error = StateQueued, e.Error
	case EventFailed:
		// Accepted even if no start was seen: a message that could not be processed at all
		// (for example dead-lettered after a worker crash) still has to end the job.
		j.State, j.Attempts, j.Error = StateFailed, max(e.Attempt, j.Attempts), e.Error
	default:
		return j, false
	}
	j.UpdatedAt = e.At
	return j, true
}
