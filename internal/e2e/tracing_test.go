package e2e

import (
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
)

func attr(s sdktrace.ReadOnlySpan, key string) string {
	for _, kv := range s.Attributes() {
		if kv.Key == attribute.Key(key) {
			return kv.Value.Emit()
		}
	}
	return ""
}

// One job is one trace: the gRPC SubmitJob span is the root, the queue hop to the worker,
// the worker's processing and every event the API applies afterwards hang off it.
func TestOneJobIsOneTraceAcrossServices(t *testing.T) {
	sys := newSystem(t)
	sys.startWorker(1, time.Second)
	job := sys.submit(t, "sources/traced.mp4", "")
	sys.waitFor(t, job.Id, pb.JobState_JOB_STATE_SUCCEEDED, 10*time.Second)

	var process []sdktrace.ReadOnlySpan
	var applied []string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		process, applied = nil, nil
		for _, s := range spans.Ended() {
			switch {
			case s.Name() == "job.process" && attr(s, "job.id") == job.Id:
				process = append(process, s)
			case s.Name() == "job.event.apply" && attr(s, "job.id") == job.Id:
				applied = append(applied, attr(s, "job.event"))
			}
		}
		if len(process) == 1 && slices.Contains(applied, "succeeded") {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(process) != 1 {
		t.Fatalf("want one job.process span, got %d", len(process))
	}
	traceID := process[0].SpanContext().TraceID()

	// The submit span for this job is the one in the same trace.
	var submitFound bool
	for _, s := range spans.Ended() {
		if s.Name() == "mediaflow.v1.JobService/SubmitJob" && s.SpanContext().TraceID() == traceID {
			submitFound = true
		}
	}
	if !submitFound {
		t.Fatal("worker span is not in the SubmitJob trace: context was lost on the queue hop")
	}
	for _, s := range spans.Ended() {
		if s.Name() == "job.event.apply" && attr(s, "job.id") == job.Id && s.SpanContext().TraceID() != traceID {
			t.Fatalf("event %s applied in another trace", attr(s, "job.event"))
		}
	}
	for _, want := range []string{"started", "succeeded"} {
		if !slices.Contains(applied, want) {
			t.Fatalf("no traced %q event; got %v", want, applied)
		}
	}
	if attr(process[0], "job.outcome") != "succeeded" {
		t.Fatalf("job.process outcome %q", attr(process[0], "job.outcome"))
	}
}
