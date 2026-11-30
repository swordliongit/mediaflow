package e2e

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
	"github.com/swordliongit/mediaflow/internal/queue"
)

func TestJobSucceedsAndWatchStreamsEveryStage(t *testing.T) {
	sys := newSystem(t)
	job := sys.submit(t, "sources/a.mp4", "")

	stream, err := sys.client.WatchJob(context.Background(), &pb.WatchJobRequest{Id: job.Id})
	if err != nil {
		t.Fatal(err)
	}
	sys.startWorker(2, time.Second)

	var seen []pb.JobState
	var last *pb.Job
	for {
		j, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(seen) == 0 || seen[len(seen)-1] != j.State {
			seen = append(seen, j.State)
		}
		if last != nil && j.ProgressPercent < last.ProgressPercent && j.State == last.State {
			t.Fatalf("progress went backwards: %d -> %d", last.ProgressPercent, j.ProgressPercent)
		}
		last = j
	}

	want := []pb.JobState{pb.JobState_JOB_STATE_QUEUED, pb.JobState_JOB_STATE_RUNNING, pb.JobState_JOB_STATE_SUCCEEDED}
	if len(seen) != len(want) {
		t.Fatalf("states seen %v, want %v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("states seen %v, want %v", seen, want)
		}
	}
	if last.ProgressPercent != 100 || len(last.Artifacts) != 2 || last.Attempts != 1 {
		t.Fatalf("final job %+v", last)
	}
}

func TestSubmitWithSameIdempotencyKeyCreatesOneJob(t *testing.T) {
	sys := newSystem(t)

	// 20 clients retrying the same request at the same moment.
	ids := make(chan string, 20)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { ids <- sys.submit(t, "sources/a.mp4", "client-retry-1").Id })
	}
	wg.Wait()
	close(ids)

	first := ""
	for id := range ids {
		if first == "" {
			first = id
		}
		if id != first {
			t.Fatalf("got two different jobs %s and %s for one idempotency key", first, id)
		}
	}
	var rows int
	if err := sharedDB.QueryRow(context.Background(), `SELECT count(*) FROM jobs`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("%d rows, want 1", rows)
	}

	// And the job is rendered once, not once per request.
	sys.startWorker(4, time.Second)
	sys.waitFor(t, first, pb.JobState_JOB_STATE_SUCCEEDED, 10*time.Second)
	time.Sleep(500 * time.Millisecond)
	if n := sys.fake.Calls(first); n != 1 {
		t.Fatalf("rendered %d times, want 1", n)
	}
}

func TestTransientFailureIsRetriedThenSucceeds(t *testing.T) {
	sys := newSystem(t)
	job := sys.submit(t, "sources/flaky.mp4", "")
	sys.startWorker(1, time.Second)

	// First attempt fails, retry is delayed 5 s by the backoff.
	done := sys.waitFor(t, job.Id, pb.JobState_JOB_STATE_SUCCEEDED, 20*time.Second)
	if done.Attempts != 2 || done.Error != "" {
		t.Fatalf("want success on attempt 2 with error cleared, got attempts=%d error=%q", done.Attempts, done.Error)
	}
}

func TestPermanentFailureDoesNotRetry(t *testing.T) {
	sys := newSystem(t)
	job := sys.submit(t, "sources/permanent.mp4", "")
	sys.startWorker(1, time.Second)

	failed := sys.waitFor(t, job.Id, pb.JobState_JOB_STATE_FAILED, 10*time.Second)
	time.Sleep(time.Second)
	if failed.Attempts != 1 || sys.fake.Calls(job.Id) != 1 {
		t.Fatalf("permanent failure retried: attempts=%d calls=%d", failed.Attempts, sys.fake.Calls(job.Id))
	}
}

func TestCrashedWorkerLosesItsLeaseAndAnotherWorkerFinishes(t *testing.T) {
	sys := newSystem(t)
	job := sys.submit(t, "sources/a.mp4", "")

	// A worker that takes the job and dies: never acks, never sends a heartbeat.
	cons, err := sys.js.Consumer(sys.ctx, queue.JobsStream, queue.WorkersConsumer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cons.Next(jetstream.FetchMaxWait(5 * time.Second)); err != nil {
		t.Fatal(err)
	}

	// After AckWait (2 s) JetStream hands it to a healthy worker.
	sys.startWorker(1, time.Second)
	done := sys.waitFor(t, job.Id, pb.JobState_JOB_STATE_SUCCEEDED, 15*time.Second)
	if done.Attempts != 2 {
		t.Fatalf("attempts %d, want 2 (crashed delivery + recovery)", done.Attempts)
	}
}

func TestShutdownHandsBackRunningJobsWithoutLosingThem(t *testing.T) {
	sys := newSystem(t)
	job := sys.submit(t, "sources/slow.mp4", "") // takes ~3 s

	stop := sys.startWorker(1, 200*time.Millisecond)
	sys.waitFor(t, job.Id, pb.JobState_JOB_STATE_RUNNING, 5*time.Second)
	stop() // SIGTERM while rendering; grace is shorter than the job

	sys.startWorker(1, time.Second)
	done := sys.waitFor(t, job.Id, pb.JobState_JOB_STATE_SUCCEEDED, 20*time.Second)
	if done.Attempts != 2 {
		t.Fatalf("attempts %d, want 2", done.Attempts)
	}
}

func TestJobThatNeverSucceedsEndsFailedAfterMaxAttempts(t *testing.T) {
	sys := newSystem(t)
	job := sys.submit(t, "sources/always-fails.mp4", "")
	sys.startWorker(1, time.Second)

	// Backoff 5 s then 10 s between the three attempts.
	failed := sys.waitFor(t, job.Id, pb.JobState_JOB_STATE_FAILED, 30*time.Second)
	if failed.Attempts != int32(sys.qcfg.MaxDeliver) || failed.Error == "" {
		t.Fatalf("attempts=%d error=%q", failed.Attempts, failed.Error)
	}
}

func TestManyJobsAcrossWorkersEachRenderedOnce(t *testing.T) {
	sys := newSystem(t)
	const n = 200
	ids := make([]string, n)
	for i := range n {
		ids[i] = sys.submit(t, "sources/batch.mp4", "").Id
	}
	start := time.Now()
	for range 4 { // four worker processes, four goroutines each
		sys.startWorker(4, time.Second)
	}
	for _, id := range ids {
		sys.waitFor(t, id, pb.JobState_JOB_STATE_SUCCEEDED, 60*time.Second)
	}
	t.Logf("%d jobs in %v with 16 concurrent renders", n, time.Since(start).Round(time.Millisecond))
	for _, id := range ids {
		if c := sys.fake.Calls(id); c != 1 {
			t.Fatalf("job %s rendered %d times", id, c)
		}
	}
}

func TestValidationAndNotFound(t *testing.T) {
	sys := newSystem(t)
	_, err := sys.client.SubmitJob(context.Background(), &pb.SubmitJobRequest{SourceKey: "../secret", Outputs: []pb.Output{pb.Output_OUTPUT_HLS}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("path traversal: got %v", err)
	}
	_, err = sys.client.GetJob(context.Background(), &pb.GetJobRequest{Id: "8a6e0804-2bd0-4672-b79d-d97027f9071a"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unknown job: got %v", err)
	}
}

func TestListJobsPagesWithoutGapsOrDuplicates(t *testing.T) {
	sys := newSystem(t)
	want := map[string]bool{}
	for range 23 {
		want[sys.submit(t, "sources/a.mp4", "").Id] = true
	}
	got := map[string]bool{}
	token := ""
	for pages := 0; ; pages++ {
		resp, err := sys.client.ListJobs(context.Background(), &pb.ListJobsRequest{PageSize: 10, PageToken: token})
		if err != nil {
			t.Fatal(err)
		}
		for _, j := range resp.Jobs {
			if got[j.Id] {
				t.Fatalf("job %s on two pages", j.Id)
			}
			got[j.Id] = true
		}
		if token = resp.NextPageToken; token == "" {
			break
		}
		if pages > 5 {
			t.Fatal("pagination did not end")
		}
	}
	if len(got) != len(want) {
		t.Fatalf("listed %d jobs, want %d", len(got), len(want))
	}
}
