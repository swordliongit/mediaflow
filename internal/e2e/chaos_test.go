package e2e

import (
	"context"
	"testing"
	"time"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/server"
)

// The message broker goes down in the middle of a batch and comes back a second later.
// Workers lose their connection mid-render, publishes fail, leases expire. Every job must
// still finish, because nothing is acknowledged before its result is recorded.
func TestJobsSurviveABrokerRestartMidBatch(t *testing.T) {
	sys := newSystem(t)
	sys.fake.delay = 400 * time.Millisecond
	const n = 20
	ids := make([]string, n)
	for i := range n {
		ids[i] = sys.submit(t, "sources/batch.mp4", "").Id
	}
	sys.startWorker(4, time.Second)

	// Wait until work is under way, then crash the broker.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := sys.client.ListJobs(context.Background(), &pb.ListJobsRequest{State: pb.JobState_JOB_STATE_RUNNING})
		if err == nil && len(resp.Jobs) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	sys.restartNATS(3 * time.Second) // longer than the 2 s lease: in-flight jobs lose it

	for _, id := range ids {
		sys.waitFor(t, id, pb.JobState_JOB_STATE_SUCCEEDED, 60*time.Second)
	}
	var retried int
	for _, id := range ids {
		if sys.fake.Calls(id) > 1 {
			retried++
		}
	}
	t.Logf("all %d jobs finished; %d were re-run after the restart", n, retried)
}

// The API commits a job and dies before publishing it to the queue. Nothing will ever render
// it unless the re-publish sweep finds it; this checks that it does, and only once.
func TestJobSavedButNeverQueuedIsRecovered(t *testing.T) {
	sys := newSystem(t)
	j, err := jobs.New("sources/orphan.mp4", []jobs.Output{jobs.OutputThumbnails}, "", time.Now().UTC().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sys.store.Create(context.Background(), j); err != nil { // committed, never published
		t.Fatal(err)
	}
	sys.startWorker(2, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go server.RepublishStuck(ctx, sys.store, sys.js, 200*time.Millisecond, 30*time.Second, sys.log)

	sys.waitFor(t, j.ID.String(), pb.JobState_JOB_STATE_SUCCEEDED, 15*time.Second)
	time.Sleep(time.Second) // several sweep rounds have passed by now
	if c := sys.fake.Calls(j.ID.String()); c != 1 {
		t.Fatalf("orphaned job rendered %d times, want 1 (stream dedup should drop repeats)", c)
	}
}
