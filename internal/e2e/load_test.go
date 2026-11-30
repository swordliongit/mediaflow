package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
	"github.com/swordliongit/mediaflow/internal/process"
	"github.com/swordliongit/mediaflow/internal/storage"
)

// TestLoadRealFFmpeg measures end-to-end throughput and latency with real renders.
// It takes a few minutes, so it only runs when asked:
//
//	MEDIAFLOW_LOAD=1 go test ./internal/e2e -run TestLoadRealFFmpeg -v
func TestLoadRealFFmpeg(t *testing.T) {
	if os.Getenv("MEDIAFLOW_LOAD") == "" {
		t.Skip("set MEDIAFLOW_LOAD=1 to run")
	}
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	const jobsPerRun = 24

	st, _ := storage.NewLocal(t.TempDir())
	src, _ := st.Path("sources/clip.mp4")
	_ = os.MkdirAll(filepath.Dir(src), 0o755)
	if out, err := exec.Command("ffmpeg", "-hide_banner", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=1920x1080:rate=30:duration=10",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=10",
		"-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", src).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}

	t.Logf("%d jobs per run, each a 10 s 1080p clip -> thumbnails + 480p MP4", jobsPerRun)
	t.Logf("%-8s %10s %12s %10s %10s", "workers", "wall", "jobs/min", "p50", "p95")
	for _, workers := range []int{1, 2, 4} {
		sys := newSystem(t)
		sys.processor = &process.FFmpeg{Store: st}

		ids := make([]string, jobsPerRun)
		submitted := time.Now()
		for i := range ids {
			j, err := sys.client.SubmitJob(context.Background(), &pb.SubmitJobRequest{
				SourceKey: "sources/clip.mp4",
				Outputs:   []pb.Output{pb.Output_OUTPUT_THUMBNAILS, pb.Output_OUTPUT_MP4_480P},
			})
			if err != nil {
				t.Fatal(err)
			}
			ids[i] = j.Id
		}
		stop := sys.startWorker(workers, 10*time.Second)

		var mu sync.Mutex
		var latencies []time.Duration
		var wg sync.WaitGroup
		for _, id := range ids {
			wg.Go(func() {
				done := sys.waitFor(t, id, pb.JobState_JOB_STATE_SUCCEEDED, 10*time.Minute)
				mu.Lock()
				latencies = append(latencies, done.UpdatedAt.AsTime().Sub(submitted))
				mu.Unlock()
			})
		}
		wg.Wait()
		wall := time.Since(submitted)
		stop()

		slices.Sort(latencies)
		p := func(q float64) time.Duration {
			return latencies[int(q*float64(len(latencies)-1))].Round(10 * time.Millisecond)
		}
		t.Logf("%-8d %10v %12s %10v %10v", workers, wall.Round(10*time.Millisecond),
			fmt.Sprintf("%.1f", float64(jobsPerRun)/wall.Minutes()), p(0.50), p(0.95))
	}
}
