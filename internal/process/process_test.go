package process

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/storage"
)

func requireFFmpeg(t *testing.T) {
	t.Helper()
	for _, bin := range []string{"ffmpeg", "ffprobe"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("%s not installed", bin)
		}
	}
}

// makeClip renders a 12 s synthetic test video with a tone, so the test needs no fixture files.
func makeClip(t *testing.T, st *storage.Local, key string) {
	t.Helper()
	p, _ := st.Path(key)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("ffmpeg", "-hide_banner", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=25:duration=12",
		"-f", "lavfi", "-i", "sine=frequency=440:duration=12",
		"-c:v", "libx264", "-preset", "ultrafast", "-c:a", "aac", "-shortest", p).CombinedOutput()
	if err != nil {
		t.Fatalf("make clip: %v\n%s", err, out)
	}
}

func TestRendersEveryOutputWithMonotonicProgress(t *testing.T) {
	requireFFmpeg(t)
	st, _ := storage.NewLocal(t.TempDir())
	makeClip(t, st, "sources/clip.mp4")

	j, _ := jobs.New("sources/clip.mp4", []jobs.Output{jobs.OutputThumbnails, jobs.OutputMP4_720p, jobs.OutputMP4_480p, jobs.OutputHLS}, "", time.Now())
	var progress []int
	arts, err := (&FFmpeg{Store: st}).Process(context.Background(), j, func(p int) { progress = append(progress, p) })
	if err != nil {
		t.Fatal(err)
	}
	if len(arts) != 4 {
		t.Fatalf("artifacts %+v", arts)
	}
	for i := 1; i < len(progress); i++ {
		if progress[i] < progress[i-1] {
			t.Fatalf("progress went backwards: %v", progress)
		}
	}
	if progress[len(progress)-1] < 95 {
		t.Fatalf("progress ended at %d", progress[len(progress)-1])
	}

	dir := func(o jobs.Output) string { p, _ := st.Path("outputs/" + j.ID.String() + "/" + o.String()); return p }
	thumbs, _ := filepath.Glob(filepath.Join(dir(jobs.OutputThumbnails), "thumb_*.jpg"))
	if len(thumbs) < 2 {
		t.Fatalf("want a thumbnail every 10 s of a 12 s clip, got %d", len(thumbs))
	}
	master, err := os.ReadFile(filepath.Join(dir(jobs.OutputHLS), "master.m3u8"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(master), "RESOLUTION=1280x720") || !strings.Contains(string(master), "x480") {
		t.Fatalf("master playlist lacks both renditions:\n%s", master)
	}
	assertHeight(t, filepath.Join(dir(jobs.OutputMP4_480p), "video.mp4"), "480")
}

func assertHeight(t *testing.T, file, want string) {
	t.Helper()
	out, err := exec.Command("ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries", "stream=height", "-of", "csv=p=0", file).Output()
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(out)); got != want {
		t.Fatalf("%s height %s, want %s", file, got, want)
	}
}

func TestCorruptInputIsPermanent(t *testing.T) {
	requireFFmpeg(t)
	st, _ := storage.NewLocal(t.TempDir())
	if _, err := st.Put(context.Background(), "sources/bad.mp4", strings.NewReader("not a video")); err != nil {
		t.Fatal(err)
	}
	j, _ := jobs.New("sources/bad.mp4", []jobs.Output{jobs.OutputThumbnails}, "", time.Now())
	_, err := (&FFmpeg{Store: st}).Process(context.Background(), j, func(int) {})
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("want ErrPermanent, got %v", err)
	}
}

func TestMissingSourceIsPermanent(t *testing.T) {
	st, _ := storage.NewLocal(t.TempDir())
	j, _ := jobs.New("sources/nope.mp4", []jobs.Output{jobs.OutputThumbnails}, "", time.Now())
	_, err := (&FFmpeg{Store: st}).Process(context.Background(), j, func(int) {})
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("want ErrPermanent, got %v", err)
	}
}

func TestCancellationStopsFFmpeg(t *testing.T) {
	requireFFmpeg(t)
	st, _ := storage.NewLocal(t.TempDir())
	makeClip(t, st, "sources/clip.mp4")
	j, _ := jobs.New("sources/clip.mp4", []jobs.Output{jobs.OutputHLS}, "", time.Now())

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := (&FFmpeg{Store: st}).Process(ctx, j, func(int) {})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
	if time.Since(start) > 6*time.Second {
		t.Fatal("ffmpeg kept running after cancellation")
	}
}

func TestReadProgressParsesFFmpegOutput(t *testing.T) {
	in := "frame=10\nout_time_us=2500000\nprogress=continue\nout_time_us=5000000\nout_time_us=N/A\nout_time_us=10000000\nprogress=end\n"
	var got []int
	readProgress(strings.NewReader(in), 10*time.Second, func(p int) { got = append(got, p) })
	if len(got) != 3 || got[0] != 25 || got[1] != 50 || got[2] != 99 {
		t.Fatalf("got %v", got)
	}
}
