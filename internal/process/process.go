// Package process turns a source video into the requested outputs.
package process

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/storage"
)

var tracer = otel.Tracer("github.com/swordliongit/mediaflow/internal/process")

// Processor renders every output of a job. progress is called with 0-100 as work advances.
type Processor interface {
	Process(ctx context.Context, j jobs.Job, progress func(int)) ([]jobs.Artifact, error)
}

// ErrPermanent marks failures that retrying cannot fix (unreadable input, unsupported codec).
// The worker fails such jobs immediately instead of burning the remaining attempts.
var ErrPermanent = errors.New("permanent failure")

// FFmpeg renders with the ffmpeg and ffprobe binaries.
type FFmpeg struct {
	Store   storage.Store
	FFmpeg  string // binary path, default "ffmpeg"
	FFprobe string // binary path, default "ffprobe"
}

func (f *FFmpeg) bin(name, override string) string {
	if override != "" {
		return override
	}
	return name
}

func (f *FFmpeg) Process(ctx context.Context, j jobs.Job, progress func(int)) ([]jobs.Artifact, error) {
	src, err := f.Store.Path(j.SourceKey)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPermanent, err)
	}
	if _, err := os.Stat(src); err != nil {
		return nil, fmt.Errorf("%w: source %q: %v", ErrPermanent, j.SourceKey, err)
	}
	duration, err := f.probeDuration(ctx, src)
	if err != nil {
		return nil, err
	}

	// Each output is a share of the total; progress inside one output is scaled into its share.
	var artifacts []jobs.Artifact
	for i, out := range j.Outputs {
		base, share := i*100/len(j.Outputs), 100/len(j.Outputs)
		key := path.Join("outputs", j.ID.String(), out.String())
		dst, err := f.Store.Path(key)
		if err != nil {
			return nil, err
		}
		// A previous attempt may have left partial files; start clean so retries are deterministic.
		if err := os.RemoveAll(dst); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(dst, 0o755); err != nil {
			return nil, err
		}

		rctx, span := tracer.Start(ctx, "ffmpeg.render", trace.WithAttributes(
			attribute.String("media.output", out.String()), attribute.Float64("media.duration_seconds", duration.Seconds())))
		args := ffmpegArgs(out, src, dst)
		if err := f.run(rctx, args, duration, func(p int) { progress(base + p*share/100) }); err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "render failed")
			span.End()
			return nil, fmt.Errorf("render %s: %w", out, err)
		}
		size, err := f.Store.Size(key)
		if err != nil {
			span.End()
			return nil, err
		}
		span.SetAttributes(attribute.Int64("media.output_bytes", size))
		span.End()
		artifacts = append(artifacts, jobs.Artifact{Output: out, Key: key, SizeBytes: size})
	}
	return artifacts, nil
}

func ffmpegArgs(out jobs.Output, src, dst string) []string {
	common := []string{"-hide_banner", "-nostdin", "-y", "-i", src, "-progress", "pipe:1", "-nostats"}
	h264 := []string{"-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-c:a", "aac", "-b:a", "128k"}
	switch out {
	case jobs.OutputThumbnails:
		// The first frame, then one every 10 s, scaled to 320 px wide. (fps=1/10 would sample the
		// middle of each 10 s window and skip the opening frame.)
		return append(common, "-vf", `select='isnan(prev_selected_t)+gte(t-prev_selected_t\,10)',scale=320:-2`,
			"-fps_mode", "vfr", "-q:v", "4", filepath.Join(dst, "thumb_%03d.jpg"))
	case jobs.OutputMP4_720p:
		return append(append(common, "-vf", "scale=-2:720"), append(h264, "-movflags", "+faststart", filepath.Join(dst, "video.mp4"))...)
	case jobs.OutputMP4_480p:
		return append(append(common, "-vf", "scale=-2:480"), append(h264, "-movflags", "+faststart", filepath.Join(dst, "video.mp4"))...)
	case jobs.OutputHLS:
		// Two renditions in one pass, plus a master playlist for adaptive bitrate.
		return append(common,
			"-filter_complex", "[0:v]split=2[a][b];[a]scale=-2:720[v720];[b]scale=-2:480[v480]",
			"-map", "[v720]", "-map", "0:a?", "-map", "[v480]", "-map", "0:a?",
			"-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-c:a", "aac", "-b:a", "128k",
			"-f", "hls", "-hls_time", "4", "-hls_playlist_type", "vod",
			"-var_stream_map", "v:0,a:0 v:1,a:1", "-master_pl_name", "master.m3u8",
			"-hls_segment_filename", filepath.Join(dst, "v%v_%03d.ts"), filepath.Join(dst, "v%v.m3u8"))
	}
	return nil
}

func (f *FFmpeg) probeDuration(ctx context.Context, src string) (time.Duration, error) {
	ctx, span := tracer.Start(ctx, "ffprobe")
	defer span.End()
	cmd := exec.CommandContext(ctx, f.bin("ffprobe", f.FFprobe),
		"-v", "error", "-show_entries", "format=duration", "-of", "default=nw=1:nk=1", src)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("%w: ffprobe: %v: %s", ErrPermanent, err, lastLine(stderr.String()))
	}
	secs, err := strconv.ParseFloat(strings.TrimSpace(string(out)), 64)
	if err != nil || secs <= 0 {
		return 0, fmt.Errorf("%w: unreadable duration %q", ErrPermanent, strings.TrimSpace(string(out)))
	}
	return time.Duration(secs * float64(time.Second)), nil
}

// run executes ffmpeg and turns its -progress output (out_time_us=...) into 0-100.
func (f *FFmpeg) run(ctx context.Context, args []string, total time.Duration, progress func(int)) error {
	cmd := exec.CommandContext(ctx, f.bin("ffmpeg", f.FFmpeg), args...)
	cmd.WaitDelay = 5 * time.Second // ffmpeg gets SIGKILL if it ignores cancellation
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	readProgress(stdout, total, progress)
	if err := cmd.Wait(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("ffmpeg: %v: %s", err, lastLine(stderr.String()))
	}
	progress(100)
	return nil
}

func readProgress(r io.Reader, total time.Duration, progress func(int)) {
	sc := bufio.NewScanner(r)
	last := -1
	for sc.Scan() {
		v, ok := strings.CutPrefix(sc.Text(), "out_time_us=")
		if !ok || total <= 0 {
			continue
		}
		us, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			continue
		}
		p := int(time.Duration(us) * time.Microsecond * 100 / total)
		p = max(0, min(p, 99))
		if p != last {
			last = p
			progress(p)
		}
	}
}

func lastLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.LastIndexByte(s, '\n'); i >= 0 {
		return s[i+1:]
	}
	return s
}
