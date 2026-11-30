// Command mfctl uploads a video, submits a job and follows it until it finishes.
//
//	mfctl -file clip.mp4 -outputs thumbnails,hls
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
)

func main() {
	file := flag.String("file", "", "video to upload")
	outputs := flag.String("outputs", "thumbnails,mp4-720p,hls", "comma separated: thumbnails, mp4-720p, mp4-480p, hls")
	httpAddr := flag.String("http", "http://localhost:8080", "API HTTP address")
	grpcAddr := flag.String("grpc", "localhost:9090", "API gRPC address")
	flag.Parse()
	if *file == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*file, *outputs, *httpAddr, *grpcAddr); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(file, outputs, httpAddr, grpcAddr string) error {
	ctx := context.Background()
	key, err := upload(ctx, httpAddr, file)
	if err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	fmt.Println("uploaded", key)

	var outs []pb.Output
	for _, name := range strings.Split(outputs, ",") {
		o, ok := map[string]pb.Output{
			"thumbnails": pb.Output_OUTPUT_THUMBNAILS, "mp4-720p": pb.Output_OUTPUT_MP4_720P,
			"mp4-480p": pb.Output_OUTPUT_MP4_480P, "hls": pb.Output_OUTPUT_HLS,
		}[strings.TrimSpace(name)]
		if !ok {
			return fmt.Errorf("unknown output %q", name)
		}
		outs = append(outs, o)
	}

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewJobServiceClient(conn)

	job, err := client.SubmitJob(ctx, &pb.SubmitJobRequest{SourceKey: key, Outputs: outs, IdempotencyKey: uuid.NewString()})
	if err != nil {
		return err
	}
	fmt.Println("job", job.Id)

	start := time.Now()
	stream, err := client.WatchJob(ctx, &pb.WatchJobRequest{Id: job.Id})
	if err != nil {
		return err
	}
	var last *pb.Job
	for {
		j, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		last = j
		bar := strings.Repeat("#", int(j.ProgressPercent)/5) + strings.Repeat(".", 20-int(j.ProgressPercent)/5)
		fmt.Printf("\r[%s] %3d%%  %-9s attempt %d", bar, j.ProgressPercent, strings.TrimPrefix(j.State.String(), "JOB_STATE_"), j.Attempts)
	}
	fmt.Printf("\nfinished in %v\n", time.Since(start).Round(100*time.Millisecond))
	if last.State != pb.JobState_JOB_STATE_SUCCEEDED {
		return fmt.Errorf("job failed: %s", last.Error)
	}
	for _, a := range last.Artifacts {
		fmt.Printf("  %-12s %-56s %10s\n", strings.TrimPrefix(a.Output.String(), "OUTPUT_"), a.Key, humanSize(a.SizeBytes))
	}
	return nil
}

func upload(ctx context.Context, base, file string) (string, error) {
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer f.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/uploads?name="+url.QueryEscape(filepath.Base(file)), f)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("%s: %s", resp.Status, b)
	}
	var out struct {
		Key string `json:"key"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	return out.Key, nil
}

func humanSize(n int64) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.0f KB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}
