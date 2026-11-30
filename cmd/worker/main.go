// Command worker renders queued jobs with ffmpeg. Run as many replicas as the CPU budget allows;
// the queue spreads jobs across them.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/swordliongit/mediaflow/internal/config"
	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/process"
	"github.com/swordliongit/mediaflow/internal/queue"
	"github.com/swordliongit/mediaflow/internal/storage"
	"github.com/swordliongit/mediaflow/internal/telemetry"
	"github.com/swordliongit/mediaflow/internal/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "worker")
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.Setup(ctx, "mediaflow-worker")
	if err != nil {
		return err
	}
	defer shutdownTracing(context.WithoutCancel(ctx)) //nolint:errcheck

	nc, err := nats.Connect(config.Env("NATS_URL", nats.DefaultURL), nats.Name("mediaflow-worker"), nats.MaxReconnects(-1))
	if err != nil {
		return err
	}
	defer nc.Drain() //nolint:errcheck
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	qcfg := config.Queue()
	if err := queue.Setup(ctx, js, qcfg); err != nil {
		return err
	}
	cons, err := js.Consumer(ctx, queue.JobsStream, queue.WorkersConsumer)
	if err != nil {
		return err
	}
	st, err := storage.NewLocal(config.Env("STORAGE_DIR", "./data"))
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metricsSrv := &http.Server{Addr: config.Env("METRICS_ADDR", ":9100"), Handler: promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := metricsSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
		}
	}()
	defer metricsSrv.Close()

	w := worker.New(worker.Config{
		Concurrency:   config.Int("WORKER_CONCURRENCY", 2),
		JobTimeout:    config.Duration("JOB_TIMEOUT", 30*time.Minute),
		MaxDeliver:    qcfg.MaxDeliver,
		AckWait:       qcfg.AckWait,
		ShutdownGrace: config.Duration("SHUTDOWN_GRACE", 25*time.Second),
	}, cons, &process.FFmpeg{Store: st}, func(ctx context.Context, e jobs.Event) error {
		return queue.PublishEvent(ctx, js, e)
	}, worker.NewMetrics(reg), log)

	log.Info("worker started", "concurrency", config.Int("WORKER_CONCURRENCY", 2))
	return w.Run(ctx)
}
