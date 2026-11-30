// Package worker pulls jobs from the queue and renders them with a bounded pool of goroutines.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/process"
	"github.com/swordliongit/mediaflow/internal/queue"
)

type Config struct {
	Concurrency int           // jobs rendered at once by this process
	JobTimeout  time.Duration // hard limit per attempt
	MaxDeliver  int           // must match the consumer's MaxDeliver
	AckWait     time.Duration // must match the consumer's AckWait
	// ShutdownGrace is how long in-flight jobs may keep running after a stop signal before
	// they are cancelled and handed back to the queue.
	ShutdownGrace time.Duration
}

// Publisher sends job events; in production it publishes to JetStream.
type Publisher func(ctx context.Context, e jobs.Event) error

type Worker struct {
	cfg     Config
	cons    jetstream.Consumer
	proc    process.Processor
	publish Publisher
	log     *slog.Logger
	metrics *Metrics
	now     func() time.Time
}

func New(cfg Config, cons jetstream.Consumer, proc process.Processor, publish Publisher, m *Metrics, log *slog.Logger) *Worker {
	return &Worker{cfg: cfg, cons: cons, proc: proc, publish: publish, log: log, metrics: m, now: time.Now}
}

// Run blocks until ctx is cancelled, then drains: no new jobs are pulled, in-flight jobs get
// ShutdownGrace to finish, anything still running after that is cancelled and Nak'ed so another
// worker picks it up immediately instead of waiting for AckWait to expire.
func (w *Worker) Run(ctx context.Context) error {
	// Work runs on its own context so that a stop signal does not kill renders that are about to finish.
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()

	var wg sync.WaitGroup
	for range w.cfg.Concurrency {
		wg.Go(func() {
			for ctx.Err() == nil {
				msg, err := w.cons.Next(jetstream.FetchMaxWait(2 * time.Second))
				if err != nil {
					// An empty queue surfaces as a timeout from Next; that is idle, not an error.
					idle := errors.Is(err, jetstream.ErrNoMessages) || errors.Is(err, nats.ErrTimeout)
					if !idle && ctx.Err() == nil {
						w.log.Warn("fetch failed", "err", err)
						time.Sleep(time.Second)
					}
					continue
				}
				w.handle(workCtx, msg)
			}
		})
	}

	<-ctx.Done()
	w.log.Info("stopping: draining in-flight jobs", "grace", w.cfg.ShutdownGrace)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.cfg.ShutdownGrace):
		w.log.Warn("grace period over, cancelling remaining jobs")
		cancelWork()
		<-done
	}
	return nil
}

var tracer = otel.Tracer("github.com/swordliongit/mediaflow/internal/worker")

func (w *Worker) handle(ctx context.Context, msg jetstream.Msg) {
	j, err := queue.DecodeJob(msg.Data())
	if err != nil {
		w.log.Error("undecodable job message, dropping", "err", err)
		_ = msg.Term()
		return
	}
	meta, err := msg.Metadata()
	if err != nil {
		_ = msg.Nak()
		return
	}
	attempt := int(meta.NumDelivered)
	log := w.log.With("job", j.ID, "attempt", attempt)

	// The span continues the trace started by SubmitJob; cancellation still comes from ctx.
	ctx, span := tracer.Start(queue.Extract(ctx, msg), "job.process", trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("job.id", j.ID.String()), attribute.Int("job.attempt", attempt),
			attribute.Int("job.outputs", len(j.Outputs))))
	defer span.End()
	if sc := span.SpanContext(); sc.IsValid() {
		log = log.With("trace_id", sc.TraceID().String())
	}

	w.metrics.InFlight.Inc()
	defer w.metrics.InFlight.Dec()
	start := w.now()

	if err := w.emit(ctx, jobs.Event{JobID: j.ID, Kind: jobs.EventStarted, Attempt: attempt}); err != nil {
		log.Warn("could not report start, retrying later", "err", err)
		_ = msg.NakWithDelay(5 * time.Second)
		return
	}

	jobCtx, cancel := context.WithTimeout(ctx, w.cfg.JobTimeout)
	defer cancel()

	// Heartbeat: tell JetStream we are still alive so a long render is not handed to a second worker.
	stopBeat := make(chan struct{})
	go func() {
		t := time.NewTicker(w.cfg.AckWait / 3)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				_ = msg.InProgress()
			case <-stopBeat:
				return
			}
		}
	}()

	// Progress events are throttled: at most one per 5 points or per second, never blocking the render.
	var lastSent int
	var lastAt time.Time
	artifacts, procErr := w.proc.Process(jobCtx, j, func(p int) {
		if p-lastSent < 5 && time.Since(lastAt) < time.Second {
			return
		}
		lastSent, lastAt = p, time.Now()
		_ = w.emit(jobCtx, jobs.Event{JobID: j.ID, Kind: jobs.EventProgress, Attempt: attempt, Progress: p})
	})
	close(stopBeat)
	elapsed := w.now().Sub(start)

	switch {
	case procErr == nil:
		if err := w.emit(ctx, jobs.Event{JobID: j.ID, Kind: jobs.EventSucceeded, Attempt: attempt, Artifacts: artifacts}); err != nil {
			// The output exists but nobody knows; redeliver so the result gets reported.
			_ = msg.NakWithDelay(5 * time.Second)
			return
		}
		_ = msg.Ack()
		span.SetAttributes(attribute.String("job.outcome", "succeeded"))
		w.metrics.observe("succeeded", elapsed)
		log.Info("job succeeded", "took", elapsed)

	case ctx.Err() != nil:
		// Shutting down: give the job back right away rather than reporting a failure.
		_ = msg.Nak()
		span.SetAttributes(attribute.String("job.outcome", "interrupted"))
		w.metrics.observe("interrupted", elapsed)
		log.Info("job handed back on shutdown")

	case errors.Is(procErr, process.ErrPermanent) || attempt >= w.cfg.MaxDeliver:
		_ = w.emit(ctx, jobs.Event{JobID: j.ID, Kind: jobs.EventFailed, Attempt: attempt, Error: procErr.Error()})
		_ = msg.Term()
		span.SetAttributes(attribute.String("job.outcome", "failed"))
		span.RecordError(procErr)
		span.SetStatus(codes.Error, "job failed")
		w.metrics.observe("failed", elapsed)
		log.Warn("job failed", "err", procErr)

	default:
		_ = w.emit(ctx, jobs.Event{JobID: j.ID, Kind: jobs.EventRetrying, Attempt: attempt, Error: procErr.Error()})
		// Back off a little more on every attempt: 5 s, 10 s, 20 s...
		_ = msg.NakWithDelay(time.Duration(1<<(attempt-1)) * 5 * time.Second)
		span.SetAttributes(attribute.String("job.outcome", "retrying"))
		span.RecordError(procErr)
		w.metrics.observe("retrying", elapsed)
		log.Warn("attempt failed, will retry", "err", procErr)
	}
}

func (w *Worker) emit(ctx context.Context, e jobs.Event) error {
	e.At = w.now().UTC()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return w.publish(ctx, e)
}
