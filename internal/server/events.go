package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/queue"
	"github.com/swordliongit/mediaflow/internal/store"
)

var eventTracer = otel.Tracer("github.com/swordliongit/mediaflow/internal/server")

// EventConsumer records worker events in PostgreSQL and notifies local watchers.
type EventConsumer struct {
	store *store.Store
	hub   *Hub
	log   *slog.Logger
}

func NewEventConsumer(s *store.Store, hub *Hub, log *slog.Logger) *EventConsumer {
	return &EventConsumer{store: s, hub: hub, log: log}
}

// Run consumes until ctx is cancelled. An event is acked only after it is committed, so a crash
// between the two means redelivery, and jobs.Apply makes the second application a no-op.
func (c *EventConsumer) Run(ctx context.Context, cons jetstream.Consumer) error {
	cc, err := cons.Consume(func(msg jetstream.Msg) {
		e, err := queue.DecodeEvent(msg.Data())
		if err != nil {
			c.log.Error("bad event, dropping", "err", err)
			_ = msg.Term()
			return
		}
		sctx, span := eventTracer.Start(queue.Extract(ctx, msg), "job.event.apply", trace.WithSpanKind(trace.SpanKindConsumer),
			trace.WithAttributes(attribute.String("job.id", e.JobID.String()), attribute.String("job.event", string(e.Kind))))
		defer span.End()
		j, changed, err := c.store.ApplyEvent(sctx, e)
		span.SetAttributes(attribute.Bool("job.changed", changed))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "apply failed")
		}
		switch {
		case errors.Is(err, store.ErrNotFound):
			c.log.Warn("event for unknown job", "job", e.JobID)
			_ = msg.Term()
		case err != nil:
			c.log.Error("apply event", "job", e.JobID, "err", err)
			_ = msg.NakWithDelay(time.Second)
		default:
			_ = msg.Ack()
			if changed {
				c.hub.Publish(j)
			}
		}
	}, jetstream.PullMaxMessages(256))
	if err != nil {
		return err
	}
	<-ctx.Done()
	cc.Drain()
	<-cc.Closed()
	return nil
}

// WatchDeadLetters fails jobs whose queue message ran out of deliveries without any worker
// reporting a final result (for example every attempt crashed the worker process).
// JetStream announces this with a MAX_DELIVERIES advisory naming the stream sequence.
func WatchDeadLetters(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, publish func(context.Context, jobs.Event) error, log *slog.Logger) error {
	stream, err := js.Stream(ctx, queue.JobsStream)
	if err != nil {
		return err
	}
	sub, err := nc.Subscribe("$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES."+queue.JobsStream+"."+queue.WorkersConsumer, func(m *nats.Msg) {
		var adv struct {
			StreamSeq  uint64 `json:"stream_seq"`
			Deliveries int    `json:"deliveries"`
		}
		if json.Unmarshal(m.Data, &adv) != nil {
			return
		}
		raw, err := stream.GetMsg(ctx, adv.StreamSeq)
		if err != nil {
			log.Warn("dead-lettered message not found", "seq", adv.StreamSeq, "err", err)
			return
		}
		j, err := queue.DecodeJob(raw.Data)
		if err != nil {
			return
		}
		e := jobs.Event{JobID: j.ID, Kind: jobs.EventFailed, Attempt: adv.Deliveries,
			Error: "no worker completed the job after all attempts", At: time.Now().UTC()}
		if err := publish(ctx, e); err != nil {
			log.Error("could not fail dead-lettered job", "job", j.ID, "err", err)
			return
		}
		// Remove it from the work queue so it is not kept forever.
		_ = stream.DeleteMsg(ctx, adv.StreamSeq)
		log.Warn("job dead-lettered", "job", j.ID, "deliveries", adv.Deliveries)
	})
	if err != nil {
		return err
	}
	<-ctx.Done()
	return sub.Unsubscribe()
}

// RepublishStuck re-sends jobs that were saved but whose queue message may never have been
// published (the API stopped between the commit and the publish). Message-id dedup on the
// stream makes re-sending a job that is already queued harmless.
func RepublishStuck(ctx context.Context, s *store.Store, js jetstream.JetStream, every, olderThan time.Duration, log *slog.Logger) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		ids, err := s.QueuedBefore(ctx, time.Now().Add(-olderThan), 100)
		if err != nil {
			log.Warn("stuck-job scan failed", "err", err)
			continue
		}
		for _, id := range ids {
			j, err := s.Get(ctx, id)
			if err == nil {
				err = queue.PublishJob(ctx, js, j)
			}
			if err != nil {
				log.Warn("re-publish failed", "job", id, "err", err)
			}
		}
	}
}
