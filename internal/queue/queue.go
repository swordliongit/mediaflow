// Package queue is the NATS JetStream wiring: one work queue for jobs, one stream for job events.
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/swordliongit/mediaflow/internal/jobs"
)

const (
	JobsStream     = "JOBS"
	JobsSubject    = "jobs.submit"
	EventsStream   = "EVENTS"
	EventsSubjects = "jobs.events.*"

	WorkersConsumer = "workers"
	EventsConsumer  = "api-events"
)

type Config struct {
	// MaxDeliver is the total number of attempts per job, first try included.
	MaxDeliver int
	// AckWait is how long a worker may go without a heartbeat before the job is handed to another worker.
	AckWait time.Duration
	// MaxAckPending caps jobs in flight across all workers: the queue holds the rest (backpressure).
	MaxAckPending int
}

func DefaultConfig() Config {
	return Config{MaxDeliver: 3, AckWait: 30 * time.Second, MaxAckPending: 64}
}

// Setup creates or updates the streams and durable consumers. Safe to run from every replica on start.
func Setup(ctx context.Context, js jetstream.JetStream, cfg Config) error {
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      JobsStream,
		Subjects:  []string{JobsSubject},
		Retention: jetstream.WorkQueuePolicy, // a message is removed once a worker acks it
		Storage:   jetstream.FileStorage,
		// Publishing the same job id twice inside this window stores it once (Nats-Msg-Id dedup).
		Duplicates: 10 * time.Minute,
	}); err != nil {
		return err
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      EventsStream,
		Subjects:  []string{EventsSubjects},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		MaxAge:    24 * time.Hour,
	}); err != nil {
		return err
	}
	if _, err := js.CreateOrUpdateConsumer(ctx, JobsStream, jetstream.ConsumerConfig{
		Durable:       WorkersConsumer,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       cfg.AckWait,
		MaxDeliver:    cfg.MaxDeliver,
		MaxAckPending: cfg.MaxAckPending,
	}); err != nil {
		return err
	}
	_, err := js.CreateOrUpdateConsumer(ctx, EventsStream, jetstream.ConsumerConfig{
		Durable:       EventsConsumer,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxAckPending: 1024,
	})
	return err
}

// JobMessage is what a worker needs to do the work. It carries the job spec so that workers never
// read the database: the API service is the only one that touches PostgreSQL.
type JobMessage struct {
	ID        uuid.UUID     `json:"id"`
	SourceKey string        `json:"source_key"`
	Outputs   []jobs.Output `json:"outputs"`
}

// PublishJob queues a job. The job id is the message id, so a repeated publish (retry after a
// timeout, the re-publish sweep) inside the dedup window does not create a second message.
func PublishJob(ctx context.Context, js jetstream.JetStream, j jobs.Job) error {
	body, err := json.Marshal(JobMessage{ID: j.ID, SourceKey: j.SourceKey, Outputs: j.Outputs})
	if err != nil {
		return err
	}
	return publish(ctx, js, JobsSubject, body, j.ID.String(), "jobs.submit publish", attribute.String("job.id", j.ID.String()))
}

func DecodeJob(data []byte) (jobs.Job, error) {
	var m JobMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return jobs.Job{}, err
	}
	if m.ID == uuid.Nil || m.SourceKey == "" || len(m.Outputs) == 0 {
		return jobs.Job{}, errors.New("job message missing id, source or outputs")
	}
	return jobs.Job{ID: m.ID, SourceKey: m.SourceKey, Outputs: m.Outputs}, nil
}

func PublishEvent(ctx context.Context, js jetstream.JetStream, e jobs.Event) error {
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}
	// Message id per (job, attempt, kind, progress): a worker that retries a publish after a
	// timeout does not record the same event twice.
	msgID := e.JobID.String() + "/" + string(e.Kind) + "/" + strconv.Itoa(e.Attempt) + "/" + strconv.Itoa(e.Progress)
	return publish(ctx, js, "jobs.events."+e.JobID.String(), body, msgID, "jobs.events publish",
		attribute.String("job.id", e.JobID.String()), attribute.String("job.event", string(e.Kind)))
}

var tracer = otel.Tracer("github.com/swordliongit/mediaflow/internal/queue")

// publish sends one message with the current trace context in its headers, so the consumer's
// span joins the same trace.
func publish(ctx context.Context, js jetstream.JetStream, subject string, body []byte, msgID, spanName string, attrs ...attribute.KeyValue) error {
	ctx, span := tracer.Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(append(attrs, attribute.String("messaging.system", "nats"), attribute.String("messaging.destination.name", subject))...))
	defer span.End()

	msg := &nats.Msg{Subject: subject, Data: body, Header: nats.Header{}}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(msg.Header))
	if _, err := js.PublishMsg(ctx, msg, jetstream.WithMsgID(msgID)); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
		return err
	}
	return nil
}

// Extract returns ctx carrying the trace context that the publisher put in the message headers.
func Extract(ctx context.Context, msg jetstream.Msg) context.Context {
	if h := msg.Headers(); h != nil {
		return otel.GetTextMapPropagator().Extract(ctx, propagation.HeaderCarrier(h))
	}
	return ctx
}

func DecodeEvent(data []byte) (jobs.Event, error) {
	var e jobs.Event
	if err := json.Unmarshal(data, &e); err != nil {
		return e, err
	}
	if e.JobID == uuid.Nil || e.Kind == "" {
		return e, errors.New("event without job id or kind")
	}
	return e, nil
}
