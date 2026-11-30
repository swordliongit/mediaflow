// Package server is the API service: the gRPC JobService, the event consumer that records worker
// progress in PostgreSQL, and the HTTP endpoints for uploads, health and metrics.
package server

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/queue"
	"github.com/swordliongit/mediaflow/internal/store"
)

type JobService struct {
	pb.UnimplementedJobServiceServer
	store *store.Store
	js    jetstream.JetStream
	hub   *Hub
	log   *slog.Logger
	now   func() time.Time
}

func NewJobService(s *store.Store, js jetstream.JetStream, hub *Hub, log *slog.Logger) *JobService {
	return &JobService{store: s, js: js, hub: hub, log: log, now: time.Now}
}

// SubmitJob saves first and queues second. If the publish fails the job is still recorded as
// queued and the re-publish sweep sends it later; the reverse order could lose a job that the
// client was told about, or render a job that was never recorded.
func (s *JobService) SubmitJob(ctx context.Context, req *pb.SubmitJobRequest) (*pb.Job, error) {
	outputs := make([]jobs.Output, len(req.GetOutputs()))
	for i, o := range req.GetOutputs() {
		outputs[i] = jobs.Output(o)
	}
	j, err := jobs.New(req.GetSourceKey(), outputs, req.GetIdempotencyKey(), s.now().UTC())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	j, created, err := s.store.Create(ctx, j)
	if err != nil {
		return nil, s.internal("create job", err)
	}
	if created {
		if err := queue.PublishJob(ctx, s.js, j); err != nil {
			s.log.Warn("publish failed; sweep will retry", "job", j.ID, "err", err)
		}
	}
	return toProto(j), nil
}

func (s *JobService) GetJob(ctx context.Context, req *pb.GetJobRequest) (*pb.Job, error) {
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "id must be a UUID")
	}
	j, err := s.store.Get(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "job not found")
	}
	if err != nil {
		return nil, s.internal("get job", err)
	}
	return toProto(j), nil
}

// WatchJob subscribes before reading the current state, so no update can fall in the gap
// between the read and the subscription.
func (s *JobService) WatchJob(req *pb.WatchJobRequest, stream pb.JobService_WatchJobServer) error {
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return status.Error(codes.InvalidArgument, "id must be a UUID")
	}
	updates, unsubscribe := s.hub.Subscribe(id)
	defer unsubscribe()

	ctx := stream.Context()
	cur, err := s.store.Get(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return status.Error(codes.NotFound, "job not found")
	}
	if err != nil {
		return s.internal("get job", err)
	}
	if err := stream.Send(toProto(cur)); err != nil {
		return err
	}
	// Updates only arrive at the replica that consumed the event; a periodic re-read keeps
	// watchers on other replicas correct too.
	poll := time.NewTicker(2 * time.Second)
	defer poll.Stop()

	for !cur.State.Terminal() {
		var next jobs.Job
		select {
		case <-ctx.Done():
			return ctx.Err()
		case next = <-updates:
		case <-poll.C:
			if next, err = s.store.Get(ctx, id); err != nil {
				return s.internal("get job", err)
			}
		}
		if next.UpdatedAt.After(cur.UpdatedAt) || next.State != cur.State || next.ProgressPercent != cur.ProgressPercent {
			cur = next
			if err := stream.Send(toProto(cur)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *JobService) ListJobs(ctx context.Context, req *pb.ListJobsRequest) (*pb.ListJobsResponse, error) {
	list, next, err := s.store.List(ctx, store.ListFilter{
		State: jobs.State(req.GetState()), PageSize: int(req.GetPageSize()), PageToken: req.GetPageToken(),
	})
	if errors.Is(err, jobs.ErrInvalid) {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err != nil {
		return nil, s.internal("list jobs", err)
	}
	resp := &pb.ListJobsResponse{NextPageToken: next}
	for _, j := range list {
		resp.Jobs = append(resp.Jobs, toProto(j))
	}
	return resp, nil
}

// internal logs the cause and returns a generic error: database details never reach clients.
func (s *JobService) internal(op string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	s.log.Error(op, "err", err)
	return status.Error(codes.Internal, "internal error")
}

func toProto(j jobs.Job) *pb.Job {
	out := &pb.Job{
		Id:              j.ID.String(),
		SourceKey:       j.SourceKey,
		State:           pb.JobState(j.State),
		ProgressPercent: int32(j.ProgressPercent),
		Attempts:        int32(j.Attempts),
		Error:           j.Error,
		CreatedAt:       timestamppb.New(j.CreatedAt),
		UpdatedAt:       timestamppb.New(j.UpdatedAt),
	}
	for _, o := range j.Outputs {
		out.Outputs = append(out.Outputs, pb.Output(o))
	}
	for _, a := range j.Artifacts {
		out.Artifacts = append(out.Artifacts, &pb.Artifact{Output: pb.Output(a.Output), Key: a.Key, SizeBytes: a.SizeBytes})
	}
	return out
}
