// Command api runs the gRPC JobService, the HTTP upload/health/metrics endpoints and the
// consumer that records worker events in PostgreSQL.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
	"github.com/swordliongit/mediaflow/internal/config"
	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/queue"
	"github.com/swordliongit/mediaflow/internal/server"
	"github.com/swordliongit/mediaflow/internal/storage"
	"github.com/swordliongit/mediaflow/internal/store"
	"github.com/swordliongit/mediaflow/internal/telemetry"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "api")
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.Setup(ctx, "mediaflow-api")
	if err != nil {
		return err
	}
	defer shutdownTracing(context.WithoutCancel(ctx)) //nolint:errcheck

	poolCfg, err := pgxpool.ParseConfig(config.Env("DATABASE_URL", "postgres://mediaflow:mediaflow@localhost:5432/mediaflow?sslmode=disable"))
	if err != nil {
		return err
	}
	poolCfg.ConnConfig.Tracer = otelpgx.NewTracer() // every query is a span in the job's trace
	db, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := store.Migrate(ctx, db); err != nil {
		return err
	}

	nc, err := nats.Connect(config.Env("NATS_URL", nats.DefaultURL), nats.Name("mediaflow-api"), nats.MaxReconnects(-1))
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
	events, err := js.Consumer(ctx, queue.EventsStream, queue.EventsConsumer)
	if err != nil {
		return err
	}

	st, err := storage.NewLocal(config.Env("STORAGE_DIR", "./data"))
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	rpcMetrics := server.NewRPCMetrics(reg)

	jobStore := store.New(db)
	hub := server.NewHub()
	grpcSrv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()), // starts the trace (or joins the caller's)
		grpc.ChainUnaryInterceptor(rpcMetrics.Unary()), grpc.ChainStreamInterceptor(rpcMetrics.Stream()))
	pb.RegisterJobServiceServer(grpcSrv, server.NewJobService(jobStore, js, hub, log))
	healthSrv := health.NewServer()
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)
	reflection.Register(grpcSrv) // lets grpcurl discover the API

	ready := func(ctx context.Context) error {
		if err := db.Ping(ctx); err != nil {
			return err
		}
		if !nc.IsConnected() {
			return errors.New("nats disconnected")
		}
		return nil
	}
	httpSrv := &http.Server{
		Addr:              config.Env("HTTP_ADDR", ":8080"),
		Handler:           server.HTTPHandler(st, ready, reg),
		ReadHeaderTimeout: 10 * time.Second,
	}
	lis, err := net.Listen("tcp", config.Env("GRPC_ADDR", ":9090"))
	if err != nil {
		return err
	}
	publishEvent := func(ctx context.Context, e jobs.Event) error { return queue.PublishEvent(ctx, js, e) }

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { log.Info("grpc listening", "addr", lis.Addr().String()); return grpcSrv.Serve(lis) })
	g.Go(func() error {
		log.Info("http listening", "addr", httpSrv.Addr)
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error { return server.NewEventConsumer(jobStore, hub, log).Run(gctx, events) })
	g.Go(func() error { return server.WatchDeadLetters(gctx, nc, js, publishEvent, log) })
	g.Go(func() error {
		server.RepublishStuck(gctx, jobStore, js, time.Minute, 2*time.Minute, log)
		return nil
	})
	g.Go(func() error {
		<-gctx.Done()
		log.Info("shutting down")
		healthSrv.Shutdown()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
		stopped := make(chan struct{})
		go func() { grpcSrv.GracefulStop(); close(stopped) }() // lets open WatchJob streams finish
		select {
		case <-stopped:
		case <-shutdownCtx.Done():
			grpcSrv.Stop()
		}
		return nil
	})
	return g.Wait()
}
