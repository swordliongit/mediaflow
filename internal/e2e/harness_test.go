// Package e2e runs the whole pipeline in-process against a real NATS JetStream server and a real
// PostgreSQL, both embedded, so the tests need neither Docker nor network services.
package e2e

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/swordliongit/mediaflow/gen/mediaflow/v1"
	"github.com/swordliongit/mediaflow/internal/jobs"
	"github.com/swordliongit/mediaflow/internal/process"
	"github.com/swordliongit/mediaflow/internal/queue"
	"github.com/swordliongit/mediaflow/internal/server"
	"github.com/swordliongit/mediaflow/internal/store"
	"github.com/swordliongit/mediaflow/internal/worker"
)

var (
	sharedDB  *pgxpool.Pool
	sharedDSN string
	// spans records every span the system under test produces, for the tracing tests.
	spans = tracetest.NewSpanRecorder()
)

// TestMain starts one PostgreSQL for the package; each test truncates the tables it uses.
func TestMain(m *testing.M) {
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	dir, _ := os.MkdirTemp("", "mediaflow-pg-*")
	port := freePort()
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Port(uint32(port)).Database("mediaflow").Username("mediaflow").Password("mediaflow").
		RuntimePath(dir).Logger(io.Discard).StartTimeout(90 * time.Second))
	if err := pg.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "start postgres:", err)
		os.Exit(1)
	}
	sharedDSN = fmt.Sprintf("postgres://mediaflow:mediaflow@localhost:%d/mediaflow?sslmode=disable", port)
	var err error
	sharedDB, err = pgxpool.New(context.Background(), sharedDSN)
	if err == nil {
		err = store.Migrate(context.Background(), sharedDB)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect/migrate:", err)
		_ = pg.Stop()
		os.Exit(1)
	}
	code := m.Run()
	sharedDB.Close()
	_ = pg.Stop()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func freePort() int {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// fakeProcessor stands in for ffmpeg. Its behaviour is chosen by the job's source key, so one
// running system can exercise success, transient failures, permanent failures and slow jobs.
type fakeProcessor struct {
	mu    sync.Mutex
	calls map[string]int // job id -> attempts seen
	delay time.Duration
}

func newFake() *fakeProcessor {
	return &fakeProcessor{calls: map[string]int{}, delay: 20 * time.Millisecond}
}

func (f *fakeProcessor) Calls(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[id]
}

func (f *fakeProcessor) Process(ctx context.Context, j jobs.Job, progress func(int)) ([]jobs.Artifact, error) {
	f.mu.Lock()
	f.calls[j.ID.String()]++
	attempt := f.calls[j.ID.String()]
	f.mu.Unlock()

	delay := f.delay
	if strings.Contains(j.SourceKey, "slow") {
		delay = 3 * time.Second
	}
	for p := 10; p <= 100; p += 30 {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay / 4):
		}
		progress(p)
	}
	switch {
	case strings.Contains(j.SourceKey, "permanent"):
		return nil, fmt.Errorf("%w: corrupt input", process.ErrPermanent)
	case strings.Contains(j.SourceKey, "flaky") && attempt == 1:
		return nil, fmt.Errorf("transient: out of disk")
	case strings.Contains(j.SourceKey, "always-fails"):
		return nil, fmt.Errorf("transient: still broken")
	}
	var out []jobs.Artifact
	for _, o := range j.Outputs {
		out = append(out, jobs.Artifact{Output: o, Key: "outputs/" + j.ID.String() + "/" + o.String(), SizeBytes: 1024})
	}
	return out, nil
}

type system struct {
	client pb.JobServiceClient
	js     jetstream.JetStream
	nc     *nats.Conn
	fake   *fakeProcessor
	store  *store.Store
	qcfg   queue.Config
	log    *slog.Logger

	ctx         context.Context
	startWorker func(concurrency int, grace time.Duration) context.CancelFunc
	// processor used by startWorker; tests may swap in the real ffmpeg processor.
	processor process.Processor
	// restartNATS simulates a NATS server crash and restart.
	restartNATS func(down time.Duration)
}

// newSystem starts NATS, the API pieces (gRPC over an in-memory listener, event consumer,
// dead-letter watcher) and returns a function to start workers. Everything stops with the test.
func newSystem(t *testing.T) *system {
	t.Helper()
	if _, err := sharedDB.Exec(context.Background(), `TRUNCATE artifacts, jobs`); err != nil {
		t.Fatal(err)
	}

	storeDir := t.TempDir()
	startNATS := func(port int) *natsserver.Server {
		ns, err := natsserver.NewServer(&natsserver.Options{Port: port, JetStream: true, StoreDir: storeDir, NoLog: true, NoSigs: true})
		if err != nil {
			t.Fatal(err)
		}
		go ns.Start()
		if !ns.ReadyForConnections(10 * time.Second) {
			t.Fatal("nats not ready")
		}
		return ns
	}
	ns := startNATS(-1)
	natsPort := ns.Addr().(*net.TCPAddr).Port
	var nsMu sync.Mutex
	t.Cleanup(func() { nsMu.Lock(); ns.Shutdown(); nsMu.Unlock() })

	// Clients reconnect quickly and indefinitely, as in production.
	nc, err := nats.Connect(ns.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, _ := jetstream.New(nc)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	qcfg := queue.Config{MaxDeliver: 3, AckWait: 2 * time.Second, MaxAckPending: 256}
	if err := queue.Setup(ctx, js, qcfg); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	st := store.New(sharedDB)
	hub := server.NewHub()

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	pb.RegisterJobServiceServer(srv, server.NewJobService(st, js, hub, log))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	events, err := js.Consumer(ctx, queue.EventsStream, queue.EventsConsumer)
	if err != nil {
		t.Fatal(err)
	}
	publish := func(ctx context.Context, e jobs.Event) error { return queue.PublishEvent(ctx, js, e) }
	go func() { _ = server.NewEventConsumer(st, hub, log).Run(ctx, events) }()
	go func() { _ = server.WatchDeadLetters(ctx, nc, js, publish, log) }()

	sys := &system{client: pb.NewJobServiceClient(conn), js: js, nc: nc, fake: newFake(), store: st, qcfg: qcfg, log: log, ctx: ctx}
	// restartNATS stops the server and brings it back on the same port with the same data,
	// like a pod restart with a persistent volume.
	sys.restartNATS = func(down time.Duration) {
		nsMu.Lock()
		defer nsMu.Unlock()
		ns.Shutdown()
		ns.WaitForShutdown()
		time.Sleep(down)
		ns = startNATS(natsPort)
	}
	sys.processor = sys.fake
	sys.startWorker = func(concurrency int, grace time.Duration) context.CancelFunc {
		cons, err := js.Consumer(ctx, queue.JobsStream, queue.WorkersConsumer)
		if err != nil {
			t.Fatal(err)
		}
		wctx, stop := context.WithCancel(ctx)
		w := worker.New(worker.Config{
			Concurrency: concurrency, JobTimeout: 30 * time.Second,
			MaxDeliver: qcfg.MaxDeliver, AckWait: qcfg.AckWait, ShutdownGrace: grace,
		}, cons, sys.processor, publish, worker.NewMetrics(prometheus.NewRegistry()), log)
		done := make(chan struct{})
		go func() { _ = w.Run(wctx); close(done) }()
		t.Cleanup(func() { stop(); <-done })
		return func() { stop(); <-done }
	}
	return sys
}

func (s *system) submit(t *testing.T, source, idemKey string) *pb.Job {
	t.Helper()
	j, err := s.client.SubmitJob(context.Background(), &pb.SubmitJobRequest{
		SourceKey: source, Outputs: []pb.Output{pb.Output_OUTPUT_THUMBNAILS, pb.Output_OUTPUT_HLS}, IdempotencyKey: idemKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// waitFor polls GetJob until the job reaches want or the deadline passes.
func (s *system) waitFor(t *testing.T, id string, want pb.JobState, within time.Duration) *pb.Job {
	t.Helper()
	deadline := time.Now().Add(within)
	var last *pb.Job
	for time.Now().Before(deadline) {
		j, err := s.client.GetJob(context.Background(), &pb.GetJobRequest{Id: id})
		if err != nil {
			t.Fatal(err)
		}
		last = j
		if j.State == want {
			return j
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("job %s: want %v within %v, last state %v (attempts %d, error %q)", id, want, within, last.GetState(), last.GetAttempts(), last.GetError())
	return nil
}
