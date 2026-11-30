# Mediaflow

A media processing pipeline in Go: upload a video, get thumbnails, MP4 renditions and an adaptive HLS stream, with live progress over gRPC.

Two services talk through NATS JetStream; job state lives in PostgreSQL; renders run on ffmpeg. The interesting part is not the happy path but what happens when things go wrong: workers crash, messages arrive twice or out of order, deploys stop pods mid-render, clients retry. Each of those cases has a test that runs against a real NATS server and a real PostgreSQL.

```mermaid
flowchart LR
    C[Client<br/>mfctl / any gRPC client] -- "HTTP upload" --> A
    C -- "gRPC: Submit / Get / Watch (stream) / List" --> A[api service]
    A -- "jobs + artifacts" --> PG[(PostgreSQL)]
    A -- "jobs.submit<br/>(work queue)" --> J[[NATS JetStream]]
    J -- "pull, bounded" --> W1[worker] & W2[worker] & W3[worker]
    W1 & W2 & W3 -- "ffmpeg" --> S[(shared storage)]
    W1 & W2 & W3 -- "jobs.events.&lt;id&gt;" --> J
    J -- "events (durable consumer)" --> A
    A -. "live updates" .-> C
```

## What it does

| | |
|---|---|
| **Outputs** | Thumbnails (first frame, then every 10 s), MP4 720p, MP4 480p, HLS with 720p + 480p and a master playlist |
| **API** | gRPC `JobService`: `SubmitJob`, `GetJob`, `WatchJob` (server stream), `ListJobs` (keyset pagination); HTTP for streaming uploads, `/healthz`, `/readyz`, `/metrics` |
| **Messaging** | JetStream work queue for jobs, a stream for job events, durable pull consumers |
| **Storage** | PostgreSQL via pgx; a shared volume for media (an object store fits the same interface) |
| **Observability** | OpenTelemetry tracing across both services and the queue, Prometheus metrics, JSON logs with trace ids |
| **Ops** | Graceful shutdown, Docker images, Compose (with Jaeger), Kubernetes manifests with HPA, KEDA queue-depth scaling and PDB, CI with the race detector |

## Design decisions

**One writer for the database.** Workers never touch PostgreSQL. They publish events (`started`, `progress`, `succeeded`, `retrying`, `failed`) and the API applies them. Workers stay stateless and cheap to scale, and every rule about job state lives in one function, `jobs.Apply`.

**Events can arrive late, twice or out of order, and that is fine.** JetStream delivers at least once, and a worker that lost its lease can still be sending messages after a second worker took over. `jobs.Apply` makes every case safe: a finished job never changes again, events from an older attempt are ignored, progress only moves forward, a duplicate start is a no-op. The API applies each event in a transaction with `SELECT ... FOR UPDATE`, so several API replicas can consume events at once.

**Save first, queue second.** `SubmitJob` commits the job before publishing it. If the publish fails, the job is still recorded and a sweep re-publishes it; the job id is the JetStream message id, so a second publish inside the dedup window is dropped. The opposite order could render a job nobody recorded.

**Idempotent submit.** Clients may retry with the same idempotency key. A partial unique index decides, so 20 concurrent retries create one job (tested).

**Leases, heartbeats and retries.** A worker holds a job for `AckWait` (30 s) and extends it with `InProgress` heartbeats while ffmpeg runs, so long renders are not handed to a second worker, but a crashed worker loses the job within 30 s. Transient failures are retried with exponential backoff (5 s, 10 s, ...) up to `JOB_MAX_ATTEMPTS`. Failures that retrying cannot fix (corrupt input, missing file) are marked permanent and fail at once. If every delivery dies without a result, JetStream's max-deliveries advisory makes the API fail the job instead of leaving it running forever.

**Backpressure.** `MaxAckPending` caps jobs in flight across all workers and each worker pulls only when it has a free slot, so a burst of submissions waits in the queue rather than overloading the workers.

**Graceful shutdown.** On SIGTERM a worker stops pulling, gives running renders `SHUTDOWN_GRACE` to finish, then cancels ffmpeg (with `WaitDelay` so a stuck process is killed) and NAKs the job so another worker starts it immediately rather than after the lease expires.

**Watching without blocking.** `WatchJob` subscribes before it reads the current state, so no update falls in between. Each watcher has a one-slot buffer that always holds the newest state: a slow client skips intermediate progress values and never blocks the event consumer or grows memory.

**One job, one trace.** The W3C trace context rides in gRPC metadata and in NATS message headers, so a job's whole life is a single trace: the `SubmitJob` call, the publish, the worker's attempt (a retry is a second `job.process` span in the same trace), `ffprobe` and every `ffmpeg.render`, and each event the API applies afterwards, down to the SQL queries. Worker logs carry the trace id. With `OTEL_EXPORTER_OTLP_ENDPOINT` unset nothing is exported; with it set (Compose points it at Jaeger) slow jobs can be taken apart render by render.

**Scaling on the backlog.** One render already uses every core, so CPU is a poor scaling signal: it is pinned at 100 % with two jobs or two hundred. `deploy/k8s/keda.yaml` scales worker pods on the JetStream consumer's pending count instead, down to zero when the queue is empty.

**Keyset pagination.** `ListJobs` pages on `(created_at, id)`, so page 1000 costs the same as page 1 and rows inserted meanwhile never shift pages. A partial index covers only unfinished jobs, which keeps the stuck-job scan small however many finished jobs accumulate.

## Measured

Benchmarks (Intel Core Ultra 7 255HX):

```
BenchmarkApplyProgress-20             35 ns/op   0 B/op   0 allocs/op
BenchmarkHubPublish100Watchers-20   4400 ns/op   0 B/op   0 allocs/op
```

End-to-end load test with real ffmpeg: 24 jobs, each a 10 s 1080p clip rendered to thumbnails and 480p MP4, submitted at once (`make load`):

| workers | wall time | jobs/min | p50 latency | p95 latency |
|---:|---:|---:|---:|---:|
| 1 | 12.0 s | 120 | 6.2 s | 11.0 s |
| 2 | 8.3 s | 174 | 4.1 s | 7.5 s |
| 4 | 6.8 s | 213 | 3.4 s | 6.7 s |

Throughput does not scale linearly with workers on one machine because ffmpeg already uses every core; past a couple of concurrent renders the CPU is the limit, not the pipeline. That is why the Kubernetes manifest gives each worker pod a CPU request and scales pods, not goroutines.

With a stub renderer (pipeline overhead only), 200 jobs across 16 concurrent workers complete in about 0.6 s, each rendered exactly once.

## Tests

```bash
go test ./...          # unit + end-to-end (embedded NATS and PostgreSQL, no Docker needed)
make race              # same with the race detector (CI runs this)
make bench
make load              # real ffmpeg load test, a few minutes
```

The end-to-end suite starts a JetStream server and PostgreSQL in-process and runs the real services against them:

- a job goes queued, running, succeeded, and `WatchJob` streams every stage with progress never going backwards
- 20 concurrent submits with one idempotency key create one job, rendered once
- a transient failure is retried with backoff and succeeds on attempt 2
- a permanent failure fails at once without retries
- a worker that takes a job and dies loses its lease; another worker finishes the job
- a worker stopped mid-render hands the job back; another worker finishes it
- a job that always fails ends `FAILED` after the maximum attempts
- 200 jobs across 4 worker processes are each rendered exactly once
- input validation, not-found, and pagination without gaps or duplicates
- one job is one trace: the worker's span and every applied event share the `SubmitJob` trace

Chaos tests:

- the NATS server is stopped for longer than the worker lease in the middle of a 20-job batch and restarted on the same storage: all jobs finish (in-flight ones lose their lease and are re-run). A shorter outage is absorbed by the client's reconnect buffer without any re-run.
- the API commits a job and dies before publishing it: the re-publish sweep finds it and it is rendered exactly once

The ffmpeg tests render a synthetic clip to every output and check the files (thumbnail count, HLS master playlist with both renditions, video height), that cancellation stops ffmpeg, and that corrupt input is classified as permanent.

## Run it

```bash
docker compose up --build        # postgres, nats, jaeger, api, 2 workers; traces at http://localhost:16686
go run ./cmd/mfctl -file clip.mp4 -outputs thumbnails,mp4-720p,hls
```

Real output, a 2-minute 1080p clip rendered to thumbnails, 720p MP4 and HLS by one worker (progress lines trimmed):

```
uploaded sources/cf12062f-30fc-4da2-b96c-cc15e30669f1/long.mp4
job 37e19b05-42b3-4bd2-a49a-73d89170cd63
[###.................]  19%  RUNNING   attempt 1
[#########...........]  47%  RUNNING   attempt 1
[################....]  84%  RUNNING   attempt 1
[####################] 100%  SUCCEEDED attempt 1
finished in 9.2s
  THUMBNAILS   outputs/37e19b05-42b3-4bd2-a49a-73d89170cd63/thumbnails       71 KB
  MP4_720P     outputs/37e19b05-42b3-4bd2-a49a-73d89170cd63/mp4-720p       20.6 MB
  HLS          outputs/37e19b05-42b3-4bd2-a49a-73d89170cd63/hls            31.1 MB
```

The API supports server reflection, so `grpcurl -plaintext localhost:9090 list` works too.

### Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | local postgres | api |
| `NATS_URL` | `nats://127.0.0.1:4222` | both |
| `STORAGE_DIR` | `./data` | both, must be the same volume |
| `WORKER_CONCURRENCY` | 2 | renders per worker process |
| `JOB_MAX_ATTEMPTS` | 3 | total attempts per job |
| `JOB_ACK_WAIT` | 30s | lease length |
| `JOB_MAX_IN_FLIGHT` | 64 | jobs in flight across all workers |
| `JOB_TIMEOUT` | 30m | hard limit per attempt |
| `SHUTDOWN_GRACE` | 25s | time for running renders after SIGTERM |

## Layout

```
cmd/api            gRPC + HTTP service, event consumer, dead-letter watcher, re-publish sweep
cmd/worker         worker pool
cmd/mfctl          command-line client
proto/             gRPC contract
internal/jobs      job model and state rules (no I/O)
internal/store     PostgreSQL: migrations, idempotent create, locked event apply, keyset listing
internal/queue     JetStream streams, consumers and message formats
internal/worker    bounded pool, heartbeats, retry/backoff, graceful shutdown
internal/process   ffmpeg renderer with progress parsing
internal/server    gRPC service, watcher hub, metrics, HTTP endpoints
internal/e2e       end-to-end and load tests
deploy/k8s         Deployments, Service, HPA, PDB, KEDA ScaledObject
internal/telemetry OpenTelemetry setup
```
