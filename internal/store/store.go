// Package store persists jobs in PostgreSQL.
package store

import (
	"context"
	"embed"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/swordliongit/mediaflow/internal/jobs"
)

var ErrNotFound = errors.New("job not found")

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct{ db *pgxpool.Pool }

func New(db *pgxpool.Pool) *Store { return &Store{db: db} }

// Migrate applies embedded migrations in order, each once. An advisory lock makes it safe for
// several replicas to start at the same time.
func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	conn, err := db.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(727001)`); err != nil {
		return err
	}
	defer conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(727001)`) //nolint:errcheck

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		var done bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name = $1)`, name).Scan(&done); err != nil {
			return err
		}
		if done {
			continue
		}
		sql, err := migrations.ReadFile(name)
		if err != nil {
			return err
		}
		err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migrations (name) VALUES ($1)`, name)
			return err
		})
		if err != nil {
			return fmt.Errorf("migration %s: %w", name, err)
		}
	}
	return nil
}

// Create inserts a new job. If the idempotency key was used before, the existing job is returned
// and created is false; the unique index decides, so two concurrent retries cannot both insert.
func (s *Store) Create(ctx context.Context, j jobs.Job) (out jobs.Job, created bool, err error) {
	var key *string
	if j.IdempotencyKey != "" {
		key = &j.IdempotencyKey
	}
	tag, err := s.db.Exec(ctx, `
		INSERT INTO jobs (id, source_key, outputs, state, idempotency_key, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $6)
		ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING`,
		j.ID, j.SourceKey, outputsToInts(j.Outputs), j.State, key, j.CreatedAt)
	if err != nil {
		return jobs.Job{}, false, err
	}
	if tag.RowsAffected() == 1 {
		return j, true, nil
	}
	existing, err := s.getBy(ctx, s.db, `idempotency_key = $1`, j.IdempotencyKey)
	return existing, false, err
}

func (s *Store) Get(ctx context.Context, id uuid.UUID) (jobs.Job, error) {
	return s.getBy(ctx, s.db, `id = $1`, id)
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

const jobColumns = `id, source_key, outputs, state, progress_percent, attempts, error, COALESCE(idempotency_key, ''), created_at, updated_at`

func (s *Store) getBy(ctx context.Context, q querier, where string, arg any) (jobs.Job, error) {
	j, err := scanJob(q.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE `+where, arg))
	if errors.Is(err, pgx.ErrNoRows) {
		return jobs.Job{}, ErrNotFound
	}
	if err != nil {
		return jobs.Job{}, err
	}
	j.Artifacts, err = s.artifacts(ctx, q, j.ID)
	return j, err
}

func (s *Store) artifacts(ctx context.Context, q querier, id uuid.UUID) ([]jobs.Artifact, error) {
	rows, err := q.Query(ctx, `SELECT output, key, size_bytes FROM artifacts WHERE job_id = $1 ORDER BY output`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Artifact, error) {
		var a jobs.Artifact
		err := r.Scan(&a.Output, &a.Key, &a.SizeBytes)
		return a, err
	})
}

func scanJob(row pgx.Row) (jobs.Job, error) {
	var j jobs.Job
	var outs []int16
	err := row.Scan(&j.ID, &j.SourceKey, &outs, &j.State, &j.ProgressPercent, &j.Attempts, &j.Error, &j.IdempotencyKey, &j.CreatedAt, &j.UpdatedAt)
	for _, o := range outs {
		j.Outputs = append(j.Outputs, jobs.Output(o))
	}
	return j, err
}

// ApplyEvent applies a worker event inside one transaction. The row is locked (FOR UPDATE) so
// events for the same job are serialized even with several API replicas consuming events;
// the rules for what may change live in jobs.Apply, not in SQL.
func (s *Store) ApplyEvent(ctx context.Context, e jobs.Event) (jobs.Job, bool, error) {
	var out jobs.Job
	var changed bool
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		cur, err := scanJob(tx.QueryRow(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1 FOR UPDATE`, e.JobID))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		next, ok := jobs.Apply(cur, e)
		if !ok {
			out = cur
			return nil
		}
		changed = true
		if _, err := tx.Exec(ctx, `
			UPDATE jobs SET state = $2, progress_percent = $3, attempts = $4, error = $5, updated_at = $6
			WHERE id = $1`, next.ID, next.State, next.ProgressPercent, next.Attempts, next.Error, next.UpdatedAt); err != nil {
			return err
		}
		if next.State == jobs.StateSucceeded {
			batch := &pgx.Batch{}
			for _, a := range next.Artifacts {
				batch.Queue(`INSERT INTO artifacts (job_id, output, key, size_bytes) VALUES ($1, $2, $3, $4)
					ON CONFLICT (job_id, output) DO UPDATE SET key = EXCLUDED.key, size_bytes = EXCLUDED.size_bytes`,
					next.ID, a.Output, a.Key, a.SizeBytes)
			}
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return err
			}
		}
		out = next
		return nil
	})
	return out, changed, err
}

type ListFilter struct {
	State     jobs.State // zero = any
	PageSize  int
	PageToken string
}

// List returns newest jobs first with keyset pagination: the token encodes the last row's
// (created_at, id), so page 1000 costs the same as page 1 and concurrent inserts never shift pages.
func (s *Store) List(ctx context.Context, f ListFilter) ([]jobs.Job, string, error) {
	size := f.PageSize
	if size <= 0 {
		size = 50
	}
	size = min(size, 200)

	var conds []string
	var args []any
	if f.State != jobs.StateUnspecified {
		args = append(args, f.State)
		conds = append(conds, fmt.Sprintf("state = $%d", len(args)))
	}
	if f.PageToken != "" {
		at, id, err := decodeToken(f.PageToken)
		if err != nil {
			return nil, "", fmt.Errorf("%w: bad page token", jobs.ErrInvalid)
		}
		args = append(args, at, id)
		conds = append(conds, fmt.Sprintf("(created_at, id) < ($%d, $%d)", len(args)-1, len(args)))
	}
	where := ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	args = append(args, size+1)
	rows, err := s.db.Query(ctx, fmt.Sprintf(`SELECT %s FROM jobs %s ORDER BY created_at DESC, id DESC LIMIT $%d`, jobColumns, where, len(args)), args...)
	if err != nil {
		return nil, "", err
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (jobs.Job, error) { return scanJob(r) })
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(list) > size {
		list = list[:size]
		last := list[size-1]
		next = encodeToken(last.CreatedAt, last.ID)
	}
	return list, next, nil
}

// QueuedBefore returns jobs that have been waiting longer than they should; used to re-publish
// jobs whose queue message was never sent (the API crashed between commit and publish).
func (s *Store) QueuedBefore(ctx context.Context, before time.Time, limit int) ([]uuid.UUID, error) {
	rows, err := s.db.Query(ctx, `SELECT id FROM jobs WHERE state = $1 AND attempts = 0 AND updated_at < $2 ORDER BY updated_at LIMIT $3`,
		jobs.StateQueued, before, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

func IsUniqueViolation(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "23505"
}

func encodeToken(at time.Time, id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString([]byte(at.UTC().Format(time.RFC3339Nano) + "|" + id.String()))
}

func decodeToken(tok string) (time.Time, uuid.UUID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	at, idStr, ok := strings.Cut(string(raw), "|")
	if !ok {
		return time.Time{}, uuid.Nil, errors.New("malformed")
	}
	t, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	id, err := uuid.Parse(idStr)
	return t, id, err
}

func outputsToInts(o []jobs.Output) []int16 {
	out := make([]int16, len(o))
	for i, v := range o {
		out[i] = int16(v)
	}
	return out
}
