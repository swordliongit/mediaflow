CREATE TABLE jobs (
    id               uuid PRIMARY KEY,
    source_key       text        NOT NULL,
    outputs          smallint[]  NOT NULL,
    state            smallint    NOT NULL,
    progress_percent smallint    NOT NULL DEFAULT 0 CHECK (progress_percent BETWEEN 0 AND 100),
    attempts         integer     NOT NULL DEFAULT 0,
    error            text        NOT NULL DEFAULT '',
    idempotency_key  text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

-- A retried submit with the same key must find the first job, never create a second one.
CREATE UNIQUE INDEX jobs_idempotency_key ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Listing is newest first, optionally by state; keyset pagination on (created_at, id).
CREATE INDEX jobs_created ON jobs (created_at DESC, id DESC);

-- Only unfinished jobs are ever scanned by state (stuck-job sweep, dashboards); finished jobs
-- are the vast majority of rows and stay out of this index entirely.
CREATE INDEX jobs_active ON jobs (state, updated_at) WHERE state IN (1, 2);

CREATE TABLE artifacts (
    job_id     uuid     NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    output     smallint NOT NULL,
    key        text     NOT NULL,
    size_bytes bigint   NOT NULL,
    PRIMARY KEY (job_id, output)
);
