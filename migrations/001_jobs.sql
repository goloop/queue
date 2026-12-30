CREATE TABLE @schema@.queues (
    name          text PRIMARY KEY CHECK (name <> ''),
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    paused_at     timestamptz,
    heartbeat_at  timestamptz,
    metadata      jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE @schema@.jobs (
    id              bigint GENERATED
                    BY DEFAULT AS IDENTITY PRIMARY KEY,
    kind            text NOT NULL CHECK (kind <> ''),
    queue           text NOT NULL REFERENCES @schema@.queues(name),
    args            jsonb NOT NULL,
    metadata        jsonb NOT NULL DEFAULT '{}'::jsonb,
    tags            text[] NOT NULL DEFAULT '{}',
    state           text NOT NULL DEFAULT 'available'
        CHECK (state IN (
            'pending', 'available', 'scheduled', 'running',
            'retryable', 'completed', 'cancelled', 'discarded'
        )),
    priority        smallint NOT NULL DEFAULT 1 CHECK (priority BETWEEN 1 AND 4),
    attempt         integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts    integer NOT NULL DEFAULT 25 CHECK (max_attempts > 0),
    timeout_ms      bigint CHECK (timeout_ms > 0),
    snoozes         integer NOT NULL DEFAULT 0 CHECK (snoozes >= 0),

    created_at      timestamptz NOT NULL DEFAULT now(),
    scheduled_at    timestamptz NOT NULL DEFAULT now(),
    attempted_at    timestamptz,
    finalized_at    timestamptz,
    cancel_requested_at timestamptz,
    redacted_at     timestamptz,

    generation      bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    worker_id       text,
    lease_until     timestamptz,
    heartbeat_at    timestamptz,

    unique_key      bytea,
    unique_states   text[] NOT NULL DEFAULT '{}',
    unique_until    timestamptz,

    CHECK (
        (state = 'running' AND worker_id IS NOT NULL
            AND lease_until IS NOT NULL AND heartbeat_at IS NOT NULL)
        OR
        (state <> 'running' AND worker_id IS NULL
            AND lease_until IS NULL AND heartbeat_at IS NULL)
    ),
    CHECK (
        (state IN ('completed', 'cancelled', 'discarded'))
        = (finalized_at IS NOT NULL)
    ),
    CHECK (redacted_at IS NULL OR finalized_at IS NOT NULL),
    CHECK (
        unique_key IS NULL OR (
            octet_length(unique_key) = 32
            AND unique_states @> ARRAY[
                'pending', 'available', 'scheduled',
                'running', 'retryable'
            ]::text[]
        )
    )
);

CREATE UNIQUE INDEX jobs_unique
    ON @schema@.jobs (kind, unique_key)
    WHERE unique_key IS NOT NULL AND state = ANY(unique_states);

CREATE INDEX jobs_fetch
    ON @schema@.jobs (queue, priority, scheduled_at, id)
    WHERE state = 'available';

CREATE INDEX jobs_due
    ON @schema@.jobs (scheduled_at, id)
    WHERE state IN ('scheduled', 'retryable');

CREATE INDEX jobs_expired
    ON @schema@.jobs (lease_until, id)
    WHERE state = 'running';

CREATE INDEX jobs_cleanup
    ON @schema@.jobs (state, finalized_at, id)
    WHERE finalized_at IS NOT NULL AND redacted_at IS NULL;

CREATE INDEX jobs_redacted
    ON @schema@.jobs (unique_until, id)
    WHERE redacted_at IS NOT NULL;

CREATE INDEX jobs_kind_state ON @schema@.jobs (kind, state, id DESC);
CREATE INDEX jobs_queue_state ON @schema@.jobs (queue, state, id DESC);

CREATE TABLE @schema@.attempts (
    job_id        bigint NOT NULL REFERENCES @schema@.jobs(id) ON DELETE CASCADE,
    generation    bigint NOT NULL,
    attempt       integer NOT NULL CHECK (attempt > 0),
    worker_id     text NOT NULL,
    started_at    timestamptz NOT NULL,
    finished_at   timestamptz,
    outcome       text CHECK (outcome IN (
        'completed', 'failed', 'cancelled',
        'snoozed', 'expired', 'discarded'
    )),
    error_message text,
    PRIMARY KEY (job_id, generation),
    CHECK ((finished_at IS NULL) = (outcome IS NULL))
);
