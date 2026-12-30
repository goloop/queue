CREATE TABLE @schema@.schedules (
    id              text PRIMARY KEY CHECK (id <> ''),
    schedule_spec   text NOT NULL,
    next_at         timestamptz NOT NULL,
    last_at         timestamptz,
    owner           text,
    epoch           bigint NOT NULL DEFAULT 0,
    lease_until     timestamptz,
    startup_pending boolean NOT NULL DEFAULT false,
    CHECK ((owner IS NULL) = (lease_until IS NULL))
);

CREATE INDEX schedules_due ON @schema@.schedules (next_at, id);

CREATE TABLE @schema@.maintenance (
    task          text PRIMARY KEY,
    owner         text NOT NULL,
    lease_until   timestamptz NOT NULL
);
