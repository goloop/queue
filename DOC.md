# queue - reference

[Українською](DOC.UK.md) · [Quick start](README.md#quick-start) · [Go reference](https://pkg.go.dev/github.com/goloop/queue)

`queue` stores work and its history in PostgreSQL. The examples below use
the `Rebuild` type from the quick start and the standard packages `context`
and `time`.

## Contents

- [Installation and storage](#installation-and-storage)
- [Configuration](#configuration)
- [Arguments and defaults](#arguments-and-defaults)
- [Insertion and transactions](#insertion-and-transactions)
- [Uniqueness](#uniqueness)
- [Workers and attempts](#workers-and-attempts)
- [State changes](#state-changes)
- [Maintenance and retention](#maintenance-and-retention)
- [Periodic jobs](#periodic-jobs)
- [Notifications](#notifications)
- [Using with pgc](#using-with-pgc)
- [Inspection and events](#inspection-and-events)
- [Shutdown](#shutdown)
- [Testing](#testing)

## Installation and storage

Pass your PostgreSQL `*sql.DB` to `queue.Migrate(ctx, db, schema)` before
use. The application owns this pool. PostgreSQL 17 is the tested server.
Use the same schema name in `Config.Schema`. An empty name selects `queue`.
Names are quoted, preserve case and match `[A-Za-z_][A-Za-z_0-9]{0,62}`.
The prefix `pg_` and the name `information_schema` are reserved.

Migration takes a transaction-scoped advisory lock for the schema, creates
the namespace and history table when needed, verifies the version sequence
and SHA-256 checksums of the embedded SQL files, then applies missing
versions in order. A failure rolls back the whole installation. A mismatch
requires investigation. Checksums cover migration files, so also control
who can alter installed objects. Run migration with the appropriate DDL
privileges. Normal use needs access to the schema, tables and identity
sequence. `Start` never applies DDL.

| Relation | Contents |
| --- | --- |
| `schema_migrations` | Installed versions, checksums and application times |
| `queues` | Name, metadata, pause time and worker heartbeat |
| `jobs` | JSON arguments and metadata, text tags, state, schedule, budget, claim and reservation |
| `attempts` | One row per `(job_id, generation)` from claim through outcome |
| `maintenance` | Independent leases for promotion, rescue and cleanup |
| `schedules` | Definition, owner, epoch, lease, startup flag and durable next and last instants |

All stored instants use `timestamptz`. They represent the same instant
regardless of the session time zone. Use a connection that scans them into
`time.Time` and call `UTC()` for display in UTC. The queue uses the server
clock for leases and due times. Scheduled times are truncated to whole
microseconds, and explicit job timeouts round up to whole milliseconds.

## Configuration

`NewClient(db, cfg)` validates configuration without connecting. It copies
the routing map, registry, schedule list and default options. Handlers,
schedules, callbacks, the logger and the notifier may be shared and must
support concurrent calls. Register workers before constructing the client.

| Setting | Default | Meaning |
| --- | --- | --- |
| `ClientID` | Random | Worker identity recorded on attempts |
| `Queues`, `Workers` | Empty | Claim only configured queues and registered kinds |
| `MaxAttempts` | 25 | Initial budget including the first attempt |
| `JobTimeout` | 1 minute | Deadline for one execution |
| `BuildTimeout` | `LeaseDuration` | Deadline for one periodic builder call |
| `LeaseDuration` | 30 seconds | Time a claim can survive without renewal |
| `Heartbeat` | One third of the lease | Renewal and cancellation check interval |
| `PollInterval` | 1 second | Idle polling interval, also used with notifications |
| `Retention.Completed`, `Retention.Cancelled` | 24 hours | Lifetime of payloads after finalization |
| `Retention.Discarded` | 7 days | Lifetime after exhausting the budget |
| `Logger` | `slog.Default()` | Background error reporting |

Use a positive `MaxWorkers` in each `QueueConfig`. It limits concurrency in
one client for that queue. Four clients with four slots each can run sixteen
jobs. Leave either the registry or queue list empty for a producer. A client
with only periodic jobs may run the scheduler. Size the pool for application
queries, claims, renewals and maintenance. Use a lease of at least 1 ms and
a heartbeat comfortably shorter than the lease. Long worker deadlines can
span many lease renewals.

## Arguments and defaults

An argument type implements `Kind() string`. Its zero value and real values
must return the same stable name. For a pointer type the registry constructs
a non-nil pointer to a zero value. Use a concrete type, export the JSON fields
and avoid changing a stored representation while older jobs can run.
Names of jobs, queues, clients and schedules are nonblank UTF-8 strings up to
255 bytes without NUL. Arguments must encode as non-null JSON accepted by
PostgreSQL. An optional `Validate() error` runs before insertion and again
after decoding for execution. A second registration for a kind returns
`ErrDuplicateWorker`.

Options merge field by field in the following order.

1. The initial queue is `default`, priority 1, with the client's attempt
   budget, immediate availability, empty tags and `{}` metadata.
2. `Config.Defaults` applies client-wide insertion options.
3. `ArgsWithDefaults.InsertOptions()` supplies argument-specific options.
4. A non-nil `*InsertOptions` on the call supplies the final overrides.

Zero numbers, a zero time, an empty queue name, false and nil inherit.
Use `Clear: queue.ClearOptions{Pending: true, Unique: true}` to remove those
inherited settings. `Clear.ScheduledAt` and `Clear.Timeout` restore immediate
scheduling and normal timeout selection. Clearing happens before assignments
at that level. An empty non-nil tag slice clears tags. Supply `{}` to clear
metadata, which must be a JSON object. A supplied uniqueness policy replaces
the whole previous policy.

Priority ranges from 1 through 4, with 1 first. `MaxAttempts` must fit a
positive SQL integer. Use an explicit budget for expensive operations.
`Pending` requires explicit activation even when the due time has passed.

## Insertion and transactions

`Insert` and `InsertMany` own a short transaction. `InsertTx` and
`InsertManyTx` use only the supplied transaction. They leave its final
commit or rollback to the caller. Every batch validates before writes,
keeps input order and either inserts the entire batch or fails. The caller's
transaction uses a savepoint so ordinary SQL errors can roll back just this
operation. Roll back the outer transaction if recovery itself fails.
Never share a transaction concurrently between queue and application calls.

A successful call returns an `InsertResult` per input, including duplicates.
An empty batch does no work. IDs may have gaps after rollback or an index
conflict. A failed connection during commit can leave the outcome unknown.
Reconcile using business identifiers before deciding whether to retry. The
client never replays an uncertain transaction.

## Uniqueness

```go
func EnqueueOnce(ctx context.Context, c *queue.Client, id int64) (*queue.InsertResult, error) {
    return c.Insert(ctx, Rebuild{ReportID: id}, &queue.InsertOptions{
        Queue: "default",
        Unique: &queue.UniqueOptions{
            Fields:  []string{"report_id"},
            ByQueue: true,
            Period:  time.Hour,
        },
    })
}
```

A nil `Unique` disables deduplication. `&queue.UniqueOptions{}` reserves
the kind alone. On conflict the result contains the existing row, including
its ID and current state, with `Duplicate == true`. The index decides the
winner. The client reads the winner in a subsequent statement and retries
the index operation up to five attempts if a concurrent change releases the
key. A caller using stricter isolation may receive a serialization error.

- `ByArgs` includes the complete JSON value. Object keys are sorted, array
  order is preserved and decimal numbers are normalized without conversion
  to floating point. `Fields` selects top-level JSON names in place of the
  full value. It works with or without `ByArgs`. A missing field is an
  error. A present JSON null is a value.
- `ByQueue` includes the routing name. `Period` partitions time into fixed
  UTC intervals anchored at the Unix epoch. A positive period must contain
  whole microseconds. The original scheduled time selects the interval,
  or the database insertion time if no schedule was given.
- The 32-byte SHA-256 key covers a versioned JSON envelope with kind, queue
  component, selection mode, payload, period and bucket. Retries and snoozes
  keep the original key. Changing the list of holding states leaves the key
  unchanged.
- `States` defaults to `pending`, `available`, `scheduled`, `running`,
  `retryable` and `completed`. An explicit list must include the five active
  states. Omit `completed` for active-only reservations. A partial unique
  index on `(kind, unique_key)` enforces the states stored on each row.

A new period permits another job even while an older bucket is retained.
Without a period the reservation lasts while the row exists in a holding
state. Explicit deletion releases it immediately. Changing key policy across
producers can create distinct keys for the same business operation.

## Workers and attempts

Each worker implements `Work(context.Context, *queue.Job[T]) error`.
`ClientFromContext(ctx)` returns the executing client and a presence flag.
A worker may enqueue other jobs through that client. An ordinary call to
`Insert` has its own transaction.

A client claims at most its free slots, up to 64 per transaction. It checks
the queue pause flag, filters on registered kinds and orders by priority,
scheduled time and ID. `FOR UPDATE SKIP LOCKED` skips busy jobs. The claim
increments both `attempt` and `generation`, installs a lease and opens the
attempt row before commit. The database releases its locks before `Work` runs.

A stored timeout overrides `WorkerTimeout.Timeout`, which overrides the
client default. Zero from the worker selects that default. At the execution
deadline the client cancels the worker context and stops renewal. A return
after that deadline counts as a timeout even if the handler returns nil.

Renewal and finalization check ID, generation, worker identity, running
state and lease expiry against the database clock. If renewal matches no
row, the context cause is `ErrLeaseLost`. On a statement or connection
error the client retries with backoff while the handler continues. If the
last confirmed lease runs out without a reply, the client cancels the
handler with cause `context.DeadlineExceeded`.

When the handler returns, the client always tries to save the result.
It computes the retry decision once and repeats a failed transaction
under the same generation until it commits, the database rejects the
claim or the confirmed lease runs out. Renewal can continue during these
writes until the deadline known when the handler returned. This bounds
the time a permanent write failure can delay rescue. After a missing
renewal reply, even a locally expired claim gets one bounded check of
the database lease. A stale result cannot close a newer attempt.

`WorkerRetry.NextRetry` overrides `Config.Retry`. The default delay is a
random duration between half and all of `min(1 hour, 2^(attempt-1) seconds)`.
A custom non-positive delay schedules an immediate retry. Panics in a worker
count as failures. Return `queue.Cancel(cause)` for a deliberate stop or
`queue.Snooze(positiveDelay)` to postpone without charging an attempt.
Wrapped control errors work through `errors.As`. Attempt errors include
panic values and hold up to 8,192 bytes of valid UTF-8. `Config.Logger`
receives the panic value and stack. Keep sensitive data out of errors and
panic values.

```sql
SELECT j.id, j.kind, j.state, j.attempt, j.generation,
       a.generation AS run, a.attempt AS charged, a.worker_id,
       a.started_at, a.finished_at, a.outcome, a.error_message
FROM "queue".jobs AS j
LEFT JOIN "queue".attempts AS a ON a.job_id = j.id
WHERE j.id = $1
ORDER BY a.generation;
```

Outcomes are `completed`, `failed`, `cancelled`, `snoozed`, `expired` or
`discarded`. An open attempt has no outcome or finish time. After a snooze
the next attempt can use the same attempt number with a new generation.
`JobRow.Errors` lists recorded errors in generation order.

## State changes

| From | Action | Result |
| --- | --- | --- |
| New | Insert | `pending` if requested, otherwise `scheduled` for a future time or `available` |
| `pending` | Activate | `scheduled` or `available` according to due time |
| `scheduled`, `retryable` | Due scan | `available` |
| `available` | Claim | `running` |
| `running` | Return nil | `completed` |
| `running` | Return an ordinary error | `retryable` if budget remains, otherwise `discarded` |
| `running` | Snooze | `scheduled`, same ID and key, attempt refunded |
| `running` | Worker cancel or persisted operator request | `cancelled` on finish or rescue |
| `running` | Lease expired without cancellation | `retryable` due now or `discarded` if exhausted |
| Waiting | Cancel | `cancelled` |
| Finalized, `scheduled`, `retryable` | Retry | `available` now, cancellation cleared |
| Any except `running` | Delete | Row, attempts and reservation removed |

`Cancel` on a running job persists `CancelRequestedAt`. The owner learns of
it through a local signal, a notification or a heartbeat. The context cause
is `ErrCancelRequested`. The final write checks the marker under a row lock,
so a committed request wins even if the worker returns success. Completion
that wins the lock first makes a later cancellation invalid. Cancelling an
already cancelled row emits no new `EventCancelled`. Retry grants one more
attempt when necessary and preserves history. It can fail with
`ErrUniqueConflict` if another row now holds the reservation.

Use `GetForUpdate(ctx, tx, id)`, `CancelTx`, `RetryTx`, `ActivateTx` and
`DeleteTx` to combine controls with an application audit record. `GetTx`
and `ListTx` can inspect uncommitted changes. Missing rows return
`ErrNotFound`. Invalid actions return `ErrInvalidState`.

## Maintenance and retention

Consumers and periodic schedulers run three independent duties. Promotion,
rescue and cleanup each have a database lease for one bounded batch. They
skip locked jobs and commit batches independently. Clients should agree on
retention. An idle duty checks again at the shorter of the polling and
heartbeat intervals. A full batch permits immediate follow-up.

Rescue charges the expired attempt. With budget left and no cancellation
request, the job becomes due immediately. There is no worker result to
pass to a retry callback. Check for repeated `expired` outcomes in the
attempt history.

Finalization starts the retention clock. When a payload expires during a
reserved period, cleanup clears arguments, metadata, tags and recorded
error text, keeping a row with `RedactedAt`, its key and the accounting
history. A duplicate can return that redacted row. It cannot be retried.
Cleanup deletes the reservation and its attempts after the period ends.
With no outstanding period cleanup removes the job and attempts together.

## Periodic jobs

Pass `[]queue.PeriodicJob` in `Config.Periodic`. Use the same stable ID and
definition on every participating client. An incompatible definition for
an existing ID fails startup. This includes a change to `RunOnStart`.
Give a changed schedule a new ID and retire the old registration on every
process. A stored schedule without participating clients stays dormant.

```go
func Nightly() (queue.PeriodicJob, error) {
    schedule, err := queue.Cron("15 2 * * MON-FRI", time.UTC)
    if err != nil {
        return queue.PeriodicJob{}, err
    }
    return queue.PeriodicJob{
        ID:       "weekday.report.42",
        Schedule: schedule,
        Build: func(ctx context.Context, at time.Time) (queue.Args, *queue.InsertOptions, error) {
            return Rebuild{ReportID: 42}, &queue.InsertOptions{ScheduledAt: at}, nil
        },
    }, nil
}
```

`Every(d)` anchors a positive whole-microsecond interval at first
registration. The first regular tick is one interval later. A missed series
produces one job for the earliest outstanding tick and advances to the first
future tick on the original phase. Cron and custom schedules similarly
coalesce using `Next(now)`. A custom `Schedule` must advance strictly and
consistently. Implement `fmt.Stringer` to include configuration in its
stored definition. Otherwise only its type identifies the schedule.

`Cron(expr, loc)` takes minute (0-59), hour (0-23), day (1-31), month
(1-12) and weekday (0-7, Sunday 0 or 7). Use `*`, comma lists, inclusive
ranges, steps and English three-letter month or weekday names. When both
day fields are restricted, either may match. If either starts with `*`,
both masks must match. Nil location means UTC. In a local time zone a
skipped wall minute never runs and a repeated minute has two possible
instants. Coalescing still applies.

Each schedule has a separate owner and epoch. `RunOnStart` requests one
additional run per ownership epoch, including a takeover during a rolling
restart. An overdue tick and startup coalesce.

`Build` receives a UTC due instant and a context bounded by `BuildTimeout`.
It runs outside the insertion transaction. On timeout the client stops
renewing, tries to release that epoch and gives other clients a lease
interval to take over. A late result is ignored. Honor cancellation and
keep the builder free of external effects because the same tick can be
built again. Insertion and the fenced update of `next_at`,
`last_at` and the startup flag commit together. A duplicate advances the
schedule too. A clean stop releases ownership. A crash leaves it to expire.

## Notifications

Polling alone works. To reduce latency pass a `Notifier` implementing
`Listen(context.Context, string, func()) error`. It should subscribe on a
dedicated connection, call the wake function after subscribing, after each
reconnect and on each message, and return when the context ends. The client
retries a returned listener and keeps polling throughout.

The default channel with a notifier is `queue_` plus the first 16 bytes of
the schema name's SHA-256 digest in hexadecimal. Set `NotifyChannel` to
use a shared explicit identifier, including on send-only producers.
Notification-enabled writes call parameterized `pg_notify` in their
transaction with constant payload `wake`. A changed insertion batch sends
one signal. PostgreSQL delivers on commit. A full server notification queue
can prevent commit. No job data travels in the signal.

## Using with pgc

[pgc](https://github.com/goloop/pgc) generates typed query methods and
ships the `pg` driver for `database/sql`. Open one pool with
`sql.OpenDB(connector)` and pass it to both `db.New` and `queue.NewClient`.

- Pass the `*pg.Connector` as `Config.Notifier`. Its `Listen` method has
  the required signature and reconnects by itself.
- Inside a transaction use `q.WithTx(tx)` for the application rows and
  `InsertTx`, `InsertManyTx`, `CancelTx`, `RetryTx` or `DeleteTx` for jobs.
  All of them use only the given transaction.
- Run `pgc migrate` for the application schema and `queue.Migrate` for the
  queue schema. The histories are independent, and the order does not
  matter unless an application migration refers to a queue table.
- A pgc query can join `jobs` and `attempts` for reports and dashboards.
  The queue schema must exist in the database that `pgc generate` asks.
  Treat the tables as read-only in such queries.

The queue itself needs only `database/sql`, so this pairing is optional.

## Inspection and events

`Get` loads a snapshot. `Counts` returns counts for all eight states.
`Queues` includes pause and heartbeat times. `Pause` blocks new claims and
`Resume` permits them again. Neither interrupts an active worker. A fresh
heartbeat indicates consumer presence. Check attempts to measure progress.

Jobs with no matching worker stay `available`. Monitor the age of waiting
jobs by kind, even when other kinds in the same queue are moving.

```sql
SELECT j.queue, j.kind, count(*) AS waiting,
       statement_timestamp() - min(j.scheduled_at) AS oldest_delay
FROM "queue".jobs AS j
JOIN "queue".queues AS q ON q.name = j.queue
WHERE j.state = 'available' AND q.paused_at IS NULL
  AND j.scheduled_at <= statement_timestamp()
GROUP BY j.queue, j.kind
ORDER BY oldest_delay DESC;
```

```go
func Failures(ctx context.Context, c *queue.Client, visit func(*queue.JobRow)) error {
    opts := queue.ListOptions{States: []queue.State{queue.Discarded}, Limit: 50}
    for {
        page, err := c.List(ctx, opts)
        if err != nil {
            return err
        }
        for _, job := range page.Jobs {
            visit(job)
        }
        if page.Next == "" {
            return nil
        }
        opts.After = page.Next
    }
}
```

`List` filters by kinds, queues and states. It orders by descending ID
unless `OrderIDAsc` is selected. Page size defaults to 100 and is limited
to 1,000. Reuse `Next` as an opaque `After` value with the same schema,
filters and order. Rows may change between pages. Use `ListTx` with a
suitable isolation level for a consistent snapshot.

`Subscribe(ctx, kinds...)` observes local insertions, claims, worker
outcomes, cancellations and rescues. Passing no kinds selects all.
Subscriptions buffer 64 events. `Dropped` on the next delivered event
counts missed entries. Cancelling the context or stopping the client
closes the channel. Caller-owned writes cannot report a local commit
event. Use SQL for durable or cross-process accounting.

## Shutdown

Pass a signal context to `Start`. Once startup succeeds, cancelling that
context stops claims, maintenance, listeners and periodic scheduling.
Handlers inherit its values and keep their own deadlines and renewals.
Call `Stop` with a fresh context to wait for the drain, including final
writes. If its deadline expires, the drain continues. You can wait again.

`StopAndCancel` also cancels active worker contexts with cause `ErrClosed`.
While the caller waits, workers can return under a renewable lease. A
return of nil still means success. Returning `ctx.Err()` is an ordinary
failure and spends the attempt. The job timeout and persisted operator
cancellation rules still apply. If the hard wait expires, renewals stop.
Even a later return gets a final write under the database lease check.
Keep the pool open until the client finishes.

```go
func Drain(c *queue.Client) error {
    drain, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if err := c.Stop(drain); err == nil {
        return nil
    }
    hard, stop := context.WithTimeout(context.Background(), 5*time.Second)
    defer stop()
    return c.StopAndCancel(hard)
}
```

A stopped client rejects new insertions and cannot restart. The pool
remains open. Go cannot force an uncooperative handler to return. Treat
execution as at least once and use a stable business key or a transactional
record to guard external effects. A generation protects database transitions
only.

## Testing

`github.com/goloop/queue/queuetest` provides
`RequireInserted(t, ctx, client, args)` and
`RequireInsertedTx(t, ctx, client, tx, args)`. Both return the newest
matching snapshot. `queuetest.Work(ctx, client, row)` runs the same typed
dispatch, validation and timeout code once without claiming or storing a
result. Worker code can still perform its normal effects. Use isolated
application fixtures when testing it.
