# Changelog

## [1.3.0] - 2026-12-31

### Added

- A worker can implement `WorkerLease` to choose the lease for its kind.
  Long or expensive jobs no longer make every other job wait longer for
  recovery after a crash. Without it claims work as before.

### Documentation

- Show a generated query and a job in one transaction, and the order in
  which to stop the client and close the pool.
- Explain how to keep saved job IDs from another queue apart from new ones.

## [1.2.0] - 2026-12-31

### Added

- `ErrInvalidPage` identifies a malformed `ListOptions.After` value or one
  taken from another query. The error texts keep their prefix.

### Documentation

- Explain the lease settings for long or expensive jobs and what a
  producer needs to send wake-ups.

## [1.1.0] - 2026-12-31

### Added

- `InsertManyCount` and `InsertManyCountTx` return the number of new jobs
  in an atomic batch. Duplicates contribute zero.

### Changed

- Replace a job-per-statement loop with bounded, ordered batch inserts.
  Preserve the existing reservation keys, duplicate snapshots and caller
  savepoints. Single statements through the pool use autocommit.
- Migration 003 removes the queue foreign key, rebuilds the kind and queue
  indexes with ascending IDs and adds the `insert_batch` function.
  It takes `ACCESS EXCLUSIVE` locks on `jobs` and `queues`. See the
  [upgrade instructions](DOC.md#installation-and-storage).
- Migration 004 marks claims awaiting dispatch and adds the `undispatched`
  outcome. It takes `ACCESS EXCLUSIVE` locks on `jobs` and `attempts`.
- Migration 005 adds `register_queues` and updates `insert_batch` to use
  the same registration rules as single and count-only inserts.
- Use equality and array predicates for filtered job pages.

### Fixed

- Charge claim and renewal delays against the lease. Confirm ownership
  before calling `Work` and emit `EventStarted` only at dispatch. Return
  unused attempts on hand-back or rescue before dispatch authorization.
- Skip queue names visible in the caller's snapshot. Isolate concurrent
  registration conflicts at `REPEATABLE READ` and `SERIALIZABLE` so a
  heartbeat or a newly registered name cannot abort a job insert.
- Release a timed-out periodic builder's lease even when a renewal reaches
  the deadline before the context timer fires.

## [1.0.0] - 2026-12-30

### Added

- Store typed jobs and their attempt history in a configurable PostgreSQL
  schema with embedded, checksummed migrations.
- Enqueue single jobs and ordered batches through a pool or a caller-owned
  transaction. Return the original row on a matching reservation.
- Run workers with per-queue limits, lease renewal, generation checks,
  deadlines, retries, cancellation and snoozing.
- Coordinate periodic schedules, promote due jobs, rescue expired claims
  and erase retained payloads independently.
- Inspect jobs, page through filtered results, pause queues, subscribe to
  local events and test workers inline with `queuetest`.
- Retry failed heartbeats and final writes within a confirmed lease and
  keep returned results during graceful and forced shutdown.
- Limit periodic builders with `Config.BuildTimeout` and release overdue
  schedules for other clients.
- Store bounded panic messages in attempt history and log the value and
  stack.
