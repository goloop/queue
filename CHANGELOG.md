# Changelog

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
