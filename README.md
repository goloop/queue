[![Go Reference](https://pkg.go.dev/badge/github.com/goloop/queue.svg)](https://pkg.go.dev/github.com/goloop/queue) [MIT](LICENSE)

# queue

[Українською](README.UK.md)

`queue` runs typed background jobs in PostgreSQL. Use the same `*sql.Tx`
for an application change and its jobs. Commit makes both visible together.
Rollback removes both.

Workers claim jobs in short transactions, then run Go code outside the
transaction. A renewable lease lets another worker recover unfinished work.
A generation number prevents a late result from replacing a newer one.

## Installation

```shell
go get github.com/goloop/queue
```

Use Go 1.24 or newer and a PostgreSQL pool opened by your application.
The module imports only the Go standard library. Your application chooses
how `database/sql` connects to PostgreSQL.

## Quick start

Suppose a report needs rebuilding after an edit. Pass the rebuild function
to a worker. The queue stores the report ID as JSON. The worker receives
a typed `Rebuild` and a context with a deadline.

```go
package reports

import (
    "context"
    "database/sql"

    "github.com/goloop/queue"
)

type Rebuild struct {
    ReportID int64 `json:"report_id"`
}

func (Rebuild) Kind() string { return "report.rebuild" }

type Worker struct {
    Rebuild func(context.Context, int64) error
}

func (w Worker) Work(ctx context.Context, job *queue.Job[Rebuild]) error {
    return w.Rebuild(ctx, job.Args.ReportID)
}

func Start(ctx context.Context, db *sql.DB, w Worker) (*queue.Client, error) {
    if err := queue.Migrate(ctx, db, "queue"); err != nil {
        return nil, err
    }
    workers := queue.NewWorkers()
    if err := queue.Register(workers, w); err != nil {
        return nil, err
    }
    c, err := queue.NewClient(db, queue.Config{
        Workers: workers,
        Queues: map[string]queue.QueueConfig{
            "default": {MaxWorkers: 4},
        },
    })
    if err != nil {
        return nil, err
    }
    if err := c.Start(ctx); err != nil {
        return nil, err
    }
    return c, nil
}
```

Here `reports(id, dirty)` belongs to the application. The transaction
updates the report and schedules the work. A missing report returns
`sql.ErrNoRows` before any job is inserted.

```go
func MarkDirty(ctx context.Context, db *sql.DB, c *queue.Client, id int64) error {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()

    const update = "UPDATE reports SET dirty = true WHERE id = $1 RETURNING id"
    if err := tx.QueryRowContext(ctx, update, id).Scan(&id); err != nil {
        return err
    }
    _, err = c.InsertTx(ctx, tx, Rebuild{ReportID: id}, &queue.InsertOptions{
        MaxAttempts: 3,
    })
    if err != nil {
        return err
    }
    return tx.Commit()
}
```

A producer can call `queue.NewClient(db, queue.Config{})` after migration
and enqueue without calling `Start`. Use `InsertMany` for ordered results
or `InsertManyCount` when you only need the number of new jobs. Duplicates
contribute zero. Both methods write the batch atomically.

```go
func EnqueueReports(ctx context.Context, tx *sql.Tx, c *queue.Client, ids []int64) (int64, error) {
    jobs := make([]queue.InsertParams, len(ids))
    for i, id := range ids {
        jobs[i].Args = Rebuild{ReportID: id}
    }
    return c.InsertManyCountTx(ctx, tx, jobs)
}
```

`InsertTx`, `InsertManyTx` and `InsertManyCountTx` use the caller's
transaction. The caller decides whether to commit. Before upgrading, read
the [migration and locking notes](DOC.md#installation-and-storage).

## Running workers

- Pass a signal context to `Start`. Cancelling it stops new claims and lets
  active work finish. Use `Stop` with a fresh deadline to wait for handlers
  and final writes. `StopAndCancel` also cancels handlers. Both paths save
  returned results while the lease is valid. The application owns the pool.
- Return `nil` on success. An ordinary error triggers retries with jitter.
  `queue.Cancel(err)` stops retries. `queue.Snooze(delay)` postpones the
  same job and refunds the attempt.
- The client confirms the lease before dispatch and refunds unused claims.
  It retries failed renewals and final writes within the lease. Give each
  external operation a stable idempotency key. A process can exit after
  the operation succeeds and before it records success in PostgreSQL.
  See [Operating the queue](DOC.md#operating-the-queue).
- Polling stays active with or without notifications. A `Notifier` can wake
  consumers as soon as a transaction commits.

The [reference](DOC.md) covers uniqueness by JSON field, retention,
administration, recurring schedules, SQL history and the
[testing helpers](DOC.md#testing).

## Using with pgc

`queue` connects to PostgreSQL through `database/sql`. The `pg` package
in [pgc](https://github.com/goloop/pgc) implements that interface. Its
generated query methods accept the same `*sql.DB` and `*sql.Tx`, so a
job can commit with the application rows it belongs to.

```go
import (
    "database/sql"

    "github.com/goloop/pgc/pg"
    "github.com/goloop/queue"
)

func open(dsn string, workers *queue.Workers) (*sql.DB, *queue.Client, error) {
    cfg, err := pg.ParseConfig(dsn)
    if err != nil {
        return nil, nil, err
    }
    connector, err := pg.NewConnector(cfg)
    if err != nil {
        return nil, nil, err
    }
    pool := sql.OpenDB(connector)
    c, err := queue.NewClient(pool, queue.Config{
        Workers:  workers,
        Queues:   map[string]queue.QueueConfig{"default": {MaxWorkers: 4}},
        Notifier: connector,
    })
    if err != nil {
        pool.Close()
        return nil, nil, err
    }
    return pool, c, nil
}
```

Here `db` is the package pgc generates and `Welcome` is a job type with a
`Kind()` method. The user and the welcome job are saved together:

```go
func signUp(ctx context.Context, pool *sql.DB, c *queue.Client, email, name string) error {
    tx, err := pool.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()

    user, err := db.New(pool).WithTx(tx).CreateUser(ctx, email, name)
    if err != nil {
        return err
    }
    _, err = c.InsertTx(ctx, tx, Welcome{UserID: user.ID}, nil)
    if err != nil {
        return err
    }
    return tx.Commit()
}
```

- **One pool.** The generated `db.New(pool)` and the queue client share
  it. In a transaction, write the rows with `q.WithTx(tx)` and add the job
  with `c.InsertTx(ctx, tx, ...)`.
- **Wake-ups.** `*pg.Connector` implements `queue.Notifier`, so a worker
  starts a job right after its transaction commits. Polling stays on.
- **Two migration histories.** `pgc migrate` owns the application schema.
  `queue.Migrate` owns the queue schema. Run both on deploy and keep the
  queue tables out of the application migrations.
- **Shutdown.** Call `c.Stop` and close the pool after it returns, because
  workers save their results through the same pool.
- **Queries over jobs.** A pgc query may read `queue.jobs` and
  `queue.attempts`. Install the queue schema in the development database
  before running `pgc generate`. Change jobs only through the client.

You can also use `queue` on its own with your existing PostgreSQL pool.

## Tests

```shell
make check
make race
make fuzz
```

The package tests run without a database.

## License

MIT. See [LICENSE](LICENSE) and [CHANGELOG.md](CHANGELOG.md).
