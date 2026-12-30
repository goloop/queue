package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

func (c *Client) registerSchedules(ctx context.Context, tx *sql.Tx) error {
	for _, j := range c.cfg.Periodic {
		var now time.Time
		if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		next, spec, err := c.scheduleTick(j, time.Time{}, now)
		if err != nil {
			return fmt.Errorf("queue: schedule %s: %w", j.ID, err)
		}
		if _, err := tx.ExecContext(ctx, c.sql(`INSERT INTO @schema@.schedules (id,schedule_spec,next_at)
            VALUES ($1,$2,$3) ON CONFLICT (id) DO NOTHING`), j.ID, spec, next); err != nil {
			return err
		}
		var stored string
		if err := tx.QueryRowContext(ctx, c.sql(`SELECT schedule_spec FROM @schema@.schedules WHERE id=$1`), j.ID).Scan(&stored); err != nil {
			return err
		}
		if spec != stored {
			return fmt.Errorf("queue: schedule %q already has a different definition", j.ID)
		}
	}
	return nil
}

type scheduleLease struct {
	epoch   int64
	next    time.Time
	now     time.Time
	startup bool
}

var errBuildTimeout = fmt.Errorf("queue: periodic build: %w", context.DeadlineExceeded)

// Acquire the row lock before reading the live clock. A plain UPDATE may
// check a predicate before waiting for a row lock that lasts past expiry.
const lockScheduleSQL = `WITH locked AS MATERIALIZED (
    SELECT id,lease_until FROM @schema@.schedules
    WHERE id=$1 AND owner=$2 AND epoch=$3 FOR UPDATE
)`

const renewScheduleSQL = lockScheduleSQL + `
UPDATE @schema@.schedules AS s
SET lease_until=clock_timestamp()+$4::bigint * interval '1 microsecond'
FROM locked WHERE s.id=locked.id AND locked.lease_until>clock_timestamp()`

const advanceScheduleSQL = lockScheduleSQL + `
UPDATE @schema@.schedules AS s SET last_at=$5,next_at=$6,startup_pending=false
FROM locked WHERE s.id=locked.id AND s.next_at=$4 AND locked.lease_until>clock_timestamp()`

const ownScheduleSQL = `WITH candidate AS MATERIALIZED (
    SELECT id,owner,lease_until FROM @schema@.schedules
    WHERE id=$1 AND (owner=$2 OR owner IS NULL OR lease_until<=clock_timestamp())
    FOR UPDATE SKIP LOCKED
), locked AS MATERIALIZED (
    SELECT id,clock_timestamp() AS instant,
       owner IS DISTINCT FROM $2 OR lease_until<=clock_timestamp() AS takeover FROM candidate
)
UPDATE @schema@.schedules AS s SET owner=$2,
    epoch=CASE WHEN locked.takeover THEN epoch+1 ELSE epoch END,
    lease_until=locked.instant+$3::bigint * interval '1 microsecond',
    startup_pending=CASE WHEN locked.takeover THEN $4 ELSE startup_pending END
FROM locked WHERE s.id=locked.id
RETURNING s.epoch,s.next_at,locked.instant,s.startup_pending`

func (c *Client) releaseSchedule(id string, epoch int64) {
	if epoch == 0 {
		return
	}
	release, cancel := context.WithTimeout(context.Background(), min(5*time.Second, c.cfg.LeaseDuration))
	defer cancel()
	_, err := c.db.ExecContext(release, c.sql(`UPDATE @schema@.schedules SET owner=NULL,lease_until=NULL
        WHERE id=$1 AND owner=$2 AND epoch=$3`), id, c.owner, epoch)
	if err != nil {
		c.cfg.Logger.Warn("queue: release schedule", "id", id, "error", err)
	}
}

func (c *Client) periodic(ctx context.Context, j PeriodicJob) {
	var epoch int64
	defer func() { c.releaseSchedule(j.ID, epoch) }()
	interval := min(c.cfg.PollInterval, c.cfg.Heartbeat)
	for ctx.Err() == nil {
		var lease scheduleLease
		err := c.db.QueryRowContext(ctx, c.sql(ownScheduleSQL), j.ID, c.owner, micros(c.cfg.LeaseDuration), j.RunOnStart).
			Scan(&lease.epoch, &lease.next, &lease.now, &lease.startup)
		delay := interval
		if err == nil {
			epoch = lease.epoch
			if lease.startup || !lease.next.After(lease.now) {
				var until time.Duration
				until, err = c.enqueuePeriodic(ctx, j, lease)
				if err == nil {
					delay = min(delay, until)
				} else if errors.Is(err, errBuildTimeout) {
					// Give other replicas a chance to take the unchanged tick.
					delay = c.cfg.LeaseDuration
				}
			} else {
				delay = min(delay, lease.next.Sub(lease.now))
			}
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, errBuildTimeout) && ctx.Err() == nil {
			c.cfg.Logger.Error("queue: periodic job", "id", j.ID, "error", err)
		}
		if !wait(ctx, delay) {
			return
		}
	}
}

func (c *Client) buildPeriodic(ctx context.Context, j PeriodicJob, at time.Time) (job preparedJob, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = c.panicError("periodic builder", v, "id", j.ID)
		}
	}()
	args, options, err := j.Build(ctx, at.UTC())
	if err != nil {
		return job, err
	}
	if err := ctx.Err(); err != nil {
		return job, err
	}
	return c.prepare(InsertParams{Args: args, Options: options})
}

// Renew while building outside a transaction. A builder can ignore its
// deadline, so the renewal loop must be able to release ownership itself.
func (c *Client) buildWithLease(ctx context.Context, j PeriodicJob, epoch int64, at time.Time) (preparedJob, error) {
	deadline := time.Now().Add(c.cfg.BuildTimeout)
	limit, end := context.WithDeadlineCause(ctx, deadline, errBuildTimeout)
	defer end()
	build, cancel := context.WithCancelCause(limit)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for wait(build, c.cfg.Heartbeat) {
			res, err := c.db.ExecContext(build, c.sql(renewScheduleSQL),
				j.ID, c.owner, epoch, micros(c.cfg.LeaseDuration))
			if err == nil {
				err = requireOne(res)
			}
			if err != nil {
				// The connection can observe the deadline before the Go
				// timer fires. Let the timer supply the timeout cause so
				// the next owner need not wait out the schedule lease.
				if time.Now().Before(deadline) {
					cancel(err)
				} else {
					<-build.Done()
				}
				break
			}
		}
		if errors.Is(context.Cause(build), errBuildTimeout) {
			c.releaseSchedule(j.ID, epoch)
			c.cfg.Logger.Error("queue: periodic build timed out", "id", j.ID, "epoch", epoch, "timeout", c.cfg.BuildTimeout)
		}
	}()
	job, err := c.buildPeriodic(build, j, at)
	if !time.Now().Before(deadline) {
		<-build.Done()
	}
	cause := context.Cause(build)
	cancel(nil)
	<-done
	if cause != nil {
		return preparedJob{}, cause
	}
	return job, err
}

// Losing the lease while waiting for a unique key or writing the batch
// rolls back the insertion together with the schedule advance.
func (c *Client) enqueuePeriodic(ctx context.Context, j PeriodicJob, lease scheduleLease) (time.Duration, error) {
	due := !lease.next.After(lease.now)
	at := lease.now
	if due {
		at = lease.next
	}
	job, err := c.buildWithLease(ctx, j, lease.epoch, at)
	if err != nil {
		return 0, err
	}

	var results []InsertResult
	var delay time.Duration
	err = transact(ctx, c.db, func(tx *sql.Tx) error {
		var err error
		results, _, err = c.store(ctx, tx, []preparedJob{job}, false)
		if err != nil {
			return err
		}
		var now time.Time
		if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		next := lease.next
		if due {
			next, _, err = c.scheduleTick(j, lease.next, now)
			if err != nil {
				return err
			}
		}
		delay = max(0, next.Sub(now))
		res, err := tx.ExecContext(ctx, c.sql(advanceScheduleSQL),
			j.ID, c.owner, lease.epoch, lease.next, at, next)
		if err != nil {
			return err
		}
		return requireOne(res)
	})
	if err != nil {
		return 0, err
	}
	c.inserted(results)
	return delay, nil
}
