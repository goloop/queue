package queue

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"
)

const batchLimit = 64

const claimSQL = `WITH enabled AS MATERIALIZED (
    SELECT name FROM @schema@.queues WHERE name=$1 AND paused_at IS NULL FOR SHARE
), picked AS MATERIALIZED (
    SELECT j.id FROM @schema@.jobs AS j JOIN enabled AS q ON q.name=j.queue
    WHERE j.queue=$1 AND j.state='available' AND j.scheduled_at<=statement_timestamp()
      AND j.kind IN (SELECT jsonb_array_elements_text($2::jsonb))
    ORDER BY j.priority,j.scheduled_at,j.id
    LIMIT $3 FOR UPDATE OF j SKIP LOCKED
), claimed AS (
    UPDATE @schema@.jobs AS j SET state='running', attempt=j.attempt+1,
        generation=j.generation+1, worker_id=$4, attempted_at=clock_timestamp(),
        heartbeat_at=clock_timestamp(), lease_until=clock_timestamp()+$5::bigint * interval '1 microsecond'
    FROM picked WHERE j.id=picked.id RETURNING j.*
), logged AS (
    INSERT INTO @schema@.attempts (job_id,generation,attempt,worker_id,started_at)
    SELECT id,generation,attempt,worker_id,attempted_at FROM claimed
)
SELECT ` + jobColumns + `, clock_timestamp() FROM claimed AS j ORDER BY j.priority,j.scheduled_at,j.id`

// The job snapshot stays immutable. Only a successful database response
// can extend the local retry budget shared by renewal and finalization.
type jobClaim struct {
	job   *JobRow
	mu    sync.Mutex
	until time.Time
}

func (cl *jobClaim) confirm(expiry, serverNow time.Time) {
	// Measure the remaining interval on the server and wait on the local
	// monotonic clock. The SQL fence accounts for transport and lock delays.
	cl.mu.Lock()
	cl.until = time.Now().Add(expiry.Sub(serverNow))
	cl.mu.Unlock()
}

func (cl *jobClaim) deadline() time.Time {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.until
}

func (c *Client) claim(ctx context.Context, name string, slots int) ([]*jobClaim, error) {
	var jobs []*jobClaim
	err := transact(ctx, c.db, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, c.sql(claimSQL), name, jsonText(c.kinds), min(slots, batchLimit),
			c.cfg.ClientID, micros(c.cfg.LeaseDuration))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var now time.Time
			job, err := scanJob(rows, &now)
			if err != nil {
				return err
			}
			cl := &jobClaim{job: job}
			cl.confirm(*job.LeaseUntil, now)
			jobs = append(jobs, cl)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return jobs, nil
}

// One loop owns the slot count for each queue. Finishing a job makes a slot
// available immediately even when the polling interval is long.
func (c *Client) consume(r *runtimeState, name string, wake <-chan struct{}) {
	free := c.cfg.Queues[name].MaxWorkers
	finished := make(chan struct{}, min(free, batchLimit))
	tick := time.NewTicker(c.cfg.PollInterval)
	defer tick.Stop()
	for r.claims.Err() == nil {
		if free > 0 {
			jobs, err := c.claim(r.claims, name, free)
			if err != nil && r.claims.Err() == nil {
				c.cfg.Logger.Error("queue: claim", "queue", name, "error", err)
			}
			free -= len(jobs)
			for _, cl := range jobs {
				c.publish(EventStarted, cl.job)
				r.launch(func() {
					defer func() {
						select {
						case finished <- struct{}{}:
						case <-r.claims.Done():
						}
					}()
					c.execute(r, cl)
				})
			}
			if free > 0 && len(jobs) == batchLimit {
				continue
			}
		}
		select {
		case <-r.claims.Done():
			return
		case <-finished:
			free++
			for len(finished) > 0 {
				<-finished
				free++
			}
		case <-wake:
		case <-tick.C:
		}
	}
}

func (c *Client) execute(r *runtimeState, cl *jobClaim) {
	j := cl.job
	ctx, cancel := context.WithCancelCause(r.jobs)
	defer cancel(nil)
	poke := make(chan struct{}, 1)
	r.mu.Lock()
	r.active[j.ID] = poke
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		if r.active[j.ID] == poke {
			delete(r.active, j.ID)
		}
		r.mu.Unlock()
	}()

	beats, stop := context.WithCancel(r.renewals)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		c.keepAlive(beats, cancel, cl, poke)
	}()
	defer func() {
		stop()
		<-stopped
	}()
	result := c.dispatch(ctx, j, stop)

	// Renew during write retries, but never let a permanently broken write
	// hold the job forever. After this window, use the last confirmed lease.
	withdraw := time.AfterFunc(time.Until(cl.deadline()), stop)
	defer withdraw.Stop()
	next := cancelled()
	if !errors.Is(context.Cause(ctx), ErrCancelRequested) {
		next = c.decide(j, result)
	}
	c.finishWithRetry(context.WithoutCancel(ctx), cl, next)
}

// Lock first, then check the live clock. Waiting on a concurrent control
// operation must not let a heartbeat revive an already expired lease.
const heartbeatSQL = `WITH locked AS MATERIALIZED (
    SELECT id,lease_until FROM @schema@.jobs
    WHERE id=$1 AND generation=$2 AND worker_id=$3 AND state='running'
    FOR UPDATE
)
UPDATE @schema@.jobs AS j SET heartbeat_at=clock_timestamp(),
    lease_until=clock_timestamp()+$4::bigint * interval '1 microsecond'
FROM locked WHERE j.id=locked.id AND locked.lease_until>clock_timestamp()
RETURNING j.cancel_requested_at IS NOT NULL, j.lease_until, clock_timestamp()`

func (c *Client) keepAlive(ctx context.Context, cancel context.CancelCauseFunc, cl *jobClaim, poke <-chan struct{}) {
	j := cl.job
	timer := time.NewTimer(c.cfg.Heartbeat)
	defer timer.Stop()
	var backoff time.Duration
	for {
		select {
		case <-ctx.Done():
			return
		case <-poke:
		case <-timer.C:
		}
		deadline := cl.deadline()
		if time.Until(deadline) <= 0 {
			cancel(context.DeadlineExceeded)
			return
		}
		beat, stop := context.WithDeadline(ctx, deadline)
		var requested bool
		var expiry, now time.Time
		err := c.db.QueryRowContext(beat, c.sql(heartbeatSQL), j.ID, j.Generation, j.WorkerID,
			micros(c.cfg.LeaseDuration)).Scan(&requested, &expiry, &now)
		stop()
		if err == nil {
			cl.confirm(expiry, now)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				// Only a rejected fence proves loss of this claim.
				cancel(ErrLeaseLost)
				return
			}
			if backoff == 0 {
				c.cfg.Logger.Warn("queue: heartbeat failed", "job", j.ID, "generation", j.Generation, "error", err)
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				cancel(context.DeadlineExceeded)
				return
			}
			backoff = writeBackoff(backoff, remaining)
			timer.Reset(backoff)
			continue
		}
		if requested {
			cancel(ErrCancelRequested)
			return
		}
		backoff = 0
		timer.Reset(c.cfg.Heartbeat)
	}
}
