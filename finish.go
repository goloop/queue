package queue

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const currentClaim = `id=$1 AND generation=$2 AND worker_id=$3 AND state='running'`

const finishSQL = `UPDATE @schema@.jobs SET state=$4,
    scheduled_at=CASE WHEN $4 IN ('retryable','scheduled')
        THEN clock_timestamp()+$5::bigint * interval '1 microsecond' ELSE scheduled_at END,
    finalized_at=CASE WHEN $4 IN ('completed','discarded','cancelled') THEN clock_timestamp() END,
    snoozes=snoozes+CASE WHEN $4='scheduled' THEN 1 ELSE 0 END,
    attempt=attempt-CASE WHEN $4='scheduled' THEN 1 ELSE 0 END,
    pending_generation=NULL, worker_id=NULL, heartbeat_at=NULL, lease_until=NULL
WHERE ` + currentClaim + ` AND lease_until>clock_timestamp()`

// A failed statement spends no job attempt. Leave time for another try
// near expiry, without spinning on a persistent error.
func writeBackoff(previous, remaining time.Duration) time.Duration {
	delay := min(250*time.Millisecond, max(10*time.Millisecond, 2*previous))
	return min(delay, max(time.Millisecond, remaining/2), remaining)
}

// Retry the transaction with the same decision, even after an ambiguous
// commit. If it committed, the next lock cannot match this running claim.
func (c *Client) finishWithRetry(ctx context.Context, cl *jobClaim, next transition) {
	j := cl.job
	var backoff time.Duration
	var lastErr error
	for {
		deadline := cl.deadline()
		if time.Until(deadline) <= 0 {
			if lastErr != nil {
				break
			}
			// A lost renewal reply can leave the server lease live. Give
			// the fence one bounded check even after local cancellation.
			deadline = time.Now().Add(min(time.Second, c.terms(j.Kind).lease))
		}
		write, cancel := context.WithDeadline(ctx, deadline)
		job, kind, err := c.finish(write, j, next)
		cancel()
		if err == nil {
			c.publish(kind, job)
			return
		}
		if errors.Is(err, ErrLeaseLost) {
			return
		}
		lastErr = err
		remaining := time.Until(cl.deadline())
		if remaining <= 0 {
			break
		}
		if backoff == 0 {
			c.cfg.Logger.Warn("queue: retrying finish", "job", j.ID, "generation", j.Generation, "error", err)
		}
		backoff = writeBackoff(backoff, remaining)
		time.Sleep(backoff)
	}
	c.cfg.Logger.Error("queue: finish deadline reached", "job", j.ID, "generation", j.Generation, "error", lastErr)
}

func (c *Client) finish(ctx context.Context, j *JobRow, next transition) (*JobRow, EventKind, error) {
	var row *JobRow
	err := transact(ctx, c.db, func(tx *sql.Tx) error {
		// Lock before inspecting cancellation. Either the request wins and
		// we observe it, or a later request observes our finalized row.
		var requested bool
		err := tx.QueryRowContext(ctx, c.sql(`SELECT cancel_requested_at IS NOT NULL FROM @schema@.jobs
            WHERE `+currentClaim+` FOR UPDATE`), j.ID, j.Generation, j.WorkerID).Scan(&requested)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return err
		}
		if requested {
			next = cancelled()
		}
		res, err := tx.ExecContext(ctx, c.sql(finishSQL), j.ID, j.Generation, j.WorkerID, string(next.state), micros(next.delay))
		if err != nil {
			return err
		}
		if err := requireOne(res); err != nil {
			return err
		}
		if err := c.closeAttempt(ctx, tx, j.ID, j.Generation, j.WorkerID, next.outcome, next.message); err != nil {
			return err
		}
		row, err = c.GetTx(ctx, tx, j.ID)
		return err
	})
	if err != nil {
		return nil, "", err
	}
	return row, EventKind(next.outcome), nil
}

func micros(d time.Duration) int64 {
	us := d.Microseconds()
	if d%time.Microsecond != 0 {
		us++
	}
	return us
}

func (c *Client) closeAttempt(ctx context.Context, tx *sql.Tx, id, generation int64, worker, outcome, message string) error {
	res, err := tx.ExecContext(ctx, c.sql(`UPDATE @schema@.attempts
        SET finished_at=clock_timestamp(),outcome=$4,error_message=NULLIF($5,'')
        WHERE job_id=$1 AND generation=$2 AND worker_id=$3 AND finished_at IS NULL`),
		id, generation, worker, outcome, message)
	if err != nil {
		return err
	}
	return requireOne(res)
}

func requireOne(r sql.Result) error {
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLeaseLost
	}
	return nil
}
