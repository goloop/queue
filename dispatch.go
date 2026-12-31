package queue

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// A local deadline is conservative. Only the database can confirm that a
// slow claim still owns its lease. A late renewal reply also costs time.
func (c *Client) readyForWork(ctx context.Context, cl *jobClaim) bool {
	if ctx.Err() != nil {
		return false
	}
	terms := c.terms(cl.job.Kind)
	if time.Until(cl.deadline()) > terms.heartbeat {
		return true
	}
	check, cancel := context.WithTimeout(ctx, terms.lease)
	defer cancel()
	requested, err := c.renew(check, cl, true)
	if err != nil {
		c.logDispatchError(ctx, cl.job, err)
		return false
	}
	return !requested && ctx.Err() == nil && time.Until(cl.deadline()) > terms.heartbeat
}

// Without a durable distinction between a claim and permission to start,
// rescue could spend the last attempt while the claim reply is in flight.
// Lock before checking the server clock, just as for a heartbeat.
const authorizeSQL = `WITH locked AS MATERIALIZED (
    SELECT id,lease_until FROM @schema@.jobs
    WHERE ` + currentClaim + ` AND pending_generation=generation AND cancel_requested_at IS NULL
    FOR UPDATE
)
UPDATE @schema@.jobs AS j SET pending_generation=NULL
FROM locked WHERE j.id=locked.id AND locked.lease_until>clock_timestamp()`

func (c *Client) authorizeWork(ctx context.Context, cl *jobClaim, handBack func()) bool {
	if !c.readyForWork(ctx, cl) {
		return false
	}
	j := cl.job
	margin := c.terms(j.Kind).heartbeat
	// Authorization can commit while the reply is still in flight. Leave
	// one interval for hand-back and start it independently of the reply.
	// Only the caller that disarms this callback may enter Work.
	check, cancel := context.WithDeadline(ctx, cl.deadline().Add(-margin))
	defer cancel()
	disarm := context.AfterFunc(check, handBack)
	res, err := c.db.ExecContext(check, c.sql(authorizeSQL), j.ID, j.Generation, j.WorkerID)
	if err == nil {
		err = requireOne(res)
	}
	if err != nil {
		c.logDispatchError(check, j, err)
	}
	return disarm() && err == nil && check.Err() == nil && time.Until(cl.deadline()) > margin
}

func (c *Client) logDispatchError(ctx context.Context, j *JobRow, err error) {
	if ctx.Err() == nil && !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, ErrLeaseLost) {
		c.cfg.Logger.Warn("queue: cannot confirm dispatch", "job", j.ID, "generation", j.Generation, "error", err)
	}
}

// The owner knows it never entered Work, even if the authorization reply
// was lost. It can give up an expired claim but never a newer generation.
// A committed cancellation takes precedence over making the job available.
const handBackSQL = `UPDATE @schema@.jobs SET
    state=CASE WHEN cancel_requested_at IS NOT NULL THEN 'cancelled'
        ELSE 'available' END,
    finalized_at=CASE WHEN cancel_requested_at IS NOT NULL THEN clock_timestamp() END,
    attempt=attempt-1,pending_generation=NULL,
    worker_id=NULL,lease_until=NULL,heartbeat_at=NULL
WHERE ` + currentClaim + ` RETURNING state`

func (c *Client) handBack(ctx context.Context, j *JobRow) {
	write, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(time.Second, c.terms(j.Kind).lease))
	defer cancel()
	var state State
	var cancelledJob *JobRow
	err := transact(write, c.db, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(write, c.sql(handBackSQL), j.ID, j.Generation, j.WorkerID).Scan(&state)
		if err != nil {
			return err
		}
		if err := c.closeAttempt(write, tx, j.ID, j.Generation, j.WorkerID, "undispatched", ""); err != nil {
			return err
		}
		switch state {
		case Available:
			return c.notify(write, tx)
		case Cancelled:
			cancelledJob, err = c.GetTx(write, tx, j.ID)
		}
		return err
	})
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			c.cfg.Logger.Warn("queue: returning claim", "job", j.ID, "generation", j.Generation, "error", err)
		}
		return
	}
	if state == Available {
		c.wake()
	} else if cancelledJob != nil {
		c.publish(EventCancelled, cancelledJob)
	}
}
