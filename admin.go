package queue

import (
	"context"
	"database/sql"
	"errors"
)

type operation int

const (
	cancelJob operation = iota
	retryJob
	activateJob
	deleteJob
)

func (op operation) allowed(j *JobRow) bool {
	switch op {
	case deleteJob:
		return j.State != Running
	case activateJob:
		return j.State == Pending
	case cancelJob:
		return !j.State.terminal() || j.State == Cancelled
	case retryJob:
		return j.RedactedAt == nil && (j.State.terminal() || j.State == Scheduled || j.State == Retryable)
	}
	return false
}

// Cancel cancels a waiting job or records a request for its current worker.
func (c *Client) Cancel(ctx context.Context, id int64) (*JobRow, error) {
	return c.change(ctx, id, cancelJob)
}

// CancelTx applies Cancel through tx. Requests become visible at commit.
func (c *Client) CancelTx(ctx context.Context, tx *sql.Tx, id int64) (*JobRow, error) {
	return c.changeTx(ctx, tx, id, cancelJob)
}

// Retry makes a finalized, scheduled or retryable job available now. It
// clears cancellation and grants one more attempt if the budget ran out.
func (c *Client) Retry(ctx context.Context, id int64) (*JobRow, error) {
	return c.change(ctx, id, retryJob)
}

// RetryTx applies Retry in the caller's transaction.
func (c *Client) RetryTx(ctx context.Context, tx *sql.Tx, id int64) (*JobRow, error) {
	return c.changeTx(ctx, tx, id, retryJob)
}

// Activate releases a pending job, preserving its scheduled time.
func (c *Client) Activate(ctx context.Context, id int64) (*JobRow, error) {
	return c.change(ctx, id, activateJob)
}

// ActivateTx applies Activate in the caller's transaction.
func (c *Client) ActivateTx(ctx context.Context, tx *sql.Tx, id int64) (*JobRow, error) {
	return c.changeTx(ctx, tx, id, activateJob)
}

// Delete removes a non-running job, its history and any reservation.
func (c *Client) Delete(ctx context.Context, id int64) error {
	_, err := c.change(ctx, id, deleteJob)
	return err
}

// DeleteTx applies Delete in the caller's transaction.
func (c *Client) DeleteTx(ctx context.Context, tx *sql.Tx, id int64) error {
	_, err := c.changeTx(ctx, tx, id, deleteJob)
	return err
}

func (c *Client) change(ctx context.Context, id int64, op operation) (*JobRow, error) {
	var row *JobRow
	var changed bool
	err := transact(ctx, c.db, func(tx *sql.Tx) error {
		var err error
		row, changed, err = c.changeLocked(ctx, tx, id, op)
		return err
	})
	if err != nil {
		return nil, err
	}
	if changed && op != deleteJob {
		c.wake()
		if op == cancelJob && row.State == Running {
			c.signalJob(row.ID)
		}
		if op == cancelJob && row.State == Cancelled {
			c.publish(EventCancelled, row)
		}
	}
	return row, nil
}

func (c *Client) changeTx(ctx context.Context, tx *sql.Tx, id int64, op operation) (*JobRow, error) {
	if tx == nil {
		return nil, errNilTx
	}
	var row *JobRow
	err := savepoint(ctx, tx, func() error {
		var err error
		row, _, err = c.changeLocked(ctx, tx, id, op)
		return err
	})
	if err != nil {
		return nil, err
	}
	return row, nil
}

// Report whether this transaction actually changed the locked job. A
// repeated cancellation must not publish a second transition.
func (c *Client) changeLocked(ctx context.Context, tx *sql.Tx, id int64, op operation) (*JobRow, bool, error) {
	j, err := c.GetForUpdate(ctx, tx, id)
	if err != nil {
		return nil, false, err
	}
	if !op.allowed(j) {
		return nil, false, ErrInvalidState
	}

	var q string
	switch op {
	case cancelJob:
		if j.State == Cancelled || j.State == Running && j.CancelRequestedAt != nil {
			return j, false, nil
		}
		if j.State == Running {
			q = `UPDATE @schema@.jobs SET cancel_requested_at=clock_timestamp() WHERE id=$1`
		} else {
			q = `UPDATE @schema@.jobs SET state='cancelled', cancel_requested_at=statement_timestamp(),
                finalized_at=statement_timestamp() WHERE id=$1`
		}
	case retryJob:
		q = `UPDATE @schema@.jobs SET state='available', scheduled_at=clock_timestamp(),
            finalized_at=NULL, cancel_requested_at=NULL, max_attempts=greatest(max_attempts, attempt+1) WHERE id=$1`
	case activateJob:
		q = `UPDATE @schema@.jobs SET state=CASE WHEN scheduled_at>clock_timestamp()
            THEN 'scheduled' ELSE 'available' END WHERE id=$1`
	case deleteJob:
		_, err = tx.ExecContext(ctx, c.sql(`DELETE FROM @schema@.jobs WHERE id=$1`), id)
		return j, err == nil, err
	}
	if _, err := tx.ExecContext(ctx, c.sql(q), id); err != nil {
		var state interface{ SQLState() string }
		if errors.As(err, &state) && state.SQLState() == "23505" {
			return nil, false, errors.Join(ErrUniqueConflict, err)
		}
		return nil, false, err
	}
	if err := c.notify(ctx, tx); err != nil {
		return nil, false, err
	}
	row, err := c.GetTx(ctx, tx, id)
	return row, err == nil, err
}

// Pause prevents new claims on name. Active work keeps its lease.
func (c *Client) Pause(ctx context.Context, name string) error { return c.setPaused(ctx, name, true) }

// Resume allows new claims on name.
func (c *Client) Resume(ctx context.Context, name string) error { return c.setPaused(ctx, name, false) }

func (c *Client) setPaused(ctx context.Context, name string, pause bool) error {
	if !validName(name) {
		return errors.New("queue: invalid queue name")
	}
	err := transact(ctx, c.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, c.sql(`INSERT INTO @schema@.queues AS q (name, paused_at)
            VALUES ($1, CASE WHEN $2::boolean THEN clock_timestamp() END)
            ON CONFLICT (name) DO UPDATE SET updated_at=clock_timestamp(),
            paused_at=CASE WHEN $2 THEN COALESCE(q.paused_at,clock_timestamp()) END`), name, pause); err != nil {
			return err
		}
		return c.notify(ctx, tx)
	})
	if err == nil && !pause {
		c.wake()
	}
	return err
}
