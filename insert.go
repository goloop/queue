package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var errNilTx = errors.New("queue: nil transaction")

// Insert commits a single job, returning the winner of any uniqueness race.
func (c *Client) Insert(ctx context.Context, args Args, opts *InsertOptions) (*InsertResult, error) {
	rows, err := c.InsertMany(ctx, []InsertParams{{Args: args, Options: opts}})
	if err != nil {
		return nil, err
	}
	return &rows[0], nil
}

// InsertTx inserts a job using only tx. The caller commits or rolls back.
func (c *Client) InsertTx(ctx context.Context, tx *sql.Tx, args Args, opts *InsertOptions) (*InsertResult, error) {
	rows, err := c.InsertManyTx(ctx, tx, []InsertParams{{Args: args, Options: opts}})
	if err != nil {
		return nil, err
	}
	return &rows[0], nil
}

// InsertMany commits all jobs atomically and returns results in input order.
func (c *Client) InsertMany(ctx context.Context, jobs []InsertParams) ([]InsertResult, error) {
	rows, _, err := c.enqueue(ctx, nil, jobs, false)
	return rows, err
}

// InsertManyTx uses only tx and protects the entire batch with a savepoint.
// The caller owns the transaction, including its final commit decision.
func (c *Client) InsertManyTx(ctx context.Context, tx *sql.Tx, jobs []InsertParams) ([]InsertResult, error) {
	if tx == nil {
		return nil, errNilTx
	}
	rows, _, err := c.enqueue(ctx, tx, jobs, false)
	return rows, err
}

// InsertManyCount commits a batch and returns the number of new rows.
// Duplicates contribute zero. No job snapshots or insertion events are produced.
func (c *Client) InsertManyCount(ctx context.Context, jobs []InsertParams) (int64, error) {
	_, n, err := c.enqueue(ctx, nil, jobs, true)
	return n, err
}

// InsertManyCountTx counts new rows in the caller's transaction. The count
// is provisional until commit. On failure the operation returns zero.
func (c *Client) InsertManyCountTx(ctx context.Context, tx *sql.Tx, jobs []InsertParams) (int64, error) {
	if tx == nil {
		return 0, errNilTx
	}
	_, n, err := c.enqueue(ctx, tx, jobs, true)
	return n, err
}

func (c *Client) enqueue(ctx context.Context, tx *sql.Tx, jobs []InsertParams, countOnly bool) ([]InsertResult, int64, error) {
	batch, err := c.prepareBatch(jobs)
	if err != nil || len(batch) == 0 {
		return nil, 0, err
	}
	var results []InsertResult
	var n int64
	if tx != nil {
		err = savepoint(ctx, tx, func() error {
			var e error
			results, n, e = c.store(ctx, tx, batch, countOnly)
			return e
		})
	} else {
		results, n, err = c.store(ctx, nil, batch, countOnly)
	}
	if err != nil {
		return nil, 0, err
	}
	if tx == nil && n > 0 {
		if countOnly {
			c.wake()
		} else {
			c.inserted(results)
		}
	}
	return results, n, nil
}

func (c *Client) prepareBatch(jobs []InsertParams) ([]preparedJob, error) {
	if err := c.checkOpen(); err != nil {
		return nil, err
	}
	prepared := make([]preparedJob, len(jobs))
	for i, p := range jobs {
		j, err := c.prepare(p)
		if err != nil {
			return nil, fmt.Errorf("queue: job %d: %w", i, err)
		}
		prepared[i] = j
	}
	return prepared, nil
}

func (c *Client) ensureQueues(ctx context.Context, tx insertDB, names []string) error {
	if len(names) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, c.sql(`SELECT @schema@.register_queues($1::text[])`), textArray(names))
	return err
}

func (c *Client) notify(ctx context.Context, tx *sql.Tx) error {
	if c.cfg.NotifyChannel == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `SELECT pg_catalog.pg_notify($1, 'wake')`, c.cfg.NotifyChannel)
	return err
}

const rollbackOperation = "ROLLBACK TO SAVEPOINT queue_operation"

// A second savepoint of the same name shadows a caller's savepoint until
// released. A cancelled operation still needs a chance to unwind its writes.
func savepoint(ctx context.Context, tx *sql.Tx, fn func() error) error {
	if _, err := tx.ExecContext(ctx, "SAVEPOINT queue_operation"); err != nil {
		return err
	}
	err := fn()
	if err == nil {
		err = ctx.Err()
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err != nil {
		if _, e := tx.ExecContext(cleanup, rollbackOperation); e != nil {
			return errors.Join(err, e)
		}
	}
	if _, e := tx.ExecContext(cleanup, "RELEASE SAVEPOINT queue_operation"); e != nil {
		return errors.Join(err, e)
	}
	return err
}
