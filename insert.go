package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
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
	batch, err := c.prepareBatch(jobs)
	if err != nil || len(batch) == 0 {
		return nil, err
	}
	var results []InsertResult
	err = transact(ctx, c.db, func(tx *sql.Tx) error {
		var err error
		results, err = c.insertBatch(ctx, tx, batch)
		return err
	})
	if err != nil {
		return nil, err
	}
	c.inserted(results)
	return results, nil
}

// InsertManyTx uses only tx and protects the entire batch with a savepoint.
// The caller owns the transaction, including its final commit decision.
func (c *Client) InsertManyTx(ctx context.Context, tx *sql.Tx, jobs []InsertParams) ([]InsertResult, error) {
	if tx == nil {
		return nil, errNilTx
	}
	batch, err := c.prepareBatch(jobs)
	if err != nil || len(batch) == 0 {
		return nil, err
	}
	var results []InsertResult
	err = savepoint(ctx, tx, func() error {
		var err error
		results, err = c.insertBatch(ctx, tx, batch)
		return err
	})
	if err != nil {
		return nil, err
	}
	return results, nil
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

func (c *Client) ensureQueues(ctx context.Context, tx *sql.Tx, names []string) error {
	if len(names) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, c.sql(`INSERT INTO @schema@.queues (name)
        SELECT DISTINCT name FROM jsonb_array_elements_text($1::jsonb) AS t(name)
        ORDER BY name ON CONFLICT (name) DO NOTHING`), jsonText(names))
	return err
}

func (c *Client) insertBatch(ctx context.Context, tx *sql.Tx, jobs []preparedJob) ([]InsertResult, error) {
	names := make([]string, len(jobs))
	for i, j := range jobs {
		names[i] = j.opts.Queue
	}
	if err := c.ensureQueues(ctx, tx, names); err != nil {
		return nil, err
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return nil, err
	}

	results := make([]InsertResult, len(jobs))
	changed := false
	for i, j := range jobs {
		r, err := c.insertOne(ctx, tx, j, now)
		if err != nil {
			return nil, fmt.Errorf("queue: insert %d: %w", i, err)
		}
		results[i] = r
		changed = changed || !r.Duplicate
	}
	if changed {
		if err := c.notify(ctx, tx); err != nil {
			return nil, err
		}
	}
	return results, nil
}

const holdsKey = `unique_key IS NOT NULL AND state = ANY(unique_states)`

const insertSQL = `INSERT INTO @schema@.jobs AS j
    (kind, queue, args, metadata, tags, state, priority, max_attempts, timeout_ms,
     created_at, scheduled_at, unique_key, unique_states, unique_until)
    VALUES ($1, $2, $3::jsonb, $4::jsonb, ARRAY(SELECT jsonb_array_elements_text($5::jsonb)),
      $6, $7, $8, NULLIF($9::bigint, 0), $10, $11, $12,
      ARRAY(SELECT jsonb_array_elements_text($13::jsonb)), $14)
    ON CONFLICT (kind, unique_key) WHERE ` + holdsKey + ` DO NOTHING
    RETURNING ` + jobColumns

func (c *Client) insertOne(ctx context.Context, tx *sql.Tx, j preparedJob, now time.Time) (InsertResult, error) {
	state, at := j.initial(now)
	o := j.opts
	var key []byte
	var until *time.Time
	states := []State{}
	if j.identity != nil {
		var err error
		key, until, err = j.identity.digest(at)
		if err != nil {
			return InsertResult{}, err
		}
		states = o.Unique.States
		if len(states) == 0 {
			states = append(slices.Clone(activeStates), Completed)
		}
	}
	ms := o.Timeout.Milliseconds()
	if o.Timeout%time.Millisecond != 0 {
		ms++
	}
	// A concurrent commit may win the index race without being visible to
	// this INSERT's snapshot. Read again in a fresh statement. If the winner
	// released its key in the meantime, compete for the index again.
	for range 5 {
		row, err := scanJob(tx.QueryRowContext(ctx, c.sql(insertSQL), j.kind, o.Queue, string(j.args),
			string(o.Metadata), jsonText(o.Tags), string(state), o.Priority, o.MaxAttempts, ms,
			now, at, key, jsonText(states), until))
		if err == nil {
			return InsertResult{Job: row}, nil
		}
		if !errors.Is(err, ErrNotFound) || key == nil {
			return InsertResult{}, err
		}
		row, err = scanJob(tx.QueryRowContext(ctx, c.sql(selectJob+
			` WHERE j.kind=$1 AND j.unique_key=$2 AND `+holdsKey), j.kind, key))
		if err == nil {
			return InsertResult{Job: row, Duplicate: true}, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return InsertResult{}, err
		}
	}
	return InsertResult{}, ErrUniqueConflict
}

func (c *Client) notify(ctx context.Context, tx *sql.Tx) error {
	if c.cfg.NotifyChannel == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `SELECT pg_catalog.pg_notify($1, 'wake')`, c.cfg.NotifyChannel)
	return err
}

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
		if _, e := tx.ExecContext(cleanup, "ROLLBACK TO SAVEPOINT queue_operation"); e != nil {
			return errors.Join(err, e)
		}
	}
	if _, e := tx.ExecContext(cleanup, "RELEASE SAVEPOINT queue_operation"); e != nil {
		return errors.Join(err, e)
	}
	return err
}
