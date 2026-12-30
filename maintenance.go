package queue

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Each duty owns only its next bounded batch. Its row lock serializes the
// batch and the short lease spaces idle scans across clients. A rollback or
// disconnect during a batch releases the lock and rolls back the lease.
const leaseTaskSQL = `INSERT INTO @schema@.maintenance AS m (task,owner,lease_until)
    VALUES ($1,$2,clock_timestamp()+$3::bigint * interval '1 microsecond')
    ON CONFLICT (task) DO UPDATE SET owner=EXCLUDED.owner, lease_until=EXCLUDED.lease_until
    WHERE m.lease_until<=clock_timestamp()
    RETURNING task`

func (c *Client) maintain(ctx context.Context, task string) {
	interval := min(c.cfg.PollInterval, c.cfg.Heartbeat)
	for ctx.Err() == nil {
		n, err := c.batch(ctx, task, interval)
		if err != nil && ctx.Err() == nil {
			c.cfg.Logger.Error("queue: maintenance", "task", task, "error", err)
		}
		if err == nil && n == batchLimit {
			continue
		}
		if !wait(ctx, interval) {
			return
		}
	}
}

func (c *Client) batch(ctx context.Context, task string, interval time.Duration) (int, error) {
	var n int
	var rescued []*JobRow
	var wake bool
	err := transact(ctx, c.db, func(tx *sql.Tx) error {
		var acquired string
		err := tx.QueryRowContext(ctx, c.sql(leaseTaskSQL), task, c.owner, micros(interval)).Scan(&acquired)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		switch task {
		case "due":
			var result sql.Result
			result, err = tx.ExecContext(ctx, c.sql(dueSQL), batchLimit)
			if err == nil {
				count, e := result.RowsAffected()
				n, err = int(count), e
			}
			wake = n > 0
		case "rescue":
			rescued, err = c.rescue(ctx, tx)
			n = len(rescued)
			// Refunded claims bypass promotion by the due scan.
			for _, j := range rescued {
				if j.State == Available {
					wake = true
					break
				}
			}
		case "cleanup":
			r := c.cfg.Retention
			err = tx.QueryRowContext(ctx, c.sql(cleanupSQL), micros(r.Completed), micros(r.Cancelled), micros(r.Discarded), batchLimit).Scan(&n)
		}
		if err != nil {
			return err
		}
		if wake {
			if err := c.notify(ctx, tx); err != nil {
				return err
			}
		}
		if n == batchLimit {
			_, err = tx.ExecContext(ctx, c.sql(`UPDATE @schema@.maintenance SET lease_until=clock_timestamp() WHERE task=$1 AND owner=$2`), task, c.owner)
		}
		return err
	})
	if err != nil {
		return 0, err
	}
	if wake {
		c.wake()
	}
	for _, job := range rescued {
		c.publish(EventRescued, job)
	}
	return n, nil
}

const dueSQL = `WITH due AS (
    SELECT id FROM @schema@.jobs WHERE state IN ('scheduled','retryable')
      AND scheduled_at<=statement_timestamp()
    ORDER BY scheduled_at,id LIMIT $1 FOR UPDATE SKIP LOCKED
)
UPDATE @schema@.jobs AS j SET state='available' FROM due WHERE j.id=due.id`

// Test the same generation and owner on both writes. A missing or already
// closed attempt aborts the entire rescue transaction.
const rescueSQL = `WITH expired AS MATERIALIZED (
    SELECT id,generation,worker_id,COALESCE(pending_generation=generation,false) AS pending
    FROM @schema@.jobs WHERE state='running'
      AND lease_until<=statement_timestamp()
    ORDER BY lease_until,id LIMIT $1 FOR UPDATE SKIP LOCKED
), rescued AS (
    UPDATE @schema@.jobs AS j SET
        state=CASE WHEN cancel_requested_at IS NOT NULL THEN 'cancelled'
            WHEN e.pending THEN 'available'
            WHEN attempt>=max_attempts THEN 'discarded' ELSE 'retryable' END,
        finalized_at=CASE WHEN cancel_requested_at IS NOT NULL OR (NOT e.pending AND attempt>=max_attempts)
            THEN clock_timestamp() END,
        scheduled_at=CASE WHEN NOT e.pending AND cancel_requested_at IS NULL AND attempt<max_attempts
            THEN clock_timestamp() ELSE scheduled_at END,
        attempt=attempt-CASE WHEN e.pending THEN 1 ELSE 0 END,pending_generation=NULL,
        worker_id=NULL,lease_until=NULL,heartbeat_at=NULL
    FROM expired AS e
    WHERE j.id=e.id AND j.generation=e.generation AND j.worker_id=e.worker_id
      AND j.state='running' AND j.lease_until<=clock_timestamp()
    RETURNING j.id,j.generation,e.worker_id,j.state,e.pending
), logged AS (
    UPDATE @schema@.attempts AS a SET finished_at=clock_timestamp(),
        outcome=CASE WHEN r.pending THEN 'undispatched'
            WHEN r.state='cancelled' THEN 'cancelled' ELSE 'expired' END,
        error_message=CASE WHEN NOT r.pending AND r.state<>'cancelled' THEN 'queue: lease expired' END
    FROM rescued AS r WHERE a.job_id=r.id AND a.generation=r.generation
      AND a.worker_id=r.worker_id AND a.finished_at IS NULL
    RETURNING a.job_id
)
SELECT r.id,l.job_id IS NOT NULL FROM rescued r LEFT JOIN logged l ON r.id=l.job_id`

func (c *Client) rescue(ctx context.Context, tx *sql.Tx) ([]*JobRow, error) {
	rows, err := tx.QueryContext(ctx, c.sql(rescueSQL), batchLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		var logged bool
		if err := rows.Scan(&id, &logged); err != nil {
			return nil, err
		}
		if !logged {
			return nil, errors.New("queue: missing open attempt for expired lease")
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil || len(ids) == 0 {
		return nil, err
	}
	snapshots, err := tx.QueryContext(ctx, c.sql(selectJob+` WHERE j.id IN
        (SELECT jsonb_array_elements_text($1::jsonb)::bigint) ORDER BY j.id`), jsonText(ids))
	if err != nil {
		return nil, err
	}
	return scanJobs(snapshots)
}

// The unique index continues to protect redacted reservations. Payloads,
// labels, metadata and error text are removed at their own retention limit.
const cleanupSQL = `WITH old AS MATERIALIZED (
    SELECT id,COALESCE(unique_until>statement_timestamp() AND state=ANY(unique_states),false) AS keep
    FROM @schema@.jobs
    WHERE (redacted_at IS NOT NULL AND unique_until<=statement_timestamp())
       OR (redacted_at IS NULL AND finalized_at IS NOT NULL AND (
          (state='completed' AND finalized_at<=statement_timestamp()-$1::bigint * interval '1 microsecond')
       OR (state='cancelled' AND finalized_at<=statement_timestamp()-$2::bigint * interval '1 microsecond')
       OR (state='discarded' AND finalized_at<=statement_timestamp()-$3::bigint * interval '1 microsecond')))
    ORDER BY finalized_at,id LIMIT $4 FOR UPDATE SKIP LOCKED
), erased AS (
    UPDATE @schema@.jobs AS j SET args='{}',metadata='{}',tags='{}',redacted_at=clock_timestamp()
    FROM old WHERE old.keep AND j.id=old.id
), cleared AS (
    UPDATE @schema@.attempts AS a SET error_message=NULL FROM old WHERE old.keep AND a.job_id=old.id
), removed AS (
    DELETE FROM @schema@.jobs AS j USING old WHERE NOT old.keep AND j.id=old.id
)
SELECT count(*) FROM old`
