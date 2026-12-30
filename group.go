package queue

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Assign identities before sorting by reservation key. RETURNING order is
// immaterial, including when a conflict has removed an input from the result.
const batchInput = `WITH input AS MATERIALIZED (
    SELECT COALESCE(p.id,` + nextID + `) AS job_id, p.*
    FROM unnest($1::text[], $2::text[], $3::jsonb[], $4::jsonb[], $5::text[],
        $6::boolean[], $7::smallint[], $8::int[], $9::bigint[], $10::timestamptz[],
        $11::bytea[], $12::timestamptz[], $13::bigint[], $14::text[]) WITH ORDINALITY
        AS p(kind,route,args,meta,tags,pending,priority,budget,timeout_ms,due,token,expiry,id,states,ord)
), stamp AS MATERIALIZED (
    SELECT COALESCE($16::timestamptz, clock_timestamp()) AS t
    FROM @schema@.register_queues($2::text[])
) `

const batchInsert = `INSERT INTO @schema@.jobs AS j
    (id,kind,queue,args,metadata,tags,state,priority,max_attempts,timeout_ms,
     created_at,scheduled_at,unique_key,unique_states,unique_until)
SELECT p.job_id,p.kind,p.route,p.args,p.meta,p.tags::text[],
    CASE WHEN p.pending THEN 'pending' WHEN p.due>t THEN 'scheduled' ELSE 'available' END,
    p.priority,p.budget,NULLIF(p.timeout_ms,0),t,COALESCE(p.due,t),
    p.token,COALESCE($15::text[],p.states::text[]),p.expiry
FROM input p CROSS JOIN stamp
ORDER BY p.kind COLLATE "C",p.token NULLS FIRST,p.ord` + onConflict

// New rows only need the generated, computed and JSON-normalized values.
// Existing winners always use the complete stored row and attempt history.
const addedRows = batchInput + `, added AS (` + batchInsert + ` RETURNING j.id,j.state,j.args,j.metadata)
SELECT p.ord,p.job_id,COALESCE(j.state,''),j.args,j.metadata,CASE WHEN p.ord=1 THEN stamp.t END`

const winnerRows = `SELECT ` + jobColumns + `,p.ord
FROM unnest($1::text[],$2::bytea[]) WITH ORDINALITY AS p(kind,token,ord)
JOIN @schema@.jobs AS j ON j.kind=p.kind AND j.unique_key=p.token
WHERE ` + holdsKey

func (b *insertion) group(ctx context.Context, c *Client, db insertDB, rows []insertRow, args []any) error {
	before := b.count
	if err := b.attempt(ctx, c, db, rows, args); err != nil {
		return err
	}
	if b.results == nil || b.count-before == int64(len(rows)) {
		return nil
	}
	// Only retry keys whose winner was deleted or left its reservation.
	var retry []insertRow
	for _, r := range rows {
		if b.results[r.position].Job == nil {
			retry = append(retry, r)
		}
	}
	sortReservations(retry)
	for i, r := range retry {
		part := retry[i : i+1]
		for range 5 {
			_, args := b.pack(part, c.cfg.NotifyChannel)
			if err := b.attempt(ctx, c, db, part, args); err != nil {
				return err
			}
			if b.results[r.position].Job != nil {
				break
			}
		}
		if b.results[r.position].Job == nil {
			return ErrUniqueConflict
		}
	}
	return nil
}

func (b *insertion) attempt(ctx context.Context, c *Client, db insertDB, rows []insertRow, args []any) error {
	notify := c.cfg.NotifyChannel != "" && b.count == 0
	if b.results == nil {
		if !notify {
			res, err := db.ExecContext(ctx, c.sql(batchInput+batchInsert), args...)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			b.count += n
			return err
		}
		const q = batchInput + `, added AS (` + batchInsert + ` RETURNING 1)
SELECT count(*), CASE WHEN count(*)>0 THEN pg_catalog.pg_notify($17::text,'wake') END FROM added`
		var ignored any
		return db.QueryRowContext(ctx, c.sql(q), args...).Scan(&b.count, &ignored)
	}

	q := addedRows
	if notify {
		// Uncorrelated, evaluated once on demand for a nonempty result.
		q += `, CASE WHEN j.id IS NOT NULL THEN (SELECT pg_catalog.pg_notify($17::text,'wake')) END`
	}
	q += ` FROM input AS p CROSS JOIN stamp LEFT JOIN added AS j ON p.job_id=j.id`
	before := b.count
	if err := b.readAdded(ctx, db, c.sql(q), args, rows, notify); err != nil {
		return err
	}
	if b.count-before == int64(len(rows)) {
		return nil
	}

	// A concurrent winner can be newer than the INSERT's snapshot. A
	// separate read also sees earlier winners in this very statement.
	n := len(rows) - int(b.count-before)
	missed := make([]insertRow, 0, n)
	kinds := make([]string, 0, n)
	keys := make([]byte, 1, 70*n+2)
	keys[0] = '{'
	for _, r := range rows {
		if b.results[r.position].Job != nil {
			continue
		}
		if r.key == nil {
			return errors.New("queue: missing inserted job")
		}
		if len(missed) > 0 {
			keys = append(keys, ',')
		}
		missed = append(missed, r)
		kinds = append(kinds, r.job.kind)
		keys = appendKey(keys, r.key)
	}
	args = []any{textArray(kinds), string(append(keys, '}'))}
	return b.readWinners(ctx, db, c.sql(winnerRows), args, missed)
}

// Keep the reserved ID even on a conflict. A retry must keep both the
// original position in the sequence and the batch's database clock.
func (b *insertion) readAdded(ctx context.Context, db reader, q string, args []any, part []insertRow, notify bool) error {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ord int
	var id int64
	var state string
	var payload, meta []byte
	var stamp sql.NullTime
	var ignored any
	dest := []any{&ord, &id, &state, &payload, &meta, &stamp}
	if notify {
		dest = append(dest, &ignored)
	}
	n := 0
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		if ord < 1 || ord > len(part) {
			return errors.New("queue: invalid insertion position")
		}
		if stamp.Valid {
			t := stamp.Time
			b.now = &t
		}
		r := &part[ord-1]
		r.id = id
		n++
		if state != "" {
			b.results[r.position].Job = &JobRow{ID: id, State: State(state), EncodedArgs: payload, Metadata: meta}
			b.count++
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != len(part) || b.now == nil {
		return errors.New("queue: incomplete batch result")
	}
	for i := range part {
		r := &part[i]
		if j := b.results[r.position].Job; j != nil {
			r.complete(j, *b.now)
		}
	}
	return nil
}

func (b *insertion) readWinners(ctx context.Context, db reader, q string, args []any, part []insertRow) error {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ord int
	for rows.Next() {
		j, err := scanJob(rows, &ord)
		if err != nil {
			return err
		}
		if ord < 1 || ord > len(part) {
			return errors.New("queue: invalid winner position")
		}
		b.results[part[ord-1].position] = InsertResult{Job: j, Duplicate: true}
	}
	return rows.Err()
}

func (r *insertRow) complete(j *JobRow, now time.Time) {
	j.CreatedAt = now
	o := &r.job.opts
	// Use the database timestamp's location for the fields reconstructed
	// from the input, just as a subsequent read of the same row would.
	_, scheduled := r.job.initial(now)
	j.ScheduledAt = scheduled.In(now.Location())
	if r.until != nil {
		until := r.until.In(now.Location())
		j.UniqueUntil = &until
	}
	j.Kind, j.Queue = r.job.kind, o.Queue
	j.MaxAttempts, j.Priority = o.MaxAttempts, o.Priority
	j.Timeout = time.Duration(timeoutMillis(o.Timeout)) * time.Millisecond
	j.Tags = append([]string{}, o.Tags...)
	j.Errors = []AttemptError{}
}
