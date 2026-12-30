package queue

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

type insertDB interface {
	reader
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type insertRow struct {
	job      *preparedJob
	position int
	id       int64
	key      []byte
	until    *time.Time
	states   string
}

func timeoutMillis(d time.Duration) int64 {
	n := d.Milliseconds()
	if d%time.Millisecond != 0 {
		n++
	}
	return n
}

type insertion struct {
	rows    []insertRow
	results []InsertResult
	now     *time.Time
	unique  bool
	count   int64
}

// A period anchored at insertion needs the database clock before we can
// compute the versioned digest. All other jobs leave the clock to the INSERT.
func planInsert(ctx context.Context, db reader, jobs []preparedJob, countOnly bool) (*insertion, error) {
	b := &insertion{rows: make([]insertRow, len(jobs))}
	if !countOnly {
		b.results = make([]InsertResult, len(jobs))
	}
	for i := range jobs {
		j := &jobs[i]
		j.opts.ScheduledAt = j.opts.ScheduledAt.UTC().Truncate(time.Microsecond)
		r := &b.rows[i]
		r.job = j
		r.position = i
		if i > 0 && j.opts.Unique == jobs[i-1].opts.Unique {
			r.states = b.rows[i-1].states
		} else {
			r.states = reservationStates(j.opts.Unique)
		}
		if j.identity == nil {
			continue
		}
		b.unique = true
		at := j.opts.ScheduledAt
		if j.identity.Micros > 0 && at.IsZero() {
			if b.now == nil {
				b.now = new(time.Time)
				if err := db.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(b.now); err != nil {
					return nil, err
				}
			}
			at = *b.now
		}
		var err error
		r.key, r.until, err = j.identity.digest(at)
		if err != nil {
			return nil, fmt.Errorf("queue: job %d: %w", i, err)
		}
	}
	return b, nil
}

func (c *Client) store(ctx context.Context, tx *sql.Tx, jobs []preparedJob, countOnly bool) ([]InsertResult, int64, error) {
	var db insertDB = c.db
	if tx != nil {
		db = tx
	}
	b, err := planInsert(ctx, db, jobs, countOnly)
	if err != nil {
		return nil, 0, err
	}
	if err := b.write(ctx, c, db); err != nil {
		return nil, 0, err
	}
	return b.results, b.count, nil
}

func (b *insertion) write(ctx context.Context, c *Client, db insertDB) error {
	if len(b.rows) == 1 && !b.unique && b.results != nil && b.rows[0].job.opts.ScheduledAt.IsZero() {
		return b.immediate(ctx, c, db)
	}
	if len(b.rows) <= chunkRows {
		n, args := b.pack(b.rows, c.cfg.NotifyChannel)
		if n == len(b.rows) {
			if b.results != nil && b.unique && (db == c.db || n > 1 && n <= replayLimit) {
				return b.withWinners(ctx, c, db, args)
			}
			return b.group(ctx, c, db, b.rows, args)
		}
	}
	if tx, ok := db.(*sql.Tx); ok {
		return b.split(ctx, c, tx)
	}
	return transact(ctx, c.db, func(tx *sql.Tx) error { return b.split(ctx, c, tx) })
}

func (b *insertion) split(ctx context.Context, c *Client, tx *sql.Tx) error {
	if err := b.reserve(ctx, c, tx); err != nil {
		return err
	}
	for rows := b.rows; len(rows) > 0; {
		n, args := b.pack(rows, c.cfg.NotifyChannel)
		if err := b.group(ctx, c, tx, rows[:n], args); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

const nextID = `nextval((SELECT pg_catalog.pg_get_serial_sequence('@schema@.jobs','id')::regclass))`

// Reserve identities in input order before splitting overlapping keys into
// chunks. The clock and queue registrations belong to the same transaction.
func (b *insertion) reserve(ctx context.Context, c *Client, db insertDB) error {
	names := make([]string, len(b.rows))
	for i, r := range b.rows {
		names[i] = r.job.opts.Queue
	}
	slices.Sort(names)
	names = slices.Compact(names)
	// A name is at most 255 bytes. Even if every byte needs escaping,
	// chunkRows names fit the parameter budget.
	for len(names) > chunkRows {
		if err := c.ensureQueues(ctx, db, names[:chunkRows]); err != nil {
			return err
		}
		names = names[chunkRows:]
	}
	rows, err := db.QueryContext(ctx, c.sql(`WITH stamp AS MATERIALIZED (
    SELECT COALESCE($2::timestamptz, clock_timestamp()) AS t
    FROM @schema@.register_queues($1::text[])
)
SELECT stamp.t, `+nextID+` FROM stamp, generate_series(1,$3::integer)`), textArray(names), timeParam(b.now), len(b.rows))
	if err != nil {
		return err
	}
	defer rows.Close()
	var now time.Time
	n := 0
	for rows.Next() {
		if err := rows.Scan(&now, &b.rows[n].id); err != nil {
			return err
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != len(b.rows) {
		return errors.New("queue: missing batch identities")
	}
	b.now = &now
	sortReservations(b.rows)
	return nil
}

func sortReservations(rows []insertRow) {
	slices.SortStableFunc(rows, func(x, y insertRow) int {
		if d := strings.Compare(x.job.kind, y.job.kind); d != 0 {
			return d
		}
		return bytes.Compare(x.key, y.key)
	})
}

const holdsKey = `unique_key IS NOT NULL AND state = ANY(unique_states)`
const onConflict = ` ON CONFLICT (kind, unique_key) WHERE ` + holdsKey + ` DO NOTHING`

// Use explicit scalar casts and text representations so binding the
// values doesn't require a preliminary query for their database types.
func timeParam(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC().Format(time.RFC3339Nano)
}
