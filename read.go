package queue

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// SQL text referring to a job uses the alias j throughout. Read the attempt
// errors in the same snapshot as the row, including for duplicate results.
const rowColumns = `j.id, j.kind, j.queue, j.state, j.priority, j.attempt, j.max_attempts,
    j.generation, j.snoozes, COALESCE(j.timeout_ms, 0), j.created_at, j.scheduled_at,
    j.attempted_at, j.finalized_at, j.cancel_requested_at, COALESCE(j.worker_id, ''),
    j.lease_until, j.heartbeat_at, j.unique_until, j.redacted_at,
    j.args, j.metadata, array_to_json(j.tags)`

const jobColumns = rowColumns + `,
    COALESCE((SELECT json_agg(json_build_object(
         'Attempt', a.attempt, 'At', a.finished_at, 'Error', a.error_message)
         ORDER BY a.generation)
       FROM @schema@.attempts AS a
       WHERE a.job_id = j.id AND a.error_message IS NOT NULL AND a.finished_at IS NOT NULL), '[]'::json)`

const selectJob = `SELECT ` + jobColumns + ` FROM @schema@.jobs AS j`

type scanner interface{ Scan(...any) error }

type reader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func scanJob(s scanner, extra ...any) (*JobRow, error) {
	j := new(JobRow)
	var args, metadata, tags, history []byte
	var ms int64
	dest := []any{&j.ID, &j.Kind, &j.Queue, &j.State, &j.Priority, &j.Attempt, &j.MaxAttempts,
		&j.Generation, &j.Snoozes, &ms, &j.CreatedAt, &j.ScheduledAt, &j.AttemptedAt, &j.FinalizedAt,
		&j.CancelRequestedAt, &j.WorkerID, &j.LeaseUntil, &j.HeartbeatAt, &j.UniqueUntil,
		&j.RedactedAt, &args, &metadata, &tags, &history}
	err := s.Scan(append(dest, extra...)...)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	j.Timeout = time.Duration(ms) * time.Millisecond
	j.EncodedArgs, j.Metadata = args, metadata
	if err := json.Unmarshal(tags, &j.Tags); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(history, &j.Errors); err != nil {
		return nil, err
	}
	for i := range j.Errors {
		j.Errors[i].At = j.Errors[i].At.UTC()
	}
	return j, nil
}

func scanJobs(rows *sql.Rows) ([]*JobRow, error) {
	defer rows.Close()
	var jobs []*JobRow
	for rows.Next() {
		job, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

// Get returns the current row or ErrNotFound.
func (c *Client) Get(ctx context.Context, id int64) (*JobRow, error) {
	return c.get(ctx, c.db, id, false)
}

// GetTx reads a row through the caller's transaction, including its own writes.
func (c *Client) GetTx(ctx context.Context, tx *sql.Tx, id int64) (*JobRow, error) {
	if tx == nil {
		return nil, errNilTx
	}
	return c.get(ctx, tx, id, false)
}

// GetForUpdate locks a row until the supplied transaction ends.
func (c *Client) GetForUpdate(ctx context.Context, tx *sql.Tx, id int64) (*JobRow, error) {
	if tx == nil {
		return nil, errNilTx
	}
	return c.get(ctx, tx, id, true)
}

func (c *Client) get(ctx context.Context, r reader, id int64, lock bool) (*JobRow, error) {
	q := selectJob + " WHERE j.id = $1"
	if lock {
		q += " FOR UPDATE OF j"
	}
	return scanJob(r.QueryRowContext(ctx, c.sql(q), id))
}

// Order controls job pagination by immutable identity.
type Order string

const (
	// OrderIDDesc returns higher IDs first, the default.
	OrderIDDesc Order = "id_desc"
	// OrderIDAsc returns lower IDs first.
	OrderIDAsc Order = "id_asc"
)

// ListOptions filters a job page. Empty filter lists match all values.
type ListOptions struct {
	// Kinds restricts payload kinds.
	Kinds []string
	// Queues restricts routing names.
	Queues []string
	// States restricts current states.
	States []State
	// Order selects a stable traversal direction.
	Order Order
	// After is the previous page's opaque Next value. A value that is damaged
	// or belongs to other filters returns ErrInvalidPage.
	After string
	// Limit is the requested page size, default 100, maximum 1000.
	Limit int
}

// JobPage contains one page and its continuation.
type JobPage struct {
	// Jobs contains at most the requested number of rows.
	Jobs []*JobRow
	// Next is empty at the end of the result.
	Next string
}

// List reads a single page of jobs. Pass Next back as After with the same
// filters and order. Each call reads a new database snapshot.
func (c *Client) List(ctx context.Context, opts ListOptions) (JobPage, error) {
	return c.list(ctx, c.db, opts)
}

// ListTx reads a page within the supplied transaction.
func (c *Client) ListTx(ctx context.Context, tx *sql.Tx, opts ListOptions) (JobPage, error) {
	if tx == nil {
		return JobPage{}, errNilTx
	}
	return c.list(ctx, tx, opts)
}

func (c *Client) list(ctx context.Context, r reader, o ListOptions) (JobPage, error) {
	var p JobPage
	q, args, err := c.listSQL(&o)
	if err != nil {
		return p, err
	}
	rows, err := r.QueryContext(ctx, q, args...)
	if err != nil {
		return p, err
	}
	p.Jobs, err = scanJobs(rows)
	if err != nil {
		return JobPage{}, err
	}
	if len(p.Jobs) > o.Limit {
		p.Jobs = p.Jobs[:o.Limit]
		p.Next = c.pageToken(o, p.Jobs[o.Limit-1].ID)
	}
	return p, nil
}

func (c *Client) listSQL(o *ListOptions) (string, []any, error) {
	if o.Limit == 0 {
		o.Limit = 100
	}
	if o.Limit < 1 || o.Limit > 1000 {
		return "", nil, errors.New("queue: invalid page size")
	}
	if o.Order == "" {
		o.Order = OrderIDDesc
	}
	op, order := "<", "DESC"
	switch o.Order {
	case OrderIDAsc:
		op, order = ">", "ASC"
	case OrderIDDesc:
	default:
		return "", nil, errors.New("queue: invalid order")
	}
	for _, names := range [][]string{o.Kinds, o.Queues} {
		for _, name := range names {
			if !validName(name) {
				return "", nil, errors.New("queue: invalid name filter")
			}
		}
	}
	states := make([]string, len(o.States))
	for i, state := range o.States {
		if !slices.Contains(allStates, state) {
			return "", nil, ErrInvalidState
		}
		states[i] = string(state)
	}
	var where []string
	var args []any
	for _, f := range []struct {
		name   string
		values []string
	}{
		{"kind", o.Kinds}, {"queue", o.Queues}, {"state", states},
	} {
		if len(f.values) == 0 {
			continue
		}
		// A single value exposes equality on the leading index columns,
		// allowing an ordered scan to stop as soon as the page is full.
		if len(f.values) == 1 {
			args = append(args, f.values[0])
			where = append(where, fmt.Sprintf("j.%s = $%d::text", f.name, len(args)))
		} else {
			args = append(args, textArray(f.values))
			where = append(where, fmt.Sprintf("j.%s = ANY($%d::text[])", f.name, len(args)))
		}
	}
	if o.After != "" {
		if len(o.After) != base64.RawURLEncoding.EncodedLen(24) {
			return "", nil, ErrInvalidPage
		}
		b, err := base64.RawURLEncoding.DecodeString(o.After)
		if err != nil || len(b) != 24 {
			return "", nil, ErrInvalidPage
		}
		id := int64(binary.BigEndian.Uint64(b))
		if c.pageToken(*o, id) != o.After {
			return "", nil, fmt.Errorf("%w: it belongs to another query", ErrInvalidPage)
		}
		args = append(args, id)
		where = append(where, fmt.Sprintf("j.id %s $%d", op, len(args)))
	}
	q := selectJob
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	args = append(args, o.Limit+1)
	return c.sql(q + fmt.Sprintf(" ORDER BY j.id %s LIMIT $%d", order, len(args))), args, nil
}

// A checksum catches accidental reuse for a different query. A page token
// grants no privileges. Always apply the current caller's filters.
func (c *Client) pageToken(o ListOptions, id int64) string {
	o.After, o.Limit = "", 0
	b := binary.BigEndian.AppendUint64(nil, uint64(id))
	sum := sha256.Sum256([]byte(jsonText([]any{1, c.cfg.Schema, o, id})))
	return base64.RawURLEncoding.EncodeToString(append(b, sum[:16]...))
}

// jsonText is used only for internal values consisting of strings, integers
// and their arrays or structs.
func jsonText(value any) string {
	b, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// Counts returns a count for every state, including empty states.
func (c *Client) Counts(ctx context.Context) (map[State]int64, error) {
	rows, err := c.db.QueryContext(ctx, c.sql(`SELECT state, count(*) FROM @schema@.jobs GROUP BY state`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[State]int64, len(allStates))
	for _, s := range allStates {
		counts[s] = 0
	}
	for rows.Next() {
		var s State
		var n int64
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		counts[s] = n
	}
	return counts, rows.Err()
}

// Queues returns the queues in name order, including idle and paused queues.
func (c *Client) Queues(ctx context.Context) ([]QueueInfo, error) {
	rows, err := c.db.QueryContext(ctx, c.sql(`SELECT name, created_at, updated_at, paused_at, heartbeat_at, metadata
        FROM @schema@.queues ORDER BY name`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var queues []QueueInfo
	for rows.Next() {
		var q QueueInfo
		var meta []byte
		if err := rows.Scan(&q.Name, &q.CreatedAt, &q.UpdatedAt, &q.PausedAt, &q.HeartbeatAt, &meta); err != nil {
			return nil, err
		}
		q.Metadata = meta
		queues = append(queues, q)
	}
	return queues, rows.Err()
}
