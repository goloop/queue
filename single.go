package queue

import (
	"context"
	"time"
)

// A job without a schedule or a reservation needs no comparison or index
// inference. In autocommit the two now() defaults share the statement's
// transaction start. A caller's transaction may have started much earlier.
const immediateStart = `INSERT INTO @schema@.jobs AS j
    (kind,queue,args,metadata,tags,state,priority,max_attempts,timeout_ms`
const immediateValues = `$1::text,$2::text,$3::jsonb,$4::jsonb,$5::text[],
    CASE WHEN $6::boolean THEN 'pending' ELSE 'available' END,
    $7::smallint,$8::int,NULLIF($9::bigint,0)`
const immediateResult = ` RETURNING j.id,j.state,j.created_at,j.args,j.metadata`

// A single visible name needs only an index lookup. Keep the fixed-snapshot
// conflict handling for a missing name in the common registration function.
const immediateQueue = ` FROM (SELECT CASE WHEN NOT EXISTS (
    SELECT FROM @schema@.queues WHERE name=$2
) THEN @schema@.register_queues(ARRAY[$2::text]) END) AS registration`

const immediateSQL = immediateStart + `)
SELECT ` + immediateValues + immediateQueue + immediateResult

const immediateTxSQL = immediateStart + `,created_at,scheduled_at)
SELECT ` + immediateValues + `,t,t` + immediateQueue + ` CROSS JOIN pg_catalog.clock_timestamp() AS t` + immediateResult

func (b *insertion) immediate(ctx context.Context, c *Client, db insertDB) error {
	r := &b.rows[0]
	j := r.job
	o := &j.opts
	q := immediateSQL
	if db != c.db {
		q = immediateTxSQL
	}
	args := []any{j.kind, o.Queue, string(j.args), string(o.Metadata), textArray(o.Tags), o.Pending, o.Priority, o.MaxAttempts, timeoutMillis(o.Timeout)}
	row := new(JobRow)
	var now time.Time
	var payload, meta []byte
	dest := []any{&row.ID, &row.State, &now, &payload, &meta}
	if c.cfg.NotifyChannel != "" {
		var ignored any
		q += `, pg_catalog.pg_notify($10::text,'wake')`
		args = append(args, c.cfg.NotifyChannel)
		dest = append(dest, &ignored)
	}
	if err := db.QueryRowContext(ctx, c.sql(q), args...).Scan(dest...); err != nil {
		return err
	}
	row.EncodedArgs, row.Metadata = payload, meta
	r.complete(row, now)
	b.results[0].Job = row
	b.count = 1
	return nil
}
