package queue

import (
	"context"
	"database/sql"
	"errors"
)

// Match the small replay limit in insert_batch. Larger caller-owned
// batches benefit from the smaller result returned by addedRows.
const replayLimit = 64

// Autocommit must read conflicts before it commits. Small transactions
// can use the same call to avoid an extra round trip on a replay.
const reservedInsert = `SELECT ` + rowColumns + `, j.history, j.pos, j.duplicate
FROM (SELECT (b.result).*, b.history, b.pos, b.duplicate
    FROM @schema@.insert_batch($1::text[], $2::text[], $3::jsonb[], $4::jsonb[], $5::text[],
        $6::boolean[], $7::smallint[], $8::int[], $9::bigint[], $10::timestamptz[],
        $11::bytea[], $12::timestamptz[], $13::text[], $14::text[], $15::timestamptz, $16::text) AS b
) AS j`

func (b *insertion) withWinners(ctx context.Context, c *Client, db insertDB, args []any) error {
	// A single group has no preallocated IDs. Omit that parameter and
	// pass a null channel when notification is disabled.
	var params [16]any
	copy(params[:12], args[:12])
	copy(params[12:], args[13:])
	err := b.readBatch(ctx, db, c.sql(reservedInsert), params[:])
	if err == nil {
		return nil
	}
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != "Q0001" {
		return err
	}

	// Only replay a confirmed rollback from insert_batch. The explicit
	// transaction path can retry a vanished winner one key at a time.
	clear(b.results)
	b.count = 0
	if tx, ok := db.(*sql.Tx); ok {
		if _, e := tx.ExecContext(ctx, rollbackOperation); e != nil {
			return errors.Join(err, e)
		}
		return b.group(ctx, c, tx, b.rows, args)
	}
	return transact(ctx, c.db, func(tx *sql.Tx) error { return b.group(ctx, c, tx, b.rows, args) })
}

func (b *insertion) readBatch(ctx context.Context, db reader, query string, args []any) error {
	out, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer out.Close()
	n := 0
	var pos int
	var duplicate bool
	for out.Next() {
		job, err := scanJob(out, &pos, &duplicate)
		if err != nil {
			return err
		}
		if pos < 1 || pos > len(b.results) || b.results[pos-1].Job != nil {
			return errors.New("queue: invalid insertion position")
		}
		b.results[pos-1] = InsertResult{Job: job, Duplicate: duplicate}
		if !duplicate {
			b.count++
		}
		n++
	}
	if err := out.Err(); err != nil {
		return err
	}
	if n != len(b.results) {
		return errors.New("queue: incomplete batch result")
	}
	return nil
}
