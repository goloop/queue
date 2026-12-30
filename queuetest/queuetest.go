// Package queuetest provides insertion assertions and inline worker dispatch
// for tests of applications using queue.
package queuetest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/goloop/queue"
	"github.com/goloop/queue/internal/jsonvalue"
)

// RequireInserted returns the newest job matching the kind and JSON payload.
// The test fails if no matching job is visible to the client.
func RequireInserted(t testing.TB, ctx context.Context, c *queue.Client, args queue.Args) *queue.JobRow {
	t.Helper()
	return require(t, ctx, c.List, args)
}

// RequireInsertedTx checks the caller's transaction, including uncommitted
// inserts. It does not finish the transaction or use the client's pool.
func RequireInsertedTx(t testing.TB, ctx context.Context, c *queue.Client, tx *sql.Tx, args queue.Args) *queue.JobRow {
	t.Helper()
	return require(t, ctx, func(ctx context.Context, o queue.ListOptions) (queue.JobPage, error) {
		return c.ListTx(ctx, tx, o)
	}, args)
}

type listFunc func(context.Context, queue.ListOptions) (queue.JobPage, error)

func require(t testing.TB, ctx context.Context, list listFunc, args queue.Args) *queue.JobRow {
	t.Helper()
	j, err := find(ctx, list, args)
	if err != nil {
		t.Fatalf("queuetest: expected job of kind %q: %v", args.Kind(), err)
	}
	return j
}

func find(ctx context.Context, list listFunc, args queue.Args) (*queue.JobRow, error) {
	data, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	want, err := jsonvalue.Decode(data)
	if err != nil {
		return nil, err
	}
	opts := queue.ListOptions{Kinds: []string{args.Kind()}}
	for {
		page, err := list(ctx, opts)
		if err != nil {
			return nil, err
		}
		for _, j := range page.Jobs {
			if j.RedactedAt != nil {
				continue
			}
			got, err := jsonvalue.Decode(j.EncodedArgs)
			if err != nil {
				return nil, err
			}
			if reflect.DeepEqual(want, got) {
				return j, nil
			}
		}
		if page.Next == "" {
			return nil, queue.ErrNotFound
		}
		opts.After = page.Next
	}
}

// Work calls the client's normal dispatch path once for a snapshot. The
// result is the worker's error, including any cancellation or snooze. No
// claim, heartbeat, retry or database update is made by Work itself.
func Work(ctx context.Context, c *queue.Client, j *queue.JobRow) error {
	if c == nil {
		return errors.New("queuetest: nil client")
	}
	return c.WorkInline(ctx, j)
}
