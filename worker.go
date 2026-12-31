package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime/debug"
	"slices"
	"sync"
	"time"
)

// Worker executes jobs of type T. Implementations must support concurrent
// calls when multiple slots are configured and should honor cancellation.
type Worker[T Args] interface {
	// Work returns nil on success, Cancel, Snooze or an ordinary failure.
	Work(context.Context, *Job[T]) error
}

// WorkerTimeout optionally selects the timeout for an individual job.
type WorkerTimeout[T Args] interface {
	// Timeout returns a positive duration or zero for the client default.
	Timeout(*Job[T]) time.Duration
}

// WorkerRetry optionally selects the delay after a failed attempt.
type WorkerRetry[T Args] interface {
	// NextRetry returns the delay. Non-positive values retry immediately.
	NextRetry(*Job[T], error) time.Duration
}

// WorkerLease optionally selects the claim lifetime for every job of a kind.
type WorkerLease interface {
	// Lease returns a duration of at least 1 ms, or zero for the client's
	// LeaseDuration. Register calls it once.
	Lease() time.Duration
}

// RetryPolicy computes a delay after a failure with retry budget remaining.
type RetryPolicy func(*JobRow, error) time.Duration

// Workers is a registry of typed workers. Its zero value is ready for use.
type Workers struct {
	mu      sync.RWMutex
	entries map[string]handler
	leases  map[string]time.Duration
}

// NewWorkers returns an empty worker registry.
func NewWorkers() *Workers { return &Workers{} }

type handler func(context.Context, *JobRow, time.Duration, *workHooks) execution

// Inline execution has neither a database lease nor start events.
type workHooks struct {
	start       func(*JobRow) bool
	stopRenewal context.CancelFunc
}

type execution struct {
	err   error
	retry func() time.Duration
}

func (r *Workers) snapshot() (map[string]handler, map[string]time.Duration) {
	if r == nil {
		return nil, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Clone(r.entries), maps.Clone(r.leases)
}

// Register adds a worker for the zero-value kind of T. Pointer argument
// types are initialized with a non-nil pointer to a zero value.
func Register[T Args](r *Workers, w Worker[T]) error {
	if r == nil || isNil(w) {
		return errors.New("queue: nil registry or worker")
	}
	kind, err := argumentKind(reflect.TypeFor[T](), nil)
	if err != nil {
		return err
	}
	var lease time.Duration
	if worker, ok := w.(WorkerLease); ok {
		if lease = worker.Lease(); lease != 0 && lease < time.Millisecond {
			return fmt.Errorf("queue: invalid lease for %s", kind)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.entries[kind]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateWorker, kind)
	}
	if r.entries == nil {
		r.entries = make(map[string]handler)
	}
	if lease != 0 {
		if r.leases == nil {
			r.leases = make(map[string]time.Duration)
		}
		r.leases[kind] = lease
	}
	r.entries[kind] = func(ctx context.Context, row *JobRow, fallback time.Duration, hooks *workHooks) execution {
		j := &Job[T]{JobRow: row}
		if err := json.Unmarshal(row.EncodedArgs, &j.Args); err != nil {
			return execution{err: fmt.Errorf("queue: decode %s: %w", kind, err)}
		}
		if isNil(j.Args) || j.Args.Kind() != kind {
			return execution{err: errors.New("queue: invalid decoded kind")}
		}
		if v, ok := any(j.Args).(ArgsValidator); ok {
			if err := v.Validate(); err != nil {
				return execution{err: fmt.Errorf("queue: validate %s: %w", kind, err)}
			}
		}

		timeout := row.Timeout
		if timeout == 0 {
			if worker, ok := w.(WorkerTimeout[T]); ok {
				timeout = worker.Timeout(j)
			}
		}
		if timeout < 0 {
			return execution{err: errors.New("queue: negative worker timeout")}
		}
		if timeout == 0 {
			timeout = fallback
		}
		// Decoding, validation and timeout selection can run application
		// code. Check the lease after all three, immediately before Work.
		if hooks != nil && !hooks.start(row) {
			return execution{}
		}
		deadline := time.Now().Add(timeout)
		work, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		// A hard stop may cancel work before its deadline. Even then a
		// handler ignoring cancellation cannot renew past its time limit.
		if hooks != nil {
			timer := time.AfterFunc(time.Until(deadline), hooks.stopRenewal)
			defer timer.Stop()
		}
		err := w.Work(work, j)
		if work.Err() == context.DeadlineExceeded || !time.Now().Before(deadline) {
			err = context.DeadlineExceeded
		}
		result := execution{err: err}
		if worker, ok := w.(WorkerRetry[T]); ok {
			result.retry = func() time.Duration { return worker.NextRetry(j, err) }
		}
		return result
	}
	return nil
}

type clientKey struct{}

// ClientFromContext returns the client executing the current job, if any.
func ClientFromContext(ctx context.Context) (*Client, bool) {
	c, ok := ctx.Value(clientKey{}).(*Client)
	return c, ok
}

// WorkInline dispatches a snapshot without claiming or persisting changes.
// It applies the same decoding, validation and timeout rules as a worker.
func (c *Client) WorkInline(ctx context.Context, row *JobRow) error {
	if row == nil {
		return ErrNotFound
	}
	return c.dispatch(ctx, row, nil).err
}

func (c *Client) dispatch(ctx context.Context, row *JobRow, hooks *workHooks) (result execution) {
	h, ok := c.handlers[row.Kind]
	if !ok {
		return execution{err: fmt.Errorf("%w: %s", ErrUnknownKind, row.Kind)}
	}
	if err := ctx.Err(); err != nil {
		return execution{err: err}
	}
	defer func() {
		if v := recover(); v != nil {
			result = execution{err: c.panicError("worker", v, "job", row.ID, "generation", row.Generation, "kind", row.Kind)}
		}
	}()
	return h(context.WithValue(ctx, clientKey{}, c), row.clone(), c.cfg.JobTimeout, hooks)
}

// Keep the stack in the log. Persist only a bounded, plain-text error,
// even if the panic value itself is a worker control error.
func (c *Client) panicError(where string, value any, attrs ...any) error {
	msg := "queue: " + where + " panicked"
	text := fmt.Sprint(value)
	c.cfg.Logger.Error(msg, append(attrs, "panic", text, "stack", string(debug.Stack()))...)
	return errors.New(boundedText(msg + ": " + text))
}

// A worker may edit the snapshot it sees. In particular, it must never be
// able to change the job ID, generation or owner used by a fenced write.
func (j *JobRow) clone() *JobRow {
	r := *j
	r.Tags = slices.Clone(r.Tags)
	r.EncodedArgs = slices.Clone(r.EncodedArgs)
	r.Metadata = slices.Clone(r.Metadata)
	r.Errors = slices.Clone(r.Errors)
	for _, p := range []**time.Time{&r.AttemptedAt, &r.FinalizedAt, &r.CancelRequestedAt, &r.LeaseUntil, &r.HeartbeatAt, &r.UniqueUntil, &r.RedactedAt} {
		if *p != nil {
			t := **p
			*p = &t
		}
	}
	return &r
}
