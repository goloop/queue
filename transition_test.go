package queue

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestAdministrativeStateMachine(t *testing.T) {
	for _, test := range []struct {
		op      operation
		allowed []State
	}{
		{cancelJob, []State{Available, Scheduled, Retryable, Pending, Running, Cancelled}},
		{retryJob, []State{Retryable, Scheduled, Completed, Discarded, Cancelled}},
		{activateJob, []State{Pending}},
		{deleteJob, []State{Pending, Available, Scheduled, Retryable, Completed, Discarded, Cancelled}},
	} {
		for _, s := range allStates {
			if test.op.allowed(&JobRow{State: s}) != slices.Contains(test.allowed, s) {
				t.Errorf("operation %d on %s", test.op, s)
			}
		}
	}
	if retryJob.allowed(&JobRow{State: Completed, RedactedAt: new(time.Time)}) {
		t.Fatal("retry after erasure")
	}
}

func TestWorkerStateMachine(t *testing.T) {
	c := unitClient(t, Config{Retry: func(j *JobRow, err error) time.Duration { j.MaxAttempts = 0; return time.Second }})
	failure := errors.New("failure")
	wrapped := fmt.Errorf("outer: %w", Cancel(failure))
	if !errors.Is(wrapped, failure) || Cancel(nil).Error() != "queue: cancelled" {
		t.Fatal("cancellation cause")
	}
	for _, test := range []struct {
		err      error
		attempts int
		want     State
		outcome  string
		delay    time.Duration
	}{
		{nil, 1, Completed, "completed", 0},
		{failure, 1, Discarded, "discarded", 0},
		{failure, 2, Retryable, "failed", time.Second},
		{wrapped, 1, Cancelled, "cancelled", 0},
		{Snooze(time.Second), 1, Scheduled, "snoozed", time.Second},
		{Snooze(0), 1, Discarded, "discarded", 0},
		{&SnoozeError{Delay: -time.Second}, 2, Retryable, "failed", time.Second},
		{context.DeadlineExceeded, 2, Retryable, "failed", time.Second},
	} {
		j := &JobRow{State: Running, Attempt: 1, MaxAttempts: test.attempts}
		actual := c.decide(j, execution{err: test.err})
		if actual.state != test.want || actual.delay != test.delay || actual.outcome != test.outcome || j.MaxAttempts != test.attempts {
			t.Errorf("%v: %+v", test.err, actual)
		}
		j.CancelRequestedAt = new(time.Time)
		if got := c.decide(j, execution{err: test.err}); got != cancelled() {
			t.Fatal(got)
		}
	}
	got := c.decide(&JobRow{Attempt: 1, MaxAttempts: 2}, execution{err: failure, retry: func() time.Duration { return -1 }})
	if got.delay != 0 || got.state != Retryable {
		t.Fatal(got)
	}
	got = c.decide(&JobRow{Attempt: 1, MaxAttempts: 2}, execution{err: failure, retry: func() time.Duration { panic("bad") }})
	if got.state != Retryable || !strings.Contains(got.message, "panicked: bad") {
		t.Fatal(got)
	}
	msg := errorText(errors.New("\x00\xff" + strings.Repeat("ї", 9999)))
	if !utf8.ValidString(msg) || strings.ContainsRune(msg, 0) || len(msg) > maxErrorBytes {
		t.Fatal("unusable error message")
	}
}

func TestRetryBounds(t *testing.T) {
	for attempt, full := range map[int]time.Duration{0: time.Second, 1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 12: 2048 * time.Second, 13: time.Hour, math.MaxInt: time.Hour} {
		values := make(map[time.Duration]bool)
		for range 100 {
			d := defaultRetry(&JobRow{Attempt: attempt}, nil)
			if d < full/2 || d > full {
				t.Fatalf("attempt %d delay %v", attempt, d)
			}
			values[d] = true
		}
		if len(values) < 2 {
			t.Fatal("jitter missing")
		}
	}
	if micros(1) != 1 || micros(time.Microsecond) != 1 || micros(time.Microsecond+1) != 2 || micros(math.MaxInt64) <= 0 {
		t.Fatal("microsecond rounding overflow")
	}
}

type exampleWorker struct{}

func (exampleWorker) Work(ctx context.Context, j *Job[sample]) error {
	if _, ok := ClientFromContext(ctx); !ok {
		return errors.New("missing client")
	}
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("missing deadline")
	}
	j.ID = 99
	j.EncodedArgs[0] = '!'
	j.Tags[0] = "changed"
	*j.HeartbeatAt = time.Time{}
	if j.Args.Value == 42 {
		return Snooze(time.Minute)
	}
	return nil
}

type pointerWorker struct{}

func (pointerWorker) Work(context.Context, *Job[*sample]) error { return nil }

type invalidWorker struct{}

func (invalidWorker) Work(context.Context, *Job[badKind]) error { return nil }

func TestRegisterAndDispatch(t *testing.T) {
	r := NewWorkers()
	if err := Register(r, exampleWorker{}); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(Register(r, pointerWorker{}), ErrDuplicateWorker) {
		t.Fatal("duplicate registration")
	}
	if Register(r, invalidWorker{}) == nil || Register(r, (*exampleWorker)(nil)) == nil || Register(nil, exampleWorker{}) == nil {
		t.Fatal("invalid registration")
	}
	c := unitClient(t, Config{Workers: r})
	now := time.Now()
	j := &JobRow{Kind: "sample", EncodedArgs: []byte(`{"value":42}`), Tags: []string{"before"}, HeartbeatAt: &now}
	var snooze *SnoozeError
	if err := c.WorkInline(context.Background(), j); !errors.As(err, &snooze) || snooze.Delay != time.Minute {
		t.Fatal(err)
	}
	if j.ID != 0 || j.EncodedArgs[0] != '{' || j.Tags[0] != "before" || j.HeartbeatAt.IsZero() {
		t.Fatal("worker changed claim")
	}
	for _, data := range []string{`{"value":-1}`, `[]`, `{`} {
		j.EncodedArgs = []byte(data)
		if err := c.WorkInline(context.Background(), j); err == nil {
			t.Fatal(data)
		}
	}
	j.Kind = "other"
	if err := c.WorkInline(context.Background(), j); !errors.Is(err, ErrUnknownKind) {
		t.Fatal(err)
	}
	p := NewWorkers()
	if err := Register(p, pointerWorker{}); err != nil {
		t.Fatal(err)
	}
	client := unitClient(t, Config{Workers: p})
	if err := client.WorkInline(context.Background(), &JobRow{Kind: "sample", EncodedArgs: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
}
