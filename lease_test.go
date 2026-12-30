package queue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestClaimUsesServerInterval(t *testing.T) {
	// The local wall clock may be offset from the clock of the database.
	cl := new(jobClaim)
	for _, server := range []time.Time{time.Unix(0, 0), time.Unix(1<<32, 0)} {
		sent := time.Now().Add(-2 * time.Second)
		for _, remaining := range []time.Duration{-time.Millisecond, 0, time.Second, 3 * time.Second} {
			cl.confirm(sent, server.Add(remaining), server, 1500*time.Millisecond)
			want := sent.Add(min(remaining, 1500*time.Millisecond))
			if d := cl.deadline(); d != want {
				t.Fatalf("deadline %v, want %v", d, want)
			}
		}
	}
}

func TestWriteBackoff(t *testing.T) {
	var delay time.Duration
	for _, ms := range []int{10, 20, 40, 80, 160, 250, 250} {
		delay = writeBackoff(delay, time.Second)
		if delay != time.Duration(ms)*time.Millisecond {
			t.Fatal(delay)
		}
	}
	for _, left := range []time.Duration{100 * time.Millisecond, 2 * time.Millisecond, time.Millisecond, time.Nanosecond} {
		got := writeBackoff(delay, left)
		if got <= 0 || got > left || left >= 2*time.Millisecond && got > left/2 {
			t.Fatalf("delay %v with %v remaining", got, left)
		}
	}
}

func TestRenewalAfterSlowReply(t *testing.T) {
	const interval = time.Second
	for _, left := range []time.Duration{3 * interval, interval, time.Millisecond, 1, 0, -1} {
		delay := renewalDelay(interval, left)
		if left > interval && delay != interval || left > 0 && delay >= left || left <= 0 && delay > 0 {
			t.Fatalf("renewal after %v with %v left", delay, left)
		}
	}
}

// A successful write can outlive its context while the reply is in flight.
type dispatchReply struct {
	driver.Conn
	exec func(context.Context) driver.Result
}

func (r *dispatchReply) Connect(context.Context) (driver.Conn, error) { return r, nil }
func (*dispatchReply) Driver() driver.Driver                          { return nil }
func (*dispatchReply) Close() error                                   { return nil }

func (r *dispatchReply) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	return r.exec(ctx), nil
}

func TestDispatchAuthorizationCutoff(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rows  int64
		stall bool
		want  bool
	}{
		{"live", 1, false, true},
		{"lost", 0, false, false},
		{"delayed", 1, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c := unitClient(t, Config{})
			cl := &jobClaim{job: &JobRow{}, until: time.Now().Add(c.cfg.LeaseDuration)}
			returning := make(chan struct{})
			c.db = sql.OpenDB(&dispatchReply{exec: func(check context.Context) driver.Result {
				if d, ok := check.Deadline(); !ok || d != cl.until.Add(-c.cfg.Heartbeat) {
					t.Fatal("missing hand-back interval")
				}
				if tc.stall {
					// Trigger the same cancellation as the timer without a sleep.
					cancel()
					select {
					case <-returning:
					case <-time.After(3 * time.Second):
						t.Fatal("hand-back waited for the reply")
					}
				}
				return driver.RowsAffected(tc.rows)
			}})
			defer c.db.Close()
			if got := c.authorizeWork(ctx, cl, func() { close(returning) }); got != tc.want {
				t.Fatalf("authorization = %t, want %t", got, tc.want)
			}
		})
	}
}

type preparedWorker struct {
	steps *[]string
}

func (w preparedWorker) Timeout(j *Job[sample]) time.Duration {
	*w.steps = append(*w.steps, "timeout")
	if j.Args.Value == 0 {
		return -1
	}
	return time.Minute
}

func (w preparedWorker) Work(_ context.Context, j *Job[sample]) error {
	*w.steps = append(*w.steps, "work")
	if j.LeaseUntil == nil {
		return errors.New("missing refreshed expiry")
	}
	return nil
}

func TestDispatchBoundary(t *testing.T) {
	var steps []string
	reg := NewWorkers()
	if err := Register(reg, preparedWorker{&steps}); err != nil {
		t.Fatal(err)
	}
	c := unitClient(t, Config{Workers: reg})
	for _, tc := range []struct {
		args           string
		allow, wantErr bool
		want           []string
	}{
		{`{`, true, true, nil},
		{`{"value":-1}`, true, true, nil},
		{`{"value":0}`, true, true, []string{"timeout"}},
		{`{"value":1}`, false, false, []string{"timeout", "check"}},
		{`{"value":1}`, true, false, []string{"timeout", "check", "work"}},
	} {
		steps = nil
		j := &JobRow{Kind: "sample", EncodedArgs: []byte(tc.args)}
		hooks := &workHooks{
			start: func(snapshot *JobRow) bool {
				steps = append(steps, "check")
				expiry := time.Now().Add(time.Minute)
				snapshot.LeaseUntil = &expiry
				return tc.allow
			},
			stopRenewal: func() {},
		}
		got := c.dispatch(t.Context(), j, hooks)
		if (got.err != nil) != tc.wantErr || !slices.Equal(steps, tc.want) || j.LeaseUntil != nil {
			t.Fatalf("args=%q allow=%t steps=%v error=%v", tc.args, tc.allow, steps, got.err)
		}
	}
}
