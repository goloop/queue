package queue

import (
	"context"
	"strings"
	"testing"
	"time"
)

type leased struct {
	Worker[sample]
	lease time.Duration
}

func (w leased) Lease() time.Duration { return w.lease }

type plainWorker struct{}

func (plainWorker) Work(context.Context, *Job[sample]) error { return nil }

func TestWorkerLease(t *testing.T) {
	for _, tc := range []struct{ lease, wantLease, wantBeat time.Duration }{
		{0, 30 * time.Second, 10 * time.Second},
		{2 * time.Minute, 2 * time.Minute, 10 * time.Second},
		{3 * time.Second, 3 * time.Second, time.Second},
		{time.Millisecond, time.Millisecond, time.Millisecond / 3},
	} {
		reg := NewWorkers()
		if err := Register(reg, leased{plainWorker{}, tc.lease}); err != nil {
			t.Fatal(err)
		}
		c := unitClient(t, Config{Workers: reg})
		if got := c.terms("sample"); got.lease != tc.wantLease || got.heartbeat != tc.wantBeat {
			t.Fatalf("lease %v: got %+v", tc.lease, got)
		}
		if got := c.terms("other"); got.lease != 30*time.Second || got.heartbeat != 10*time.Second {
			t.Fatalf("another kind inherited the lease: %+v", got)
		}
		if (c.leaseArg != "") != (tc.lease != 0) {
			t.Fatalf("lease %v: argument %q", tc.lease, c.leaseArg)
		}
	}
}

func TestWorkerLeaseInvalid(t *testing.T) {
	for _, lease := range []time.Duration{-time.Second, 1, time.Millisecond - 1} {
		reg := NewWorkers()
		if err := Register(reg, leased{plainWorker{}, lease}); err == nil || !strings.Contains(err.Error(), "sample") {
			t.Fatalf("accepted lease %v: %v", lease, err)
		}
		// A rejected worker must leave the kind free for a valid one.
		if err := Register(reg, plainWorker{}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestClaimStatements(t *testing.T) {
	if strings.Contains(claimSQL, "$6") || strings.Count(claimKindsSQL, "$6") != 1 {
		t.Fatal("unexpected claim parameters")
	}
}
