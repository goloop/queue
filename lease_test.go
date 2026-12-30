package queue

import (
	"testing"
	"time"
)

func TestClaimUsesServerInterval(t *testing.T) {
	// The local wall clock may be offset from the clock of the database.
	cl := new(jobClaim)
	for _, server := range []time.Time{time.Unix(0, 0), time.Unix(1<<32, 0)} {
		lower := time.Now().Add(time.Second)
		cl.confirm(server.Add(time.Second), server)
		upper := time.Now().Add(time.Second)
		if d := cl.deadline(); d.Before(lower) || d.After(upper) {
			t.Fatalf("deadline %v outside [%v, %v]", d, lower, upper)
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
