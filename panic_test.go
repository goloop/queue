package queue

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

type panicWorker struct{ value any }

func (w panicWorker) Work(context.Context, *Job[sample]) error {
	panic(w.value)
}

func TestWorkerPanicDiagnostic(t *testing.T) {
	var logs bytes.Buffer
	value := "order 7781\x00\xff" + strings.Repeat("я", 5000)
	w := NewWorkers()
	if err := Register(w, panicWorker{value}); err != nil {
		t.Fatal(err)
	}
	c := unitClient(t, Config{Workers: w, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	row := &JobRow{ID: 9, Kind: "sample", EncodedArgs: []byte("{}"), Generation: 4, Attempt: 1, MaxAttempts: 1}
	err := c.WorkInline(t.Context(), row)
	if err == nil {
		t.Fatal("no error for panic")
	}
	msg := c.decide(row, execution{err: err}).message
	if !strings.Contains(msg, "order 7781") || len(msg) > maxErrorBytes || strings.ContainsRune(msg, 0) || !utf8.ValidString(msg) || strings.Contains(msg, "goroutine") {
		t.Fatalf("unusable panic message of length %d", len(msg))
	}
	for _, part := range []string{"level=ERROR", "job=9", "generation=4", "kind=sample", `panic="order 7781`, `stack="goroutine`, "panicWorker.Work"} {
		if !strings.Contains(logs.String(), part) {
			t.Errorf("missing %q", part)
		}
	}
}

type panicSchedule struct{}

func (panicSchedule) Next(time.Time) time.Time { panic("bad next") }

func TestCallbackPanics(t *testing.T) {
	var logs bytes.Buffer
	c := unitClient(t, Config{Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	p := PeriodicJob{ID: "task", Schedule: panicSchedule{}, Build: func(context.Context, time.Time) (Args, *InsertOptions, error) { panic("bad build") }}
	if _, _, err := c.scheduleTick(p, time.Time{}, time.Now()); err == nil || !strings.Contains(err.Error(), "bad next") {
		t.Fatal(err)
	}
	if _, err := c.buildPeriodic(t.Context(), p, time.Now()); err == nil || !strings.Contains(err.Error(), "bad build") {
		t.Fatal(err)
	}
	next := c.decide(&JobRow{MaxAttempts: 2, Attempt: 1}, execution{err: errors.New("bad"), retry: func() time.Duration { panic(Cancel(errors.New("bad retry"))) }})
	if next.state != Retryable || !strings.Contains(next.message, "bad retry") {
		t.Fatal(next)
	}
	if n := strings.Count(logs.String(), "stack="); n != 3 {
		t.Fatalf("got %d stack traces", n)
	}
}
