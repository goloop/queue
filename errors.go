package queue

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrNotFound indicates a missing job.
	ErrNotFound = errors.New("queue: job not found")
	// ErrInvalidState indicates a disallowed state transition.
	ErrInvalidState = errors.New("queue: invalid job state")
	// ErrUnknownKind indicates that no worker can handle the payload.
	ErrUnknownKind = errors.New("queue: unknown job kind")
	// ErrDuplicateWorker indicates a second registration for a kind.
	ErrDuplicateWorker = errors.New("queue: duplicate worker")
	// ErrLeaseLost means the claim can no longer be used.
	ErrLeaseLost = errors.New("queue: lease lost")
	// ErrUniqueConflict indicates a conflicting reservation during a transition.
	ErrUniqueConflict = errors.New("queue: unique conflict")
	// ErrInvalidPage indicates a malformed or foreign ListOptions.After value.
	ErrInvalidPage = errors.New("queue: invalid page token")
	// ErrClosed indicates a stopped client.
	ErrClosed = errors.New("queue: client stopped")
	// ErrCancelRequested is the worker context cause after operator cancellation.
	ErrCancelRequested = errors.New("queue: cancellation requested")
)

// Cancel asks the queue to cancel a job when returned by a worker.
func Cancel(cause error) error { return &CancelError{Cause: cause} }

// CancelError marks a deliberate cancellation, optionally with an explanation.
type CancelError struct {
	// Cause is the optional underlying reason.
	Cause error
}

// Error includes the cancellation reason when provided.
func (e *CancelError) Error() string {
	if e.Cause == nil {
		return "queue: cancelled"
	}
	return "queue: cancelled: " + e.Cause.Error()
}

// Unwrap returns the cancellation reason.
func (e *CancelError) Unwrap() error { return e.Cause }

// Snooze schedules the same job again without charging an attempt.
// A non-positive delay is an ordinary worker error.
func Snooze(delay time.Duration) error {
	if delay <= 0 {
		return errors.New("queue: snooze delay must be positive")
	}
	return &SnoozeError{Delay: delay}
}

// SnoozeError requests another execution after a delay.
type SnoozeError struct {
	// Delay must be positive.
	Delay time.Duration
}

// Error reports the requested delay.
func (e *SnoozeError) Error() string { return fmt.Sprintf("queue: snooze for %s", e.Delay) }
