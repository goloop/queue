// Package queue stores typed jobs in PostgreSQL and runs workers with
// renewable leases. InsertTx and InsertManyTx use the transaction that owns
// the application change. Workers must tolerate repeated external effects.
package queue

import (
	"encoding/json"
	"time"
)

// Args identifies a JSON job payload. Kind must be stable for a zero value
// and across releases that consume the same stored representation.
type Args interface {
	// Kind returns the stored job type.
	Kind() string
}

// ArgsWithDefaults supplies insertion defaults specific to a payload.
type ArgsWithDefaults interface {
	Args
	// InsertOptions returns options applied before per-call options.
	InsertOptions() InsertOptions
}

// ArgsValidator optionally validates arguments before insertion and execution.
type ArgsValidator interface {
	// Validate returns an error when the payload is invalid.
	Validate() error
}

// State is the current durable state of a job.
type State string

const (
	// Pending waits for explicit activation.
	Pending State = "pending"
	// Available can be claimed by a matching worker.
	Available State = "available"
	// Scheduled waits for a future time, including after a snooze.
	Scheduled State = "scheduled"
	// Running has a worker, a generation and a lease.
	Running State = "running"
	// Retryable waits for another attempt after a failure.
	Retryable State = "retryable"
	// Completed records a successful attempt.
	Completed State = "completed"
	// Cancelled records cancellation by an operator or worker.
	Cancelled State = "cancelled"
	// Discarded records exhaustion of the attempt budget.
	Discarded State = "discarded"
)

var activeStates = []State{Pending, Available, Scheduled, Running, Retryable}
var allStates = []State{Pending, Available, Scheduled, Running, Retryable, Completed, Cancelled, Discarded}

func (s State) terminal() bool { return s == Completed || s == Cancelled || s == Discarded }

// JobRow is a snapshot. The database stores instants at microsecond precision.
type JobRow struct {
	// ID is the stable identity within this schema.
	ID int64
	// Kind identifies the registered argument type.
	Kind string
	// Queue is the routing name.
	Queue string
	// State is the durable job state.
	State State
	// Priority ranges from 1 (first) to 4 (last).
	Priority int
	// Attempt includes the current claim. A hand-back or snooze refunds it.
	Attempt int
	// MaxAttempts is the total attempt budget.
	MaxAttempts int
	// Generation increments on every claim, even after snoozing.
	Generation int64
	// Snoozes counts attempts refunded by snoozing.
	Snoozes int
	// Timeout is the stored override, or zero to use worker or client policy.
	Timeout time.Duration
	// CreatedAt is the insertion instant.
	CreatedAt time.Time
	// ScheduledAt is the earliest time for the next claim.
	ScheduledAt time.Time
	// AttemptedAt is the last claim time, if any.
	AttemptedAt *time.Time
	// FinalizedAt records the transition into a terminal state.
	FinalizedAt *time.Time
	// CancelRequestedAt records a persisted cancellation request.
	CancelRequestedAt *time.Time
	// WorkerID identifies the owner of the current claim.
	WorkerID string
	// LeaseUntil is the current claim's exclusive expiry time.
	LeaseUntil *time.Time
	// HeartbeatAt is the current claim's last renewal or start time.
	HeartbeatAt *time.Time
	// UniqueUntil is the end of the original uniqueness bucket.
	UniqueUntil *time.Time
	// RedactedAt marks a reservation whose payload has been erased.
	RedactedAt *time.Time
	// EncodedArgs holds the stored JSON arguments.
	EncodedArgs json.RawMessage
	// Metadata holds application-supplied JSON.
	Metadata json.RawMessage
	// Tags holds the ordered labels supplied at insertion.
	Tags []string
	// Errors lists attempt errors in generation order.
	Errors []AttemptError
}

// AttemptError is an error recorded in the SQL attempt history.
type AttemptError struct {
	// Attempt is the number reserved at claim time, even if later refunded.
	Attempt int
	// At is the instant the attempt ended.
	At time.Time
	// Error is the stored error message.
	Error string
}

// Job presents a job snapshot and its decoded arguments to a worker.
type Job[T Args] struct {
	// JobRow contains the claim details.
	*JobRow
	// Args is a decoded copy of the payload.
	Args T
}

// QueueInfo describes a stored queue. A recent heartbeat indicates worker
// activity, irrespective of when the queue was created.
type QueueInfo struct {
	// Name is the routing name.
	Name string
	// CreatedAt is the first registration or insertion time.
	CreatedAt time.Time
	// UpdatedAt records the latest control change.
	UpdatedAt time.Time
	// PausedAt is set while claiming is paused.
	PausedAt *time.Time
	// HeartbeatAt is the last worker presence signal for this queue.
	HeartbeatAt *time.Time
	// Metadata holds queue-specific JSON.
	Metadata json.RawMessage
}
