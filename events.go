package queue

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

// EventKind names a local, committed change.
type EventKind string

const (
	// EventInserted reports a new job inserted by this client.
	EventInserted EventKind = "inserted"
	// EventStarted reports dispatch to the worker's Work method.
	EventStarted EventKind = "started"
	// EventCompleted reports a successful attempt.
	EventCompleted EventKind = "completed"
	// EventFailed reports a failure that will be retried.
	EventFailed EventKind = "failed"
	// EventCancelled reports a cancellation.
	EventCancelled EventKind = "cancelled"
	// EventDiscarded reports a failure with no remaining attempts.
	EventDiscarded EventKind = "discarded"
	// EventSnoozed reports a deferred execution with its attempt refunded.
	EventSnoozed EventKind = "snoozed"
	// EventRescued reports the recovery of an expired lease.
	EventRescued EventKind = "rescued"
)

// Event is a best-effort observation by one client.
type Event struct {
	// Kind identifies the observed change.
	Kind EventKind
	// Job is a private snapshot for this subscriber.
	Job *JobRow
	// At is the local time of publication in UTC.
	At time.Time
	// Dropped counts matching events missed since the previous delivery.
	Dropped uint64
}

type subscription struct {
	ch      chan Event
	kinds   []EventKind
	dropped uint64
	stop    func() bool
}

type eventBus struct {
	mu     sync.Mutex
	subs   map[*subscription]struct{}
	closed bool
}

// Subscribe streams local events until ctx ends or the client stops. An
// empty filter selects all kinds. Slow subscribers can miss events. Caller-
// owned transactions have no commit callback and emit no insertion events.
func (c *Client) Subscribe(ctx context.Context, kinds ...EventKind) (<-chan Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for _, k := range kinds {
		switch k {
		case EventInserted, EventStarted, EventCompleted, EventFailed, EventCancelled, EventDiscarded, EventSnoozed, EventRescued:
		default:
			return nil, errors.New("queue: invalid event kind")
		}
	}
	b := &c.events
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	if b.subs == nil {
		b.subs = make(map[*subscription]struct{})
	}
	s := &subscription{ch: make(chan Event, 64), kinds: slices.Clone(kinds)}
	b.subs[s] = struct{}{}
	s.stop = context.AfterFunc(ctx, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if _, ok := b.subs[s]; ok {
			delete(b.subs, s)
			close(s.ch)
		}
	})
	return s.ch, nil
}

func (b *eventBus) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	for s := range b.subs {
		s.stop()
		close(s.ch)
	}
	b.subs = nil
}

func (c *Client) publish(kind EventKind, j *JobRow) {
	b := &c.events
	b.mu.Lock()
	defer b.mu.Unlock()
	for s := range b.subs {
		if len(s.kinds) > 0 && !slices.Contains(s.kinds, kind) {
			continue
		}
		if len(s.ch) == cap(s.ch) {
			s.dropped++
			continue
		}
		s.ch <- Event{Kind: kind, Job: j.clone(), At: time.Now().UTC(), Dropped: s.dropped}
		s.dropped = 0
	}
}

func (c *Client) inserted(results []InsertResult) {
	for _, r := range results {
		if !r.Duplicate {
			c.publish(EventInserted, r.Job)
		}
	}
	c.wake()
}
