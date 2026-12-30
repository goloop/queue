package queue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Schedule returns the next due time strictly after a supplied instant.
// Implementations must be deterministic and safe for concurrent use.
type Schedule interface {
	// Next returns zero when no future run exists.
	Next(after time.Time) time.Time
}

// PeriodicJob describes a shared schedule. Each client registering an ID
// must use the same schedule and builder semantics.
type PeriodicJob struct {
	// ID identifies the durable schedule within the schema.
	ID string
	// Schedule supplies future due times.
	Schedule Schedule
	// RunOnStart requests one extra run per ownership epoch.
	RunOnStart bool
	// Build prepares an insertion for a due instant. Honor the context
	// deadline set by Config.BuildTimeout. A build can be repeated after
	// timeout, lease loss or transaction failure. Avoid side effects.
	Build func(context.Context, time.Time) (Args, *InsertOptions, error)
}

type intervalSchedule time.Duration

// Every returns a fixed-duration schedule anchored at first registration.
// The interval must be positive and expressible in whole microseconds.
func Every(interval time.Duration) (Schedule, error) {
	if interval <= 0 || interval%time.Microsecond != 0 {
		return nil, errors.New("queue: invalid interval")
	}
	return intervalSchedule(interval), nil
}

// Next advances by one interval.
func (s intervalSchedule) Next(after time.Time) time.Time { return after.Add(time.Duration(s)) }

// String identifies the interval for durable registration.
func (s intervalSchedule) String() string { return "every " + time.Duration(s).String() }

func validateSchedules(jobs []PeriodicJob) error {
	slices.SortFunc(jobs, func(a, b PeriodicJob) int {
		return cmp.Compare(a.ID, b.ID)
	})
	for i, j := range jobs {
		if !validName(j.ID) || isNil(j.Schedule) || j.Build == nil {
			return errors.New("queue: invalid periodic job")
		}
		if i > 0 && jobs[i-1].ID == j.ID {
			return fmt.Errorf("queue: duplicate periodic ID %q", j.ID)
		}
	}
	return nil
}

func (j PeriodicJob) spec() string {
	// Persist built-ins independently of their private Go type names.
	var spec string
	switch s := j.Schedule.(type) {
	case intervalSchedule:
		spec = s.String()
	case *cronSchedule:
		spec = s.String()
	case fmt.Stringer:
		spec = fmt.Sprintf("custom %T %s", s, s.String())
	default:
		spec = fmt.Sprintf("custom %T", s)
	}
	return fmt.Sprintf("v1 %s startup=%t", spec, j.RunOnStart)
}

// Registration also reads the schedule's definition. Both String and Next
// can belong to an application-supplied implementation.
func (c *Client) scheduleTick(j PeriodicJob, due, now time.Time) (next time.Time, spec string, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = c.panicError("schedule", v, "id", j.ID)
		}
	}()
	if due.IsZero() {
		spec = j.spec()
	}
	next, err = nextDue(j.Schedule, due, now)
	return next, spec, err
}

func nextDue(s Schedule, due, now time.Time) (time.Time, error) {
	var next time.Time
	if interval, ok := s.(intervalSchedule); ok && !due.IsZero() {
		// Keep the original phase even after missing many intervals.
		step := time.Duration(interval).Microseconds()
		delta := (now.UnixMicro() - due.UnixMicro()) % step
		next = now.Add(time.Duration(step-delta) * time.Microsecond)
	} else {
		next = s.Next(now)
	}
	next = next.UTC().Truncate(time.Microsecond)
	if next.IsZero() || !next.After(now) || next.Year() > 9999 {
		return time.Time{}, errors.New("queue: schedule must advance by at least one database tick")
	}
	return next, nil
}
