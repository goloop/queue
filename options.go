package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// UniqueOptions reserves one job per kind and chosen key components.
// A non-nil zero value reserves the kind across queues.
type UniqueOptions struct {
	// ByArgs includes the canonical JSON arguments in the key.
	ByArgs bool
	// Fields selects top-level JSON names in place of the full arguments.
	Fields []string
	// ByQueue adds the queue name to the key.
	ByQueue bool
	// Period partitions keys into UTC buckets anchored at the Unix epoch.
	Period time.Duration
	// States lists the states that hold a reservation. All active states
	// are required. The default also includes Completed.
	States []State
}

// ClearOptions removes inherited values that cannot be reset using a
// positive number or a non-empty name. Clearing precedes assignments.
type ClearOptions struct {
	// ScheduledAt returns to the insertion time.
	ScheduledAt bool
	// Timeout returns to worker or client policy.
	Timeout bool
	// Pending removes the activation requirement.
	Pending bool
	// Unique removes the reservation.
	Unique bool
}

// InsertOptions overrides client and argument defaults field by field.
type InsertOptions struct {
	// Queue selects a routing name, initially "default".
	Queue string
	// Priority selects a value from 1 (highest) to 4.
	Priority int
	// ScheduledAt sets the earliest execution time.
	ScheduledAt time.Time
	// MaxAttempts sets the total charged attempt budget.
	MaxAttempts int
	// Timeout overrides worker and client timeouts, rounded up to milliseconds.
	Timeout time.Duration
	// Pending requires explicit activation before claiming.
	Pending bool
	// Unique enables a reservation, replacing the inherited policy.
	Unique *UniqueOptions
	// Tags replaces all labels. Use an empty slice to clear them.
	Tags []string
	// Metadata replaces the JSON object. Use {} to clear it.
	Metadata json.RawMessage
	// Clear removes selected inherited settings.
	Clear ClearOptions
}

// InsertParams describes one item in an ordered batch.
type InsertParams struct {
	// Args supplies the job kind and payload.
	Args Args
	// Options overrides defaults for this item only.
	Options *InsertOptions
}

// InsertResult describes a successful insertion or an existing reservation.
type InsertResult struct {
	// Job is the newly inserted row or the existing winner.
	Job *JobRow
	// Duplicate is true when the reservation already existed.
	Duplicate bool
}

func (o InsertOptions) clone() InsertOptions {
	o.Tags = slices.Clone(o.Tags)
	o.Metadata = slices.Clone(o.Metadata)
	if o.Unique != nil {
		u := *o.Unique
		u.Fields = slices.Clone(u.Fields)
		u.States = slices.Clone(u.States)
		o.Unique = &u
	}
	return o
}

func (o *InsertOptions) merge(v InsertOptions) {
	if v.Clear.Pending {
		o.Pending = false
	}
	if v.Clear.ScheduledAt {
		o.ScheduledAt = time.Time{}
	}
	if v.Clear.Timeout {
		o.Timeout = 0
	}
	if v.Clear.Unique {
		o.Unique = nil
	}
	if v.Queue != "" {
		o.Queue = v.Queue
	}
	if v.Priority != 0 {
		o.Priority = v.Priority
	}
	if v.MaxAttempts != 0 {
		o.MaxAttempts = v.MaxAttempts
	}
	if !v.ScheduledAt.IsZero() {
		o.ScheduledAt = v.ScheduledAt
	}
	if v.Timeout != 0 {
		o.Timeout = v.Timeout
	}
	if v.Pending {
		o.Pending = true
	}
	if v.Unique != nil {
		o.Unique = v.Unique
	}
	if v.Tags != nil {
		o.Tags = v.Tags
	}
	if v.Metadata != nil {
		o.Metadata = v.Metadata
	}
}

func validText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func validName(s string) bool {
	return len(s) <= 255 && validText(s) && strings.TrimSpace(s) != ""
}

func (o InsertOptions) validate() error {
	switch {
	case !validName(o.Queue):
		return errors.New("queue: invalid queue name")
	case o.Priority < 1 || o.Priority > 4:
		return errors.New("queue: priority must be between 1 and 4")
	case o.MaxAttempts < 1 || o.MaxAttempts > math.MaxInt32:
		return errors.New("queue: invalid attempt limit")
	case o.Timeout < 0 || o.Timeout > (math.MaxInt64/time.Millisecond)*time.Millisecond:
		return errors.New("queue: invalid timeout")
	case !o.ScheduledAt.IsZero() && (o.ScheduledAt.UTC().Year() < 1 || o.ScheduledAt.UTC().Year() > 9999):
		return errors.New("queue: invalid scheduled time")
	case !json.Valid(o.Metadata) || !strings.HasPrefix(strings.TrimSpace(string(o.Metadata)), "{"):
		return errors.New("queue: metadata must be a JSON object")
	}
	for _, tag := range o.Tags {
		if !validText(tag) {
			return errors.New("queue: invalid tag")
		}
	}
	if o.Unique != nil {
		return o.Unique.validate()
	}
	return nil
}

func isNil(v any) bool {
	if v == nil {
		return true
	}
	switch reflect.ValueOf(v).Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflect.ValueOf(v).IsNil()
	}
	return false
}

// Producers can run without the worker registry, so check the same zero
// value that Register uses even when no local handler is available.
func argumentKind(t reflect.Type, value Args) (kind string, err error) {
	if t.Kind() == reflect.Interface {
		return "", errors.New("queue: argument type must be concrete")
	}
	zero := reflect.Zero(t)
	if t.Kind() == reflect.Pointer {
		zero = reflect.New(t.Elem())
	}
	defer func() {
		if recover() != nil {
			kind, err = "", errors.New("queue: panic reading kind")
		}
	}()
	kind = zero.Interface().(Args).Kind()
	if !validName(kind) || value != nil && value.Kind() != kind {
		return "", errors.New("queue: invalid or unstable kind")
	}
	return kind, nil
}

type preparedJob struct {
	kind     string
	args     []byte
	opts     InsertOptions
	identity *uniqueIdentity
}

func (c *Client) prepare(p InsertParams) (preparedJob, error) {
	var j preparedJob
	if isNil(p.Args) {
		return j, errors.New("queue: nil arguments")
	}
	kind, err := argumentKind(reflect.TypeOf(p.Args), p.Args)
	if err != nil {
		return j, err
	}
	j.kind = kind
	if v, ok := p.Args.(ArgsValidator); ok {
		if err := v.Validate(); err != nil {
			return j, fmt.Errorf("queue: validate %s: %w", j.kind, err)
		}
	}
	j.opts = c.cfg.Defaults
	if a, ok := p.Args.(ArgsWithDefaults); ok {
		j.opts.merge(a.InsertOptions())
	}
	if p.Options != nil {
		j.opts.merge(*p.Options)
	}
	if err := j.opts.validate(); err != nil {
		return j, err
	}
	data, err := json.Marshal(p.Args)
	if err != nil {
		return j, fmt.Errorf("queue: encode %s: %w", j.kind, err)
	}
	if string(data) == "null" {
		return j, errors.New("queue: null arguments")
	}
	j.args = data
	if j.opts.Unique != nil {
		j.identity, err = makeIdentity(j.kind, j.opts.Queue, data, *j.opts.Unique)
		if err != nil {
			return j, err
		}
	}
	return j, nil
}

func (j preparedJob) initial(now time.Time) (State, time.Time) {
	at := j.opts.ScheduledAt.UTC().Truncate(time.Microsecond)
	if at.IsZero() {
		at = now
	}
	if j.opts.Pending {
		return Pending, at
	}
	if at.After(now) {
		return Scheduled, at
	}
	return Available, at
}
