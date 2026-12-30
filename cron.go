package queue

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type cronSchedule struct {
	expression                        string
	location                          *time.Location
	minute, hour, day, month, weekday mask
	bothRestricted                    bool
}

type mask uint64

func (m mask) has(n int) bool { return m&(1<<n) != 0 }

var months = []string{"JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}
var weekdays = []string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}

// Cron parses minute, hour, day of month, month and weekday. It supports
// wildcards, lists, ranges and steps. A nil location means UTC. Missing wall
// minutes are skipped and repeated wall minutes have two distinct instants.
func Cron(expression string, location *time.Location) (Schedule, error) {
	if len(expression) > 1024 {
		return nil, errors.New("queue: cron expression too long")
	}
	fields := strings.Fields(strings.ToUpper(expression))
	if len(fields) != 5 {
		return nil, errors.New("queue: cron requires five fields")
	}
	if location == nil {
		location = time.UTC
	}
	s := &cronSchedule{location: location, expression: strings.Join(fields, " ")}
	limits := []struct {
		dest      *mask
		low, high int
		names     []string
	}{
		{&s.minute, 0, 59, nil}, {&s.hour, 0, 23, nil}, {&s.day, 1, 31, nil},
		{&s.month, 1, 12, months}, {&s.weekday, 0, 7, weekdays},
	}
	for i, l := range limits {
		m, err := parseField(fields[i], l.low, l.high, l.names)
		if err != nil {
			return nil, fmt.Errorf("queue: cron field %d: %w", i+1, err)
		}
		*l.dest = m
	}
	if s.weekday.has(7) {
		s.weekday |= 1
	}
	s.bothRestricted = !strings.HasPrefix(fields[2], "*") && !strings.HasPrefix(fields[4], "*")
	if !s.bothRestricted && !s.possibleDate() {
		return nil, errors.New("queue: impossible cron date")
	}
	return s, nil
}

func parseField(field string, lo, hi int, names []string) (mask, error) {
	var result mask
	for _, part := range strings.Split(field, ",") {
		span, stepText, stepped := strings.Cut(part, "/")
		step := 1
		if stepped {
			step = fieldNumber(stepText, 0, nil)
			if step < 1 || step > hi-lo+1 {
				return 0, errors.New("invalid step")
			}
		}
		start, end := lo, hi
		if span != "*" {
			left, right, ranged := strings.Cut(span, "-")
			start = fieldNumber(left, lo, names)
			if ranged {
				end = fieldNumber(right, lo, names)
			} else if !stepped {
				end = start
			}
		}
		if start < lo || end > hi || end < start {
			return 0, errors.New("invalid range or value")
		}
		for n := start; n <= end; n += step {
			result |= 1 << n
		}
	}
	return result, nil
}

func fieldNumber(s string, lo int, names []string) int {
	for i, n := range names {
		if s == n {
			return lo + i
		}
	}
	if s == "" || strings.Trim(s, "0123456789") != "" {
		return -1
	}
	n, err := strconv.ParseUint(s, 10, 8)
	if err != nil {
		return -1
	}
	return int(n)
}

// A leap year contains every possible month/day pair.
func (s *cronSchedule) possibleDate() bool {
	for month := 1; month <= 12; month++ {
		if !s.month.has(month) {
			continue
		}
		last := time.Date(2000, time.Month(month+1), 0, 0, 0, 0, 0, time.UTC).Day()
		for d := 1; d <= last; d++ {
			if s.day.has(d) {
				return true
			}
		}
	}
	return false
}

func (s *cronSchedule) matchesDate(t time.Time) bool {
	if !s.month.has(int(t.Month())) {
		return false
	}
	day, weekday := s.day.has(t.Day()), s.weekday.has(int(t.Weekday()))
	if s.bothRestricted {
		return day || weekday
	}
	return day && weekday
}

// String returns the normalized expression and time zone for durable registration.
func (s *cronSchedule) String() string { return "cron " + s.expression + " " + s.location.String() }

// Next finds the first matching instant strictly after the argument.
func (s *cronSchedule) Next(after time.Time) time.Time {
	t := after.In(s.location)
	t = t.Add(time.Minute - time.Duration(t.Second())*time.Second - time.Duration(t.Nanosecond()))
	// Even across a non-leap century two leap days are only eight years
	// apart. Step through real instants across offset changes, including
	// backwards changes that repeat part of a day.
	limit := t.AddDate(9, 0, 0)
	for t.Before(limit) {
		date := s.matchesDate(t)
		if date && s.hour.has(t.Hour()) && s.minute.has(t.Minute()) {
			return t
		}

		minutes := 1
		if !date {
			minutes = (24-t.Hour())*60 - t.Minute()
		} else if !s.hour.has(t.Hour()) {
			minutes = 60 - t.Minute()
		}
		next := t.Add(time.Duration(minutes) * time.Minute)
		if _, end := t.ZoneBounds(); !end.IsZero() && end.Before(next) && end.After(t) {
			next = end
			if next.Second() != 0 {
				next = next.Add(time.Duration(60-next.Second()) * time.Second)
			}
		}
		t = next
	}
	return time.Time{}
}
