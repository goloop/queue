package queue

import (
	"context"
	"testing"
	"time"
	_ "time/tzdata"
)

func parseTime(t testing.TB, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestCron(t *testing.T) {
	for _, test := range []struct{ expr, zone, after, want string }{
		{"* * * * *", "", "2026-12-31T23:59:59.9Z", "2027-01-01T00:00:00Z"},
		{"*/15 9-17 * * MON-FRI", "", "2026-12-25T17:45:00Z", "2026-12-28T09:00:00Z"},
		{"0,30 4 1,5 MAR,MAY *", "", "2027-03-01T04:00:00Z", "2027-03-01T04:30:00Z"},
		{"7/20 9-14/2 * * 0,6", "", "2026-12-26T11:49:00Z", "2026-12-26T13:07:00Z"},
		{"0 0 * * 7", "", "2026-12-26T11:49:00Z", "2026-12-27T00:00:00Z"},
		{"0 0 * * sun", "", "2026-12-26T11:49:00Z", "2026-12-27T00:00:00Z"},
		{"0 0 15 * 1", "", "2026-12-14T00:00:00Z", "2026-12-15T00:00:00Z"},
		{"0 0 15 * 1", "", "2026-12-15T00:00:00Z", "2026-12-21T00:00:00Z"},
		{"0 0 29 FEB *", "", "2096-02-29T00:00:00Z", "2104-02-29T00:00:00Z"},
		{"0 0 31 feb MON", "", "2026-01-31T00:00:00Z", "2026-02-02T00:00:00Z"},
		{"30 2 * * *", "America/New_York", "2024-03-09T07:30:00Z", "2024-03-11T06:30:00Z"},
		{"30 1 * * *", "America/New_York", "2024-11-03T05:29:00Z", "2024-11-03T05:30:00Z"},
		{"30 1 * * *", "America/New_York", "2024-11-03T05:30:00Z", "2024-11-03T06:30:00Z"},
		{"0 0 * * *", "Asia/Kathmandu", "2026-10-31T11:00:00Z", "2026-10-31T18:15:00Z"},
		{"45 1 * * *", "Australia/Lord_Howe", "2024-04-06T14:45:00Z", "2024-04-06T15:15:00Z"},
	} {
		var loc *time.Location
		if test.zone != "" {
			var err error
			loc, err = time.LoadLocation(test.zone)
			if err != nil {
				t.Fatal(err)
			}
		}
		s, err := Cron(test.expr, loc)
		if err != nil {
			t.Fatal(err)
		}
		got := s.Next(parseTime(t, test.after))
		if !got.Equal(parseTime(t, test.want)) {
			t.Errorf("%q in %q after %s: got %v, want %s", test.expr, test.zone, test.after, got, test.want)
		}
		if loc == nil && got.Location() != time.UTC {
			t.Fatal("non-UTC default")
		}
	}
}

func TestInvalidCron(t *testing.T) {
	for _, s := range []string{"", "* * * *", "* * * * * *", "60 * * * *", "-1 * * * *", "* 24 * * *",
		"* * 0 * *", "* * * 13 *", "* * * 0 *", "* * * * 8", "0 0 30 2 *", "*/0 * * * *", "*/-1 * * * *",
		"* * 2-1 * *", "1,,2 * * * *", "1--3 * * * *", "1/2/3 * * * *", "* * * ABC *", "* * * * feb",
		"02:30 12 * * *", "++1 * * * *", "1, * * * *", "* * * jan-0 *", "* * * * 256", "* * * * -", "*/999999999999 * * * *"} {
		if _, err := Cron(s, nil); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
}

func FuzzCron(f *testing.F) {
	for _, expr := range []string{"* * * * *", "*/10 9-17 * jan-mar 1-5", "31 2 29 FEB *", "30 23 * * 7", "*/0 * * * *", "99 * * * *", ",", ""} {
		f.Add(expr, int64(1609459223))
	}
	f.Fuzz(func(t *testing.T, expr string, sec int64) {
		s, err := Cron(expr, nil)
		if err != nil {
			return
		}
		start := time.Unix(sec%4102444800, 123456789).UTC()
		next := s.Next(start)
		cron := s.(*cronSchedule)
		if !next.After(start) || next.Second() != 0 || next.Nanosecond() != 0 || !cron.matchesDate(next) ||
			!cron.hour.has(next.Hour()) || !cron.minute.has(next.Minute()) {
			t.Fatalf("bad next %v for %q", next, expr)
		}
		// Independently enumerate the first hour to catch skipped matches.
		until := start.Add(time.Hour)
		for x := start.Truncate(time.Minute).Add(time.Minute); x.Before(next) && x.Before(until); x = x.Add(time.Minute) {
			if cron.matchesDate(x) && cron.hour.has(x.Hour()) && cron.minute.has(x.Minute()) {
				t.Fatalf("skipped %v", x)
			}
		}
	})
}

type stuck struct{}

func (stuck) Next(after time.Time) time.Time { return after }

func TestIntervalAndCoalescing(t *testing.T) {
	for _, d := range []time.Duration{-time.Second, 0, 1, time.Microsecond + 1} {
		if _, err := Every(d); err == nil {
			t.Fatal(d)
		}
	}
	s, err := Every(7 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	first := parseTime(t, "2026-01-01T01:23:14Z")
	if got := s.Next(first); !got.Equal(first.Add(7 * time.Minute)) {
		t.Fatal(got)
	}
	for _, n := range []int{0, 1, 123456} {
		now := first.Add(time.Duration(n)*7*time.Minute + 3*time.Minute)
		got, err := nextDue(s, first, now)
		if err != nil || !got.Equal(now.Add(4*time.Minute)) {
			t.Fatal(got, err)
		}
	}
	if _, err := nextDue(stuck{}, time.Time{}, first); err == nil {
		t.Fatal("non-advancing schedule")
	}
	j := PeriodicJob{ID: "x", Schedule: s, Build: func(context.Context, time.Time) (Args, *InsertOptions, error) { return nil, nil, nil }}
	if validateSchedules([]PeriodicJob{j, j}) == nil {
		t.Fatal("duplicate schedule")
	}
}
