package queue

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTextParameters(t *testing.T) {
	names := []string{"", "NULL", "null", "{\"a,b\"}", "\\", "Привіт 🌻", "a\nb"}
	if got, want := textArray(names), `{"","NULL","null","{\"a,b\"}","\\","Привіт 🌻","a
b"}`; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if got := string(appendKey(nil, []byte{0, 1, 10, 92, 255})); got != `"\\x00010a5cff"` {
		t.Fatal(got)
	}
	if string(appendKey(nil, nil)) != "NULL" || textArray([]string{}) != "{}" {
		t.Fatal("empty values")
	}
	if got := reservationStates(&UniqueOptions{}); got != "{pending,available,scheduled,running,retryable,completed}" {
		t.Fatal(got)
	}
	if got := timeoutMillis(time.Millisecond + time.Nanosecond); got != 2 {
		t.Fatal(got)
	}
}

func TestBatchPlan(t *testing.T) {
	c := unitClient(t, Config{})
	u := &UniqueOptions{ByArgs: true, Period: time.Minute}
	due := time.Unix(-1, 999999999)
	o := &InsertOptions{Unique: u, ScheduledAt: due, Tags: []string{`"a"`, "b,c", "NULL"}}
	jobs, err := c.prepareBatch([]InsertParams{{Args: sample{4}, Options: o}, {Args: sample{5}, Options: o}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := planInsert(context.Background(), nil, jobs, false)
	if err != nil {
		t.Fatal(err)
	}
	if b.now != nil || !b.rows[0].until.Equal(time.Unix(0, 0)) || bytes.Equal(b.rows[0].key, b.rows[1].key) {
		t.Fatal("explicit bucket")
	}
	n, a := b.pack(b.rows, "channel")
	if n != 2 || len(a) != 17 || a[16] != "channel" || a[15] != nil || a[14] != reservationStates(u) || a[13] != nil || a[12] != nil {
		t.Fatal(n, a)
	}
	if a[9] != "{1969-12-31T23:59:59.999999Z,1969-12-31T23:59:59.999999Z}" || a[11] != "{1970-01-01T00:00:00Z,1970-01-01T00:00:00Z}" {
		t.Fatal(a)
	}
	if a[4] != `{"{\"\\\"a\\\"\",\"b,c\",\"NULL\"}","{\"\\\"a\\\"\",\"b,c\",\"NULL\"}"}` {
		t.Fatal(a[4])
	}
	b.rows[0].states = "{}"
	b.rows[0].id, b.rows[1].id = 23, 45
	b.count = 1
	_, a = b.pack(b.rows, "channel")
	if len(a) != 16 || a[14] != nil || a[13] != `{"{}","{pending,available,scheduled,running,retryable,completed}"}` || a[12] != "{23,45}" {
		t.Fatal(a)
	}
}

func TestChunkBounds(t *testing.T) {
	j := preparedJob{kind: "t", args: []byte("{}"), opts: InsertOptions{Queue: "default", Priority: 1, MaxAttempts: 1, Metadata: []byte("{}")}}
	rows := make([]insertRow, chunkRows+1)
	for i := range rows {
		rows[i] = insertRow{job: &j, position: i, states: "{}"}
	}
	now := time.Unix(1700000000, 0)
	b := insertion{now: &now}
	if n, _ := b.pack(rows, "wake"); n != chunkRows {
		t.Fatal(n)
	}
	size := func(a []any) int {
		total := 0
		for _, v := range a {
			if v != nil {
				total += len(v.(string))
			}
		}
		return total
	}
	// Set the last tag so the encoded pair fits exactly. One extra
	// backslash expands at both levels of the nested tags parameter.
	last := j
	last.opts.Tags = []string{""}
	rows[1].job = &last
	_, args := b.pack(rows[:2], "wake")
	last.opts.Tags[0] = strings.Repeat("a", chunkBytes-size(args))
	n, a := b.pack(rows[:2], "wake")
	if n != 2 || size(a) != chunkBytes {
		t.Fatal(n, size(a))
	}
	last.opts.Tags[0] += `\`
	n, a = b.pack(rows[:2], "wake")
	if n != 1 || size(a) >= chunkBytes || a[0] != `{"t"}` {
		t.Fatal(n, size(a), a[0])
	}
	last.opts.Tags[0] = strings.Repeat(`\`, chunkBytes/3)
	n, a = b.pack(rows[1:3], "wake")
	if n != 1 || size(a) <= chunkBytes {
		t.Fatal(n, size(a))
	}
}

func TestReservationOrder(t *testing.T) {
	a, b := &preparedJob{kind: "z"}, &preparedJob{kind: "ä"}
	rows := []insertRow{{job: b, key: []byte{0}}, {job: a, key: []byte{8}}, {job: a, key: []byte{1}}, {job: a, key: []byte{8}}, {job: a}}
	for i := range rows {
		rows[i].position = i
	}
	sortReservations(rows)
	var positions []int
	for _, r := range rows {
		positions = append(positions, r.position)
	}
	if !slices.Equal(positions, []int{4, 2, 1, 3, 0}) {
		t.Fatal(positions)
	}
}

func TestInsertedTimeLocation(t *testing.T) {
	zone := time.FixedZone("local", 2*3600)
	now := time.Unix(1234, 0).In(zone)
	due := now.UTC().Add(time.Hour)
	end := due.Add(time.Hour)
	r := insertRow{job: &preparedJob{opts: InsertOptions{ScheduledAt: due}}, until: &end}
	var j JobRow
	r.complete(&j, now)
	if j.CreatedAt != now || j.ScheduledAt != due.In(zone) || j.UniqueUntil == nil || *j.UniqueUntil != end.In(zone) {
		t.Fatal("inconsistent snapshot", j)
	}
	if end.Location() != time.UTC {
		t.Fatal("changed bucket end")
	}
}

func TestCountValidation(t *testing.T) {
	c := unitClient(t, Config{})
	ctx := context.Background()
	if n, err := c.InsertManyCount(ctx, nil); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := c.InsertManyCountTx(ctx, nil, nil); n != 0 || !errors.Is(err, errNilTx) {
		t.Fatal(n, err)
	}
	if n, err := c.InsertManyCount(ctx, []InsertParams{{Args: sample{1}}, {Args: sample{-1}}}); n != 0 || err == nil {
		t.Fatal(n, err)
	}
}
