package queue

import (
	"errors"
	"strings"
	"testing"
)

func TestSchemaValidationAndSQL(t *testing.T) {
	for _, s := range []string{"x.y", "1name", `danger";--`, "n\x00x", "x y", "pg_temp", "PG_CATALOG", "information_schema", strings.Repeat("x", 64)} {
		if _, err := schemaName(s); err == nil {
			t.Fatal(s)
		}
	}
	for _, s := range []string{"", "Queue2", "_private", "order", strings.Repeat("x", 63)} {
		if _, err := schemaName(s); err != nil {
			t.Fatal(err)
		}
	}
	if got := inSchema(`a"b`, `@schema@.jobs`); got != `"a""b".jobs` {
		t.Fatal(got)
	}
	statements := []string{bootstrap, insertSQL, selectJob, claimSQL, heartbeatSQL, finishSQL, leaseTaskSQL, dueSQL, rescueSQL, cleanupSQL, ownScheduleSQL}
	files, err := migrations.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		b, err := migrations.ReadFile("migrations/" + f.Name())
		if err != nil {
			t.Fatal(err)
		}
		statements = append(statements, string(b))
	}
	for _, q := range statements {
		sql := inSchema("Order", q)
		if !strings.Contains(sql, `"Order".`) || strings.Contains(sql, "@schema@") {
			t.Fatal(sql)
		}
	}
	if !strings.Contains(insertSQL, "ON CONFLICT (kind, unique_key) WHERE "+holdsKey+" DO NOTHING") {
		t.Fatal("missing index inference")
	}
	if !strings.Contains(claimSQL, "FOR UPDATE OF j SKIP LOCKED") || !strings.Contains(claimSQL, "j.priority,j.scheduled_at,j.id") {
		t.Fatal("invalid claim ordering or locking")
	}
	for _, q := range []string{heartbeatSQL, finishSQL} {
		for _, clause := range []string{"id=$1", "generation=$2", "worker_id=$3", "state='running'", "lease_until>clock_timestamp()"} {
			if !strings.Contains(q, clause) {
				t.Fatal("missing claim guard", clause)
			}
		}
	}
	for _, q := range []string{dueSQL, rescueSQL, cleanupSQL} {
		if !strings.Contains(q, "FOR UPDATE SKIP LOCKED") || !strings.Contains(q, "LIMIT $") {
			t.Fatal("unbounded maintenance")
		}
	}
}

func TestListSQL(t *testing.T) {
	c := unitClient(t, Config{})
	o := ListOptions{}
	q, args, err := c.listSQL(&o)
	if err != nil || !strings.HasSuffix(q, "ORDER BY j.id DESC LIMIT $1") || len(args) != 1 || args[0] != 101 {
		t.Fatal(q, args, err)
	}
	const name = `name'); SELECT 'unsafe`
	o = ListOptions{Kinds: []string{name}, Queues: []string{"q"}, States: []State{Running}, Limit: 9, Order: OrderIDAsc}
	o.After = c.pageToken(o, 73)
	q, args, err = c.listSQL(&o)
	if err != nil || strings.Contains(q, name) || len(args) != 5 || args[3] != int64(73) || args[4] != 10 || !strings.HasSuffix(q, "j.id > $4 ORDER BY j.id ASC LIMIT $5") {
		t.Fatal(q, args, err)
	}
	o.Limit = 20
	if _, _, err = c.listSQL(&o); err != nil {
		t.Fatal(err)
	}
	o.Kinds = []string{"another"}
	if _, _, err := c.listSQL(&o); err == nil {
		t.Fatal("accepted mismatched token")
	}
	for _, invalid := range []ListOptions{{After: "x"}, {Order: "bogus"}, {Limit: -1}, {Limit: 1001}, {Kinds: []string{""}}, {States: []State{"unknown"}}} {
		if _, _, err := c.listSQL(&invalid); err == nil {
			t.Fatal(invalid)
		}
	}
}

type result int64

func (r result) LastInsertId() (int64, error) { return 0, nil }
func (r result) RowsAffected() (int64, error) { return int64(r), nil }

func TestRequireOne(t *testing.T) {
	if requireOne(result(1)) != nil || !errors.Is(requireOne(result(0)), ErrLeaseLost) || !errors.Is(requireOne(result(2)), ErrLeaseLost) {
		t.Fatal("unsafe count")
	}
}
