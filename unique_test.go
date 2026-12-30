package queue

import (
	"bytes"
	"encoding/hex"
	"slices"
	"testing"
	"time"
)

func digestFor(t *testing.T, kind, name, data string, o UniqueOptions, at time.Time) string {
	t.Helper()
	key, err := makeIdentity(kind, name, []byte(data), o)
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := key.digest(at)
	if err != nil || len(b) != 32 {
		t.Fatal(b, err)
	}
	return hex.EncodeToString(b)
}

func TestCanonicalKey(t *testing.T) {
	at := time.Unix(1, 0)
	args := UniqueOptions{ByArgs: true}
	baseline := digestFor(t, "kind", "main", `{"b":{"y":[true,-1,0,"é"]},"a":100}`, args, at)
	equivalent := digestFor(t, "kind", "other", `{"a":1.000e2,"b":{"y":[true,-0.0010e+3,-0.0,"\u00e9"]}}`, args, at.Add(time.Hour))
	if baseline != equivalent {
		t.Fatal(baseline, equivalent)
	}
	// Pin the envelope and numeric normalization across code changes.
	const golden = "d463be4304b7f55e90658b9c8692e2b1b95cdeaa1d88237b703b698517f56828"
	if baseline != golden {
		t.Errorf("digest = %s", baseline)
	}
	a := digestFor(t, "kind", "a", `{"id":9007199254740992}`, args, at)
	b := digestFor(t, "kind", "a", `{"id":9007199254740993}`, args, at)
	if a == b {
		t.Fatal("large identifiers rounded")
	}
	unambiguous := []string{
		digestFor(t, "abc", "d", `{}`, UniqueOptions{ByQueue: true}, at),
		digestFor(t, "ab", "cd", `{}`, UniqueOptions{ByQueue: true}, at),
		digestFor(t, "ab", "cd", `{}`, UniqueOptions{}, at),
		digestFor(t, "ab", "cd", `{}`, args, at),
		digestFor(t, "ab", "cd", `{"id":1}`, args, at),
		digestFor(t, "ab", "cd", `{"id":1}`, UniqueOptions{Fields: []string{"id"}}, at),
	}
	slices.Sort(unambiguous)
	if len(slices.Compact(unambiguous)) != len(unambiguous) {
		t.Fatal(unambiguous)
	}
}

func TestFieldsAndBuckets(t *testing.T) {
	o := UniqueOptions{Fields: []string{"x", "y"}, Period: 7 * time.Minute, ByQueue: true}
	data := `{"x":null,"y":3,"z":4}`
	key, err := makeIdentity("task", "a", []byte(data), o)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(-1, 0)
	a, end, err := key.digest(now)
	if err != nil || !end.Equal(time.Unix(0, 0)) {
		t.Fatal(end, err)
	}
	b, _, _ := key.digest(now.Add(time.Second))
	if bytes.Equal(a, b) {
		t.Fatal("pre-epoch bucket")
	}
	o.Fields = []string{"y", "x"}
	if same := digestFor(t, "task", "a", `{"x":null,"y":3,"z":99}`, o, now.In(time.FixedZone("west", -7200))); same != hex.EncodeToString(a) {
		t.Fatal(same)
	}
	if _, err := makeIdentity("task", "a", []byte(`{"x":null}`), o); err == nil {
		t.Fatal("missing field")
	}
	if _, err := makeIdentity("task", "a", []byte(`["x","y"]`), o); err == nil {
		t.Fatal("array accepted for fields")
	}
	if _, err := makeIdentity("task", "a", []byte(`1e9999999999999999`), UniqueOptions{ByArgs: true}); err == nil {
		t.Fatal("exponent out of bounds")
	}
}

func TestUniquePolicy(t *testing.T) {
	for _, o := range []UniqueOptions{
		{Period: -1}, {Period: time.Nanosecond}, {Fields: []string{"foo", "foo"}}, {Fields: []string{""}},
		{States: []State{Running}}, {States: append(slices.Clone(activeStates), State("mystery"))},
		{States: append(slices.Clone(activeStates), Running)},
	} {
		if o.validate() == nil {
			t.Fatal(o)
		}
	}
	for _, o := range []UniqueOptions{{}, {States: activeStates}, {States: allStates}, {Period: time.Microsecond}} {
		if err := o.validate(); err != nil {
			t.Fatal(err)
		}
	}
}
