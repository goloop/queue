package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

type sample struct {
	Value int `json:"value"`
}

func (sample) Kind() string { return "sample" }
func (s sample) Validate() error {
	if s.Value < 0 {
		return errors.New("negative")
	}
	return nil
}

type customized struct{ sample }

func (customized) InsertOptions() InsertOptions {
	return InsertOptions{Queue: "argument", MaxAttempts: 4, Timeout: time.Hour, Pending: true,
		ScheduledAt: time.Unix(2222, 0), Tags: []string{"from-args"}, Unique: &UniqueOptions{ByArgs: true}}
}

type badKind struct{}

func (badKind) Kind() string { return "" }

type badPayload struct{ C chan int }

func (badPayload) Kind() string { return "bad" }

type nullPayload struct{}

func (nullPayload) Kind() string                 { return "null" }
func (nullPayload) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

func unitClient(t testing.TB, cfg Config) *Client {
	t.Helper()
	c, err := NewClient(new(sql.DB), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestDefaultsAndClearing(t *testing.T) {
	cfg := Config{MaxAttempts: 7, Defaults: InsertOptions{Queue: "client", Priority: 3, Tags: []string{"old"},
		Metadata: json.RawMessage(`{"source":1}`), Unique: &UniqueOptions{Fields: []string{"value"}}}}
	c := unitClient(t, cfg)
	cfg.Defaults.Unique.Fields[0] = "missing"
	cfg.Defaults.Metadata[0] = ' '
	cfg.Defaults.Tags[0] = "changed"
	base, err := c.prepare(InsertParams{Args: sample{3}})
	if err != nil || base.opts.MaxAttempts != 7 || base.opts.Queue != "client" || base.opts.Tags[0] != "old" || base.identity.Mode != "fields" {
		t.Fatal(base, err)
	}
	args := customized{sample{3}}
	middle, err := c.prepare(InsertParams{Args: args})
	if err != nil || middle.opts.MaxAttempts != 4 || middle.opts.Priority != 3 || middle.opts.Queue != "argument" || middle.opts.Timeout != time.Hour || middle.identity.Mode != "all" {
		t.Fatal(middle, err)
	}
	at := time.Unix(1000, 0).UTC()
	if s, _ := middle.initial(at); s != Pending {
		t.Fatal(s)
	}
	explicit := &InsertOptions{Queue: "explicit", Priority: 1, MaxAttempts: 1, Tags: []string{}, Metadata: []byte("{}"),
		Clear: ClearOptions{Pending: true, Timeout: true, ScheduledAt: true, Unique: true}}
	j, err := c.prepare(InsertParams{Args: args, Options: explicit})
	if err != nil || j.opts.Queue != "explicit" || j.opts.Priority != 1 || j.opts.MaxAttempts != 1 || j.opts.Timeout != 0 ||
		j.identity != nil || len(j.opts.Tags) != 0 || string(j.opts.Metadata) != "{}" {
		t.Fatal(j, err)
	}
	if s, when := j.initial(at); s != Available || !when.Equal(at) {
		t.Fatal(s, when)
	}
	explicit.ScheduledAt = at.Add(time.Hour)
	j, err = c.prepare(InsertParams{Args: args, Options: explicit})
	if err != nil {
		t.Fatal(err)
	}
	if s, when := j.initial(at); s != Scheduled || !when.Equal(explicit.ScheduledAt) {
		t.Fatal(s, when)
	}
	if s, _ := j.initial(explicit.ScheduledAt); s != Available {
		t.Fatal(s)
	}
}

func TestValidationBeforeStorage(t *testing.T) {
	c := unitClient(t, Config{})
	if c.cfg.Defaults.Queue != "default" || c.cfg.Defaults.Priority != 1 || c.cfg.MaxAttempts != 25 ||
		c.cfg.Schema != "queue" || c.cfg.JobTimeout != time.Minute || c.cfg.LeaseDuration != 30*time.Second ||
		c.cfg.BuildTimeout != c.cfg.LeaseDuration || c.cfg.Heartbeat != 10*time.Second ||
		c.cfg.PollInterval != time.Second || c.cfg.ClientID == "" {
		t.Fatal(c.cfg)
	}
	for _, args := range []Args{nil, (*sample)(nil), badKind{}, badPayload{}, nullPayload{}, sample{-1}} {
		if _, err := c.prepare(InsertParams{Args: args}); err == nil {
			t.Fatalf("accepted %T", args)
		}
	}
	for _, opts := range []InsertOptions{
		{Queue: "   "}, {Queue: "\x00"}, {Queue: strings.Repeat("a", 256)}, {Priority: -1}, {Priority: 5},
		{MaxAttempts: -1}, {Timeout: -1}, {Timeout: math.MaxInt64},
		{ScheduledAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Metadata: []byte("bad")}, {Metadata: []byte("null")}, {Metadata: []byte("[]")},
		{Tags: []string{"\x00"}}, {Unique: &UniqueOptions{Fields: []string{"missing"}}},
	} {
		if _, err := c.prepare(InsertParams{Args: sample{}, Options: &opts}); err == nil {
			t.Fatal(opts)
		}
	}
	if _, err := c.InsertMany(context.Background(), []InsertParams{{Args: sample{}}, {Args: sample{-1}}}); err == nil {
		t.Fatal("invalid batch accepted")
	}
	if _, err := c.InsertTx(context.Background(), nil, sample{}, nil); !errors.Is(err, errNilTx) {
		t.Fatal(err)
	}
	if _, err := c.InsertMany(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := NewClient(nil, Config{}); err == nil {
		t.Fatal("nil database")
	}
	for _, cfg := range []Config{
		{Schema: "x.y"}, {ClientID: " "}, {NotifyChannel: "unsafe\""},
		{MaxAttempts: -1}, {Heartbeat: -1}, {Heartbeat: time.Second, LeaseDuration: time.Second},
		{LeaseDuration: 1}, {PollInterval: -1}, {JobTimeout: -1}, {BuildTimeout: -1}, {Retention: Retention{Completed: -1}},
		{Queues: map[string]QueueConfig{"default": {}}}, {Defaults: InsertOptions{Priority: 6}},
		{Periodic: []PeriodicJob{{ID: "empty"}}},
	} {
		if _, err := NewClient(new(sql.DB), cfg); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
}

type listener struct{}

func (listener) Listen(context.Context, string, func()) error { return nil }

func TestChannelAndConfigIsolation(t *testing.T) {
	cfg := Config{Schema: "a", Notifier: listener{}, Queues: map[string]QueueConfig{"jobs": {MaxWorkers: 7}}}
	first := unitClient(t, cfg)
	second := unitClient(t, cfg)
	cfg.Schema = "b"
	other := unitClient(t, cfg)
	delete(cfg.Queues, "jobs")
	if first.cfg.Queues["jobs"].MaxWorkers != 7 || first.cfg.NotifyChannel != second.cfg.NotifyChannel ||
		first.cfg.NotifyChannel == other.cfg.NotifyChannel || first.cfg.ClientID == second.cfg.ClientID || !identifier.MatchString(first.cfg.NotifyChannel) {
		t.Fatal(first.cfg)
	}
}

type dynamicKind string

func (k dynamicKind) Kind() string { return "kind" + string(k) }

type panicKind struct{}

func (panicKind) Kind() string { panic("invalid kind") }

func TestProducerRejectsUnstableKinds(t *testing.T) {
	c := unitClient(t, Config{})
	for _, args := range []Args{dynamicKind("added"), panicKind{}} {
		if _, err := c.prepare(InsertParams{Args: args}); err == nil {
			t.Fatalf("accepted %T", args)
		}
	}
}
