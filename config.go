package queue

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sync"
	"time"
)

// Notifier supplies optional PostgreSQL wake-ups through a dedicated session.
type Notifier interface {
	// Listen subscribes until ctx ends. Call wake once after establishing
	// each subscription (including reconnects) and on each notification.
	Listen(ctx context.Context, channel string, wake func()) error
}

// QueueConfig limits execution in one client.
type QueueConfig struct {
	// MaxWorkers is the maximum number of concurrent claims for this queue.
	MaxWorkers int
}

// Retention specifies how long to retain finalized payloads. Zero selects
// the default for that state. All clients sharing a schema should agree.
type Retention struct {
	// Completed defaults to one day.
	Completed time.Duration
	// Cancelled defaults to one day.
	Cancelled time.Duration
	// Discarded defaults to seven days.
	Discarded time.Duration
}

// Config selects storage, workers and scheduling policies for a Client.
type Config struct {
	// Schema names the PostgreSQL schema, defaulting to "queue".
	Schema string
	// ClientID is the worker name in attempt history, random by default.
	ClientID string
	// Queues lists the queues this client may consume.
	Queues map[string]QueueConfig
	// Workers provides typed handlers, copied when the client is created.
	Workers *Workers
	// Periodic lists schedules coordinated through the database.
	Periodic []PeriodicJob
	// Defaults supplies insertion defaults before argument and call options.
	Defaults InsertOptions
	// JobTimeout is the fallback execution deadline, one minute by default.
	JobTimeout time.Duration
	// BuildTimeout limits each periodic builder. Zero uses LeaseDuration.
	BuildTimeout time.Duration
	// LeaseDuration is the lifetime of a claim without renewal, normally 30s.
	// A worker can choose another one for its kind with WorkerLease.
	LeaseDuration time.Duration
	// Heartbeat sets the renewal interval, normally a third of the lease.
	Heartbeat time.Duration
	// PollInterval sets the maximum idle polling interval, normally one second.
	PollInterval time.Duration
	// MaxAttempts is the initial attempt budget, normally 25.
	MaxAttempts int
	// Retry sets the delay after a failed attempt.
	Retry RetryPolicy
	// Retention sets the per-state payload lifetimes.
	Retention Retention
	// Notifier enables listening and sending in addition to polling.
	Notifier Notifier
	// NotifyChannel overrides the schema-specific channel. An explicit
	// channel also enables sending on a producer without a listener.
	NotifyChannel string
	// Logger receives background errors. The default is slog.Default().
	Logger *slog.Logger
}

// Client manages queue operations on a caller-owned pool. Its methods are
// safe for concurrent use. Each client can be started once.
type Client struct {
	db       *sql.DB
	cfg      Config
	owner    string
	handlers map[string]handler
	kinds    []string
	queues   []string
	leases   map[string]claimTerms
	leaseArg string // JSON microseconds by kind, empty without overrides

	mu     sync.Mutex
	run    *runtimeState
	closed bool
	events eventBus
}

// NewClient validates and copies cfg without opening a connection. Call
// Migrate separately. A producer can insert jobs without calling Start.
func NewClient(db *sql.DB, cfg Config) (*Client, error) {
	if db == nil {
		return nil, errors.New("queue: nil database")
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	c := &Client{db: db, cfg: cfg, owner: rand.Text()}
	var leases map[string]time.Duration
	c.handlers, leases = cfg.Workers.snapshot()
	c.kinds = slices.Sorted(maps.Keys(c.handlers))
	if len(c.kinds) > 0 {
		c.queues = slices.Sorted(maps.Keys(cfg.Queues))
	}
	if len(leases) > 0 {
		c.leases = make(map[string]claimTerms, len(leases))
		wire := make(map[string]int64, len(leases))
		for kind, lease := range leases {
			c.leases[kind] = claimTerms{lease, min(cfg.Heartbeat, lease/3)}
			wire[kind] = micros(lease)
		}
		c.leaseArg = jsonText(wire)
	}
	return c, nil
}

type claimTerms struct{ lease, heartbeat time.Duration }

// A longer lease keeps the client's renewal interval and gains attempts
// to renew. A shorter one renews proportionally sooner.
func (c *Client) terms(kind string) claimTerms {
	if t, ok := c.leases[kind]; ok {
		return t
	}
	return claimTerms{c.cfg.LeaseDuration, c.cfg.Heartbeat}
}

func (cfg *Config) normalize() error {
	schema, err := schemaName(cfg.Schema)
	if err != nil {
		return err
	}
	cfg.Schema = schema
	if cfg.ClientID == "" {
		cfg.ClientID = rand.Text()
	}
	if !validName(cfg.ClientID) {
		return errors.New("queue: invalid client ID")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Notifier != nil && isNil(cfg.Notifier) {
		return errors.New("queue: nil notifier")
	}
	if cfg.NotifyChannel == "" && cfg.Notifier != nil {
		digest := sha256.Sum256([]byte(schema))
		cfg.NotifyChannel = fmt.Sprintf("queue_%x", digest[:16])
	}
	if cfg.NotifyChannel != "" && !identifier.MatchString(cfg.NotifyChannel) {
		return errors.New("queue: invalid notification channel")
	}

	cfg.Queues = maps.Clone(cfg.Queues)
	for name, q := range cfg.Queues {
		if !validName(name) || q.MaxWorkers <= 0 {
			return errors.New("queue: invalid queue configuration")
		}
	}
	if cfg.MaxAttempts == 0 {
		cfg.MaxAttempts = 25
	}
	if cfg.MaxAttempts < 1 || cfg.MaxAttempts > math.MaxInt32 {
		return errors.New("queue: invalid attempt limit")
	}
	defaults := InsertOptions{Queue: "default", Priority: 1, MaxAttempts: cfg.MaxAttempts, Metadata: []byte("{}"), Tags: []string{}}
	defaults.merge(cfg.Defaults.clone())
	if err := defaults.validate(); err != nil {
		return err
	}
	cfg.Defaults = defaults

	if cfg.JobTimeout == 0 {
		cfg.JobTimeout = time.Minute
	}
	if cfg.LeaseDuration == 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.BuildTimeout == 0 {
		cfg.BuildTimeout = cfg.LeaseDuration
	}
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = cfg.LeaseDuration / 3
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.JobTimeout < 0 || cfg.BuildTimeout < 0 || cfg.LeaseDuration < time.Millisecond || cfg.Heartbeat <= 0 ||
		cfg.Heartbeat >= cfg.LeaseDuration || cfg.PollInterval <= 0 {
		return errors.New("queue: invalid timeout, lease or polling interval")
	}
	if cfg.Retry == nil {
		cfg.Retry = defaultRetry
	}
	r := &cfg.Retention
	if r.Completed < 0 || r.Cancelled < 0 || r.Discarded < 0 {
		return errors.New("queue: negative retention")
	}
	if r.Completed == 0 {
		r.Completed = 24 * time.Hour
	}
	if r.Cancelled == 0 {
		r.Cancelled = 24 * time.Hour
	}
	if r.Discarded == 0 {
		r.Discarded = 7 * 24 * time.Hour
	}

	cfg.Periodic = slices.Clone(cfg.Periodic)
	return validateSchedules(cfg.Periodic)
}

func (c *Client) sql(statement string) string { return inSchema(c.cfg.Schema, statement) }

func (c *Client) checkOpen() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	return nil
}
