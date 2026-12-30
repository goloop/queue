package queue

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"
)

// Stopping claims starts a drain. A hard stop can also cancel the workers
// while still giving them time to return under a renewable lease.
type runtimeState struct {
	claims   context.Context
	stop     context.CancelFunc
	renewals context.Context
	withdraw context.CancelFunc
	jobs     context.Context
	cancel   context.CancelCauseFunc
	done     chan struct{}
	queues   map[string]chan struct{}
	requests chan struct{}
	wg       sync.WaitGroup

	stopping bool // protected by Client.mu, including during startup
	mu       sync.Mutex
	active   map[int64]chan struct{}
}

func (r *runtimeState) launch(fn func()) {
	r.wg.Add(1)
	go func() { defer r.wg.Done(); fn() }()
}

// Start registers queues and schedules and starts background work. After
// startup, cancellation of ctx stops claiming and starts a graceful drain.
// Workers inherit its values but have their own deadlines. Call Stop with
// a fresh context to wait for the drain. Start never installs migrations.
func (c *Client) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	if c.run != nil {
		c.mu.Unlock()
		return errors.New("queue: client already started")
	}
	r := &runtimeState{
		done:     make(chan struct{}),
		queues:   make(map[string]chan struct{}),
		requests: make(chan struct{}, 1),
		active:   make(map[int64]chan struct{}),
	}
	for _, name := range c.queues {
		r.queues[name] = make(chan struct{}, 1)
	}
	r.claims, r.stop = context.WithCancel(ctx)
	r.renewals, r.withdraw = context.WithCancel(context.WithoutCancel(ctx))
	r.jobs, r.cancel = context.WithCancelCause(r.renewals)
	c.run = r
	c.mu.Unlock()

	if err := transact(r.claims, c.db, func(tx *sql.Tx) error {
		if err := c.ensureQueues(r.claims, tx, c.queues); err != nil {
			return err
		}
		return c.registerSchedules(r.claims, tx)
	}); err != nil {
		r.stop()
		r.cancel(err)
		r.withdraw()
		c.mu.Lock()
		c.run = nil
		if r.stopping {
			c.closed = true
			c.events.close()
		}
		close(r.done)
		c.mu.Unlock()
		return err
	}

	if c.cfg.Notifier != nil {
		r.launch(func() { c.listen(r) })
		if len(r.queues) > 0 {
			r.launch(func() { c.watchRequests(r) })
		}
	}
	for name, wake := range r.queues {
		r.launch(func() { c.consume(r, name, wake) })
	}
	if len(r.queues) > 0 {
		r.launch(func() { c.presence(r.claims) })
	}
	if len(r.queues) > 0 || len(c.cfg.Periodic) > 0 {
		for _, task := range []string{"due", "rescue", "cleanup"} {
			r.launch(func() { c.maintain(r.claims, task) })
		}
	}
	for _, job := range c.cfg.Periodic {
		r.launch(func() { c.periodic(r.claims, job) })
	}
	go c.supervise(r)
	return nil
}

func (c *Client) supervise(r *runtimeState) {
	<-r.claims.Done()
	r.wg.Wait()
	r.cancel(ErrClosed)
	r.withdraw()
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.events.close()
	close(r.done)
}

// Stop stops new claims and waits for active handlers and their final writes.
// A context error stops the wait. The drain can still be joined or cancelled.
func (c *Client) Stop(ctx context.Context) error { return c.shutdown(ctx, false) }

// StopAndCancel also cancels worker contexts with cause ErrClosed. Results
// are still written under the claim fence. If ctx expires, renewals stop
// and any unfinished claims become eligible for rescue on lease expiry.
// Use a bounded context if a handler might ignore cancellation.
func (c *Client) StopAndCancel(ctx context.Context) error { return c.shutdown(ctx, true) }

func (c *Client) shutdown(ctx context.Context, hard bool) error {
	c.mu.Lock()
	r := c.run
	if r == nil {
		c.closed = true
	} else {
		r.stopping = true
	}
	c.mu.Unlock()
	if r == nil {
		c.events.close()
		return nil
	}
	r.stop()
	if hard {
		r.cancel(ErrClosed)
		defer r.withdraw()
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (c *Client) wake() {
	c.mu.Lock()
	r := c.run
	c.mu.Unlock()
	if r != nil {
		for _, ch := range r.queues {
			signal(ch)
		}
	}
}

func (c *Client) signalJob(id int64) {
	c.mu.Lock()
	r := c.run
	c.mu.Unlock()
	if r != nil {
		r.mu.Lock()
		signal(r.active[id])
		r.mu.Unlock()
	}
}

func (c *Client) listen(r *runtimeState) {
	ctx := r.claims
	wake := func() {
		c.wake()
		signal(r.requests)
	}
	for ctx.Err() == nil {
		err := c.cfg.Notifier.Listen(ctx, c.cfg.NotifyChannel, wake)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			c.cfg.Logger.Warn("queue: notification listener stopped", "error", err)
		}
		wake()
		if !wait(ctx, min(time.Second, max(c.cfg.PollInterval, 100*time.Millisecond))) {
			return
		}
	}
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *Client) presence(ctx context.Context) {
	for ctx.Err() == nil {
		_, err := c.db.ExecContext(ctx, c.sql(`UPDATE @schema@.queues SET heartbeat_at=clock_timestamp()
            WHERE name IN (SELECT jsonb_array_elements_text($1::jsonb))
              AND (heartbeat_at IS NULL OR heartbeat_at <= statement_timestamp() - $2::bigint * interval '1 microsecond')`),
			jsonText(c.queues), c.cfg.Heartbeat.Microseconds()/2)
		if err != nil && ctx.Err() == nil {
			c.cfg.Logger.Error("queue: worker heartbeat", "error", err)
		}
		if !wait(ctx, c.cfg.Heartbeat) {
			return
		}
	}
}

// Notifications carry no identifiers. Coalesce them and check cancellation
// only for this client's current work. The worker repeats the check under
// its normal lease fence, so a delayed wake cannot cancel a different claim.
func (c *Client) watchRequests(r *runtimeState) {
	for {
		select {
		case <-r.claims.Done():
			return
		case <-r.requests:
		}
		r.mu.Lock()
		ids := make([]int64, 0, len(r.active))
		for id := range r.active {
			ids = append(ids, id)
		}
		r.mu.Unlock()
		if len(ids) == 0 {
			continue
		}
		if err := c.checkRequests(r.claims, ids); err != nil && r.claims.Err() == nil {
			c.cfg.Logger.Warn("queue: cancellation scan", "error", err)
		}
	}
}

func (c *Client) checkRequests(ctx context.Context, ids []int64) error {
	rows, err := c.db.QueryContext(ctx, c.sql(`SELECT id FROM @schema@.jobs
        WHERE state='running' AND worker_id=$1 AND cancel_requested_at IS NOT NULL
          AND id IN (SELECT jsonb_array_elements_text($2::jsonb)::bigint)`), c.cfg.ClientID, jsonText(ids))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		c.signalJob(id)
	}
	return rows.Err()
}
