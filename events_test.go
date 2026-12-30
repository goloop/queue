package queue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSubscriptionsAndOverflow(t *testing.T) {
	c := unitClient(t, Config{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events, err := c.Subscribe(ctx, EventStarted)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Subscribe(ctx, "bad"); err == nil {
		t.Fatal("accepted invalid filter")
	}
	j := &JobRow{ID: 1, Tags: []string{"before"}}
	for range cap(events) + 3 {
		c.publish(EventInserted, j)
		c.publish(EventStarted, j)
	}
	first := <-events
	if first.Dropped != 0 || first.Kind != EventStarted {
		t.Fatal(first)
	}
	first.Job.Tags[0] = "changed"
	j.ID = 2
	c.publish(EventStarted, j)
	for range cap(events) - 1 {
		if ev := <-events; ev.Job.ID != 1 || ev.Job.Tags[0] != "before" {
			t.Fatal(ev.Job)
		}
	}
	if ev := <-events; ev.Job.ID != 2 || ev.Dropped != 3 {
		t.Fatal(ev)
	}
	cancel()
	select {
	case _, ok := <-events:
		if ok {
			t.Fatal("still open")
		}
	case <-time.After(time.Second):
		t.Fatal("subscription leak")
	}
}

func TestConcurrentUnsubscribeAndStop(t *testing.T) {
	c := unitClient(t, Config{})
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 50 {
		ctx, cancel := context.WithCancel(context.Background())
		ch, err := c.Subscribe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			cancel()
			c.publish(EventStarted, &JobRow{})
			for range ch {
			}
		}()
	}
	close(start)
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if _, err := c.Subscribe(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
