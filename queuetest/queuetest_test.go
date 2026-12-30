package queuetest

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/goloop/queue"
)

type payload struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

func (payload) Kind() string { return "example" }

func TestFind(t *testing.T) {
	args := payload{9007199254740993, "x"}
	page := func(_ context.Context, o queue.ListOptions) (queue.JobPage, error) {
		if len(o.Kinds) != 1 || o.Kinds[0] != args.Kind() {
			t.Fatal(o)
		}
		if o.After == "" {
			return queue.JobPage{Jobs: []*queue.JobRow{{ID: 2, EncodedArgs: []byte(`{"id":9007199254740992,"name":"x"}`)}}, Next: "next"}, nil
		}
		if o.After != "next" {
			t.Fatal(o)
		}
		return queue.JobPage{Jobs: []*queue.JobRow{{ID: 1, EncodedArgs: []byte(`{"name": "x", "id": 9007199254740993}`)}}}, nil
	}
	ctx := context.Background()
	j, err := find(ctx, page, args)
	if err != nil || j.ID != 1 {
		t.Fatal(j, err)
	}
	if _, err := find(ctx, page, payload{}); !errors.Is(err, queue.ErrNotFound) {
		t.Fatal(err)
	}
}

type worker struct{}

func (worker) Work(ctx context.Context, j *queue.Job[payload]) error {
	if _, ok := queue.ClientFromContext(ctx); !ok || j.Args.ID != 71 {
		return errors.New("invalid dispatch")
	}
	return queue.Cancel(nil)
}

func TestWork(t *testing.T) {
	w := queue.NewWorkers()
	if err := queue.Register(w, worker{}); err != nil {
		t.Fatal(err)
	}
	c, err := queue.NewClient(new(sql.DB), queue.Config{Workers: w})
	if err != nil {
		t.Fatal(err)
	}
	var cancel *queue.CancelError
	j := &queue.JobRow{Kind: "example", EncodedArgs: []byte(`{"id":71}`)}
	if err := Work(context.Background(), c, j); !errors.As(err, &cancel) {
		t.Fatal(err)
	}
}
