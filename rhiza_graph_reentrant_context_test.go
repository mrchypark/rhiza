package rhiza_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

type graphReentrantContext struct {
	context.Context
	db        *rhiza.DB
	calls     atomic.Int32
	reentered atomic.Bool
}

func (c *graphReentrantContext) Err() error {
	if c.calls.Add(1) != 2 {
		return c.Context.Err()
	}
	writerDone := make(chan error, 1)
	go func() {
		_, err := c.db.GraphExecute(context.Background(), rhiza.GraphCommand{RequestID: "reentrant-writer", Cypher: "CREATE (:Item)"})
		writerDone <- err
	}()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-writerDone:
			if err != nil {
				panic(fmt.Sprintf("writer failed: %v", err))
			}
			if _, err := c.db.GraphQuery(context.Background(), rhiza.GraphQueryRequest{Cypher: "MATCH (n:Item) RETURN n"}); err != nil {
				panic(err)
			}
			c.reentered.Store(true)
			return c.Context.Err()
		default:
		}
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		for _, stack := range bytes.Split(buf[:n], []byte("\n\n")) {
			if bytes.Contains(stack, []byte("sync.runtime_SemacquireRWMutex")) && bytes.Contains(stack, []byte("materializer.(*Materializer).ApplyBatch")) {
				fmt.Fprintln(os.Stderr, "writer-wait-observed")
				if _, err := c.db.GraphQuery(context.Background(), rhiza.GraphQueryRequest{Cypher: "MATCH (n:Item) RETURN n"}); err != nil {
					panic(err)
				}
				c.reentered.Store(true)
				return c.Context.Err()
			}
		}
		runtime.Gosched()
	}
	panic("writer did not reach materializer lock")
}

func TestGraphQueryReentrantContext(t *testing.T) {
	if os.Getenv("RHIZA_GRAPH_REENTRANT_CHILD") == "1" {
		db, err := rhiza.Open(context.Background(), rhiza.Config{NodeID: "n1", DataDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		queryCtx := &graphReentrantContext{Context: context.Background(), db: db}
		_, err = db.GraphQuery(queryCtx, rhiza.GraphQueryRequest{Cypher: "MATCH (n:Item) RETURN n"})
		if err != nil {
			t.Fatal(err)
		}
		if !queryCtx.reentered.Load() {
			t.Fatal("context never reentered GraphQuery")
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGraphQueryReentrantContext$")
	cmd.Env = append(os.Environ(), "RHIZA_GRAPH_REENTRANT_CHILD=1")
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("GraphQuery timed out; writer-wait marker=%t; output=%s", bytes.Contains(out, []byte("writer-wait-observed")), out)
	}
	if err != nil {
		t.Fatal(fmt.Errorf("child: %w: %s", err, out))
	}
}
