//go:build rhiza_local_testhooks

package materializer

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
)

type finalCancelStateContext struct {
	context.Context
	m     *Materializer
	state string
	calls atomic.Int32
}

func TestGraphReadFinalCancelMappingPreservesContext(t *testing.T) {
	for _, mode := range []string{"query", "reachable"} {
		for _, deadline := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deadline=%t", mode, deadline), func(t *testing.T) {
				m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
				if err != nil {
					t.Fatal(err)
				}
				defer m.Close()
				if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}}); err != nil {
					t.Fatal(err)
				}
				seed, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "seed", Cypher: `CREATE (:Item {id: 'a'})`})
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(context.Background(), 1, seed); err != nil {
					t.Fatal(err)
				}
				var ctx context.Context
				var cancel context.CancelFunc
				want := error(context.Canceled)
				if deadline {
					ctx, cancel = context.WithTimeout(context.Background(), 250*time.Millisecond)
					want = context.DeadlineExceeded
				} else {
					ctx, cancel = context.WithCancel(context.Background())
				}
				defer cancel()
				relayCanceled := make(chan struct{})
				restore := localtesthooks.Set(func(event string) {
					switch event {
					case "materializer:graph:read-open":
						if !deadline {
							cancel()
						}
						<-ctx.Done()
						<-relayCanceled
					case "materializer:snapshot-relay:canceled":
						close(relayCanceled)
					}
				})
				defer restore()
				if mode == "query" {
					_, err = m.GraphQuery(ctx, `MATCH (n:Item) RETURN n`, nil)
				} else {
					_, err = m.GraphReachable(ctx, types.GraphReachableRequest{StartLabel: "Item", StartProperty: "id", StartValue: "a", EdgeType: "REL", ResultProperty: "id", MaxDepth: 1, MaxResults: 1, MaxScannedEdges: 1, MaxBytes: 128})
				}
				if !errors.Is(err, want) {
					t.Fatalf("error=%v, want %v", err, want)
				}
			})
		}
	}
}

func (c *finalCancelStateContext) Err() error {
	if c.calls.Add(1) == 2 {
		if c.state == "closed" {
			_ = c.m.Close()
		} else {
			c.m.mu.Lock()
			c.m.commitUnknown = true
			c.m.mu.Unlock()
		}
	}
	return c.Context.Err()
}

func TestGraphReadFinalCancelMappingRechecksState(t *testing.T) {
	for _, mode := range []string{"query", "reachable"} {
		for _, state := range []string{"unknown", "closed"} {
			t.Run(mode+"/"+state, func(t *testing.T) {
				m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
				if err != nil {
					t.Fatal(err)
				}
				defer m.Close()
				if err := m.ConfigureLocalGraphNodePropertyIndexes([]types.GraphNodePropertyIndex{{Label: "Item", Property: "id"}}); err != nil {
					t.Fatal(err)
				}
				seed, err := types.EncodeGraphCommand(types.GraphCommand{RequestID: "seed", Cypher: `CREATE (:Item {id: 'a'})`})
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(context.Background(), 1, seed); err != nil {
					t.Fatal(err)
				}
				base, cancel := context.WithCancel(context.Background())
				defer cancel()
				ctx := &finalCancelStateContext{Context: base, m: m, state: state}
				relayCanceled := make(chan struct{})
				restore := localtesthooks.Set(func(event string) {
					switch event {
					case "materializer:graph:read-open":
						cancel()
						<-relayCanceled
					case "materializer:snapshot-relay:canceled":
						close(relayCanceled)
					}
				})
				defer restore()
				if mode == "query" {
					_, err = m.GraphQuery(ctx, `MATCH (n:Item) RETURN n`, nil)
				} else {
					_, err = m.GraphReachable(ctx, types.GraphReachableRequest{StartLabel: "Item", StartProperty: "id", StartValue: "a", EdgeType: "REL", ResultProperty: "id", MaxDepth: 1, MaxResults: 1, MaxScannedEdges: 1, MaxBytes: 128})
				}
				if ctx.calls.Load() != 2 {
					t.Fatalf("Err calls=%d, want 2; error=%v", ctx.calls.Load(), err)
				}
				if state == "unknown" && !errors.Is(err, ErrGraphCommitUnknown) {
					t.Fatalf("error=%v, want unknown", err)
				}
				if state == "closed" && !errors.Is(err, errGraphNotOpen) {
					t.Fatalf("error=%v, want closed", err)
				}
			})
		}
	}
}
