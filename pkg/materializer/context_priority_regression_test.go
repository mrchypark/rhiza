package materializer

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestGraphReadCancellationRechecksState(t *testing.T) {
	for _, mode := range []string{"query", "reachable", "stream", "offset"} {
		for _, state := range []string{"unknown", "closed"} {
			t.Run(mode+"/"+state, func(t *testing.T) {
				m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = m.Close() })
				var ctx context.Context
				if state == "unknown" {
					ctx = &poisonOnCancelContext{Context: context.Background(), m: m}
				} else {
					ctx = &closeOnCancelContext{Context: context.Background(), m: m}
				}
				switch mode {
				case "query":
					_, err = m.GraphQuery(ctx, `MATCH (n:Item) RETURN n`, nil)
				case "reachable":
					_, err = m.GraphReachable(ctx, types.GraphReachableRequest{StartLabel: "Item", StartProperty: "id", StartValue: "a", EdgeType: "REL", ResultProperty: "id", MaxDepth: 1, MaxResults: 1, MaxScannedEdges: 1, MaxBytes: 128})
				case "stream":
					_, _, err = m.GraphReadStream(ctx, "events", 0, 1, 0)
				case "offset":
					_, _, _, err = m.GraphStreamOffset(ctx, "events", "consumer")
				}
				if state == "unknown" && !errors.Is(err, ErrGraphCommitUnknown) {
					t.Fatalf("error=%v, want unknown", err)
				}
				if state == "closed" && (err == nil || errors.Is(err, context.Canceled)) {
					t.Fatalf("error=%v, want closed", err)
				}
			})
		}
	}
}

func TestManagedSnapshotCancelMappingRechecksUnknown(t *testing.T) {
	m := managedMaterializer(t)
	ctx := &poisonAfterPreflightContext{Context: context.Background(), m: m, done: make(chan struct{})}
	_, _, cleanup, err := m.CheckpointFilesAt(ctx)
	if cleanup != nil {
		cleanup()
	}
	if ctx.calls.Load() < 2 || !errors.Is(err, ErrGraphCommitUnknown) {
		t.Fatalf("calls=%d error=%v", ctx.calls.Load(), err)
	}
}

func TestGraphReadCancellationPreservesContextWithoutStateChange(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		m, err := Open(filepath.Join(t.TempDir(), "db"), 1, 1024)
		if err != nil {
			t.Fatal(err)
		}
		var ctx context.Context
		var cancel context.CancelFunc
		want := error(context.Canceled)
		if timeout {
			ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			want = context.DeadlineExceeded
		} else {
			ctx, cancel = context.WithCancel(context.Background())
			cancel()
		}
		_, err = m.GraphQuery(ctx, `MATCH (n:Item) RETURN n`, nil)
		if !errors.Is(err, want) {
			t.Fatalf("error=%v want=%v", err, want)
		}
		cancel()
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
