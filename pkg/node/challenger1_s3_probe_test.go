//go:build s3

package node

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestChallenger1S3AsyncNodeMixedBeforeAckAndReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store := &managedTestObjectStore{objects: make(map[string][]byte)}
	headPutEntered := make(chan struct{}, 8)
	headPutGate := make(chan struct{})
	var gateEnabled atomic.Bool

	s3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if gateEnabled.Load() && r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/archive/head.bin") {
			select {
			case headPutEntered <- struct{}{}:
			default:
			}
			select {
			case <-headPutGate:
			case <-r.Context().Done():
				return
			}
		}
		store.serve(w, r)
	}))
	t.Cleanup(s3.Close)

	n := New(&types.ExecutionConfig{
		NodeID:                "n1",
		ClusterID:             "c1-s3-mixed",
		DataDir:               t.TempDir(),
		BindAddr:              "127.0.0.1:0",
		PeerAddr:              "127.0.0.1:0",
		ObjStoreProvider:      "s3",
		ObjStoreEndpoint:      strings.TrimPrefix(s3.URL, "http://"),
		ObjStoreBucket:        "bucket",
		ObjStoreRegion:        "us-east-1",
		ObjStoreInsecure:      true,
		ObjStoreAccessKey:     "test",
		ObjStoreSecretKey:     "test",
		ObjStoreRetries:       0,
		ObjStoreDurability:    types.ObjectStoreDurabilityAsync,
		ObjStoreSyncInterval:  time.Hour,
		CheckpointInterval:    time.Hour,
		ObjStoreFlushMaxSlots: -1,
		ObjStoreFlushMaxBytes: -1,
	})
	if err := n.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		gateEnabled.Store(false)
		select {
		case <-headPutGate:
		default:
			close(headPutGate)
		}
		_ = n.Shutdown()
	}()

	if _, err := n.server.Execute(ctx, network.ExecuteRequest{
		RequestID: "ddl",
		SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, lane TEXT)",
	}); err != nil {
		t.Fatal(err)
	}

	// Gate S3 archive/head.bin PUTs so WithBeforeAckWrite stalls at S3 publication.
	gateEnabled.Store(true)
	baDone := make(chan struct {
		slot uint64
		err  error
	}, 1)
	go func() {
		resp, err := n.server.Execute(network.WithBeforeAckWrite(ctx), network.ExecuteRequest{
			RequestID: "ba-s3-1",
			SQL:       "INSERT INTO items VALUES (1, 'ba')",
		})
		baDone <- struct {
			slot uint64
			err  error
		}{slot: resp.Slot, err: err}
	}()

	select {
	case <-headPutEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("WithBeforeAckWrite did not attempt S3 archive/head.bin PUT")
	}

	// Sustained WithAsyncWrite stream + concurrent reads must complete WITHOUT waiting
	// for the blocked BeforeAck S3 PUT!
	var asyncWG sync.WaitGroup
	var asyncErr atomic.Value
	for w := range 3 {
		asyncWG.Add(1)
		go func(worker int) {
			defer asyncWG.Done()
			for i := range 12 {
				id := worker*100 + i + 10
				reqCtx, cancelReq := context.WithTimeout(network.WithAsyncWrite(ctx), 2*time.Second)
				_, err := n.server.Execute(reqCtx, network.ExecuteRequest{
					RequestID: fmt.Sprintf("a-%d-%d", worker, i),
					SQL:       fmt.Sprintf("INSERT INTO items VALUES (%d, 'async')", id),
				})
				cancelReq()
				if err != nil {
					asyncErr.CompareAndSwap(nil, err)
					return
				}
			}
		}(w)
	}

	var readWG sync.WaitGroup
	var readErr atomic.Value
	readWG.Add(1)
	go func() {
		defer readWG.Done()
		for range 10 {
			if _, err := n.server.Query(ctx, network.QueryRequest{
				SQL:         "SELECT COUNT(*) FROM items",
				Consistency: "linearizable",
			}); err != nil {
				readErr.CompareAndSwap(nil, err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	asyncWG.Wait()
	readWG.Wait()
	if err := asyncErr.Load(); err != nil {
		t.Fatalf("WithAsyncWrite blocked/failed while BeforeAck S3 PUT held: %v", err)
	}
	if err := readErr.Load(); err != nil {
		t.Fatalf("concurrent linearizable read failed: %v", err)
	}

	// Confirm BeforeAck is STILL waiting on the S3 PUT gate (never skipped archive sync!).
	select {
	case res := <-baDone:
		t.Fatalf("WithBeforeAckWrite completed prematurely while S3 PUT gated: %+v", res)
	default:
	}

	// Release S3 PUT gate and launch a second BeforeAck under another async burst.
	gateEnabled.Store(false)
	close(headPutGate)
	res := <-baDone
	if res.err != nil || res.slot == 0 {
		t.Fatalf("WithBeforeAckWrite after S3 unblock failed: %+v", res)
	}
	if uint64(n.archive.Tip()) < res.slot {
		t.Fatalf("archive Tip (%d) did not cover BeforeAck slot (%d)", n.archive.Tip(), res.slot)
	}
}
