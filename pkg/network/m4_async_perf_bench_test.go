package network

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func BenchmarkOperationLearnedHashRef(b *testing.B) {
	ctx := context.Background()
	_, cores, _, _, _, _, _ := newTestQUICPeerCluster(b, 3)

	for _, size := range []int{256, 4096, 32 << 10} {
		item, err := types.EncodeKVBatchItem(types.KVCommand{
			RequestID: fmt.Sprintf("bench-%d", size),
			Operation: "put",
			Key:       "k",
			Value:     bytes.Repeat([]byte("x"), size),
		})
		if err != nil {
			b.Fatal(err)
		}
		payload := types.AssembleKVBatch([][]byte{item})
		b.Run(fmt.Sprintf("hashref/%dB", size), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				if _, _, err := cores["n1"].Propose(ctx, payload); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMutationBatcherAsyncPipelining(b *testing.B) {
	var slot atomic.Uint64
	batcher := newSQLBatcher(func(_ context.Context, _ []byte) (quepaxa.Slot, error) {
		return quepaxa.Slot(slot.Add(1)), nil
	}, nil)
	batcher.enableAsyncPipeline()
	defer batcher.Close()

	ctx := WithAsyncWrite(context.Background())
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var i uint64
		for pb.Next() {
			i++
			_, err := batcher.submit(ctx, types.SQLCommand{
				RequestID: fmt.Sprintf("bench-%d", i),
				SQL:       "INSERT INTO bench VALUES (?)",
				Args:      []any{int64(i)},
			})
			if err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkServerSQLExecuteSinglePass(b *testing.B) {
	ctx := context.Background()
	core := mustCore(b, "n1", []quepaxa.Member{{ID: "n1"}}, nil, nil)
	mat, err := materializer.Open(b.TempDir()+"/state.sqlite", 1)
	if err != nil {
		b.Fatal(err)
	}
	defer mat.Close()
	srv := NewServer(core, mat, "cluster", true, nil)
	defer srv.Close()
	if _, err := srv.Execute(ctx, ExecuteRequest{RequestID: "ddl", SQL: "CREATE TABLE bench(id INTEGER PRIMARY KEY)"}); err != nil {
		b.Fatal(err)
	}
	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := seq.Add(1)
			if _, err := srv.Execute(ctx, ExecuteRequest{
				RequestID: fmt.Sprintf("req-%d", id),
				SQL:       "INSERT INTO bench VALUES (?)",
				Args:      []any{int64(id)},
			}); err != nil {
				b.Error(err)
				return
			}
		}
	})
	_ = sync.Mutex{}
}
