package partition

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
)

func TestLearnerAutomationIndexesRefreshAndRestart(t *testing.T) {
	ctx := t.Context()
	var slot atomic.Uint64
	slot.Store(1)
	var failNext atomic.Bool
	rows := [][]any{
		{"p1", "k1", int64(10)},
		{"p1", "k2", int64(20)},
	}
	src := func(context.Context) (Snapshot, error) {
		if failNext.Load() {
			return Snapshot{}, errors.New("transient source error")
		}
		cp := make([][]any, len(rows))
		copy(cp, rows)
		return Snapshot{
			SourceID:  "src-1",
			Partition: "p1",
			Table:     "items",
			Slot:      slot.Load(),
			Columns:   []string{"partition_id", "item_key", "qty"},
			Rows:      cp,
		}, nil
	}

	b := Binding{
		Partition:       "p1",
		Table:           "items",
		Kind:            "sql",
		RefreshInterval: 10 * time.Millisecond,
		Indexes: []IndexSpec{
			{Name: "idx_items_key", Columns: []string{"item_key"}, Unique: true},
		},
	}
	if err := b.Validate(); err != nil {
		t.Fatalf("binding validate: %v", err)
	}

	l, err := NewLearner(b.Partition, b.Table, src)
	if err != nil {
		t.Fatalf("new learner: %v", err)
	}
	defer l.Close()
	if err := l.SetIndexes(b.Indexes...); err != nil {
		t.Fatalf("set indexes: %v", err)
	}
	if err := l.Sync(ctx); err != nil {
		t.Fatalf("initial sync: %v", err)
	}

	plan, err := l.Query(ctx, network.QueryRequest{
		SQL:         "EXPLAIN QUERY PLAN SELECT qty FROM items WHERE item_key = ?",
		Args:        []any{"k1"},
		Consistency: "local",
	})
	if err != nil {
		t.Fatalf("explain query plan: %v", err)
	}
	var usedIndex bool
	for _, r := range plan.Rows {
		if len(r) > 0 {
			if detail, ok := r[len(r)-1].(string); ok && strings.Contains(detail, "idx_items_key") {
				usedIndex = true
			}
		}
	}
	if !usedIndex {
		t.Fatalf("expected SQLite to use idx_items_key, got plan=%v", plan.Rows)
	}

	// Simulate delete and slot advance, then index rebuild.
	rows = [][]any{{"p1", "k2", int64(25)}}
	slot.Store(2)
	if err := l.Sync(ctx); err != nil {
		t.Fatalf("sync after delete: %v", err)
	}
	if err := l.SetIndexes(IndexSpec{Name: "idx_items_qty", Columns: []string{"qty"}}); err != nil {
		t.Fatalf("rebuild indexes: %v", err)
	}
	res, err := l.Query(ctx, network.QueryRequest{
		SQL:         "SELECT item_key, qty FROM items WHERE qty = ?",
		Args:        []any{int64(25)},
		Consistency: "local",
	})
	if err != nil || len(res.Rows) != 1 || res.Rows[0][0] != "k2" {
		t.Fatalf("query after index rebuild: res=%+v err=%v", res, err)
	}

	// Stale source failure: local read still works, linearizable read fails closed.
	failNext.Store(true)
	if err := l.Sync(ctx); err == nil {
		t.Fatal("expected sync error")
	}
	st := l.Status()
	if !st.Ready || st.AppliedSlot != 2 || st.LastError == "" {
		t.Fatalf("unexpected status during stale source: %+v", st)
	}
	if _, err := l.Query(ctx, network.QueryRequest{SQL: "SELECT count(*) FROM items", Consistency: "local"}); err != nil {
		t.Fatalf("local stale read failed: %v", err)
	}
	if _, err := l.Query(ctx, network.QueryRequest{SQL: "SELECT count(*) FROM items", Consistency: "linearizable"}); err == nil {
		t.Fatal("expected linearizable read to fail closed on source error")
	}

	// Reader restart recovers cleanly from current source state.
	failNext.Store(false)
	restarted, err := NewLearner(b.Partition, b.Table, src)
	if err != nil {
		t.Fatalf("restarted learner: %v", err)
	}
	defer restarted.Close()
	if err := restarted.SetIndexes(IndexSpec{Name: "idx_items_qty", Columns: []string{"qty"}}); err != nil {
		t.Fatalf("restarted set indexes: %v", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- restarted.RunRefresh(runCtx, 15*time.Millisecond)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if restarted.Status().Ready && restarted.Status().AppliedSlot == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if st := restarted.Status(); !st.Ready || st.AppliedSlot != 2 || st.LastError != "" {
		t.Fatalf("restarted learner status: %+v", st)
	}
}

func TestPartitionTwoPartitionsSharingKeysAndMissedDeltaFallback(t *testing.T) {
	ctx := t.Context()
	var slot atomic.Uint64
	slot.Store(1)
	p1Rows := [][]any{{"p1", "shared", []byte("v1-p1")}}
	p2Rows := [][]any{{"p2", "shared", []byte("v1-p2")}}

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/partition" {
			http.NotFound(w, r)
			return
		}
		SnapshotHandler("tok", func(context.Context) (Snapshot, error) {
			return Snapshot{
				SourceID:  "src-shared",
				Partition: "p1",
				Table:     "kv_items",
				Slot:      slot.Load(),
				Columns:   []string{"partition_id", "key", "value"},
				Rows:      p1Rows,
			}, nil
		}).ServeHTTP(w, r)
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/partition" {
			http.NotFound(w, r)
			return
		}
		SnapshotHandler("tok", func(context.Context) (Snapshot, error) {
			return Snapshot{
				SourceID:  "src-shared",
				Partition: "p2",
				Table:     "kv_items",
				Slot:      slot.Load(),
				Columns:   []string{"partition_id", "key", "value"},
				Rows:      p2Rows,
			}, nil
		}).ServeHTTP(w, r)
	}))
	defer srv2.Close()

	s1, err := remoteSource(srv1.URL+"/partition", "tok", true)
	if err != nil {
		t.Fatalf("remote source p1: %v", err)
	}
	s2, err := remoteSource(srv2.URL+"/partition", "tok", true)
	if err != nil {
		t.Fatalf("remote source p2: %v", err)
	}
	l1, err := NewLearner("p1", "kv_items", s1)
	if err != nil {
		t.Fatalf("learner p1: %v", err)
	}
	defer l1.Close()
	l2, err := NewLearner("p2", "kv_items", s2)
	if err != nil {
		t.Fatalf("learner p2: %v", err)
	}
	defer l2.Close()

	if err := l1.Sync(ctx); err != nil {
		t.Fatalf("sync p1: %v", err)
	}
	if err := l2.Sync(ctx); err != nil {
		t.Fatalf("sync p2: %v", err)
	}
	v1, ok1, err := l1.Get(ctx, "shared", "local")
	if err != nil || !ok1 || string(v1) != "v1-p1" {
		t.Fatalf("p1 get: %q %v %v", v1, ok1, err)
	}
	v2, ok2, err := l2.Get(ctx, "shared", "local")
	if err != nil || !ok2 || string(v2) != "v1-p2" {
		t.Fatalf("p2 get: %q %v %v", v2, ok2, err)
	}

	// Simulate missed intermediate deltas by jumping slot and replacing rows.
	p1Rows = [][]any{{"p1", "shared", []byte("v5-p1")}}
	slot.Store(5)
	if err := l1.Sync(ctx); err != nil {
		t.Fatalf("sync p1 after missed delta: %v", err)
	}
	v1, ok1, err = l1.Get(ctx, "shared", "local")
	if err != nil || !ok1 || string(v1) != "v5-p1" {
		t.Fatalf("p1 get after fallback: %q %v %v", v1, ok1, err)
	}
}

func TestGuardedLearnerRequiresAsyncConsent(t *testing.T) {
	_, err := NewGuardedLearner("p1", "items", GuardConfig{
		Endpoint:   "http://partition-svc/partition",
		Token:      "tok",
		ServiceUID: "svc-1",
		SourceUID:  "src-1",
		Durability: "async",
	})
	if err == nil || !strings.Contains(err.Error(), "loss consent") {
		t.Fatalf("expected async loss consent error, got %v", err)
	}
}

func TestBindingFromEnvAndKindValidation(t *testing.T) {
	env := map[string]string{
		"RHIZA_PARTITION":                          "p1",
		"RHIZA_PARTITION_TABLE":                    "orders",
		"RHIZA_PARTITION_KIND":                     "sql",
		"RHIZA_PARTITION_REFRESH_SECONDS":          "5",
		"RHIZA_PARTITION_INDEXES_JSON":             `[{"name":"idx_orders_k","columns":["k"],"unique":true}]`,
		"RHIZA_PARTITION_ALLOW_ASYNC_LOSS_CONSENT": "true",
	}
	b, err := BindingFromEnv(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("BindingFromEnv: %v", err)
	}
	if b.Partition != "p1" || b.Table != "orders" || b.RefreshInterval != 5*time.Second || !b.AllowAsyncLossConsent || len(b.Indexes) != 1 {
		t.Fatalf("unexpected binding from env: %+v", b)
	}

	// native_kv binding must target native_kv and forbid SQL indexes.
	badKV := Binding{Partition: "p1", Table: "orders", Kind: "native_kv"}
	if err := badKV.Validate(); err == nil {
		t.Fatal("expected native_kv with non-native_kv table to fail")
	}
	badSQL := Binding{Partition: "p1", Table: "native_kv", Kind: "sql"}
	if err := badSQL.Validate(); err == nil {
		t.Fatal("expected sql binding targeting native_kv to fail")
	}
}
