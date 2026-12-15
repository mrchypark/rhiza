package main

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/partition"
)

func TestManagedNativeKVPartition(t *testing.T) {
	h, _, _, _, _ := managedHTTPQuorum(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	key := func(p string) string {
		t.Helper()
		k, err := partition.NativeKey(p, "item")
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	mutate := func(op, id, p, value, expected string, applied bool) {
		t.Helper()
		req := network.KVMutationRequest{RequestID: id, Key: key(p), Value: []byte(value)}
		if op == "cas" {
			req.ExpectedExists, req.Expected = true, []byte(expected)
		}
		resp, err := h.KVMutate(ctx, op, req)
		if err != nil || resp.Status != rhiza.MutationCommitted || resp.Applied != applied {
			t.Fatalf("%s: %+v %v", id, resp, err)
		}
	}
	mutate("put", "a", "A", "first", "", true)
	mutate("put", "b", "B", "other", "", true)
	src, err := partition.ManagedKVSource(h, "A")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(partition.SnapshotHandler("test", src))
	defer server.Close()
	remote, err := partition.RemoteSource(server.URL+"/partition", "test")
	if err != nil {
		t.Fatal(err)
	}
	l, err := partition.NewLearner("A", "native_kv", remote)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	check := func(mode, expected string) {
		t.Helper()
		v, found, err := l.Get(ctx, "item", mode)
		if err != nil || found != (expected != "") || string(v) != expected {
			t.Fatalf("%s expected %q, found=%t err=%v", mode, expected, found, err)
		}
		resp, err := l.Query(ctx, network.QueryRequest{SQL: "SELECT value FROM native_kv", Consistency: "local"})
		if err != nil {
			t.Fatal(err)
		}
		if !found && len(resp.Rows) == 0 {
			return
		}
		if len(resp.Rows) != 1 || !found || len(resp.Rows[0]) != 1 {
			t.Fatal("unexpected native KV row count")
		}
		if got, ok := resp.Rows[0][0].([]byte); !ok || string(got) != expected {
			t.Fatal("native KV projection mismatch")
		}
	}
	check("linearizable", "first")
	mutate("cas", "bad", "A", "wrong", "other", false)
	check("linearizable", "first")
	mutate("cas", "good", "A", "second", "first", true)
	check("local", "first")
	check("linearizable", "second")
	mutate("delete", "remove", "A", "", "", true)
	check("local", "second")
	check("linearizable", "")
	b, err := h.KVGet(ctx, network.KVGetRequest{Key: key("B"), Consistency: "linearizable"})
	if err != nil || !b.Found || string(b.Value) != "other" {
		t.Fatalf("B changed: %v", err)
	}
}
