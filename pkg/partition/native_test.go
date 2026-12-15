package partition

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestNativeRefreshRefusesExpiredRowsAcrossSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		expiry := time.Now().Add(time.Second).UnixMilli()
		s := Snapshot{SourceID: "native-kv-v1:source", Partition: "a", Table: "native_kv", Slot: 1,
			Columns: []string{"partition_id", "key", "value", "expires_at_unix_ms"},
			Rows:    [][]any{{"a", "x", []byte("v"), expiry}}}
		l, err := NewLearner("a", "native_kv", func(context.Context) (Snapshot, error) { return s, nil })
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		if err := l.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if err := l.Sync(t.Context()); err == nil {
			t.Error("accepted expired row on identical refresh")
		}
		rows := s.Rows
		s.Rows = nil
		if err := l.Sync(t.Context()); err != nil {
			t.Fatal(err)
		}
		s.Slot++
		s.Rows = rows
		if _, _, err := l.Get(t.Context(), "x", "linearizable"); err == nil {
			t.Fatal("expired row resurrected after slot advanced")
		}
		if _, found, err := l.Get(t.Context(), "x", "local"); err != nil || found {
			t.Fatal("failed refresh changed the accepted view")
		}
		s.Rows[0][3] = int64(0)
		if _, found, err := l.Get(t.Context(), "x", "linearizable"); err != nil || !found {
			t.Fatalf("permanent replacement not accepted: %v", err)
		}
	})
}

func TestNativeKeyNamespaces(t *testing.T) {
	keys := map[string]bool{}
	for _, pair := range [][2]string{{"a", "b:c"}, {"a:b", "c"}, {"a", "c"}, {"A", "c"}, {"한글", "c"}} {
		key, err := NativeKey(pair[0], pair[1])
		if err != nil || keys[key] {
			t.Fatalf("duplicate or invalid key: %v", err)
		}
		keys[key] = true
	}
	for _, pair := range [][2]string{{"", "key"}, {"p", ""}, {"\x00", "key"}, {"p", strings.Repeat("x", 1024)}} {
		if _, err := NativeKey(pair[0], pair[1]); err == nil {
			t.Fatal("invalid namespace or oversize key accepted")
		}
	}
}

func TestNativeExpiryOnly(t *testing.T) {
	old := Snapshot{SourceID: "native-kv-v1:source", Partition: "a", Table: "native_kv", Slot: 1,
		Columns: []string{"partition_id", "key", "value", "expires_at_unix_ms"},
		Rows:    [][]any{{"a", "x", []byte("v"), int64(15)}, {"a", "y", []byte("w"), int64(0)}}}
	next := old
	next.Rows = old.Rows[1:]
	now := time.UnixMilli(15)
	if !nativeExpiryOnly(old, next, now) || nativeExpiryOnly(old, next, time.UnixMilli(14)) || nativeExpiryOnly(next, old, now) {
		t.Fatal("expiry boundary or resurrection")
	}
	next.Rows = nil
	if nativeExpiryOnly(old, next, now) {
		t.Fatal("non-expiring row removed")
	}
	next.Rows = [][]any{{"a", "y", []byte("changed"), int64(0)}}
	if nativeExpiryOnly(old, next, now) {
		t.Fatal("value changed at same slot")
	}
}
