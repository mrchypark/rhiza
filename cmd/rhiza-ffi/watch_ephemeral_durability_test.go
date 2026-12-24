//go:build cgo

package main

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/mrchypark/rhiza"
)

func mustCallWithDurability(t *testing.T, operation string, request any, durability string) []byte {
	t.Helper()
	envelope := map[string]any{"operation": operation, "request": request}
	if durability != "" {
		envelope["durability"] = durability
	}
	data, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestFFIWatchTipAndWatchTables(t *testing.T) {
	h := openConfig(t, rhiza.Config{Local: true, NodeID: "watch-node", DataDir: t.TempDir()})
	requireData(t, call(t, h, "execute", rhiza.ExecuteRequest{
		RequestID: "schema-1",
		SQL:       "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT)",
	}))
	requireData(t, call(t, h, "execute", rhiza.ExecuteRequest{
		RequestID: "schema-2",
		SQL:       "CREATE TABLE other (id INTEGER PRIMARY KEY, val TEXT)",
	}))
	requireData(t, call(t, h, "execute", rhiza.ExecuteRequest{
		RequestID: "schema-3",
		SQL:       "CREATE TABLE kv_norowid (k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID",
	}))

	// Empty table list must be rejected, never silently downgraded to watch_tip.
	if code := responseErrorCode(t, goCall(h, mustCall(t, "watch_tables", map[string]any{"tables": []string{}}), 5000)); code != "invalid_request" {
		t.Fatalf("empty watch_tables code=%q want invalid_request", code)
	}

	var tipSub, tableSub, noRowIDSub struct {
		ID uint64 `json:"subscription_id"`
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "watch_tip", map[string]any{})), &tipSub); err != nil || tipSub.ID == 0 {
		t.Fatalf("watch_tip subscribe failed: id=%d err=%v", tipSub.ID, err)
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "watch_tables", map[string]any{"tables": []string{"items"}})), &tableSub); err != nil || tableSub.ID == 0 {
		t.Fatalf("watch_tables subscribe failed: id=%d err=%v", tableSub.ID, err)
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "watch_tables", map[string]any{"tables": []string{"kv_norowid"}})), &noRowIDSub); err != nil || noRowIDSub.ID == 0 {
		t.Fatalf("watch_tables(WITHOUT ROWID) subscribe failed: id=%d err=%v", noRowIDSub.ID, err)
	}

	// Cross-type subscription guard: tip sub cannot be read via notify_recv or ephemeral_recv.
	if code := responseErrorCode(t, goCall(h, mustCall(t, "notify_recv", map[string]any{"subscription_id": tipSub.ID}), 50)); code != "invalid_subscription" {
		t.Fatalf("notify_recv on tip sub code=%q want invalid_subscription", code)
	}
	if code := responseErrorCode(t, goCall(h, mustCall(t, "ephemeral_recv", map[string]any{"subscription_id": tipSub.ID}), 50)); code != "invalid_subscription" {
		t.Fatalf("ephemeral_recv on tip sub code=%q want invalid_subscription", code)
	}

	// Write to `other`: watch_tip fires, watch_tables("items") does not.
	requireData(t, call(t, h, "execute", rhiza.ExecuteRequest{
		RequestID: "w-other",
		SQL:       "INSERT INTO other (id, val) VALUES (1, 'a')",
	}))
	var tipResp struct {
		Tip uint64 `json:"tip"`
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "tip_recv", map[string]any{"subscription_id": tipSub.ID})), &tipResp); err != nil || tipResp.Tip == 0 {
		t.Fatalf("watch_tip recv failed: tip=%d err=%v", tipResp.Tip, err)
	}
	if code := responseErrorCode(t, goCall(h, mustCall(t, "tip_recv", map[string]any{"subscription_id": tableSub.ID}), 80)); code != "timeout" {
		t.Fatalf("watch_tables(items) unexpectedly fired on other table: code=%q", code)
	}

	// Write to `items`: watch_tables("items") fires.
	requireData(t, call(t, h, "execute", rhiza.ExecuteRequest{
		RequestID: "w-items",
		SQL:       "INSERT INTO items (id, val) VALUES (1, 'b')",
	}))
	var tableTip struct {
		Tip uint64 `json:"tip"`
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "tip_recv", map[string]any{"subscription_id": tableSub.ID})), &tableTip); err != nil || tableTip.Tip <= tipResp.Tip {
		t.Fatalf("watch_tables(items) recv failed: tip=%d prev=%d err=%v", tableTip.Tip, tipResp.Tip, err)
	}

	// Write to WITHOUT ROWID table: watch_tables("kv_norowid") fires.
	requireData(t, call(t, h, "execute", rhiza.ExecuteRequest{
		RequestID: "w-norowid",
		SQL:       "INSERT INTO kv_norowid (k, v) VALUES ('a', '1')",
	}))
	var noRowIDTip struct {
		Tip uint64 `json:"tip"`
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "tip_recv", map[string]any{"subscription_id": noRowIDSub.ID})), &noRowIDTip); err != nil || noRowIDTip.Tip <= tableTip.Tip {
		t.Fatalf("watch_tables(kv_norowid) recv failed: tip=%d prev=%d err=%v", noRowIDTip.Tip, tableTip.Tip, err)
	}

	requireData(t, call(t, h, "tip_unsubscribe", map[string]any{"subscription_id": tipSub.ID}))
	requireData(t, call(t, h, "tip_unsubscribe", map[string]any{"subscription_id": tableSub.ID}))
	requireData(t, call(t, h, "tip_unsubscribe", map[string]any{"subscription_id": noRowIDSub.ID}))
}

func TestFFIEphemeralPubSub(t *testing.T) {
	h := openConfig(t, rhiza.Config{Local: true, NodeID: "eph-node", DataDir: t.TempDir()})
	var sub struct {
		ID uint64 `json:"subscription_id"`
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "ephemeral_subscribe", map[string]any{"topic": "room:1"})), &sub); err != nil || sub.ID == 0 {
		t.Fatalf("ephemeral_subscribe failed: id=%d err=%v", sub.ID, err)
	}

	// Cross-type guard: ephemeral sub cannot be read via tip_recv.
	if code := responseErrorCode(t, goCall(h, mustCall(t, "tip_recv", map[string]any{"subscription_id": sub.ID}), 50)); code != "invalid_subscription" {
		t.Fatalf("tip_recv on ephemeral sub code=%q want invalid_subscription", code)
	}

	want := []byte{0x00, 0xfe, 'h', 'i'}
	requireData(t, call(t, h, "ephemeral_publish", map[string]any{"topic": "room:1", "payload": want}))
	var msg struct {
		Payload []byte `json:"payload"`
	}
	if err := json.Unmarshal(requireData(t, call(t, h, "ephemeral_recv", map[string]any{"subscription_id": sub.ID})), &msg); err != nil || !bytes.Equal(msg.Payload, want) {
		t.Fatalf("ephemeral_recv payload=%v want=%v err=%v", msg.Payload, want, err)
	}

	var drops uint64
	if err := json.Unmarshal(requireData(t, call(t, h, "ephemeral_drops", map[string]any{})), &drops); err != nil {
		t.Fatalf("ephemeral_drops err=%v", err)
	}
	requireData(t, call(t, h, "ephemeral_unsubscribe", map[string]any{"subscription_id": sub.ID}))
}

func TestFFIPerRequestDurability(t *testing.T) {
	// Node without archive sink: async succeeds, before-ack returns durability_unavailable, invalid returns invalid_request.
	hNoArchive := openConfig(t, rhiza.Config{Local: true, NodeID: "dur-no-archive", DataDir: t.TempDir()})
	if code := responseErrorCode(t, goCall(hNoArchive, mustCallWithDurability(t, "execute", rhiza.ExecuteRequest{
		RequestID: "bad-dur",
		SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY)",
	}, "bogus"), 5000)); code != "invalid_request" {
		t.Fatalf("invalid durability code=%q want invalid_request", code)
	}
	requireData(t, mustResponse(t, goCall(hNoArchive, mustCallWithDurability(t, "execute", rhiza.ExecuteRequest{
		RequestID: "async-ok",
		SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY)",
	}, "async"), 5000)))
	if code := responseErrorCode(t, goCall(hNoArchive, mustCallWithDurability(t, "execute", rhiza.ExecuteRequest{
		RequestID: "before-ack-no-archive",
		SQL:       "INSERT INTO t (id) VALUES (1)",
	}, "before-ack"), 5000)); code != "commit_unknown" {
		t.Fatalf("before-ack without archive code=%q want commit_unknown", code)
	}

	// Node with filesystem archive sink: both before-ack and async succeed.
	hArchive := openConfig(t, rhiza.Config{
		Local:              true,
		NodeID:             "dur-archive",
		DataDir:            t.TempDir(),
		ObjStoreProvider:   "filesystem",
		ObjStoreDir:        t.TempDir(),
		ObjStoreDurability: "before-ack",
	})
	requireData(t, mustResponse(t, goCall(hArchive, mustCallWithDurability(t, "execute", rhiza.ExecuteRequest{
		RequestID: "arch-before-ack",
		SQL:       "CREATE TABLE t (id INTEGER PRIMARY KEY)",
	}, "before-ack"), 5000)))
	requireData(t, mustResponse(t, goCall(hArchive, mustCallWithDurability(t, "execute", rhiza.ExecuteRequest{
		RequestID: "arch-async",
		SQL:       "INSERT INTO t (id) VALUES (1)",
	}, "async"), 5000)))
}
