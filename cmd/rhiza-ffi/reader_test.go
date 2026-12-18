//go:build cgo

package main

import (
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

func TestManagedReadReplicaBridge(t *testing.T) {
	ctx := t.Context()
	const cluster = "ffi-reader"
	const protocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	// Keep this endpoint reserved but silent: only archive fallback can work.
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	member := rhiza.Member{ID: "v", PeerURL: "quic://" + conn.LocalAddr().String(), PublicKey: rhiza.PublicKey(network.PeerPublicKey(cluster, "v", "test-peer"))}
	members := []rhiza.Member{member}
	wal, err := qlog.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	core, err := quepaxa.New(quepaxa.Config{NodeID: member.ID, Cluster: quepaxa.Cluster{ConfigID: 1, Members: members}, WAL: wal})
	if err != nil {
		t.Fatal(err)
	}
	for i, sql := range []string{"CREATE TABLE items (id INTEGER PRIMARY KEY)", "INSERT INTO items VALUES (42)"} {
		value, err := types.EncodeSQLBatch([]types.SQLCommand{{RequestID: []string{"create", "insert"}[i], SQL: sql}})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := core.Propose(ctx, value); err != nil {
			t.Fatal(err)
		}
	}
	kv, err := types.EncodeManagedKVCommand(types.KVCommand{
		RequestID: string([]byte{0xff, 1}), Operation: "put", Key: string([]byte{0xfe, 2}), Value: []byte{0, 255},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := core.Propose(ctx, kv); err != nil {
		t.Fatal(err)
	}
	store := t.TempDir()
	bucket, err := objstore.NewBucket(objstore.Config{Provider: objstore.ProviderFilesystem, FilesystemDir: store})
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	archive, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, "source/"+cluster, 1, types.ValidateManagedKVExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.Load(ctx); err != nil {
		t.Fatal(err)
	}
	if err := archive.SyncThrough(ctx, core, core.Tip()); err != nil {
		t.Fatal(err)
	}
	binding, err := types.ManagedStorageBinding(types.ExecutionConfig{ClusterID: cluster, ObjStoreDir: store, ObjStoreProvider: "filesystem", ObjStorePrefix: "source"})
	if err != nil {
		t.Fatal(err)
	}
	digest, err := types.ManagedBootstrapPlanDigestForProtocol(cluster, members, binding, protocol, rhiza.ObjectStoreDurabilityBeforeAck, false, protocol)
	if err != nil {
		t.Fatal(err)
	}
	cfg := rhiza.ManagedReplicaConfig{
		ReplicaConfig: rhiza.ReplicaConfig{ClusterID: cluster, ReplicaID: "passive", DataDir: t.TempDir(), AdminToken: "test-admin", SyncInterval: time.Hour,
			Members: []rhiza.ReplicaMember{{ID: member.ID, PeerURL: member.PeerURL, PublicKey: member.PublicKey}}, ObjStoreProvider: "filesystem", ObjStoreDir: store, ObjStorePrefix: "source"},
		Profile: network.ManagedPeerProfile{ApplicationProtocol: protocol, BootstrapPlanDigest: digest}, BootstrapMembers: members,
	}
	if os.Getenv("RHIZA_TEST_RUST_READER") == "1" {
		raw, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		configPath := filepath.Join(t.TempDir(), "reader.json")
		if err := os.WriteFile(configPath, raw, 0600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, "cargo", "test", "--locked", "--offline", "--test", "managed_reader", "--", "--ignored")
		cmd.Dir = filepath.Join("..", "..", "sdk", "rust")
		cmd.Env = append(os.Environ(), "RHIZA_TEST_READER_CONFIG="+configPath)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("Rust managed reader: %v\n%s", err, out)
		} else {
			t.Log(string(out))
		}
		return
	}
	call := func(handle uint64, op string, req any) json.RawMessage {
		t.Helper()
		input, err := json.Marshal(map[string]any{"operation": op, "request": req})
		if err != nil {
			t.Fatal(err)
		}
		return goReader(handle, input)
	}
	var opened struct{ Data uint64 }
	raw := call(0, "open", cfg)
	if json.Unmarshal(raw, &opened) != nil || opened.Data == 0 {
		t.Fatalf("open: %s", raw)
	}
	h := opened.Data
	defer call(h, "close", struct{}{})
	if _, _, err := acquire(h); err == nil {
		t.Fatal("reader handle aliases a writable handle")
	}
	for _, op := range []string{"execute", "migrate", "kv_put", "recover_pending", "start_operator"} {
		var result ffiEnvelope
		if json.Unmarshal(call(h, op, struct{}{}), &result) != nil || result.Error == nil || result.Error.Code != "invalid_request" {
			t.Fatal(op)
		}
	}
	var result struct{ Data rhiza.QueryResponse }
	raw = call(h, "query", rhiza.QueryRequest{SQL: "SELECT id FROM items"})
	if json.Unmarshal(raw, &result) != nil || len(result.Data.Rows) != 1 || result.Data.Rows[0][0] != float64(42) {
		t.Fatalf("query: %s", raw)
	}
}
