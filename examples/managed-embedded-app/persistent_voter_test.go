package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/node"
)

// Each voter needs its own environment, just as it would have in a Pod.
func TestPersistentVoters(t *testing.T) {
	if flag.NArg() == 2 && flag.Arg(0) == "persistent-voter-child" {
		readyFile := flag.Arg(1)
		db, err := managedruntime.OpenAppFromEnvironment(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}()
		h, err := application(t.Context(), db)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(h)
		defer server.Close()
		if err := os.WriteFile(readyFile+".tmp", []byte(server.URL), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(readyFile+".tmp", readyFile); err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}

	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	var configs [3]rhiza.Config
	var ids [3]rhiza.NodeID
	var listeners [3]net.PacketConn
	for i := range configs {
		dir := t.TempDir()
		id, err := node.PreparePersistentVoter(dir)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		listeners[i], ids[i] = conn, id
		configs[i] = rhiza.Config{NodeID: string(id), DataDir: dir, PeerToken: "test-" + string(id), PeerAddr: conn.LocalAddr().String()}
	}
	cluster, err := node.PersistentClusterID(ids[:])
	if err != nil {
		t.Fatal(err)
	}
	members := make([]rhiza.Member, len(ids))
	for i, cfg := range configs {
		members[i] = rhiza.Member{ID: ids[i], PeerURL: "quic://" + cfg.PeerAddr, WALIdentity: cfg.NodeID, PublicKey: rhiza.PeerPublicKey(cluster, cfg.NodeID, cfg.PeerToken)}
	}
	var paths [3]string
	for i := range configs {
		configs[i].ClusterID, configs[i].Members = cluster, members
		configs[i].LocalGraphNodePropertyIndexes = []rhiza.GraphNodePropertyIndex{{Label: "Item", Property: "name"}}
		raw, err := json.Marshal(configs[i])
		if err != nil {
			t.Fatal(err)
		}
		paths[i] = filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(paths[i], raw, 0600); err != nil {
			t.Fatal(err)
		}
		_ = listeners[i].Close()
	}
	type voter struct {
		stdin     io.WriteCloser
		done      chan error
		log       bytes.Buffer
		file, url string
	}
	var live [3]*voter
	stop := func(i int) {
		t.Helper()
		v := live[i]
		if v == nil {
			return
		}
		live[i] = nil
		_ = v.stdin.Close()
		if err := <-v.done; err != nil {
			t.Errorf("voter %d: %v: %s", i, err, v.log.String())
		}
	}
	start := func(i int) {
		t.Helper()
		v := &voter{file: filepath.Join(t.TempDir(), "ready"), done: make(chan error, 1)}
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPersistentVoters$", "--", "persistent-voter-child", v.file)
		cmd.Env = []string{"RHIZA_APP_MODE=direct", "RHIZA_PVC_CONFIG=" + paths[i]}
		cmd.Stdout, cmd.Stderr = &v.log, &v.log
		pipe, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		v.stdin = pipe
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		go func() { v.done <- cmd.Wait() }()
		live[i] = v
	}
	wait := func(i int) {
		t.Helper()
		v := live[i]
		for {
			select {
			case err := <-v.done:
				live[i] = nil
				t.Fatalf("startup %d: %v: %s", i, err, v.log.String())
			case <-time.After(20 * time.Millisecond):
				if url, err := os.ReadFile(v.file); err == nil && len(url) > 0 {
					v.url = string(url)
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.url+"/readyz", nil)
					if err != nil {
						t.Fatal(err)
					}
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						t.Fatalf("voter %d not ready: %s", i, resp.Status)
					}
					return
				}
			}
		}
	}
	for i := range live {
		defer stop(i)
		start(i)
	}
	for i := range live {
		wait(i)
	}
	post := func(i int, path, body string, out any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", live[i].url+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(out) != nil {
			t.Fatalf("%s on voter %d: %s", path, i, resp.Status)
		}
	}
	var ack rhiza.GraphExecuteResponse
	for i, body := range []string{
		"{\"request_id\":\"g0\",\"cypher\":\"CREATE (:Item {name: $name})\",\"args\":{\"name\":\"tea\"}}",
		"{\"request_id\":\"g4\",\"cypher\":\"CREATE (:Item {name: $name})\",\"args\":{\"name\":\"cup\"}}",
		"{\"request_id\":\"g5\",\"cypher\":\"MATCH (a:Item {name: $from}), (b:Item {name: $to}) CREATE (a)-[:LINK]->(b)\",\"args\":{\"from\":\"tea\",\"to\":\"cup\"}}",
	} {
		ack = rhiza.GraphExecuteResponse{}
		post(0, "/graph/execute", body, &ack)
		if ack.Status != rhiza.MutationCommitted || !ack.Applied {
			t.Fatalf("graph write %d: %+v", i, ack)
		}
	}
	stop(2)
	var receipt rhiza.ExecuteResponse
	post(0, "/execute", "{\"request_id\":\"offline-write\",\"sql\":\"INSERT INTO application_items VALUES (1, 'ok', 'offline')\"}", &receipt)
	if receipt.Status != rhiza.MutationCommitted {
		t.Fatal(receipt.Status)
	}
	start(2)
	wait(2)
	for i := range live {
		var reachable rhiza.GraphReachableResult
		post(i, "/graph/reachable", "{\"start_label\":\"Item\",\"start_property\":\"name\",\"start_value\":\"tea\",\"edge_type\":\"LINK\",\"node_label\":\"Item\",\"result_property\":\"name\",\"max_depth\":2,\"max_results\":10,\"max_scanned_edges\":10,\"max_bytes\":1024,\"consistency\":\"linearizable\"}", &reachable)
		if !reachable.StartFound || len(reachable.Nodes) != 1 || reachable.Nodes[0].Value != "cup" || reachable.Nodes[0].Distance != 1 {
			t.Fatalf("voter %d: %+v", i, reachable)
		}
		var status rhiza.RequestStatusResponse
		post(i, "/request/status", "{\"kind\":\"graph\",\"request_id\":\"g5\"}", &status)
		if status.Receipt == nil || *status.Receipt != ack.MutationReceipt || status.State != string(ack.Status) {
			t.Fatalf("voter %d: unexpected edge receipt %+v", i, status)
		}
		var rows rhiza.QueryResponse
		post(i, "/query", "{\"sql\":\"SELECT note FROM application_items\",\"consistency\":\"linearizable\"}", &rows)
		if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != "offline" {
			t.Fatalf("voter %d did not catch up: %v", i, rows.Rows)
		}
	}
}
