package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/client"
	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/peertest"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
	"github.com/quic-go/quic-go"
)

// sdkBatchQuorum runs all three actual guarded voters on isolated transports.
func sdkBatchQuorum(t *testing.T) (*httptest.Server, managedsql.Config, string) {
	t.Helper()
	ctx := context.Background()
	protocol := sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	cluster, _ := types.ManagedClusterID("uid", 0)
	ns, err := node.ManagedNamespaceFor("", "uid", 0, "assignment", string(cluster))
	if err != nil {
		t.Fatal(err)
	}
	var closing atomic.Bool
	var muFailure sync.Mutex
	var failures []error
	// Check read failures only after hosts and archive handlers have stopped.
	t.Cleanup(func() {
		muFailure.Lock()
		defer muFailure.Unlock()
		for _, err := range failures {
			t.Error(err)
		}
	})
	archive := managedHTTPWireStore(t, func(r *http.Request, err error) {
		if !managedHTTPExpectedCanceledPUT("/bucket/"+ns.FinalPrefix+"/", r.URL.Path, err, errors.Is(r.Context().Err(), context.Canceled), closing.Load()) {
			muFailure.Lock()
			failures = append(failures, fmt.Errorf("archive PUT: %w", err))
			muFailure.Unlock()
		}
	})
	configs := make([]managedsql.Config, 3)
	members := make([]quepaxa.Member, 3)
	transports := make([]*quic.Transport, 3)
	for i := range configs {
		conn, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		transport := &quic.Transport{Conn: conn}
		transports[i] = transport
		t.Cleanup(func() {
			if err := transport.Close(); err != nil {
				t.Error(err)
			}
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
		id, _ := types.ManagedNodeID(fmt.Sprintf("pod-%d", i))
		token := fmt.Sprintf("peer-%d", i)
		members[i] = quepaxa.Member{ID: id, PeerURL: "quic://" + conn.LocalAddr().String(), PublicKey: quepaxa.PublicKey(network.PeerPublicKey(cluster, id, token))}
		configs[i].ExperimentalGenerationGuard = true
		configs[i].Runtime = managedsql.RuntimeConfig{NodeID: id, ClusterID: cluster, ObjStorePrefix: ns.ConfigPrefix, DataDir: t.TempDir(), PeerAddr: conn.LocalAddr().String(), PeerToken: token, AdminToken: "private-admin", ObjStoreProvider: "s3", ObjStoreEndpoint: strings.TrimPrefix(archive.URL, "http://"), ObjStoreInsecure: true, ObjStoreBucket: "bucket", ObjStoreRegion: "us-east-1", ObjStoreAccessKey: "test", ObjStoreSecretKey: "test", ObjStoreDurability: types.ObjectStoreDurabilityBeforeAck}
	}
	for i := range configs {
		configs[i].Runtime.Members = members
	}
	var mu sync.Mutex
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(`{"apiVersion":"rhiza.mrchypark.dev/v1alpha2","kind":"RhizaCluster","metadata":{"name":"cluster","namespace":"ns","uid":"uid","resourceVersion":"1"},"spec":{"logicalID":"logical","genesisIntent":"Create","replicas":3,"workload":{"podTemplate":{"spec":{"containers":[{"name":"app","image":"image"}]}}}},"status":{}}`), &obj); err != nil {
		t.Fatal(err)
	}
	depName, _ := operator.V1Alpha2GenesisDeploymentName("uid")
	kube := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/deployments/") {
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": map[string]any{"name": depName, "namespace": "ns", "uid": "deployment", "resourceVersion": "1", "labels": map[string]any{"rhiza.mrchypark.dev/cluster-uid": "uid", "rhiza.mrchypark.dev/generation": "0"}, "ownerReferences": []any{map[string]any{"apiVersion": operator.V1Alpha2APIVersion, "kind": "RhizaCluster", "name": "cluster", "uid": "uid", "controller": true}}}})
			return
		}
		if r.Method == http.MethodPut {
			var next map[string]json.RawMessage
			if json.NewDecoder(r.Body).Decode(&next) != nil {
				w.WriteHeader(400)
				return
			}
			var oldMeta, newMeta map[string]any
			_ = json.Unmarshal(obj["metadata"], &oldMeta)
			_ = json.Unmarshal(next["metadata"], &newMeta)
			if oldMeta["resourceVersion"] != newMeta["resourceVersion"] {
				w.WriteHeader(409)
				return
			}
			rv, _ := strconv.Atoi(oldMeta["resourceVersion"].(string))
			newMeta["resourceVersion"] = strconv.Itoa(rv + 1)
			next["metadata"], _ = json.Marshal(newMeta)
			obj = next
		}
		_ = json.NewEncoder(w).Encode(obj)
	}))
	t.Cleanup(kube.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	store := &operator.V1Alpha2StatusStore{Kube: &operator.Kubernetes{BaseURL: kube.URL, Namespace: "ns", TokenFile: tokenFile, Client: kube.Client()}}
	ref := operator.V1Alpha2ClusterRef{Name: "cluster", Namespace: "ns", UID: "uid"}
	n := node.New(&configs[0].Runtime)
	source, _, err := n.PreparedStartupBindingDigestsForProtocol(protocol)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := n.ManagedBootstrapPlanDigestForProtocol(source, protocol, protocol)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := operator.NewV1Alpha2ApplicationInitPlan(ref, "logical", "deployment", "assignment", source, digest, protocol)
	if err != nil {
		t.Fatal(err)
	}
	plan.ApplicationProtocol = protocol
	var spec map[string]json.RawMessage
	_ = json.Unmarshal(obj["spec"], &spec)
	spec["applicationProtocol"], _ = json.Marshal(protocol)
	obj["spec"], _ = json.Marshal(spec)
	bootstrap := operator.V1Alpha2BootstrapPlan{ClusterID: cluster, PhysicalBinding: source, EvidenceFormat: protocol, Durability: types.ObjectStoreDurabilityBeforeAck}
	for i, member := range members {
		bootstrap.Members = append(bootstrap.Members, operator.V1Alpha2BootstrapMember{PodUID: fmt.Sprintf("pod-%d", i), Member: member})
	}
	if _, err := operator.InitializeV1Alpha2AuthorityWithBootstrap(ctx, store, ref, depName, plan, bootstrap); err != nil {
		t.Fatal(err)
	}
	hosts := make([]*managedsql.Host, 3)
	for i := range hosts {
		configs[i].Store, configs[i].Ref, configs[i].Plan, configs[i].PodUID = store, ref, plan, fmt.Sprintf("pod-%d", i)
		peerCtx := peertest.WithTransport(ctx, string(cluster), string(configs[i].Runtime.NodeID), configs[i].Runtime.PeerAddr, transports[i])
		h, err := managedsql.Open(peerCtx, configs[i])
		if err != nil {
			t.Fatal(err)
		}
		hosts[i] = h
		t.Cleanup(func() {
			closing.Store(true)
			if err := h.Close(); err != nil && !errors.Is(err, recovery.ErrArchiveSealed) {
				t.Error(err)
			}
		})
	}
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for _, h := range hosts {
		for {
			if err := h.Ready(readyCtx); err == nil {
				break
			} else if readyCtx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	handler, err := managedHandler(hosts[0], "private-admin")
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(handler)
	t.Cleanup(s.Close)
	return s, configs[0], ns.FinalPrefix
}

// Each check binds eight numbers and two distinct byte-bearing values. The
// two shared guards repeat across statements but count only once per batch.
func sdkBoundaryQueries() []rhiza.QueryRequest {
	const checks, chunk, guard = 1250, 90, "scope"
	shared := []byte{0, 255}
	budget := (2 << 20) - len(guard) - len(shared)
	var batch []rhiza.QueryRequest
	for start := 0; start < checks; start += chunk {
		n := min(chunk, checks-start)
		values := strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?,?,?,?,?),", n), ",")
		q := rhiza.QueryRequest{SQL: "WITH inputs(id,c1,c2,c3,c4,c5,c6,c7,label,data) AS (VALUES " + values +
			") SELECT inputs.*,a,b FROM inputs CROSS JOIN sdk_batch WHERE ?='scope' AND ?=x'00ff' ORDER BY id"}
		for i := start; i < start+n; i++ {
			for j := range 8 {
				q.Args = append(q.Args, int64(i+j))
			}
			size := budget / checks
			if i < budget%checks {
				size++
			}
			label := fmt.Sprintf("item-%04d", i)
			data := make([]byte, size-len(label))
			data[0], data[1] = byte(i>>8), byte(i)
			q.Args = append(q.Args, label, data)
		}
		q.Args = append(q.Args, guard, shared)
		batch = append(batch, q)
	}
	return batch
}

func testSDKPackedSnapshot(t *testing.T, ctx context.Context, c *client.Client) {
	const checks, chunk = 1250, 90
	const chunks = (checks + chunk - 1) / chunk
	const at = int64(1700000000)
	const sql = "SELECT ?1,j.value,a,b FROM json_each(?2) AS j CROSS JOIN sdk_batch ORDER BY j.key"
	guard := rhiza.QueryRequest{SQL: "SELECT a,b FROM sdk_batch WHERE ?='scope' AND ?=x'00ff'", Args: []any{"scope", []byte{0, 255}}}
	// Count each SQL and argument occurrence, including both copies of the guard.
	cost := func(q rhiza.QueryRequest) int {
		n := len(q.SQL)
		for _, arg := range q.Args {
			switch v := arg.(type) {
			case string:
				n += len(v)
			case []byte:
				n += len(v)
			default:
				n += 16
			}
		}
		return n
	}
	// ASCII JSON strings: two quotes per item, n-1 commas and two brackets per array.
	free := (2 << 20) - 2*cost(guard) - chunks*(len(sql)+16+1) - 3*checks
	items := make([]string, checks)
	for i := range items {
		size := free / checks
		if i < free%checks {
			size++
		}
		items[i] = fmt.Sprintf("%04d", i) + strings.Repeat("x", size-4)
	}
	plan := []rhiza.QueryRequest{guard}
	for start := 0; start < checks; start += chunk {
		data, err := json.Marshal(items[start:min(start+chunk, checks)])
		if err != nil {
			t.Fatal(err)
		}
		plan = append(plan, rhiza.QueryRequest{SQL: sql, Args: []any{at, string(data)}})
	}
	plan = append(plan, guard)
	total := 0
	for _, q := range plan {
		total += cost(q)
	}
	if total != 2<<20 || len(plan) != 16 {
		t.Fatalf("packed plan: %d bytes, %d queries", total, len(plan))
	}
	results, err := c.QueryBatch(ctx, plan)
	if err != nil || len(results) != len(plan) {
		t.Fatalf("packed snapshot: %d results, %v", len(results), err)
	}
	first := results[0]
	if len(first.Rows) != 1 || len(first.Rows[0]) != 2 {
		t.Fatal("missing initial guard")
	}
	version, ok := first.Rows[0][0].(int64)
	if !ok || version < 0 || version > 15 {
		t.Fatal("invalid guard version")
	}
	seen := 0
	for i, result := range results {
		if result.AppliedSlot != first.AppliedSlot || result.ConsensusTip != first.ConsensusTip {
			t.Fatalf("packed query %d: inconsistent snapshot", i)
		}
		if i == 0 || i == len(results)-1 {
			if !reflect.DeepEqual(result.Rows, [][]any{{version, version}}) {
				t.Fatalf("guard %d: inconsistent values", i)
			}
			continue
		}
		if len(result.Rows) != min(chunk, checks-seen) {
			t.Fatalf("packed query %d: %d rows", i, len(result.Rows))
		}
		for _, row := range result.Rows {
			if !reflect.DeepEqual(row, []any{at, items[seen], version, version}) {
				t.Fatalf("packed check %d: wrong values", seen)
			}
			seen++
		}
	}
	if seen != checks {
		t.Fatalf("packed checks: %d", seen)
	}
}

func TestRealGuardedSDKQueryBatchSnapshotAndSeal(t *testing.T) {
	server, cfg, prefix := sdkBatchQuorum(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := client.NewManagedBearer([]string{server.URL}, "private-admin", nil, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	bad, err := client.NewManagedBearer([]string{server.URL}, "wrong", nil, 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bad.Close() })
	batch := []rhiza.QueryRequest{{SQL: "SELECT a FROM sdk_batch"}, {SQL: "SELECT b FROM sdk_batch"}, {SQL: "SELECT ?,?,?,?", Args: []any{int64(9007199254740993), []byte{0, 255}, "AP8=", nil}}}
	if got, err := bad.QueryBatch(ctx, batch); got != nil || !errors.Is(err, client.ErrReadRejected) {
		t.Fatalf("authentication: %+v %v", got, err)
	}
	for _, req := range []rhiza.ExecuteRequest{{RequestID: "batch-schema", SQL: "CREATE TABLE sdk_batch (a INTEGER, b INTEGER)"}, {RequestID: "batch-seed", SQL: "INSERT INTO sdk_batch VALUES (0,0)"}} {
		ack, err := c.Execute(ctx, req)
		if err != nil || ack.Status != "committed" {
			t.Fatalf("seed: %+v %v", ack, err)
		}
	}
	badBatch := []rhiza.QueryRequest{{SQL: "SELECT a FROM sdk_batch"}, {SQL: "SELECT no_such_column FROM sdk_batch"}}
	if got, err := c.QueryBatch(ctx, badBatch); err == nil || got != nil {
		t.Fatalf("partial batch escaped: %+v %v", got, err)
	}
	start := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		<-start
		for i := 1; i <= 15; i++ {
			ack, err := c.Execute(ctx, rhiza.ExecuteRequest{RequestID: fmt.Sprintf("batch-update-%d", i), SQL: "UPDATE sdk_batch SET a=?, b=?", Args: []any{int64(i), int64(i)}})
			if err != nil || ack.Status != "committed" {
				done <- fmt.Errorf("update: %+v %v", ack, err)
				return
			}
		}
		done <- nil
	}()
	large := sdkBoundaryQueries()
	close(start)
	t.Run("packed-1250", func(t *testing.T) { testSDKPackedSnapshot(t, ctx, c) })
	t.Run("1250-checks-one-snapshot", func(t *testing.T) {
		results, err := c.QueryBatch(ctx, large)
		if err != nil || len(results) != len(large) {
			t.Fatalf("2 MiB batch: %d results, %v", len(results), err)
		}
		var version int64
		checked := 0
		for i, result := range results {
			args := large[i].Args
			if len(result.Rows) != (len(args)-2)/10 || result.AppliedSlot != results[0].AppliedSlot || result.ConsensusTip != results[0].ConsensusTip {
				t.Fatalf("query %d: rows=%d slot=%d tip=%d", i, len(result.Rows), result.AppliedSlot, result.ConsensusTip)
			}
			for j, row := range result.Rows {
				if len(row) != 12 || !reflect.DeepEqual(row[:10], args[j*10:j*10+10]) {
					t.Fatalf("query %d row %d: wrong typed check", i, j)
				}
				a, okA := row[10].(int64)
				b, okB := row[11].(int64)
				if checked == 0 {
					version = a
				}
				if !okA || !okB || a != version || b != version || version < 0 || version > 15 {
					t.Fatalf("query %d row %d: snapshot changed", i, j)
				}
				checked++
			}
		}
		if checked != 1250 {
			t.Fatalf("checked %d rows, want 1250", checked)
		}
		last := large[len(large)-1].Args
		last[len(last)-4] = last[len(last)-4].(string) + "!"
		if got, err := c.QueryBatch(ctx, large); err == nil || got != nil {
			t.Fatalf("2 MiB + 1 byte: %d results, %v", len(got), err)
		}
	})
	for i := 0; i < 15; i++ {
		results, err := c.QueryBatch(ctx, batch)
		if err != nil || len(results) != 3 {
			t.Fatalf("batch: %+v %v", results, err)
		}
		if len(results[0].Rows) != 1 || len(results[1].Rows) != 1 || results[0].Rows[0][0] != results[1].Rows[0][0] || results[0].AppliedSlot != results[1].AppliedSlot || results[0].AppliedSlot != results[2].AppliedSlot || results[0].ConsensusTip != results[2].ConsensusTip {
			t.Fatalf("inconsistent snapshot: %+v", results)
		}
		if !reflect.DeepEqual(results[2].Rows, [][]any{{int64(9007199254740993), []byte{0, 255}, "AP8=", nil}}) {
			t.Fatalf("typed batch: %+v", results[2])
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{Provider: objectstore.ProviderS3, Endpoint: cfg.Runtime.ObjStoreEndpoint, Bucket: cfg.Runtime.ObjStoreBucket, Region: cfg.Runtime.ObjStoreRegion, Insecure: true, AccessKey: cfg.Runtime.ObjStoreAccessKey, SecretKey: cfg.Runtime.ObjStoreSecretKey}, prefix)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	sealer, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	if err := sealer.SealForRecovery(ctx, "sdk-batch-seal"); err != nil {
		t.Fatal(err)
	}
	if err := sealer.VerifyRecoverySeal(ctx, "sdk-batch-seal"); err != nil {
		t.Fatal(err)
	}
	if got, err := c.QueryBatch(ctx, batch); err == nil || got != nil {
		t.Fatalf("sealed batch leaked: %+v %v", got, err)
	}
}
