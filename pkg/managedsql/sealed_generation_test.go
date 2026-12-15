package managedsql

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	objectstore "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/mrchypark/rhiza/pkg/recovery"
)

// Deliberately keep all three voters alive. Only the independent archive
// manager sees the seal directly; the original hosts must not trust their
// cached published tip.
func TestManagedBeforeAckSealedGenerationLiveQuorum(t *testing.T) {
	configs, fixture := sqlCluster(t)
	fixture.source.deferCheckpoints.Store(true)
	var hosts []*Host
	for _, config := range configs {
		config.ExperimentalGenerationGuard = true
		h, err := fixture.open(context.Background(), config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := fixture.closeHost(h); err != nil {
				t.Error(err)
			}
		})
		hosts = append(hosts, h)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	for _, h := range hosts {
		awaitPublicInternalReady(t, ctx, h)
	}
	sql := ExecuteRequest{RequestID: "seal-schema", SQL: "CREATE TABLE seal_source(id INTEGER PRIMARY KEY)"}
	kv := network.KVMutationRequest{RequestID: "seal-put", Key: "old", Value: []byte("value")}
	if ack, err := hosts[0].Execute(ctx, sql); err != nil || ack.Status != types.MutationCommitted {
		t.Fatalf("SQL seed: %+v %v", ack, err)
	}
	ack, err := hosts[0].KVMutate(ctx, "put", kv)
	if err != nil || ack.Status != types.MutationCommitted {
		t.Fatalf("KV seed: %+v %v", ack, err)
	}
	query := QueryRequest{SQL: "SELECT COUNT(*) FROM seal_source", Consistency: "linearizable"}
	batch := []ExperimentalBatchQuery{{SQL: "SELECT COUNT(*) FROM seal_source"}, {SQL: "SELECT 9007199254740993"}}
	read := network.KVGetRequest{Key: kv.Key, Consistency: "linearizable"}
	for _, h := range hosts {
		if _, err := h.Query(ctx, query); err != nil {
			t.Fatal(err)
		}
		if result, err := h.ExperimentalQueryBatch(ctx, batch); err != nil || len(result.Results) != 2 || result.Results[0].Rows[0][0] != int64(0) || result.Results[1].Rows[0][0] != int64(9007199254740993) {
			t.Fatalf("batch before seal: %+v %v", result, err)
		}
		if result, err := h.KVGet(ctx, read); err != nil || !result.Found || result.AppliedSlot < ack.Slot {
			t.Fatalf("KV before seal: %+v %v", result, err)
		}
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if result, err := hosts[0].ExperimentalQueryBatch(canceled, batch); !errors.Is(err, context.Canceled) || len(result.Results) != 0 {
		t.Fatalf("canceled batch: %+v %v", result, err)
	}
	before := hostApplicationDecisionCount(t, ctx, configs[0])
	cfg := configs[0].Runtime
	prefix := fixture.source.finalPrefix
	bucket, err := objectstore.NewBucketForNamespace(ctx, objectstore.Config{
		Provider: objectstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket,
		Region: cfg.ObjStoreRegion, Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey,
	}, prefix)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	sealer, err := recovery.NewAppendOnlyManager(bucket, prefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	if err := sealer.SealForRecovery(ctx, "stop-old-generation"); err != nil {
		t.Fatal(err)
	}
	blocked := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatalf("%s: expected live archive denial, got %v", op, err)
		}
	}
	for _, h := range hosts {
		if err := h.Ready(ctx); err != nil {
			t.Fatalf("local readiness lost: %v", err)
		}
		if result, err := h.KVGet(ctx, network.KVGetRequest{Key: kv.Key}); err != nil || !result.Found {
			t.Fatalf("local read: %+v %v", result, err)
		}
		_, err := h.Query(ctx, query)
		blocked("linearizable SQL", err)
		batchResult, err := h.ExperimentalQueryBatch(ctx, batch)
		blocked("linearizable SQL batch", err)
		if len(batchResult.Results) != 0 || batchResult.AppliedSlot != 0 {
			t.Fatalf("sealed batch exposed results: %+v", batchResult)
		}
		_, err = h.KVGet(ctx, read)
		blocked("linearizable KV", err)
		_, err = h.Execute(ctx, sql)
		blocked("SQL retry", err)
		_, err = h.KVMutate(ctx, "put", kv)
		blocked("KV retry", err)
		_, err = h.Execute(ctx, ExecuteRequest{RequestID: "new", SQL: "INSERT INTO seal_source VALUES (1)"})
		blocked("new SQL", err)
		_, err = h.KVMutate(ctx, "put", network.KVMutationRequest{RequestID: "new-kv", Key: "new", Value: kv.Value})
		blocked("new KV", err)
		_, err = h.RequestStatus(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: "absent"})
		blocked("missing status", err)
		for _, selector := range []network.RequestStatusRequest{{Kind: "sql", RequestID: sql.RequestID}, {Kind: "kv", RequestID: kv.RequestID}} {
			_, _, err := h.node.RetainedRequest(ctx, selector.Kind, selector.RequestID)
			blocked("retained original", err)
			status, err := h.RequestStatus(ctx, selector)
			blocked("retained status", err)
			if status.Receipt != nil {
				t.Fatal("sealed status exposed a receipt")
			}
			result, err := h.RecoverRequest(ctx, selector)
			blocked("retained recovery", err)
			if !errors.Is(err, network.ErrCommitUnknown) || result.SQL != nil || result.KV != nil {
				t.Fatalf("sealed recovery returned a confirmed outcome: %+v %v", result, err)
			}
		}
	}
	if after := hostApplicationDecisionCount(t, ctx, configs[0]); after != before {
		t.Fatalf("sealed generation submitted application commands: %d -> %d", before, after)
	}
	if err := sealer.VerifyRecoverySeal(ctx, "stop-old-generation"); err != nil {
		t.Fatal(err)
	}
}

func TestManagedBeforeAckGraphForkLiveQuorums(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	const protocol = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
	src, source := sqlClusterForProtocol(t, protocol)
	cfg := src[0].Runtime
	dst, target := sqlClusterWithIdentity(t, protocol, 3, types.ObjectStoreDurabilityBeforeAck, cfg.EnableReconfiguration,
		func(f *sqlStatusFixture, id types.NodeID, _ int) string { return f.reservePeer(t, id) }, "graph-restored-", cfg.ObjStoreEndpoint)
	open := func(f *sqlStatusFixture, c Config) *Host {
		t.Helper()
		h, err := f.open(context.Background(), c)
		if err != nil {
			t.Fatal("open Graph voter", err)
		}
		t.Cleanup(func() {
			if err := f.closeHost(h); err != nil && (f != source || !onlyArchiveSealed(err)) {
				t.Error(err)
			}
		})
		return h
	}
	var old, fresh []*Host
	for _, c := range src {
		c.ExperimentalGenerationGuard = true
		old = append(old, open(source, c))
	}
	seed := types.GraphCommand{RequestID: "graph-before", Cypher: "CREATE (:Item {n: 9})"}
	next := types.GraphCommand{RequestID: "graph-after", Cypher: "CREATE (:Item {n: 10})"}
	ack, err := old[0].GraphExecute(ctx, seed)
	if err != nil || ack.Status != types.MutationCommitted || !ack.Applied {
		t.Fatalf("seed Graph: %+v %v", ack, err)
	}
	query := network.GraphQueryRequest{Cypher: "MATCH (n:Item) RETURN n.n ORDER BY n.n", Consistency: "linearizable"}
	check := func(h *Host, count int, command types.GraphCommand, receipt types.MutationReceipt) {
		t.Helper()
		rows, err := h.GraphQuery(ctx, query)
		if err != nil || len(rows.Rows) != count {
			t.Fatalf("Graph rows: %+v %v", rows, err)
		}
		for i, row := range rows.Rows {
			if len(row) != 1 || row[0] != int64(9+i) {
				t.Fatalf("unexpected Graph value: %+v", row)
			}
		}
		got, err := h.RecoverRequest(ctx, network.RequestStatusRequest{Kind: "graph", RequestID: command.RequestID})
		if err != nil || got.Graph == nil || got.Graph.MutationReceipt != receipt {
			t.Fatalf("Graph receipt: %+v %v", got, err)
		}
	}
	for _, h := range old {
		waitGraphHostPublicReady(t, ctx, h)
		check(h, 1, seed, ack.MutationReceipt)
	}
	bucket, err := objectstore.NewBucketWithoutProvisioning(ctx, objectstore.Config{
		Provider: objectstore.ProviderS3, Endpoint: cfg.ObjStoreEndpoint, Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion,
		Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	sealer, err := recovery.NewAppendOnlyManagerWithValueValidator(bucket, source.source.finalPrefix, 1, types.ValidateManagedGraphExecutionPolicy)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	const op = "graph-live-cut"
	if err := sealer.SealForRecovery(ctx, op); err != nil {
		t.Fatal(err)
	}
	d := dst[0].Runtime
	cut, err := recovery.Fork(ctx, bucket, recovery.ForkOptions{
		SourcePrefix: source.source.finalPrefix, TargetPrefix: target.source.finalPrefix, OperationID: op,
		ApplicationProtocol: protocol, Reconfiguration: cfg.EnableReconfiguration,
		SourceBootstrap: quepaxa.Cluster{ConfigID: 1, Members: cfg.Members}, TargetMembers: d.Members,
		TargetMembership: recovery.NewMembershipRecord(string(d.ClusterID), d.Members, string(d.ObjStoreDurability)),
	})
	if err != nil {
		t.Fatal("Graph fork", err)
	}
	anchor, pin, err := recovery.ReadGenerationAnchor(ctx, bucket, target.source.finalPrefix)
	if err != nil || anchor.OperationID != op || anchor.ApplicationProtocol != protocol || anchor.SourceTip != cut.Tip ||
		cut.Tip < ack.Slot || anchor.SourceManifest != cut.ManifestHash || anchor.SourcePrefixHash != cut.PrefixHash {
		t.Fatal("Graph anchor", err)
	}
	for i := range dst {
		dst[i].ExperimentalGenerationGuard, dst[i].RecoveryAnchorHash = true, pin
	}
	bad := dst[0]
	bad.ExperimentalGenerationGuard = false
	if h, err := target.open(ctx, bad); err == nil {
		_ = target.closeHost(h)
		t.Fatal("unguarded Graph restore accepted")
	}
	for _, c := range dst {
		fresh = append(fresh, open(target, c))
	}
	for _, h := range fresh {
		waitGraphHostPublicReady(t, ctx, h)
		check(h, 1, seed, ack.MutationReceipt)
	}
	for _, h := range old {
		if err := h.Ready(ctx); err != nil {
			t.Fatal("source stopped", err)
		}
		for _, cmd := range []types.GraphCommand{seed, next} {
			if _, err := h.GraphExecute(ctx, cmd); !errors.Is(err, network.ErrDurabilityUnavailable) {
				t.Fatal("sealed Graph write", err)
			}
			sel := network.RequestStatusRequest{Kind: "graph", RequestID: cmd.RequestID}
			if got, err := h.RequestStatus(ctx, sel); !errors.Is(err, network.ErrDurabilityUnavailable) || got.Receipt != nil {
				t.Fatal("sealed Graph status", err)
			}
		}
		if got, err := h.RecoverRequest(ctx, network.RequestStatusRequest{Kind: "graph", RequestID: seed.RequestID}); !errors.Is(err, network.ErrDurabilityUnavailable) || got.Graph != nil {
			t.Fatal("sealed Graph receipt", err)
		}
		if _, err := h.GraphQuery(ctx, query); !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatal("sealed Graph read", err)
		}
	}
	post, err := fresh[1].GraphExecute(ctx, next)
	if err != nil || post.Status != types.MutationCommitted || !post.Applied || post.Slot <= cut.Tip {
		t.Fatalf("Graph after cut: %+v %v", post, err)
	}
	for _, h := range fresh {
		check(h, 2, next, post.MutationReceipt)
	}
	if err := target.closeHost(fresh[0]); err != nil {
		t.Fatal(err)
	}
	reopened := open(target, dst[0])
	waitGraphHostPublicReady(t, ctx, reopened)
	check(reopened, 2, seed, ack.MutationReceipt)
	check(reopened, 2, next, post.MutationReceipt)
	requireSealedSourceReopenDenied(t, ctx, source, old[0], src[0])
	if err := sealer.VerifyRecoverySeal(ctx, op); err != nil {
		t.Fatal(err)
	}
}

func TestManagedBeforeAckForkLiveQuorums(t *testing.T) {
	runManagedForkLiveQuorums(t, types.ObjectStoreDurabilityBeforeAck, false)
}

func TestManagedAsyncForkLiveQuorums(t *testing.T) {
	runManagedForkLiveQuorums(t, types.ObjectStoreDurabilityAsync, false)
}

func TestManagedBeforeAckOperatorLiveQuorums(t *testing.T) {
	runManagedForkLiveQuorums(t, types.ObjectStoreDurabilityBeforeAck, true)
}

func TestManagedBeforeAckOperatorForkAfterTotalQuorumLoss(t *testing.T) {
	runManagedFork(t, types.ObjectStoreDurabilityBeforeAck, true, true)
}

type fixtureGuardCheck func(operator.V1Alpha2GuardScope) error

func (check fixtureGuardCheck) VerifyBeforeAckGuards(_ context.Context, scope operator.V1Alpha2GuardScope) error {
	return check(scope)
}

func runManagedForkLiveQuorums(t *testing.T, durability types.ObjectStoreDurability, viaOperator bool) {
	runManagedFork(t, durability, viaOperator, false)
}

func runManagedFork(t *testing.T, durability types.ObjectStoreDurability, viaOperator, stopSource bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	var configs []Config
	var source *sqlStatusFixture
	var recoveryWire *sqlWireControl
	var sourceEndpoint *httptest.Server
	var recoveryEndpoint string
	if stopSource {
		// Only the ACK cut will populate the operator and target store.
		var store *httptest.Server
		store, recoveryWire = sqlWireStore(t)
		var wire *sqlWireControl
		sourceEndpoint, wire = sqlWireStore(t)
		configs, source = sqlClusterWithIdentity(t, sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol, 3, durability, false,
			func(f *sqlStatusFixture, id types.NodeID, _ int) string { return f.reservePeer(t, id) },
			"", strings.TrimPrefix(sourceEndpoint.URL, "http://"))
		wire.finalPrefix = source.source.finalPrefix
		source.source = wire
		recoveryEndpoint = strings.TrimPrefix(store.URL, "http://")
	} else {
		configs, source = sqlClusterWithDurability(t, durability)
		recoveryEndpoint = configs[0].Runtime.ObjStoreEndpoint
	}
	async := durability == types.ObjectStoreDurabilityAsync
	var holdBlocks atomic.Bool
	var releaseBlocks func()
	if async {
		// A checkpoint may call SyncThrough independently of the archive
		// ticker. Hold immutable source blocks, not HEAD (needed to seal).
		wire := source.source
		wire.putEnabled = &holdBlocks
		wire.putPrefix = "/bucket/" + wire.finalPrefix + "/archive/blocks/"
		wire.putReady, wire.putRelease = make(chan string), make(chan struct{})
		releaseBlocks = sync.OnceFunc(func() { close(wire.putRelease) })
		defer releaseBlocks()
		for i := range configs {
			configs[i].Runtime.ObjStoreSyncInterval = 100 * time.Millisecond
		}
	}
	cfg := configs[0].Runtime
	protocol := configs[0].Plan.ApplicationProtocol
	targetConfigs, target := sqlClusterWithIdentity(t, protocol, 3, durability, cfg.EnableReconfiguration,
		func(f *sqlStatusFixture, id types.NodeID, _ int) string { return f.reservePeer(t, id) }, "restored-", recoveryEndpoint)
	var verifyTarget func() error
	for i := range targetConfigs {
		targetConfigs[i].ExperimentalGenerationGuard = true
	}
	open := func(f *sqlStatusFixture, configs []Config, pin [32]byte) []*Host {
		t.Helper()
		var hosts []*Host
		for _, c := range configs {
			c.ExperimentalGenerationGuard, c.RecoveryAnchorHash = true, pin
			if f == target && viaOperator {
				if err := verifyTarget(); err != nil {
					t.Fatal("verify before target open", err)
				}
			}
			host, err := f.open(context.Background(), c)
			if err != nil {
				t.Fatal("open guarded voter", err)
			}
			t.Cleanup(func() {
				if f == target {
					wire := source.source
					if stopSource {
						wire = recoveryWire
					}
					wire.closingForkTarget.Store(target.source)
				}
				if err := f.closeHost(host); err != nil && (f != source || !onlyArchiveSealed(err)) {
					t.Error(err)
				}
			})
			hosts = append(hosts, host)
		}
		for _, host := range hosts {
			awaitPublicInternalReady(t, ctx, host)
		}
		return hosts
	}
	old := open(source, configs, [32]byte{})
	sql := ExecuteRequest{RequestID: "seed", SQL: "CREATE TABLE restored(id INTEGER PRIMARY KEY)"}
	ddl, err := old[0].Execute(ctx, sql)
	if err != nil || ddl.Status != types.MutationCommitted {
		t.Fatalf("seed SQL: %+v %v", ddl, err)
	}
	var ddlCut wireSnapshot
	if stopSource {
		ddlCut = source.source.snapshot()
	}
	put := network.KVMutationRequest{RequestID: "key", Key: "a", Value: []byte("stored")}
	ack, err := old[1].KVMutate(ctx, "put", put)
	if err != nil || ack.Status != types.MutationCommitted {
		t.Fatalf("seed KV: %+v %v", ack, err)
	}
	seed := ExecuteRequest{RequestID: "pre-loss", SQL: "INSERT INTO restored VALUES(7)"}
	var seedAck ExecuteResponse
	if stopSource {
		kvCut := source.source.snapshot()
		seedAck, err = old[2].Execute(ctx, seed)
		sqlCut := source.source.snapshot()
		if err != nil || seedAck.Status != types.MutationCommitted {
			t.Fatalf("pre-loss SQL: %+v %v", seedAck, err)
		}
		for i, h := range old {
			if err := source.closeHost(h); err != nil {
				t.Fatalf("drain source %d: %v", i, err)
			}
		}
		// The fixture is the sole creator. Remove all reservations required
		// by fixture.open and release the actual QUIC transports and sockets.
		source.mu.Lock()
		peers := source.peers
		source.peers = nil
		source.mu.Unlock()
		for i, h := range old {
			p := peers[h.cfg.Runtime.NodeID]
			if p == nil || h.Ready(ctx) == nil {
				t.Fatalf("source %d missing reservation or still ready", i)
			}
			if err := p.close(); err != nil {
				t.Fatalf("close source peer %d: %v", i, err)
			}
		}
		// Join outstanding source HTTP handlers before any recovery reads.
		// Shutdown publications remain confined to the discarded source store.
		sourceEndpoint.Close()
		ddlDB := restoreACKCut(t, ctx, configs[0], source.source.finalPrefix, ddlCut, ddl.Slot)
		requireCutRows(t, ctx, ddlDB, "SELECT CAST(count(*) AS TEXT) FROM restored", "0")
		requireCutReceipt(t, ctx, ddlDB, types.MutationSQL, sql.RequestID, ddl.MutationReceipt)
		if err := checkCutReceipt(ctx, ddlDB, types.MutationKV, put.RequestID, ack.MutationReceipt); !errors.Is(err, errMissingACK) {
			t.Fatalf("missing KV publication control: want missing ACK, got %v", err)
		}
		kvDB := restoreACKCut(t, ctx, configs[0], source.source.finalPrefix, kvCut, ack.Slot)
		requireCutReceipt(t, ctx, kvDB, types.MutationSQL, sql.RequestID, ddl.MutationReceipt)
		requireCutReceipt(t, ctx, kvDB, types.MutationKV, put.RequestID, ack.MutationReceipt)
		if v, found, err := kvDB.KVGet(ctx, put.Key, time.Now()); err != nil || !found || string(v) != "stored" {
			t.Fatalf("KV ACK snapshot: %q found=%t err=%v", v, found, err)
		}
		recoveryWire.install(sqlCut)
		for _, c := range targetConfigs {
			if files, err := os.ReadDir(c.Runtime.DataDir); err != nil || len(files) != 0 {
				t.Fatalf("target %s not empty: %v %v", c.Runtime.NodeID, files, err)
			}
		}
	}
	var unpublished uint64
	suffixID := network.RequestStatusRequest{Kind: "sql", RequestID: "unpublished"}
	if async {
		if err := source.closeHost(old[1]); err != nil {
			t.Fatal(err)
		}
		old[1] = open(source, configs[1:2], [32]byte{})[0]
		holdBlocks.Store(true)
		suffix, err := old[0].Execute(ctx, ExecuteRequest{RequestID: suffixID.RequestID, SQL: "INSERT INTO restored VALUES(2)"})
		if err != nil || suffix.Status != types.MutationCommitted || suffix.Slot <= ack.Slot {
			t.Fatalf("unpublished suffix: %+v %v", suffix, err)
		}
		unpublished = uint64(suffix.Slot)
		status, err := old[0].RequestStatus(ctx, suffixID)
		if err != nil || status.State != string(suffix.Status) || status.Receipt == nil || *status.Receipt != suffix.MutationReceipt {
			t.Fatalf("source suffix status: %+v %v", status, err)
		}
		got, err := old[0].RecoverRequest(ctx, suffixID)
		if err != nil || got.SQL == nil || got.SQL.MutationReceipt != suffix.MutationReceipt {
			t.Fatalf("source suffix receipt: %+v %v", got, err)
		}
		select {
		case <-source.source.putReady:
		case <-ctx.Done():
			t.Fatal("no source publication reached the block gate", ctx.Err())
		}
	}
	bucket, err := objectstore.NewBucketWithoutProvisioning(ctx, objectstore.Config{
		Provider: objectstore.ProviderS3, Endpoint: recoveryEndpoint, Bucket: cfg.ObjStoreBucket, Region: cfg.ObjStoreRegion,
		Insecure: cfg.ObjStoreInsecure, AccessKey: cfg.ObjStoreAccessKey, SecretKey: cfg.ObjStoreSecretKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	sealer, err := recovery.NewAppendOnlyManager(bucket, source.source.finalPrefix, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	operation := "managed-live-cut"
	var result recovery.ForkResult
	var expectedPin [32]byte
	if viaOperator {
		src, dst := configs[0], targetConfigs[0]
		status, err := dst.Store.Load(ctx, dst.Ref)
		if err != nil {
			t.Fatal(err)
		}
		bootstrap, err := status.BootstrapPlan()
		if err != nil {
			t.Fatal(err)
		}
		admission, err := operator.LoadV1Alpha2Admission(ctx, src.Store, src.Ref)
		if err != nil {
			t.Fatal(err)
		}
		// This test alone constructs every writer. No controller can create
		// replicas and there are no external effects or independent clients.
		guards := fixtureGuardCheck(func(s operator.V1Alpha2GuardScope) error {
			if s.OperationID == "" || s.Source != admission.Authority() || s.SourcePrefix != source.source.finalPrefix ||
				s.SourceBinding != src.Plan.PhysicalBinding || s.Target != dst.Ref || s.TargetAssignment != dst.Plan ||
				s.TargetPrefix != target.source.finalPrefix || len(old) != 3 || len(targetConfigs) != 3 {
				return errors.New("outside guarded fixture")
			}
			for i, h := range old {
				c := targetConfigs[i]
				if !h.cfg.ExperimentalGenerationGuard || h.cfg.Ref != src.Ref || h.cfg.Plan != src.Plan ||
					h.cfg.Runtime.ObjStoreDurability != types.ObjectStoreDurabilityBeforeAck ||
					!c.ExperimentalGenerationGuard || c.Ref != dst.Ref || c.Plan != dst.Plan ||
					c.Runtime.ObjStoreDurability != types.ObjectStoreDurabilityBeforeAck {
					return errors.New("unguarded fixture writer")
				}
			}
			return nil
		})
		req := operator.V1Alpha2BeforeAckRequest{Source: src.Ref, SourceRoot: src.StorageRoot, SourcePrefix: source.source.finalPrefix,
			RequestID: operation, Guards: guards, Target: operator.V1Alpha2BeforeAckTarget{
				Ref: dst.Ref, Assignment: dst.Plan, Bootstrap: bootstrap, StorageRoot: dst.StorageRoot}}
		out, err := operator.ExecuteV1Alpha2BeforeAckRecovery(ctx, src.Store, bucket, req)
		if err != nil {
			t.Fatal("operator recovery", err)
		}
		if stopSource {
			again, err := operator.ExecuteV1Alpha2BeforeAckRecovery(ctx, src.Store, bucket, req)
			if err != nil || again != out || out.Cut.Tip < seedAck.Slot {
				t.Fatalf("recovery retry or ACK coverage: first=%+v retry=%+v err=%v", out, again, err)
			}
		}
		operation, result, expectedPin = out.OperationID, out.Cut, out.AnchorHash
		verifyTarget = func() error {
			return operator.VerifyV1Alpha2BeforeAckTarget(ctx, src.Store, bucket, req, out)
		}
		if err := verifyTarget(); err != nil {
			t.Fatal("verify before negative open", err)
		}
	} else {
		if err := sealer.SealForRecovery(ctx, operation); err != nil {
			t.Fatal(err)
		}
		if async {
			releaseBlocks()
		}
		dst := targetConfigs[0].Runtime
		options := recovery.ForkOptions{
			SourcePrefix: source.source.finalPrefix, TargetPrefix: target.source.finalPrefix, OperationID: operation,
			ApplicationProtocol: protocol, Reconfiguration: cfg.EnableReconfiguration,
			SourceBootstrap: quepaxa.Cluster{ConfigID: 1, Members: cfg.Members}, TargetMembers: dst.Members,
			TargetMembership: recovery.NewMembershipRecord(string(dst.ClusterID), dst.Members, string(dst.ObjStoreDurability)),
		}
		result, err = recovery.Fork(ctx, bucket, options)
		if err != nil {
			t.Fatal("fork", err)
		}
	}
	anchor, pin, err := recovery.ReadGenerationAnchor(ctx, bucket, target.source.finalPrefix)
	if viaOperator && pin != expectedPin {
		t.Fatal("operator anchor mismatch")
	}
	if err != nil || anchor.OperationID != operation || anchor.SourceTip != result.Tip || anchor.SourcePrefixHash != result.PrefixHash ||
		anchor.SourceManifest != result.ManifestHash || result.Tip < ack.Slot || result.Tip < ddl.Slot {
		t.Fatal("incorrect sealed cut", err)
	}
	if async && result.Tip >= unpublished {
		t.Fatal("expected an acknowledged but unpublished suffix")
	}
	bad := targetConfigs[0]
	bad.ExperimentalGenerationGuard, bad.RecoveryAnchorHash = true, pin
	bad.RecoveryAnchorHash[0] ^= 1
	if h, err := target.open(ctx, bad); err == nil {
		_ = target.closeHost(h)
		t.Fatal("wrong anchor accepted")
	}
	fresh := open(target, targetConfigs, pin)
	checkSuffixAbsent := func(h *Host) {
		t.Helper()
		status, err := h.RequestStatus(ctx, suffixID)
		if err != nil || status.State != "unknown_or_expired" || status.Receipt != nil || status.Tip < result.Tip {
			t.Fatalf("target suffix status: %+v %v", status, err)
		}
		if _, found, err := h.node.RetainedRequest(ctx, suffixID.Kind, suffixID.RequestID); err != nil || found {
			t.Fatalf("target suffix original: found=%t err=%v", found, err)
		}
		got, err := h.RecoverRequest(ctx, suffixID)
		if !errors.Is(err, network.ErrCommitUnknown) || got.SQL != nil || got.KV != nil || got.Graph != nil {
			t.Fatalf("target suffix recovery: %+v %v", got, err)
		}
	}
	for _, h := range fresh {
		if async {
			checkSuffixAbsent(h)
		}
		v, err := h.KVGet(ctx, network.KVGetRequest{Key: put.Key, Consistency: "linearizable"})
		if err != nil || !v.Found || string(v.Value) != "stored" {
			t.Fatalf("restored KV: %+v %v", v, err)
		}
		got, err := h.RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: sql.RequestID})
		if err != nil || got.SQL == nil || got.SQL.MutationReceipt != ddl.MutationReceipt {
			t.Fatalf("SQL receipt: %+v %v", got, err)
		}
		got, err = h.RecoverRequest(ctx, network.RequestStatusRequest{Kind: "kv", RequestID: put.RequestID})
		if err != nil || got.KV == nil || got.KV.MutationReceipt != ack.MutationReceipt {
			t.Fatalf("KV receipt: %+v %v", got, err)
		}
	}
	write := ExecuteRequest{RequestID: "new-write", SQL: "INSERT INTO restored VALUES(1)"}
	nonce := strings.Repeat("a", 64)
	token := fresh[0].cfg.Runtime.AdminToken
	probe, err := fresh[0].GuardProbe(ctx, "Bearer "+token, nonce)
	if err != nil || !network.VerifyRecoveryProbe(probe, nonce, token) || !probe.Status.Quorum ||
		probe.Status.Durability != string(durability) || probe.Status.AppliedTip < uint64(result.Tip) {
		t.Fatalf("restored voter probe failed: %v", err)
	}
	query := QueryRequest{SQL: "SELECT COUNT(*) FROM restored", Consistency: "linearizable"}
	if stopSource {
		checkRows := func(h *Host, ids ...int64) {
			t.Helper()
			rows, err := h.Query(ctx, QueryRequest{SQL: "SELECT id FROM restored ORDER BY id", Consistency: "linearizable"})
			if err != nil || len(rows.Rows) != len(ids) {
				t.Fatalf("restored rows: %+v %v", rows, err)
			}
			for i, id := range ids {
				if len(rows.Rows[i]) != 1 || rows.Rows[i][0] != id {
					t.Fatalf("restored rows: %+v, want %v", rows.Rows, ids)
				}
			}
		}
		for _, h := range fresh {
			checkRows(h, 7)
			got, err := h.RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: seed.RequestID})
			if err != nil || got.SQL == nil || got.SQL.MutationReceipt != seedAck.MutationReceipt {
				t.Fatalf("pre-loss SQL original: %+v %v", got, err)
			}
			retry, err := h.Execute(ctx, seed)
			if err != nil || retry.MutationReceipt != seedAck.MutationReceipt {
				t.Fatalf("pre-loss SQL retry: %+v %v", retry, err)
			}
			kv, err := h.KVMutate(ctx, "put", put)
			if err != nil || kv.MutationReceipt != ack.MutationReceipt {
				t.Fatalf("pre-loss KV retry: %+v %v", kv, err)
			}
		}
		post, err := fresh[0].Execute(ctx, write)
		if err != nil || post.Status != types.MutationCommitted || post.Slot <= result.Tip {
			t.Fatalf("post-loss ACK: %+v %v", post, err)
		}
		for _, h := range fresh {
			retry, err := h.Execute(ctx, write)
			if err != nil || retry.MutationReceipt != post.MutationReceipt {
				t.Fatalf("new SQL retry: %+v %v", retry, err)
			}
			checkRows(h, 1, 7)
		}
		if err := sealer.VerifyRecoverySeal(ctx, operation); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, h := range old {
		if err := h.Ready(ctx); err != nil {
			t.Fatal("source stopped", err)
		}
		if probe, err := h.GuardProbe(ctx, "Bearer "+h.cfg.Runtime.AdminToken, nonce); !errors.Is(err, network.ErrDurabilityUnavailable) || probe.MAC != "" {
			t.Fatal("sealed source returned recovery proof", err)
		}
		if _, err := h.Query(ctx, query); !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatal("sealed source linearizable SQL", err)
		}
		if _, err := h.KVGet(ctx, network.KVGetRequest{Key: put.Key, Consistency: "linearizable"}); !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatal("sealed source linearizable KV", err)
		}
		if got, err := h.KVMutate(ctx, "put", put); !errors.Is(err, network.ErrDurabilityUnavailable) || got.Status == types.MutationCommitted {
			t.Fatalf("sealed source KV retry: %+v %v", got, err)
		}
		if _, err := h.Execute(ctx, write); !errors.Is(err, network.ErrDurabilityUnavailable) {
			t.Fatal("source still writable", err)
		}
	}
	post, err := fresh[0].Execute(ctx, write)
	if err != nil || post.Status != types.MutationCommitted || post.Slot <= result.Tip {
		t.Fatalf("post-cut ACK: %+v %v", post, err)
	}
	for _, h := range fresh {
		rows, err := h.Query(ctx, query)
		if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != int64(1) {
			t.Fatalf("post-cut SQL: %+v %v", rows, err)
		}
	}
	if async {
		if err := target.closeHost(fresh[0]); err != nil {
			t.Fatal(err)
		}
		for _, invalid := range []Config{bad, targetConfigs[0]} {
			if h, err := target.open(ctx, invalid); err == nil {
				_ = target.closeHost(h)
				t.Fatal("restarted anchored target accepted changed or missing pin")
			}
		}
		reopened := open(target, targetConfigs[:1], pin)[0]
		checkSuffixAbsent(reopened)
		got, err := reopened.RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: write.RequestID})
		if err != nil || got.SQL == nil || got.SQL.MutationReceipt != post.MutationReceipt {
			t.Fatalf("restarted target receipt: %+v %v", got, err)
		}
	}
	// Operator recovery changes authority, rejecting startup before archive load.
	// Only the direct forks isolate the seal as the cause of rejection.
	if !viaOperator {
		requireSealedSourceReopenDenied(t, ctx, source, old[0], configs[0])
	}
	if err := sealer.VerifyRecoverySeal(ctx, operation); err != nil {
		t.Fatal(err)
	}
}

func requireSealedSourceReopenDenied(t *testing.T, ctx context.Context, source *sqlStatusFixture, old *Host, cfg Config) {
	t.Helper()
	if err := source.closeHost(old); err != nil && !onlyArchiveSealed(err) {
		t.Fatal("close sealed source", err)
	}
	cfg.ExperimentalGenerationGuard = true
	h, err := source.open(ctx, cfg)
	if err == nil {
		_ = source.closeHost(h)
		t.Fatal("sealed source reopened")
	}
	if !errors.Is(err, recovery.ErrArchiveSealed) {
		t.Fatal("expected sealed source rejection", err)
	}
}

// Old voters may still try to sync an outstanding control decision during
// Close. Only the exact expected seal denial is acceptable, not joined errors.
func onlyArchiveSealed(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		for _, child := range children {
			if !onlyArchiveSealed(child) {
				return false
			}
		}
		return len(children) > 0
	}
	return err == recovery.ErrArchiveSealed
}
