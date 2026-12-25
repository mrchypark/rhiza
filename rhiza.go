// Package rhiza provides the primary in-process Go API. HTTP is an optional adapter.
package rhiza

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/mrchypark/rhiza/pkg/qlog"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

type Member = quepaxa.Member
type NodeID = quepaxa.NodeID
type PublicKey = quepaxa.PublicKey
type ReplicaMember = network.PeerIdentity

// NewReplicaMember removes a voter's secret while retaining its pinned peer identity.
func NewReplicaMember(clusterID string, member Member) (ReplicaMember, error) {
	return network.NewPeerIdentity(types.ClusterID(clusterID), member)
}

// PeerPublicKey derives the public member identity a peer token grants to one
// node, so embedders can publish members without replicating the secret.
func PeerPublicKey(clusterID, nodeID, token string) PublicKey {
	return quepaxa.PublicKey(network.PeerPublicKey(types.ClusterID(clusterID), quepaxa.NodeID(nodeID), token))
}

type SQLStatement = types.SQLStatement
type SQLStatementOutputRef = types.SQLStatementOutputRef
type SQLStatementResult = types.SQLStatementResult
type GraphCommand = types.GraphCommand
type GraphResult = types.GraphCommandResult
type GraphStreamEvent = types.GraphStreamEvent
type GraphStreamRecord = types.GraphStreamRecord
type NotifyCommand = types.NotifyCommand
type MutationReceipt = types.MutationReceipt
type MutationStatus = types.MutationStatus

type ExecuteRequest = network.ExecuteRequest
type ExecuteResponse = network.ExecuteResponse
type HTTPErrorResponse = network.ErrorResponse
type QueryRequest = network.QueryRequest
type QueryResponse = network.QueryResponse
type KVGetRequest = network.KVGetRequest
type KVGetResponse = network.KVGetResponse
type KVMutationRequest = network.KVMutationRequest
type KVMutationResponse = network.KVMutationResponse
type GraphQueryRequest = network.GraphQueryRequest
type GraphExecuteResponse = network.GraphExecuteResponse
type GraphStreamReadRequest = network.GraphStreamReadRequest
type GraphStreamReadResponse = network.GraphStreamReadResponse
type GraphStreamOffsetRequest = network.GraphStreamOffsetRequest
type GraphStreamOffsetResponse = network.GraphStreamOffsetResponse
type GraphStreamTrimRequest = network.GraphStreamTrimRequest
type GraphReachableRequest = types.GraphReachableRequest
type GraphReachableNode = types.GraphReachableNode
type GraphReachableResult = types.GraphReachableResult
type GraphShortestPathRequest = types.GraphShortestPathRequest
type GraphShortestPath = types.GraphShortestPath
type GraphShortestPathResult = types.GraphShortestPathResult
type GraphNodePropertyIndex = types.GraphNodePropertyIndex
type RequestStatusRequest = network.RequestStatusRequest
type RequestStatusResponse = network.RequestStatusResponse
type ResolveExecuteResult = network.ResolveExecuteResult
type ResolveExecuteState = network.ResolveExecuteState
type ResolveExecuteDurability = network.ResolveExecuteDurability

const (
	ResolveExecuteRetained                = network.ResolveExecuteRetained
	ResolveExecuteUnknownOrExpired        = network.ResolveExecuteUnknownOrExpired
	ResolveExecuteDurabilityConfirmed     = network.ResolveExecuteDurabilityConfirmed
	ResolveExecuteDurabilityNotConfigured = network.ResolveExecuteDurabilityNotConfigured
	ResolveExecuteDurabilityUnknown       = network.ResolveExecuteDurabilityUnknown
)

type ObjectStoreStats = objstore.Stats
type ObjectStoreDurability = types.ObjectStoreDurability

// WithAsyncWrite returns a context that requests quorum/local WAL durability
// without waiting for foreground object-store publication on HA clusters.
// Because the QLog is strictly ordered, the next before-ack write (or background
// archive flush) durably archives the entire preceding async prefix atomically.
// On Local before-ack nodes, WithAsyncWrite skips the synchronous local backup
// barrier while retaining local WAL durability.
func WithAsyncWrite(ctx context.Context) context.Context {
	return network.WithAsyncWrite(ctx)
}

// WithBeforeAckWrite returns a context that waits for foreground object-store
// publication through the write's slot (including any preceding async prefix)
// before acknowledging the write. Fails with ErrDurabilityUnavailable when no
// object-store durability barrier is configured (e.g., disk-only or Local async).
func WithBeforeAckWrite(ctx context.Context) context.Context {
	return network.WithBeforeAckWrite(ctx)
}

// WithRequestDurability returns a context carrying an explicit per-write
// object-store durability override ("", "async", or "before-ack").
func WithRequestDurability(ctx context.Context, durability ObjectStoreDurability) context.Context {
	return network.WithRequestDurability(ctx, durability)
}

// Config contains the durable local path, fixed membership, and peer endpoint.
type Config struct {
	// PreparedStartup selects non-serving, authority-checked prepared recovery.
	// Application write admission is not yet available for this path.
	PreparedStartup *node.PreparedStartupConfig
	// Local disables peer networking and uses a standalone local store. When
	// ObjStore settings are supplied, backups stream automatically and an empty
	// DataDir restores from that archive. The deployment must ensure one writer,
	// including during offline restore. Local backups default to BeforeAck;
	// explicitly select Async to allow acknowledged writes ahead of the backup.
	Local      bool
	ClusterID  string
	NodeID     string
	DataDir    string
	BindAddr   string
	PeerAddr   string
	AdminToken string
	// PeerToken is this process's private peer identity secret. Members carry
	// only public identity, so a replicated membership never holds a secret.
	PeerToken string
	Members   []Member
	// EnableReconfiguration enables certified voter replacement; all voters must opt in.
	// Managed append-only HA uses quorum-authorized learner admission. Unmanaged
	// replacement requires external fencing and learner provisioning.
	EnableReconfiguration bool
	// Learner supplies a new identity absent from the immutable bootstrap members.
	Learner                        *Member
	ObjStoreEndpoint               string
	ObjStoreBucket                 string
	ObjStoreProvider               string
	ObjStoreDir                    string
	ObjStorePrefix                 string
	ObjStoreRegion                 string
	ObjStoreInsecure               bool
	ObjStoreRetries                int
	ObjStoreAccessKey              string
	ObjStoreSecretKey              string
	ObjStoreSessionToken           string
	ObjStoreServiceAccount         string
	ObjStoreAzureTenantID          string
	ObjStoreAzureClientID          string
	ObjStoreAzureClientSecret      string
	ObjStoreAzureStorageAccount    string
	ObjStoreAzureStorageAccountKey string
	ObjStoreAzureConnectionString  string
	ObjStoreAzureUserAssignedID    string
	ObjStoreDurability             ObjectStoreDurability
	// ObjStoreArchiveCompression opts a new direct HA cluster into S2 archive
	// blocks. Every voter and consensus learner must retain this setting.
	ObjStoreArchiveCompression bool `json:",omitempty"`
	// ObjStoreArchiveInline selects inline-s2-v1 at cluster creation.
	// Requires explicit ObjStoreArchiveCompression on every HA voter and
	// consensus learner, with a matching decoder for readers.
	ObjStoreArchiveInline bool `json:",omitempty"`
	ObjStoreSyncInterval  time.Duration
	// ObjStoreBatchDelay adds a linger before archive publication. At zero,
	// HA coalesces writes during admission without waiting on a timer.
	// ConfigFromEnv defaults to zero for HA and 2ms for Local.
	ObjStoreBatchDelay time.Duration
	// ObjStoreGCInterval controls Local backup GC. Non-Local HA checkpoint and
	// archive managers are append-only and perform no online GC.
	ObjStoreGCInterval time.Duration
	// ObjStoreGCGracePeriod delays collection of obsolete backup objects.
	// In Local mode, zero selects 24 hours, including an explicit zero from
	// RHIZA_OBJSTORE_GC_GRACE_PERIOD. Use a positive duration to shorten it.
	ObjStoreGCGracePeriod time.Duration
	CheckpointInterval    time.Duration
	CheckpointTailBytes   int64
	// CheckpointRetainCount retains the latest Local backup snapshots. Zero uses
	// three; CURRENT and active restores remain protected even beyond this count.
	CheckpointRetainCount int
	MaxWALBytes           int64
	// Both zero use 64 concurrent reads / 8 long-poll reads. With an explicit
	// total, zero MaxLongPollReads disables waiting stream reads.
	MaxConcurrentReads int
	MaxLongPollReads   int
	// Runtime tuning (optional; zero values use safe operational defaults).
	WALSyncInterval         time.Duration `json:",omitempty"`
	WALGroupCommitDelay     time.Duration `json:",omitempty"`
	WALAsyncPeriodicSync    bool          `json:",omitempty"`
	GenerationGuardLeaseTTL time.Duration `json:",omitempty"`
	AdmissionLeaseTTL       time.Duration `json:",omitempty"`
	ObjStoreFlushMaxSlots   int           `json:",omitempty"`
	ObjStoreFlushMaxBytes   int64         `json:",omitempty"`
	MaxUnflushedWALBytes    int64         `json:",omitempty"`
	// LocalGraphNodePropertyIndexes are node-local derived indexes. Rhiza
	// reconciles them at open and after checkpoint restore; they are not replicated.
	LocalGraphNodePropertyIndexes []GraphNodePropertyIndex
}

const (
	ConsistencyLocal                    = "local"
	ConsistencyLinearizable             = "linearizable"
	ObjectStoreDurabilityAsync          = types.ObjectStoreDurabilityAsync
	ObjectStoreDurabilityBeforeAck      = types.ObjectStoreDurabilityBeforeAck
	MutationCommitted                   = types.MutationCommitted
	MutationRejected                    = types.MutationRejected
	MutationErrorCodeExecutionFailed    = types.MutationErrorCodeExecutionFailed
	MutationErrorCodePreconditionFailed = types.MutationErrorCodePreconditionFailed
	MutationErrorCodeResourceLimit      = types.MutationErrorCodeResourceLimit
	RequestKindSQL                      = "sql"
	RequestKindKV                       = "kv"
	RequestKindNotify                   = "notify"
	RequestKindGraph                    = "graph"
	RequestStateCommitted               = "committed"
	RequestStateRejected                = "rejected"
	RequestStateUnknownOrExpired        = "unknown_or_expired"
	ObjectStoreProviderFilesystem       = "filesystem"
	ObjectStoreProviderS3               = "s3"
	ObjectStoreProviderGCS              = "gcs"
	ObjectStoreProviderAzure            = "azure"
	HTTPErrorCodeInvalidRequest         = "invalid_request"
	HTTPErrorCodeRequestConflict        = "request_conflict"
	HTTPErrorCodeNotReady               = "not_ready"
	HTTPErrorCodeOverloaded             = "overloaded"
	HTTPErrorCodeDurabilityUnavailable  = "durability_unavailable"
	HTTPErrorCodeCommitUnknown          = "commit_unknown"
	HTTPErrorCodeQuorumUnavailable      = "quorum_unavailable"
	HTTPErrorCodeGraphResourceLimit     = "graph_resource_limit"
	HTTPErrorCodeReadVersionMismatch    = "read_version_mismatch"
	HTTPErrorCodeInternalError          = "internal_error"
	HTTPErrorCodeMethodNotAllowed       = "method_not_allowed"
	HTTPErrorCodeNotFound               = "not_found"
	// MaxReplicatedMutationBytes is the encoded consensus-value limit.
	MaxReplicatedMutationBytes = quepaxa.MaxReplicatedValueBytes
	// MaxHTTPBodyBytes is the optional HTTP adapter's larger JSON envelope limit.
	MaxHTTPBodyBytes                = network.MaxRequestBodyBytes
	GraphReachableDirectionOutgoing    = types.GraphReachableDirectionOutgoing
	GraphReachableDirectionIncoming    = types.GraphReachableDirectionIncoming
	GraphShortestPathDirectionOutgoing = types.GraphShortestPathDirectionOutgoing
	GraphShortestPathDirectionIncoming = types.GraphShortestPathDirectionIncoming
	GraphShortestPathDirectionBoth     = types.GraphShortestPathDirectionBoth
)

var (
	MaxGraphQueryWork             = materializer.MaxGraphQueryWork
	MaxGraphReachableDepth        = materializer.MaxGraphReachableDepth
	MaxGraphReachableResults      = materializer.MaxReturningRows
	MaxGraphReachableScannedEdges = materializer.MaxGraphReachableEdges
	MaxGraphReachableBytes        = materializer.MaxResultBytes
	MaxLocalGraphPropertyIndexes  = materializer.MaxGraphPropertyIndexes
	ErrVoterStateLost             = node.ErrVoterStateLost
	ErrVoterEnrollmentRequired = node.ErrVoterEnrollmentRequired
	ErrNotReady                = network.ErrNotReady
	ErrOverloaded              = network.ErrOverloaded
	ErrRequestConflict         = network.ErrRequestConflict
	ErrInvalidRequest          = network.ErrInvalidRequest
	ErrQuorumUnavailable       = quepaxa.ErrQuorumUnavailable
	ErrWALCapacity             = qlog.ErrCapacity
	ErrDurabilityUnavailable   = network.ErrDurabilityUnavailable
	ErrCommitUnknown           = network.ErrCommitUnknown
	ErrGraphResourceLimit      = network.ErrGraphResourceLimit
	ErrReadVersionMismatch     = network.ErrReadVersionMismatch
)

// DB owns one embedded Rhiza node and its private QUIC peer endpoint.
type DB struct {
	node      *node.Node
	api       *network.Server
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeErr  error
}

// Migration is one ordered, repeatable schema change.
type Migration = types.Migration

// Open starts the embedded engine. It does not start a public HTTP listener.
func Open(ctx context.Context, config Config) (*DB, error) {
	internalConfig, err := executionConfig(config)
	if err != nil {
		return nil, err
	}
	childCtx, cancel := context.WithCancel(ctx)
	n := node.New(internalConfig)
	open := n.Open
	if config.PreparedStartup != nil {
		open = func(ctx context.Context) error { return n.OpenPrepared(ctx, *config.PreparedStartup) }
	}
	if err := open(childCtx); err != nil {
		cancel()
		return nil, err
	}
	api, err := n.API()
	if err != nil {
		cancel()
		_ = n.Shutdown()
		return nil, err
	}
	return &DB{node: n, api: api, cancel: cancel}, nil
}

// PreparedStartupBindingDigests derives non-secret handoff bindings from the
// same configuration used by Open.
func PreparedStartupBindingDigests(config Config) (string, string, error) {
	internalConfig, err := executionConfig(config)
	if err != nil {
		return "", "", err
	}
	return node.New(internalConfig).PreparedStartupBindingDigests()
}

// EnrollExistingVoter performs one-time registration of an original pre-upgrade
// WAL. Stop every voter first and retain each original disk. This does not
// recover lost voting state, replace a voter, or start a peer/HTTP listener.
func EnrollExistingVoter(ctx context.Context, config Config) error {
	internalConfig, err := executionConfig(config)
	if err != nil {
		return err
	}
	return node.New(internalConfig).EnrollExistingVoter(ctx)
}

func executionConfig(config Config) (*types.ExecutionConfig, error) {
	if config.ObjStoreArchiveInline && !config.ObjStoreArchiveCompression {
		return nil, fmt.Errorf("ObjStoreArchiveInline requires ObjStoreArchiveCompression")
	}
	if config.DataDir == "" {
		return nil, fmt.Errorf("data directory is required")
	}
	if !config.Local && config.BindAddr == "" {
		config.BindAddr = "127.0.0.1:0"
	}
	if !config.Local && config.PeerAddr == "" {
		config.PeerAddr = "127.0.0.1:0"
	}
	if config.ClusterID == "" {
		config.ClusterID = "cluster-a"
	}
	return &types.ExecutionConfig{
		Local:     config.Local,
		ClusterID: types.ClusterID(config.ClusterID), NodeID: types.NodeID(config.NodeID),
		DataDir: config.DataDir, BindAddr: config.BindAddr, PeerAddr: config.PeerAddr,
		AdminToken: config.AdminToken, PeerToken: config.PeerToken, Members: config.Members, EnableReconfiguration: config.EnableReconfiguration, Learner: config.Learner,
		ObjStoreEndpoint: config.ObjStoreEndpoint, ObjStoreBucket: config.ObjStoreBucket,
		ObjStoreProvider: config.ObjStoreProvider, ObjStoreDir: config.ObjStoreDir, ObjStorePrefix: config.ObjStorePrefix,
		ObjStoreRegion: config.ObjStoreRegion, ObjStoreInsecure: config.ObjStoreInsecure, ObjStoreRetries: config.ObjStoreRetries,
		ObjStoreAccessKey: config.ObjStoreAccessKey, ObjStoreSecretKey: config.ObjStoreSecretKey, ObjStoreSessionToken: config.ObjStoreSessionToken,
		ObjStoreServiceAccount: config.ObjStoreServiceAccount, ObjStoreAzureTenantID: config.ObjStoreAzureTenantID,
		ObjStoreAzureClientID: config.ObjStoreAzureClientID, ObjStoreAzureClientSecret: config.ObjStoreAzureClientSecret,
		ObjStoreAzureStorageAccount: config.ObjStoreAzureStorageAccount, ObjStoreAzureStorageAccountKey: config.ObjStoreAzureStorageAccountKey,
		ObjStoreAzureConnectionString: config.ObjStoreAzureConnectionString, ObjStoreAzureUserAssignedID: config.ObjStoreAzureUserAssignedID,
		ObjStoreDurability: config.ObjStoreDurability, ObjStoreSyncInterval: config.ObjStoreSyncInterval,
		ObjStoreArchiveCompression: config.ObjStoreArchiveCompression,
		ObjStoreArchiveInline:      config.ObjStoreArchiveInline,
		ObjStoreBatchDelay:         config.ObjStoreBatchDelay,
		ObjStoreGCInterval:         config.ObjStoreGCInterval, ObjStoreGCGracePeriod: config.ObjStoreGCGracePeriod,
		CheckpointInterval: config.CheckpointInterval, CheckpointTailBytes: config.CheckpointTailBytes, CheckpointRetainCount: config.CheckpointRetainCount, MaxWALBytes: config.MaxWALBytes,
		MaxConcurrentReads: config.MaxConcurrentReads, MaxLongPollReads: config.MaxLongPollReads,
		WALSyncInterval: config.WALSyncInterval, WALGroupCommitDelay: config.WALGroupCommitDelay,
		WALAsyncPeriodicSync:    config.WALAsyncPeriodicSync,
		GenerationGuardLeaseTTL: config.GenerationGuardLeaseTTL, AdmissionLeaseTTL: config.AdmissionLeaseTTL,
		ObjStoreFlushMaxSlots: config.ObjStoreFlushMaxSlots, ObjStoreFlushMaxBytes: config.ObjStoreFlushMaxBytes,
		MaxUnflushedWALBytes:          config.MaxUnflushedWALBytes,
		LocalGraphNodePropertyIndexes: slices.Clone(config.LocalGraphNodePropertyIndexes),
	}, nil
}

func (db *DB) Close() error {
	db.closeOnce.Do(func() {
		db.closeErr = db.node.Shutdown()
		db.cancel()
	})
	return db.closeErr
}

// Ready reports whether local recovery and catch-up completed. It is not a
// live quorum probe: an isolated peer may remain locally ready. Mutations and
// linearizable queries still fail closed when quorum is unavailable.
func (db *DB) Ready() bool { return db.node.Ready() }

// ValidateExecuteRequest applies the replicated SQL contract and encoded-size
// limit without submitting the mutation.
func ValidateExecuteRequest(req ExecuteRequest) error { return network.ValidateExecuteRequest(req) }

// ValidateGraphReachableRequest checks limits and value types without reading data.
func ValidateGraphReachableRequest(req GraphReachableRequest) error {
	if err := materializer.ValidateGraphReachableRequest(req); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return nil
}

// ValidateGraphShortestPathRequest checks limits and value types without reading data.
func ValidateGraphShortestPathRequest(req GraphShortestPathRequest) error {
	if err := materializer.ValidateGraphShortestPathRequest(req); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return nil
}

// Handler exposes the optional HTTP server API without opening a listener.
func (db *DB) Handler() http.Handler                            { return db.api }
func (db *DB) ServeHTTP(w http.ResponseWriter, r *http.Request) { db.api.ServeHTTP(w, r) }

// Execute synchronously inspects and clones req; callers must not mutate its
// strings, slices, or maps until this method returns.
func (db *DB) Execute(ctx context.Context, req ExecuteRequest) (ExecuteResponse, error) {
	return db.api.Execute(ctx, req)
}

// ExecuteReturning executes one replicated mutation and returns its bounded rows.
// Callers must not mutate req or its nested values until this method returns.
func (db *DB) ExecuteReturning(ctx context.Context, req ExecuteRequest) (ExecuteResponse, error) {
	return db.api.ExecuteReturning(ctx, req)
}

// ExecuteReturningOne commits only when exactly one row is returned.
// Callers must not mutate req or its nested values until this method returns.
func (db *DB) ExecuteReturningOne(ctx context.Context, req ExecuteRequest) (ExecuteResponse, error) {
	return db.api.ExecuteReturningOne(ctx, req)
}

// SQLRow is one immutable row passed to a typed mapping callback.
type SQLRow struct {
	columns []string
	values  []any
}

// Len returns the number of columns in the row.
func (r SQLRow) Len() int { return len(r.values) }

// Columns returns a copy of the column names in result order.
func (r SQLRow) Columns() []string { return slices.Clone(r.columns) }

// Values returns a copy of the values in result order.
func (r SQLRow) Values() []any {
	values := slices.Clone(r.values)
	for i := range values {
		values[i] = cloneSQLRowValue(values[i])
	}
	return values
}

// Value returns one column by index.
func (r SQLRow) Value(index int) (any, error) {
	if index < 0 || index >= len(r.values) {
		return nil, fmt.Errorf("SQL row column index %d is out of bounds", index)
	}
	return cloneSQLRowValue(r.values[index]), nil
}

// Named returns a uniquely named column.
func (r SQLRow) Named(name string) (any, error) {
	index := -1
	for i, column := range r.columns {
		if column == name {
			if index >= 0 {
				return nil, fmt.Errorf("SQL row column %q is not unique", name)
			}
			index = i
		}
	}
	if index < 0 || index >= len(r.values) {
		return nil, fmt.Errorf("SQL row column %q does not exist", name)
	}
	return cloneSQLRowValue(r.values[index]), nil
}

func cloneSQLRowValue(value any) any {
	if bytes, ok := value.([]byte); ok {
		return slices.Clone(bytes)
	}
	return value
}

// ExecuteReturningMap maps replicated RETURNING rows to an application type.
func ExecuteReturningMap[T any](ctx context.Context, db *DB, req ExecuteRequest, mapper func(SQLRow) (T, error)) (ExecuteResponse, []T, error) {
	if db == nil || mapper == nil {
		return ExecuteResponse{}, nil, fmt.Errorf("%w: database and row mapper are required", ErrInvalidRequest)
	}
	response, err := db.ExecuteReturning(ctx, req)
	if err != nil {
		return response, nil, err
	}
	if response.Status != types.MutationCommitted {
		return response, nil, fmt.Errorf("SQL mutation was rejected: %s", response.ErrorCode)
	}
	if len(response.Statements) != 1 {
		return response, nil, fmt.Errorf("SQL RETURNING result is unavailable")
	}
	statement := response.Statements[0]
	result := make([]T, len(statement.Rows))
	for i, values := range statement.Rows {
		result[i], err = mapper(SQLRow{columns: statement.Columns, values: values})
		if err != nil {
			return response, nil, fmt.Errorf("map returned row %d: %w", i, err)
		}
	}
	return response, result, nil
}

// ExecuteReturningMapOne maps one row and rolls back unless exactly one exists.
func ExecuteReturningMapOne[T any](ctx context.Context, db *DB, req ExecuteRequest, mapper func(SQLRow) (T, error)) (ExecuteResponse, T, error) {
	var zero T
	if db == nil || mapper == nil {
		return ExecuteResponse{}, zero, fmt.Errorf("%w: database and row mapper are required", ErrInvalidRequest)
	}
	response, err := db.ExecuteReturningOne(ctx, req)
	if err != nil {
		return response, zero, err
	}
	if response.Status != types.MutationCommitted {
		return response, zero, fmt.Errorf("SQL mutation was rejected: %s", response.ErrorCode)
	}
	if len(response.Statements) != 1 || len(response.Statements[0].Rows) != 1 {
		return response, zero, fmt.Errorf("SQL RETURNING result is unavailable")
	}
	statement := response.Statements[0]
	result, err := mapper(SQLRow{columns: statement.Columns, values: statement.Rows[0]})
	if err != nil {
		return response, zero, fmt.Errorf("map returned row: %w", err)
	}
	return response, result, nil
}

// Migrate applies strictly ordered migrations exactly once. A repeated version
// must have the same name and statements.
// Migrate synchronously inspects and clones migrations; callers must not mutate
// them or nested values until this method returns.
func (db *DB) Migrate(ctx context.Context, migrations []Migration) error {
	if len(migrations) == 0 {
		return nil
	}
	// Reserve every migration before making checksum buffers or encoding the
	// caller's statement lists. Admissions cap this slice to 128 entries/32MiB.
	admissions := make([]*network.MigrationAdmission, 0)
	defer func() {
		for _, admission := range admissions {
			admission.Release()
		}
	}()
	for _, migration := range migrations {
		admission, err := db.api.AdmitMigration(ctx, migration.Version, migration.Name, migration.Statements)
		if err != nil {
			return err
		}
		admissions = append(admissions, admission)
	}
	prepared := make([]struct {
		migration Migration
		request   network.MigrationRequest
	}, len(migrations))
	var previous int64
	for i, migration := range migrations {
		if migration.Version <= 0 || migration.Version != previous+1 || migration.Name == "" || len(migration.Statements) == 0 {
			return fmt.Errorf("%w: migrations require a name, statements, and contiguous versions starting at 1", ErrInvalidRequest)
		}
		previous = migration.Version
		for _, statement := range migration.Statements {
			if len(statement.Args) != 0 || statement.WantRows || len(statement.OutputRefs) != 0 {
				return fmt.Errorf("%w: migration statements do not support arguments, returned rows, or output references", ErrInvalidRequest)
			}
		}
		digest := migrationChecksum(migration)
		checksum := hex.EncodeToString(digest[:])
		requestID := checksum
		if err := ValidateExecuteRequest(ExecuteRequest{RequestID: requestID, Statements: migration.Statements}); err != nil {
			return fmt.Errorf("migration %d: %w", migration.Version, err)
		}
		request := network.MigrationRequest{RequestID: requestID, Version: migration.Version, Name: migration.Name, Checksum: checksum, Statements: migration.Statements}
		prepared[i] = struct {
			migration Migration
			request   network.MigrationRequest
		}{migration, request}
	}
	for i, item := range prepared {
		result, err := db.api.MigrateAdmitted(ctx, item.request, admissions[i])
		if err != nil {
			return err
		}
		if result.Status != types.MutationCommitted {
			return fmt.Errorf("migration %d failed: %s", item.migration.Version, result.ErrorCode)
		}
	}
	return nil
}

func migrationChecksum(migration Migration) [32]byte {
	return types.MigrationChecksum(migration)
}
func (db *DB) Query(ctx context.Context, req QueryRequest) (QueryResponse, error) {
	return db.api.Query(ctx, req)
}
func (db *DB) KVGet(ctx context.Context, req KVGetRequest) (KVGetResponse, error) {
	return db.api.KVGet(ctx, req)
}

// KVPut synchronously inspects and clones req; callers must not mutate its
// strings or byte slices until this method returns.
func (db *DB) KVPut(ctx context.Context, req KVMutationRequest) (KVMutationResponse, error) {
	return db.api.KVPut(ctx, req)
}
func (db *DB) KVDelete(ctx context.Context, req KVMutationRequest) (KVMutationResponse, error) {
	return db.api.KVDelete(ctx, req)
}
func (db *DB) KVCAS(ctx context.Context, req KVMutationRequest) (KVMutationResponse, error) {
	return db.api.KVCAS(ctx, req)
}

// GraphExecute synchronously inspects and clones req; callers must not mutate
// its strings, slices, or maps until this method returns.
func (db *DB) GraphExecute(ctx context.Context, req GraphCommand) (GraphExecuteResponse, error) {
	return db.api.GraphExecute(ctx, req)
}
func (db *DB) GraphQuery(ctx context.Context, req GraphQueryRequest) (GraphResult, error) {
	return db.api.GraphQuery(ctx, req)
}

// GraphReachable performs a bounded, deterministic incoming or outgoing
// traversal on one immutable local graph snapshot. Results are ordered by
// distance, then node ID.
func (db *DB) GraphReachable(ctx context.Context, req GraphReachableRequest) (GraphReachableResult, error) {
	return db.api.GraphReachable(ctx, req)
}

// GraphShortestPath performs a bounded bidirectional BFS shortest-path search
// on one immutable local graph snapshot.
func (db *DB) GraphShortestPath(ctx context.Context, req GraphShortestPathRequest) (GraphShortestPathResult, error) {
	return db.api.GraphShortestPath(ctx, req)
}

// GraphChanges reads the node-local LatticeDB semantic graph changefeed.
func (db *DB) GraphChanges(ctx context.Context, req GraphStreamReadRequest) (GraphStreamReadResponse, error) {
	return db.api.GraphChanges(ctx, req)
}

// GraphStreamRead reads a replicated named stream after its per-stream cursor.
func (db *DB) GraphStreamRead(ctx context.Context, req GraphStreamReadRequest) (GraphStreamReadResponse, error) {
	return db.api.GraphStreamRead(ctx, req)
}

// GraphStreamOffset returns a replicated durable consumer offset.
func (db *DB) GraphStreamOffset(ctx context.Context, req GraphStreamOffsetRequest) (GraphStreamOffsetResponse, error) {
	return db.api.GraphStreamOffset(ctx, req)
}

// SetGraphStreamOffset stores a replicated durable consumer offset.
func (db *DB) SetGraphStreamOffset(ctx context.Context, req GraphStreamOffsetRequest) error {
	return db.api.SetGraphStreamOffset(ctx, req)
}

// TrimGraphStream replicates deletion of records through the supplied sequence.
func (db *DB) TrimGraphStream(ctx context.Context, req GraphStreamTrimRequest) error {
	return db.api.TrimGraphStream(ctx, req)
}

// NotifyPublish synchronously inspects and clones req; callers must not mutate
// its strings or byte slices until this method returns.
func (db *DB) NotifyPublish(ctx context.Context, req NotifyCommand) (MutationReceipt, error) {
	return db.api.NotifyPublish(ctx, req)
}
func (db *DB) NotifySubscribe(topic string) (<-chan []byte, func(), error) {
	return db.api.NotifySubscribe(topic)
}
func (db *DB) NotificationDrops() uint64 {
	return db.api.NotificationDrops()
}

// WatchTip returns a coalescing channel that receives the latest durable
// materialized tip whenever local state advances via commit or checkpoint
// restore, without triggering any consensus round or object-store traffic.
// Call cancel when done to release the subscription; the channel closes when
// the DB closes.
func (db *DB) WatchTip() (<-chan uint64, func(), error) {
	return db.api.WatchTip()
}

// WatchTables returns a coalescing channel that receives the latest durable
// materialized tip whenever a committed batch modifies at least one of the
// named tables (case-insensitive) or a checkpoint restore advances the tip,
// without triggering any consensus round or object-store traffic.
func (db *DB) WatchTables(tables ...string) (<-chan uint64, func(), error) {
	return db.api.WatchTables(tables...)
}

// EphemeralPublish delivers a best-effort, non-replicated message on topic to
// local subscribers and all active peers over the existing QUIC peer pool,
// without consensus, QLog, SQLite, or object-store traffic. Ideal for chat
// typing indicators, online presence, and transient hints.
func (db *DB) EphemeralPublish(ctx context.Context, topic string, payload []byte) error {
	return db.api.EphemeralPublish(ctx, topic, payload)
}

// EphemeralSubscribe subscribes to best-effort, non-replicated messages on
// topic delivered locally or received from peers over QUIC. Call cancel when
// done; the channel closes when the DB closes.
func (db *DB) EphemeralSubscribe(topic string) (<-chan []byte, func(), error) {
	return db.api.EphemeralSubscribe(topic)
}

// EphemeralDrops reports ephemeral messages dropped due to full subscriber buffers.
func (db *DB) EphemeralDrops() uint64 {
	return db.api.EphemeralDrops()
}
func (db *DB) RequestStatus(ctx context.Context, req RequestStatusRequest) (RequestStatusResponse, error) {
	return db.api.RequestStatus(ctx, req)
}

// ResolveExecute observes the retained result of the exact original request.
// It does not submit a mutation; durability confirmation may publish existing data.
// Confirmed durability describes the configured barrier, not a canonical-state proof.
func (db *DB) ResolveExecute(ctx context.Context, req ExecuteRequest) (ResolveExecuteResult, error) {
	return db.api.ResolveExecute(ctx, req)
}

func (db *DB) ObjectStoreStats() (ObjectStoreStats, bool) {
	return db.node.ObjectStoreStats()
}

// SQLRetentionBarrierStatus is a local, eventually updated worker snapshot.
type SQLRetentionBarrierStatus = node.SQLRetentionBarrierStatus

// SQLRetentionBarriers reports retention maintenance, not quorum availability.
func (db *DB) SQLRetentionBarriers() SQLRetentionBarrierStatus {
	return db.node.SQLRetentionBarriers()
}
