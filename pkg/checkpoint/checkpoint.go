package checkpoint

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"io"
	"log"
	"os"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	objmetrics "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/thanos-io/objstore"
)

const (
	blockSize         = 64 << 20
	maxCheckpointSize = 32 << 30
	maxBlocks         = 512
	maxRootSize       = 64 << 10
	maintenanceLease  = 2 * time.Minute
	RoleSQLite        = "sqlite"
	RoleGraphData     = "graph-data"
)

var ErrStaleCheckpoint = errors.New("stale checkpoint candidate")

var (
	ErrAuthoritativeRecoveryBaseRequired = errors.New("checkpoint GC requires an authoritative recovery base")
	ErrPublisherBusy                     = errors.New("checkpoint publisher is active")
	// ErrRecoveryAdmissionBusy is a verified live shared claim refusal before
	// maintenance admission writes. Pin/CAS/readback failures never use it.
	ErrRecoveryAdmissionBusy = fmt.Errorf("%w: before recovery maintenance admission", ErrPublisherBusy)
	ErrPublisherFenced       = errors.New("checkpoint publisher was fenced")
)

type Block struct {
	Hash       string `json:"hash"`
	Generation uint64 `json:"generation,omitempty"`
	Size       int64  `json:"size"`
}

type File struct {
	Role   string  `json:"role"`
	Hash   string  `json:"hash"`
	Size   int64   `json:"size"`
	Blocks []Block `json:"blocks"`
	Path   string  `json:"-"`
}

type Source struct{ Role, Path string }

type Checkpoint struct {
	SQLExecutionPolicy int      `json:"sql_execution_policy"`
	ConfigID           uint     `json:"config_id"`
	Generation         uint64   `json:"generation"`
	Index              uint64   `json:"index"`
	Hash               [32]byte `json:"hash"`
	Size               int64    `json:"size"`
	Files              []File   `json:"files"`
	RootHash           [32]byte `json:"-"`
	claim              *PublisherClaim
}

type PublisherClaim struct {
	ConfigID      uint   `json:"config_id"`
	Generation    uint64 `json:"generation"`
	OwnerID       string `json:"owner_id"`
	Purpose       string `json:"purpose,omitempty"`
	LeaseUntilMS  int64  `json:"lease_until_unix_ms"`
	ReservedIndex uint64 `json:"reserved_index"`
	BoundIndex    uint64 `json:"bound_index,omitempty"`
	RootHash      string `json:"root_hash,omitempty"`
	version       *objstore.ObjectVersion
}

type currentPointer struct {
	Index    uint64 `json:"index"`
	RootHash string `json:"root_hash"`
}

type verifiedRoot struct {
	index uint64
	state [32]byte
}

type recoveryPinRecord struct {
	ConfigID     uint       `json:"config_id"`
	OwnerID      string     `json:"owner_id"`
	Token        string     `json:"token"`
	Index        uint64     `json:"index"`
	RootHash     string     `json:"root_hash"`
	Root         Checkpoint `json:"root"`
	LeaseUntilMS int64      `json:"lease_until_unix_ms"`
	version      *objstore.ObjectVersion
}

// RecoveryPin keeps an immutable checkpoint root and its content-addressed
// blocks live while a node installs that root.
type RecoveryPin struct {
	manager *Manager
	key     string
	record  recoveryPinRecord
}

type Manager struct {
	expectedPolicy           sqlpolicy.MaterializationPolicy
	appendOnly               bool
	bucket                   objstore.Bucket
	prefix                   string
	localDir                 string
	configID                 uint
	localControlLocationHash string
	localControlBindingHash  string
	checkpoints              []Checkpoint
	certified                *Checkpoint
	mu                       sync.Mutex
	verifiedMu               sync.Mutex
	verified                 map[string]int64
	verifiedRoots            map[[32]byte]verifiedRoot
}

// NewAppendOnlyManager opens an HA namespace without online deletion.
func NewAppendOnlyManager(bucket objstore.Bucket, prefix, localDir string, configID ...uint) (*Manager, error) {
	return NewAppendOnlyManagerForPolicy(bucket, prefix, localDir, sqlpolicy.LegacyMaterializationPolicy, configID...)
}

func NewAppendOnlyManagerForPolicy(bucket objstore.Bucket, prefix, localDir string, expected sqlpolicy.MaterializationPolicy, configID ...uint) (*Manager, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	if bucket == nil {
		return nil, fmt.Errorf("append-only checkpoint requires an object store")
	}
	options := bucket.SupportedObjectUploadOptions()
	if !slices.Contains(options, objstore.IfNotExists) || !slices.Contains(options, objstore.IfMatch) {
		return nil, fmt.Errorf("append-only checkpoint requires conditional object writes")
	}
	m := newManagerForPolicy(bucket, prefix, localDir, expected, configID...)
	m.appendOnly = true
	return m, nil
}

func NewManager(bucket objstore.Bucket, prefix, localDir string, configID ...uint) *Manager {
	return newManagerForPolicy(bucket, prefix, localDir, sqlpolicy.LegacyMaterializationPolicy, configID...)
}

func NewManagerForPolicy(bucket objstore.Bucket, prefix, localDir string, expected sqlpolicy.MaterializationPolicy, configID ...uint) (*Manager, error) {
	if err := expected.Validate(); err != nil {
		return nil, err
	}
	return newManagerForPolicy(bucket, prefix, localDir, expected, configID...), nil
}

func newManagerForPolicy(bucket objstore.Bucket, prefix, localDir string, expected sqlpolicy.MaterializationPolicy, configID ...uint) *Manager {
	m := &Manager{bucket: bucket, prefix: prefix, localDir: localDir, expectedPolicy: expected, verifiedRoots: make(map[[32]byte]verifiedRoot)}
	if len(configID) > 0 {
		m.configID = configID[0]
	}
	return m
}

// Load performs two exact GETs: CURRENT and its immutable root.
func (m *Manager) Load(ctx context.Context) error {
	if m.expectedPolicy == sqlpolicy.ManagedRequestMaterializationPolicy {
		if !m.appendOnly {
			return fmt.Errorf("managed request checkpoint CURRENT requires its append-only profile")
		}
		locator, exists, err := m.LoadManagedAppendOnlyLocator(ctx, sqlpolicy.ManagedRequestMaterializationPolicy)
		if err != nil {
			return err
		}
		if !exists {
			m.mu.Lock()
			known := m.certified != nil
			m.mu.Unlock()
			if known {
				return fmt.Errorf("managed request checkpoint locator disappeared")
			}
			return nil
		}
		root, err := m.OpenRoot(ctx, locator.Index, locator.RootHash)
		if err != nil {
			return err
		}
		if root.Generation != locator.Index {
			return fmt.Errorf("managed request checkpoint generation differs from locator cut")
		}
		m.rememberCertified(*root)
		return nil
	}
	if m.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		locator, exists, err := m.LoadManagedGraphLocator(ctx)
		if err != nil {
			return err
		}
		if !exists {
			m.mu.Lock()
			known := m.certified != nil
			m.mu.Unlock()
			if known {
				return fmt.Errorf("managed Graph checkpoint locator disappeared")
			}
			return nil
		}
		root, err := m.OpenRoot(ctx, locator.Index, locator.RootHash)
		if err != nil {
			return err
		}
		m.rememberCertified(*root)
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// A new cluster has no certified checkpoint yet. Mark only this initial
	// pointer probe as an expected absence; a missing immutable root remains a
	// recovery error and is intentionally not marked.
	r, err := m.bucket.Get(objmetrics.WithExpectedNotFound(ctx), m.key("checkpoint/CURRENT"))
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			m.certified = nil
			return nil
		}
		return err
	}
	data, readErr := io.ReadAll(io.LimitReader(r, maxRootSize+1))
	closeErr := r.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	var pointer currentPointer
	if err := decodePersistedJSON(data, &pointer); err != nil {
		return err
	}
	hash, err := decodeHash(pointer.RootHash)
	if err != nil {
		return fmt.Errorf("invalid CURRENT: %w", err)
	}
	root, err := m.readRoot(ctx, m.key(rootName(pointer.Index, hash)), hash)
	if err != nil {
		return err
	}
	if root.Index != pointer.Index {
		return fmt.Errorf("CURRENT index mismatch")
	}
	m.checkpoints = []Checkpoint{root}
	copy := root
	m.certified = &copy
	return nil
}

func (m *Manager) AcquirePublisherClaim(ctx context.Context, owner string, minExclusive uint64, lease time.Duration) (*PublisherClaim, error) {
	if owner == "" || lease <= 0 {
		return nil, fmt.Errorf("publisher owner and positive lease are required")
	}
	return m.acquireClaim(ctx, owner, minExclusive, lease, "publisher")
}

// AcquireGenerationClaim reserves one externally fenced recovery index. Unlike
// consensus publishers it never advances that index on a retry. A generation
// claim may only succeed in an empty checkpoint namespace or after an earlier
// claim for the same operation has expired.
func (m *Manager) AcquireGenerationClaim(ctx context.Context, owner string, index uint64, lease time.Duration) (*PublisherClaim, error) {
	if owner == "" || index == 0 || lease <= 0 {
		return nil, fmt.Errorf("generation owner, index, and positive lease are required")
	}
	if err := m.refreshCertifiedCurrent(ctx); err != nil {
		return nil, err
	}
	currentRoot := m.Latest()
	key := m.key("checkpoint/PUBLISHER")
	for attempt := 1; attempt <= 4; attempt++ {
		current, err := m.readPublisherClaim(objmetrics.WithExpectedNotFound(ctx))
		if err != nil && !m.bucket.IsObjNotFoundErr(err) {
			return nil, err
		}
		now := time.Now()
		generation := uint64(1)
		options := []objstore.ObjectUploadOption{objstore.WithIfNotExists()}
		if err == nil {
			if current.Purpose != "generation" || current.OwnerID != owner || current.BoundIndex > index || current.ReservedIndex != index {
				return nil, ErrPublisherFenced
			}
			if currentRoot != nil && (currentRoot.Index != index || current.BoundIndex != index) {
				return nil, ErrPublisherFenced
			}
			if current.LeaseUntilMS > now.UnixMilli() {
				observePublisherBusy(ctx, activePublisherBusyObservation("generation_claim_active", "generation", attempt, current, now.UnixMilli()))
				return nil, ErrPublisherBusy
			}
			if current.Generation == ^uint64(0) {
				return nil, fmt.Errorf("checkpoint publisher generation exhausted")
			}
			generation = current.Generation + 1
			options = []objstore.ObjectUploadOption{objstore.WithIfMatch(current.version)}
		} else if currentRoot != nil {
			return nil, ErrPublisherFenced
		}
		claim := &PublisherClaim{ConfigID: m.configID, Generation: generation, OwnerID: owner, Purpose: "generation", ReservedIndex: index, LeaseUntilMS: now.Add(lease).UnixMilli()}
		if err := m.uploadPublisherClaim(ctx, key, claim, options...); err != nil {
			if m.bucket.IsConditionNotMetErr(err) {
				continue
			}
			return nil, err
		}
		return m.confirmPublisherClaim(ctx, *claim)
	}
	observePublisherBusy(ctx, exhaustedPublisherBusyObservation("generation_claim_conditional_exhausted", "generation", 4))
	return nil, ErrPublisherBusy
}

// acquireMaintenanceClaim serializes the root/block sweep with checkpoint
// publication. It deliberately does not reserve a consensus slot.
func (m *Manager) acquireMaintenanceClaim(ctx context.Context, owner string, lease time.Duration) (*PublisherClaim, error) {
	if owner == "" || lease <= 0 {
		return nil, fmt.Errorf("checkpoint maintenance owner and positive lease are required")
	}
	return m.acquireClaim(ctx, owner, 0, lease, "maintenance")
}

func (m *Manager) acquireClaim(ctx context.Context, owner string, minExclusive uint64, lease time.Duration, purpose string) (*PublisherClaim, error) {
	if !slices.Contains(m.bucket.SupportedObjectUploadOptions(), objstore.IfNotExists) || !slices.Contains(m.bucket.SupportedObjectUploadOptions(), objstore.IfMatch) {
		return nil, fmt.Errorf("checkpoint publisher requires conditional object writes")
	}
	key := m.key("checkpoint/PUBLISHER")
	for attempt := 1; attempt <= 4; attempt++ {
		// The first publisher claim is created from an absent pointer. This is a
		// normal conditional-publication probe, not an S3 client failure.
		current, err := m.readPublisherClaim(objmetrics.WithExpectedNotFound(ctx))
		if err != nil && !m.bucket.IsObjNotFoundErr(err) {
			return nil, err
		}
		now := time.Now()
		if err == nil && current.LeaseUntilMS > now.UnixMilli() {
			observation := activePublisherBusyObservation("publisher_claim_active", purpose, attempt, current, now.UnixMilli())
			if ctx.Value(publisherBusyObserverKey{}) != nil {
				fillClaimIdentity(&observation, m.prefix, current.version)
				observation.ObservedAtMillis = now.UnixMilli()
			}
			observePublisherBusy(ctx, observation)
			if purpose == "maintenance" && attempt == 1 {
				return nil, ErrRecoveryAdmissionBusy
			}
			return nil, ErrPublisherBusy
		}
		generation, floor := uint64(1), minExclusive
		var options []objstore.ObjectUploadOption
		if err == nil {
			if current.Generation == ^uint64(0) {
				return nil, fmt.Errorf("checkpoint publisher generation exhausted")
			}
			generation = current.Generation + 1
			floor = max(floor, current.ReservedIndex, current.BoundIndex)
			options = append(options, objstore.WithIfMatch(current.version))
		} else {
			options = append(options, objstore.WithIfNotExists())
		}
		claim := &PublisherClaim{ConfigID: m.configID, Generation: generation, OwnerID: owner, Purpose: purpose, LeaseUntilMS: now.Add(lease).UnixMilli()}
		if purpose == "publisher" {
			if floor == ^uint64(0) {
				return nil, fmt.Errorf("checkpoint index exhausted")
			}
			claim.ReservedIndex = floor + 1
		}
		if err := m.uploadPublisherClaim(ctx, key, claim, options...); err != nil {
			if m.bucket.IsConditionNotMetErr(err) {
				continue
			}
			return nil, err
		}
		if purpose == "maintenance" {
			observeClaimLifecycle(ctx, "acquire_upload_ack", m.prefix, claim)
		}
		confirmed, err := m.confirmPublisherClaim(ctx, *claim)
		if err == nil && purpose == "maintenance" {
			observeClaimLifecycle(ctx, "acquire_confirmed", m.prefix, confirmed)
		}
		return confirmed, err
	}
	observePublisherBusy(ctx, exhaustedPublisherBusyObservation("publisher_claim_conditional_exhausted", purpose, 4))
	return nil, ErrPublisherBusy
}

func (m *Manager) BindPublisherClaim(ctx context.Context, claim *PublisherClaim, index uint64, root [32]byte, lease time.Duration) (*PublisherClaim, error) {
	if lease <= 0 {
		return nil, ErrPublisherFenced
	}
	current, err := m.readPublisherClaim(ctx)
	if err != nil {
		return nil, err
	}
	if claim == nil || current.ConfigID != claim.ConfigID || current.ReservedIndex != claim.ReservedIndex || (current.Purpose != "publisher" && current.Purpose != "generation") || current.Purpose != claim.Purpose || current.Generation != claim.Generation || current.OwnerID != claim.OwnerID || current.LeaseUntilMS <= time.Now().UnixMilli() || index < current.ReservedIndex || current.Purpose == "generation" && index != current.ReservedIndex {
		return nil, ErrPublisherFenced
	}
	current.BoundIndex, current.RootHash, current.LeaseUntilMS = index, hex.EncodeToString(root[:]), time.Now().Add(lease).UnixMilli()
	if err := m.uploadPublisherClaim(ctx, m.key("checkpoint/PUBLISHER"), current, objstore.WithIfMatch(current.version)); err != nil {
		if m.bucket.IsConditionNotMetErr(err) {
			return nil, ErrPublisherFenced
		}
		return nil, err
	}
	return m.confirmPublisherClaim(ctx, *current)
}

func (m *Manager) RenewPublisherClaim(ctx context.Context, claim *PublisherClaim, lease time.Duration) (*PublisherClaim, error) {
	if lease <= 0 {
		return nil, ErrPublisherFenced
	}
	current, err := m.readPublisherClaim(ctx)
	if err != nil {
		return nil, err
	}
	if claim == nil || current.ConfigID != claim.ConfigID || current.ReservedIndex != claim.ReservedIndex || current.Purpose != claim.Purpose || current.Generation != claim.Generation || current.OwnerID != claim.OwnerID || current.BoundIndex != claim.BoundIndex || current.RootHash != claim.RootHash || current.LeaseUntilMS <= time.Now().UnixMilli() {
		return nil, ErrPublisherFenced
	}
	current.LeaseUntilMS = time.Now().Add(lease).UnixMilli()
	if err := m.uploadPublisherClaim(ctx, m.key("checkpoint/PUBLISHER"), current, objstore.WithIfMatch(current.version)); err != nil {
		if m.bucket.IsConditionNotMetErr(err) {
			return nil, ErrPublisherFenced
		}
		return nil, err
	}
	confirmed, err := m.confirmPublisherClaim(ctx, *current)
	if err == nil && confirmed.Purpose == "maintenance" {
		observeClaimLifecycle(ctx, "renew_confirmed", m.prefix, confirmed)
	}
	return confirmed, err
}

func (m *Manager) confirmPublisherClaim(ctx context.Context, expected PublisherClaim) (*PublisherClaim, error) {
	stored, err := m.readPublisherClaim(ctx)
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			return nil, ErrPublisherFenced
		}
		return nil, err
	}
	observed := *stored
	observed.version, expected.version = nil, nil
	if observed != expected || observed.LeaseUntilMS <= time.Now().UnixMilli() {
		return nil, ErrPublisherFenced
	}
	return stored, nil
}

func (m *Manager) ValidatePublisherClaim(ctx context.Context, owner string, index uint64, root [32]byte) error {
	claim, err := m.readPublisherClaim(ctx)
	if err != nil {
		return err
	}
	if claim.Purpose != "publisher" || claim.ConfigID != m.configID || claim.OwnerID != owner || claim.LeaseUntilMS <= time.Now().UnixMilli() || claim.BoundIndex != index || claim.RootHash != hex.EncodeToString(root[:]) {
		return ErrPublisherFenced
	}
	return nil
}

func (m *Manager) ReleasePublisherClaim(ctx context.Context, claim *PublisherClaim) error {
	current, err := m.readPublisherClaim(ctx)
	if err != nil {
		if claim != nil && claim.Purpose == "maintenance" {
			observeClaimLifecycle(ctx, "release_error", m.prefix, claim)
		}
		return err
	}
	if claim == nil || current.Purpose != claim.Purpose || current.Generation != claim.Generation || current.OwnerID != claim.OwnerID {
		if current.Purpose == "maintenance" {
			observeClaimLifecycle(ctx, "release_fenced", m.prefix, current)
		}
		return ErrPublisherFenced
	}
	current.LeaseUntilMS = time.Now().UnixMilli()
	if err := m.uploadPublisherClaim(ctx, m.key("checkpoint/PUBLISHER"), current, objstore.WithIfMatch(current.version)); err != nil && m.bucket.IsConditionNotMetErr(err) {
		if current.Purpose == "maintenance" {
			observeClaimLifecycle(ctx, "release_fenced", m.prefix, current)
		}
		return ErrPublisherFenced
	} else {
		if current.Purpose == "maintenance" {
			if err != nil {
				observeClaimLifecycle(ctx, "release_error", m.prefix, current)
			} else {
				observeClaimLifecycle(ctx, "release_upload_ack", m.prefix, current)
			}
		}
		return err
	}
}

func (m *Manager) readPublisherClaim(ctx context.Context) (*PublisherClaim, error) {
	data, version, err := m.readStableLeaseObject(ctx, m.key("checkpoint/PUBLISHER"), maxRootSize)
	if err != nil {
		return nil, err
	}
	var claim PublisherClaim
	if err := decodePersistedJSON(data, &claim); err != nil {
		return nil, err
	}
	if claim.ConfigID != m.configID || claim.Generation == 0 || claim.OwnerID == "" || claim.Purpose != "publisher" && claim.Purpose != "maintenance" && claim.Purpose != "generation" || (claim.Purpose == "publisher" || claim.Purpose == "generation") && claim.ReservedIndex == 0 {
		return nil, fmt.Errorf("invalid checkpoint publisher claim")
	}
	claim.version = version
	return &claim, nil
}

func (m *Manager) readStableLeaseObject(ctx context.Context, key string, limit int64) ([]byte, *objstore.ObjectVersion, error) {
	for range 4 {
		before, err := m.bucket.Attributes(ctx, key)
		if err != nil {
			return nil, nil, err
		}
		r, err := m.bucket.Get(ctx, key)
		if err != nil {
			return nil, nil, err
		}
		data, readErr := io.ReadAll(io.LimitReader(r, limit+1))
		closeErr := r.Close()
		if readErr != nil || closeErr != nil || int64(len(data)) > limit {
			if readErr != nil {
				return nil, nil, readErr
			}
			if closeErr != nil {
				return nil, nil, closeErr
			}
			return nil, nil, fmt.Errorf("checkpoint lease object exceeds size limit")
		}
		after, err := m.bucket.Attributes(ctx, key)
		if err != nil {
			return nil, nil, err
		}
		if before.Version == nil || after.Version == nil || *before.Version != *after.Version {
			continue
		}
		return data, after.Version, nil
	}
	return nil, nil, fmt.Errorf("checkpoint lease object did not stabilize")
}

func (m *Manager) uploadPublisherClaim(ctx context.Context, key string, claim *PublisherClaim, options ...objstore.ObjectUploadOption) error {
	copy := *claim
	copy.version = nil
	data, err := json.Marshal(copy)
	if err != nil {
		return err
	}
	return m.bucket.Upload(ctx, key, bytes.NewReader(data), options...)
}

func (m *Manager) loadAll(ctx context.Context) error {
	var roots []Checkpoint
	err := m.bucket.Iter(ctx, m.key("checkpoint/roots"), func(name string) error {
		index, hash, ok := parseRootKey(name)
		if !ok {
			return nil
		}
		root, err := m.readRoot(ctx, name, hash)
		if err != nil {
			return err
		}
		if root.Index != index {
			return fmt.Errorf("checkpoint root index mismatch")
		}
		roots = append(roots, root)
		return nil
	})
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.checkpoints = roots
	m.sortRoots()
	m.mu.Unlock()
	return nil
}

// ManagedAppendOnlyRootsThrough returns immutable root candidates at or below
// the captured cut. Roots remain untrusted hints until an archived seal is
// authenticated; this method only bounds discovery after CURRENT has advanced.
func (m *Manager) ManagedAppendOnlyRootsThrough(ctx context.Context, policy sqlpolicy.MaterializationPolicy, through uint64) ([]Checkpoint, error) {
	if !m.appendOnly || m.expectedPolicy != policy || policy != sqlpolicy.ManagedRequestMaterializationPolicy && policy != sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		return nil, sqlpolicy.ErrIncompatible
	}
	if err := m.loadAll(ctx); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	roots := make([]Checkpoint, 0)
	for _, root := range m.checkpoints {
		if root.Index != 0 && root.Index <= through && root.Generation == root.Index && root.SQLExecutionPolicy == int(policy) {
			roots = append(roots, root)
		}
	}
	sort.Slice(roots, func(i, j int) bool {
		if roots[i].Index != roots[j].Index {
			return roots[i].Index > roots[j].Index
		}
		return bytes.Compare(roots[i].RootHash[:], roots[j].RootHash[:]) < 0
	})
	return roots, nil
}

func (m *Manager) CreateFiles(ctx context.Context, claim *PublisherClaim, sources []Source, index uint64) (*Checkpoint, error) {
	return m.createFilesWithScanObserver(ctx, claim, sources, index, nil)
}

// createFilesWithScanObserver is the opt-in cost-test path. The callback reports
// the block scan/hash phase only; it does not include block uploads.
func (m *Manager) createFilesWithScanObserver(ctx context.Context, claim *PublisherClaim, sources []Source, index uint64, onScan func(role string, elapsed time.Duration)) (*Checkpoint, error) {
	if err := m.validateSourceProfile(sources); err != nil {
		return nil, err
	}
	for _, source := range sources {
		if source.Role == RoleSQLite {
			if err := sqlpolicy.CheckFileForPolicy(ctx, source.Path, m.expectedPolicy); err != nil {
				return nil, err
			}
		}
	}
	if index == 0 {
		return nil, fmt.Errorf("checkpoint index is required")
	}
	if err := m.validatePublisherLease(ctx, claim); err != nil {
		return nil, err
	}
	if err := m.refreshCertifiedCurrent(ctx); err != nil {
		return nil, err
	}
	if err := validateSources(sources); err != nil {
		return nil, err
	}
	return m.uploadCandidate(ctx, sources, index, claim.Generation, claim, onScan)
}

// uploadCandidate shares immutable block/root encoding, not publication
// authority. Its callers must establish their profile-specific prerequisites.
func (m *Manager) uploadCandidate(ctx context.Context, sources []Source, index, generation uint64, claim *PublisherClaim, onScan func(string, time.Duration)) (*Checkpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	root := Checkpoint{SQLExecutionPolicy: int(m.expectedPolicy), ConfigID: m.configID, Generation: generation, Index: index}
	conditional := false
	for _, option := range m.bucket.SupportedObjectUploadOptions() {
		conditional = conditional || option == objstore.IfNotExists
	}
	knownBlocks := make(map[string]Block)
	if m.certified != nil {
		for _, file := range m.certified.Files {
			for _, block := range file.Blocks {
				knownBlocks[block.Hash] = block
			}
		}
	}
	blocks := 0
	for _, source := range sources {
		file, err := m.uploadFile(ctx, source, generation, conditional, false, knownBlocks, onScan)
		if err != nil {
			return nil, err
		}
		blocks += len(file.Blocks)
		if blocks > maxBlocks {
			return nil, fmt.Errorf("checkpoint exceeds %d blocks", maxBlocks)
		}
		root.Size += file.Size
		root.Files = append(root.Files, file)
	}
	if root.Size > maxCheckpointSize {
		return nil, fmt.Errorf("checkpoint exceeds %d bytes", maxCheckpointSize)
	}
	root.Hash = stateHash(root.Files)
	data, err := json.Marshal(root)
	if err != nil {
		return nil, err
	}
	if len(data) > maxRootSize {
		return nil, fmt.Errorf("checkpoint root exceeds %d bytes", maxRootSize)
	}
	root.RootHash = sha256.Sum256(data)
	rootKey := m.key(rootName(index, root.RootHash))
	var uploadOptions []objstore.ObjectUploadOption
	if conditional {
		uploadOptions = append(uploadOptions, objstore.WithIfNotExists())
	}
	if m.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
		if err := m.uploadManagedGraphImmutable(ctx, rootKey, bytes.NewReader(data), int64(len(data)), root.RootHash); err != nil {
			return nil, fmt.Errorf("publish managed Graph root: %w", err)
		}
		copy := root
		return &copy, nil
	}
	if err := m.bucket.Upload(ctx, rootKey, bytes.NewReader(data), uploadOptions...); err != nil {
		if !conditional || !m.bucket.IsConditionNotMetErr(err) {
			return nil, fmt.Errorf("publish checkpoint root: %w", err)
		}
		if m.appendOnly {
			existing, readErr := m.bucket.Get(ctx, rootKey)
			if readErr != nil {
				return nil, fmt.Errorf("verify existing checkpoint root: %w", readErr)
			}
			stored, readErr := io.ReadAll(io.LimitReader(existing, int64(len(data))+1))
			closeErr := existing.Close()
			if readErr != nil {
				return nil, fmt.Errorf("verify existing checkpoint root: %w", readErr)
			}
			if closeErr != nil {
				return nil, fmt.Errorf("verify existing checkpoint root: %w", closeErr)
			}
			if !bytes.Equal(stored, data) {
				return nil, fmt.Errorf("existing checkpoint root does not match its content")
			}
		}
	}
	log.Printf("checkpoint candidate published: index=%d size=%d files=%d", index, root.Size, len(root.Files))
	root.claim = claim
	copy := root
	return &copy, nil
}

// refreshCertifiedCurrent makes the in-memory dedup source authoritative
// before a publisher reuses any physical block. A local former CURRENT may
// already have been retired by another process's GC.
func (m *Manager) refreshCertifiedCurrent(ctx context.Context) error {
	r, err := m.bucket.Get(objmetrics.WithExpectedNotFound(ctx), m.key("checkpoint/CURRENT"))
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			m.mu.Lock()
			m.certified = nil
			m.mu.Unlock()
			return nil
		}
		return err
	}
	data, readErr := io.ReadAll(io.LimitReader(r, maxRootSize+1))
	closeErr := r.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	var pointer currentPointer
	if err := decodePersistedJSON(data, &pointer); err != nil {
		return err
	}
	hash, err := decodeHash(pointer.RootHash)
	if err != nil {
		return fmt.Errorf("invalid CURRENT: %w", err)
	}
	m.mu.Lock()
	known := m.certified != nil && m.certified.Index == pointer.Index && m.certified.RootHash == hash
	m.mu.Unlock()
	if known {
		return nil
	}
	root, err := m.OpenRoot(ctx, pointer.Index, hash)
	if err != nil {
		return err
	}
	m.mu.Lock()
	copy := *root
	m.certified = &copy
	m.mu.Unlock()
	return nil
}

func (m *Manager) validatePublisherLease(ctx context.Context, claim *PublisherClaim) error {
	current, err := m.readPublisherClaim(ctx)
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			return ErrPublisherFenced
		}
		return err
	}
	if claim == nil || (current.Purpose != "publisher" && current.Purpose != "generation") || current.Purpose != claim.Purpose || current.Generation != claim.Generation || current.OwnerID != claim.OwnerID || current.LeaseUntilMS <= time.Now().UnixMilli() {
		return ErrPublisherFenced
	}
	return nil
}

// PromoteCertifiedCurrent advances CURRENT only after the checkpoint seal is
// decided. Conditional writes make the pointer monotonic across stale writers.
func (m *Manager) PromoteCertifiedCurrent(ctx context.Context, root *Checkpoint) error {
	if root == nil {
		return fmt.Errorf("checkpoint root is required")
	}
	if root.claim != nil {
		if err := m.validatePublisherLease(ctx, root.claim); err != nil {
			return err
		}
	}
	if _, err := m.OpenRoot(ctx, root.Index, root.RootHash); err != nil {
		return err
	}
	if !slices.Contains(m.bucket.SupportedObjectUploadOptions(), objstore.IfNotExists) || !slices.Contains(m.bucket.SupportedObjectUploadOptions(), objstore.IfMatch) {
		return fmt.Errorf("checkpoint CURRENT requires conditional object writes")
	}

	key := m.key("checkpoint/CURRENT")
	pointer, err := json.Marshal(currentPointer{Index: root.Index, RootHash: hex.EncodeToString(root.RootHash[:])})
	if err != nil {
		return err
	}
	for range 4 {
		// CURRENT is absent until the first certified checkpoint. This HEAD is
		// an expected probe before the conditional IfNotExists publication.
		attributes, attrErr := m.bucket.Attributes(objmetrics.WithExpectedNotFound(ctx), key)
		if attrErr != nil {
			if !m.bucket.IsObjNotFoundErr(attrErr) {
				return attrErr
			}
			err = m.bucket.Upload(ctx, key, bytes.NewReader(pointer), objstore.WithIfNotExists())
		} else {
			if attributes.Version == nil {
				return fmt.Errorf("checkpoint CURRENT has no conditional-write version")
			}
			r, getErr := m.bucket.Get(ctx, key)
			if getErr != nil {
				return getErr
			}
			data, readErr := io.ReadAll(io.LimitReader(r, maxRootSize+1))
			closeErr := r.Close()
			if readErr != nil || closeErr != nil {
				if readErr != nil {
					return readErr
				}
				return closeErr
			}
			var current currentPointer
			if decodeErr := decodePersistedJSON(data, &current); decodeErr != nil {
				return decodeErr
			}
			currentHash, decodeErr := decodeHash(current.RootHash)
			if decodeErr != nil {
				return decodeErr
			}
			if current.Index > root.Index {
				currentRoot, openErr := m.OpenRoot(ctx, current.Index, currentHash)
				if openErr != nil {
					return openErr
				}
				m.rememberCertified(*currentRoot)
				return fmt.Errorf("%w: CURRENT is %d, candidate is %d", ErrStaleCheckpoint, current.Index, root.Index)
			}
			if current.Index == root.Index && currentHash != root.RootHash {
				return fmt.Errorf("checkpoint CURRENT cannot move from %d to conflicting index %d", current.Index, root.Index)
			}
			if current.Index == root.Index {
				m.rememberCertified(*root)
				return nil
			}
			err = m.bucket.Upload(ctx, key, bytes.NewReader(pointer), objstore.WithIfMatch(attributes.Version))
		}
		if err == nil {
			m.rememberCertified(*root)
			return nil
		}
		if !m.bucket.IsConditionNotMetErr(err) {
			return fmt.Errorf("promote checkpoint CURRENT: %w", err)
		}
	}
	return fmt.Errorf("promote checkpoint CURRENT: concurrent writers did not converge")
}

func (m *Manager) rememberCertified(root Checkpoint) {
	m.mu.Lock()
	defer m.mu.Unlock()
	copy := root
	m.certified = &copy
	for _, existing := range m.checkpoints {
		if existing.RootHash == root.RootHash {
			return
		}
	}
	m.checkpoints = append(m.checkpoints, root)
	m.sortRoots()
}

func (m *Manager) uploadFile(ctx context.Context, source Source, generation uint64, conditional, canonical bool, known map[string]Block, onScan func(role string, elapsed time.Duration)) (File, error) {
	input, err := os.Open(source.Path)
	if err != nil {
		return File{}, err
	}
	defer input.Close()
	info, err := input.Stat()
	if err != nil {
		return File{}, err
	}
	if info.Size() <= 0 || info.Size() > maxCheckpointSize {
		return File{}, fmt.Errorf("invalid checkpoint file size")
	}
	file := File{Role: source.Role, Size: info.Size()}
	type uploadBlock struct {
		block  Block
		hash   [32]byte
		offset int64
	}
	var scanStarted time.Time
	if onScan != nil {
		scanStarted = time.Now()
	}
	numBlocks := 0
	if file.Size > 0 {
		numBlocks = int((file.Size + int64(blockSize) - 1) / int64(blockSize))
	}
	file.Blocks = make([]Block, numBlocks)
	uploads := make([]uploadBlock, numBlocks)
	if err := runParallel(ctx, numBlocks, func(ctx context.Context, i int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		offset := int64(i) * int64(blockSize)
		size := min(int64(blockSize), file.Size-offset)
		hasher := sha256.New()
		read, err := io.Copy(hasher, io.NewSectionReader(input, offset, size))
		if err != nil {
			return fmt.Errorf("hash checkpoint block: %w", err)
		}
		if read != size {
			return fmt.Errorf("hash checkpoint block: read %d of %d bytes", read, size)
		}
		var hash [32]byte
		copy(hash[:], hasher.Sum(nil))
		block := Block{Hash: hex.EncodeToString(hash[:]), Size: size}
		if existing, ok := known[block.Hash]; ok && existing.Size == block.Size {
			block.Generation = existing.Generation
		}
		file.Blocks[i] = block
		uploads[i] = uploadBlock{block: block, hash: hash, offset: offset}
		return nil
	}); err != nil {
		return File{}, err
	}
	if onScan != nil {
		onScan(source.Role, time.Since(scanStarted))
	}
	generations := make([]uint64, len(uploads))
	if err := runParallel(ctx, len(uploads), func(ctx context.Context, index int) error {
		upload := uploads[index]
		if existing, ok := known[upload.block.Hash]; ok && existing.Size == upload.block.Size {
			generations[index] = existing.Generation
			return nil
		}
		reader := io.NewSectionReader(input, upload.offset, upload.block.Size)
		key := m.key(blockKey(upload.hash))
		var err error
		if m.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy {
			return m.uploadManagedGraphImmutable(ctx, key, reader, upload.block.Size, upload.hash)
		}
		if conditional {
			err = m.bucket.Upload(ctx, key, reader, objstore.WithIfNotExists())
			if m.bucket.IsConditionNotMetErr(err) {
				if canonical {
					existing, readErr := m.bucket.Get(ctx, key)
					if readErr != nil {
						return readErr
					}
					hasher := sha256.New()
					size, readErr := io.Copy(hasher, io.LimitReader(existing, upload.block.Size+1))
					closeErr := existing.Close()
					if readErr != nil {
						return readErr
					}
					if closeErr != nil {
						return closeErr
					}
					if size != upload.block.Size || !bytes.Equal(hasher.Sum(nil), upload.hash[:]) {
						return fmt.Errorf("existing checkpoint block does not match its hash")
					}
					return nil
				}
				generations[index] = generation
				if m.appendOnly {
					generationKey := m.key(blockGenerationKey(upload.hash, generation))
					err = m.bucket.Upload(ctx, generationKey, io.NewSectionReader(input, upload.offset, upload.block.Size), objstore.WithIfNotExists())
					if m.bucket.IsConditionNotMetErr(err) {
						var existing io.ReadCloser
						existing, err = m.bucket.Get(ctx, generationKey)
						if err == nil {
							hasher := sha256.New()
							var size int64
							size, err = io.Copy(hasher, io.LimitReader(existing, upload.block.Size+1))
							closeErr := existing.Close()
							if err == nil {
								err = closeErr
							}
							if err == nil && (size != upload.block.Size || !bytes.Equal(hasher.Sum(nil), upload.hash[:])) {
								err = fmt.Errorf("existing checkpoint block does not match its hash")
							}
						}
					}
				} else {
					err = m.bucket.Upload(ctx, m.key(blockGenerationKey(upload.hash, generation)), io.NewSectionReader(input, upload.offset, upload.block.Size))
				}
			}
		} else {
			generations[index] = generation
			err = m.bucket.Upload(ctx, m.key(blockGenerationKey(upload.hash, generation)), reader)
		}
		return err
	}); err != nil {
		return File{}, fmt.Errorf("upload checkpoint block: %w", err)
	}
	for i := range file.Blocks {
		file.Blocks[i].Generation = generations[i]
	}
	file.Hash = fileDescriptorHash(file.Blocks)
	return file, nil
}

func runParallel(ctx context.Context, count int, work func(context.Context, int) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	workers := 4
	if count < workers {
		workers = count
	}
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range jobs {
				if err := work(ctx, index); err != nil {
					once.Do(func() { firstErr = err; cancel() })
					return
				}
			}
		}()
	}
dispatch:
	for index := 0; index < count; index++ {
		select {
		case jobs <- index:
		case <-ctx.Done():
			break dispatch
		}
	}
	close(jobs)
	wg.Wait()
	if firstErr == nil {
		firstErr = ctx.Err()
	}
	return firstErr
}

func validateSources(sources []Source) error {
	if len(sources) < 1 || len(sources) > 2 {
		return fmt.Errorf("checkpoint requires one or two fixed-role files")
	}
	seen := map[string]bool{}
	for i, source := range sources {
		if source.Path == "" || seen[source.Role] || source.Role != RoleSQLite && source.Role != RoleGraphData {
			return fmt.Errorf("invalid checkpoint source")
		}
		if i == 0 && source.Role != RoleSQLite || i == 1 && source.Role != RoleGraphData {
			return fmt.Errorf("checkpoint sources are not in fixed role order")
		}
		seen[source.Role] = true
	}
	if !seen[RoleSQLite] || len(sources) == 2 && !seen[RoleGraphData] {
		return fmt.Errorf("invalid checkpoint role set")
	}
	return nil
}

func (m *Manager) validateSourceProfile(sources []Source) error {
	if err := m.expectedPolicy.Validate(); err != nil {
		return err
	}
	if err := validateSources(sources); err != nil {
		return err
	}
	if m.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy && (len(sources) != 2 || sources[0].Role != RoleSQLite || sources[1].Role != RoleGraphData) {
		return fmt.Errorf("managed Graph checkpoint requires the exact SQLite/Graph pair")
	}
	if (m.expectedPolicy == sqlpolicy.ManagedSQLKVMaterializationPolicy || m.expectedPolicy == sqlpolicy.ManagedRequestMaterializationPolicy) && (len(sources) != 1 || sources[0].Role != RoleSQLite) {
		return fmt.Errorf("mixed checkpoint requires exactly one SQLite file")
	}
	return nil
}

func (m *Manager) Latest() *Checkpoint {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.certified == nil {
		return nil
	}
	root := *m.certified
	return &root
}

func (m *Manager) OpenRoot(ctx context.Context, index uint64, rootHash [32]byte) (*Checkpoint, error) {
	root, err := m.readRoot(ctx, m.key(rootName(index, rootHash)), rootHash)
	if err != nil {
		return nil, err
	}
	if root.Index != index {
		return nil, fmt.Errorf("checkpoint root index mismatch")
	}
	return &root, nil
}

func (m *Manager) DownloadRootFiles(ctx context.Context, index uint64, rootHash [32]byte, dir string) ([]File, error) {
	root, err := m.OpenRoot(ctx, index, rootHash)
	if err != nil {
		return nil, err
	}
	return m.DownloadAndVerifyRootFiles(ctx, root, dir)
}

// DownloadAndVerifyRootFiles writes and hashes a root that was already opened.
// A successful download is immediately reusable by Verify without another
// object-store read.
func (m *Manager) DownloadAndVerifyRootFiles(ctx context.Context, root *Checkpoint, dir string) ([]File, error) {
	if root == nil || root.ConfigID != m.configID || root.Index == 0 {
		return nil, fmt.Errorf("invalid checkpoint root")
	}
	if err := m.validateRoot(*root); err != nil {
		return nil, err
	}
	files := make([]File, 0, len(root.Files))
	cleanupFiles := func() {
		for _, created := range files {
			_ = os.Remove(created.Path)
		}
	}
	for _, file := range root.Files {
		file.Path = filePath(dir, file.Role)
		if err := m.downloadFile(ctx, root.Index, file); err != nil {
			cleanupFiles()
			return nil, err
		}
		files = append(files, file)
	}
	for _, file := range files {
		if file.Role == RoleSQLite {
			if err := sqlpolicy.CheckFileForPolicy(ctx, file.Path, m.expectedPolicy); err != nil {
				cleanupFiles()
				return nil, err
			}
		}
	}
	m.verifiedMu.Lock()
	if err := m.loadVerifiedBlocks(); err != nil {
		m.verifiedMu.Unlock()
		cleanupFiles()
		return nil, err
	}
	added := make([]string, 0)
	for _, file := range root.Files {
		for _, block := range file.Blocks {
			key := blockObjectKey(block)
			if _, exists := m.verified[key]; !exists {
				added = append(added, key)
			}
			m.verified[key] = block.Size
		}
	}
	if err := m.storeVerifiedBlocks(); err != nil {
		for _, key := range added {
			delete(m.verified, key)
		}
		m.verifiedMu.Unlock()
		cleanupFiles()
		return nil, err
	}
	m.verifiedRoots[root.RootHash] = verifiedRoot{index: root.Index, state: root.Hash}
	m.verifiedMu.Unlock()
	return files, nil
}

func filePath(dir, role string) string {
	if role == RoleSQLite {
		return path.Join(dir, "sqlite.db")
	}
	return path.Join(dir, "graph-data.db")
}

func (m *Manager) downloadFile(ctx context.Context, index uint64, file File) error {
	output, err := os.OpenFile(file.Path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		if !complete {
			_ = os.Remove(file.Path)
		}
	}()
	if err := output.Truncate(file.Size); err != nil {
		_ = output.Close()
		return err
	}
	offsets := make([]int64, len(file.Blocks))
	for i := 1; i < len(offsets); i++ {
		offsets[i] = offsets[i-1] + file.Blocks[i-1].Size
	}
	if err := runParallel(ctx, len(file.Blocks), func(ctx context.Context, blockIndex int) error {
		block := file.Blocks[blockIndex]
		hash, err := decodeHash(block.Hash)
		if err != nil {
			return err
		}
		r, err := m.bucket.Get(ctx, m.key(blockObjectKey(block)))
		if err != nil {
			return err
		}
		hasher := sha256.New()
		bw := bufio.NewWriterSize(io.NewOffsetWriter(output, offsets[blockIndex]), 1<<20)
		written, copyErr := io.Copy(bw, io.TeeReader(io.LimitReader(r, block.Size+1), hasher))
		flushErr := bw.Flush()
		closeErr := r.Close()
		var got [32]byte
		copy(got[:], hasher.Sum(nil))
		if copyErr != nil || flushErr != nil || closeErr != nil || written != block.Size || got != hash {
			return fmt.Errorf("checkpoint %d block integrity mismatch", index)
		}
		return nil
	}); err != nil {
		_ = output.Close()
		return err
	}
	if err := output.Sync(); err != nil {
		_ = output.Close()
		return err
	}
	if err := output.Close(); err != nil {
		return err
	}
	complete = true
	return nil
}

func (m *Manager) Verify(ctx context.Context, index uint64, rootHash, state [32]byte) error {
	m.verifiedMu.Lock()
	if verified, ok := m.verifiedRoots[rootHash]; ok && verified.index == index && verified.state == state {
		m.verifiedMu.Unlock()
		return nil
	}
	m.verifiedMu.Unlock()
	root, err := m.OpenRoot(ctx, index, rootHash)
	if err != nil {
		return err
	}
	if root.Hash != state {
		return fmt.Errorf("checkpoint seal identity mismatch")
	}
	m.verifiedMu.Lock()
	defer m.verifiedMu.Unlock()
	if err := m.loadVerifiedBlocks(); err != nil {
		return err
	}
	type verifyBlock struct {
		hash   [32]byte
		object string
		size   int64
	}
	var pending []verifyBlock
	for _, file := range root.Files {
		for _, block := range file.Blocks {
			hash, err := decodeHash(block.Hash)
			if err != nil {
				return err
			}
			object := blockObjectKey(block)
			if m.verified[object] != block.Size {
				pending = append(pending, verifyBlock{hash: hash, object: object, size: block.Size})
			}
		}
	}
	if len(pending) == 0 {
		m.verifiedRoots[rootHash] = verifiedRoot{index: index, state: state}
		return nil
	}
	if err := runParallel(ctx, len(pending), func(ctx context.Context, blockIndex int) error {
		block := pending[blockIndex]
		r, err := m.bucket.Get(ctx, m.key(block.object))
		if err != nil {
			return err
		}
		hasher := sha256.New()
		read, readErr := io.Copy(hasher, io.LimitReader(r, block.size+1))
		closeErr := r.Close()
		var got [32]byte
		copy(got[:], hasher.Sum(nil))
		if readErr != nil || closeErr != nil || read != block.size || got != block.hash {
			return fmt.Errorf("checkpoint block integrity mismatch")
		}
		return nil
	}); err != nil {
		return err
	}
	for _, block := range pending {
		m.verified[block.object] = block.size
	}
	if err := m.storeVerifiedBlocks(); err != nil {
		return err
	}
	m.verifiedRoots[rootHash] = verifiedRoot{index: index, state: state}
	return nil
}

// PinRecoveryRoot publishes a short-lived, renewable recovery reference under
// the same maintenance lease used by GC, closing the pin-registration race.
func (m *Manager) PinRecoveryRoot(ctx context.Context, root *Checkpoint, owner string, lease time.Duration) (*RecoveryPin, error) {
	if root == nil || owner == "" || lease <= 0 {
		return nil, fmt.Errorf("checkpoint recovery pin requires root, owner, and lease")
	}
	rootCopy := *root
	rootCopy.claim = nil
	if err := m.validateRoot(rootCopy); err != nil {
		return nil, err
	}
	rootData, err := json.Marshal(rootCopy)
	if err != nil || sha256.Sum256(rootData) != root.RootHash {
		return nil, fmt.Errorf("checkpoint recovery pin requires an exact root descriptor")
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	var pin *RecoveryPin
	category := localtesthooks.RecoveryPinCategory(ctx)
	err = m.withMaintenanceClaim(ctx, category, func(ctx context.Context, _ *PublisherClaim) error {
		// The caller already verified this immutable root. The maintenance claim
		// excludes GC until the pin is committed, so one Attributes check closes
		// the deletion race without a second root GET.
		if _, err := m.bucket.Attributes(ctx, m.key(rootName(root.Index, root.RootHash))); err != nil {
			return err
		}
		record := recoveryPinRecord{ConfigID: m.configID, OwnerID: owner, Token: hex.EncodeToString(token[:]), Index: root.Index, RootHash: hex.EncodeToString(root.RootHash[:]), Root: rootCopy, LeaseUntilMS: time.Now().Add(lease).UnixMilli()}
		key := m.recoveryPinKey(owner)
		for range 4 {
			existing, err := m.readRecoveryPin(objmetrics.WithExpectedNotFound(ctx), key)
			if err != nil && !m.bucket.IsObjNotFoundErr(err) {
				return err
			}
			if err == nil && existing.LeaseUntilMS > time.Now().UnixMilli() {
				return ErrPublisherBusy
			}
			options := []objstore.ObjectUploadOption{objstore.WithIfNotExists()}
			if err == nil {
				options = []objstore.ObjectUploadOption{objstore.WithIfMatch(existing.version)}
			}
			if err := m.uploadRecoveryPin(ctx, key, record, options...); err != nil {
				if m.bucket.IsConditionNotMetErr(err) {
					continue
				}
				return err
			}
			stored, err := m.confirmRecoveryPin(ctx, key, record)
			if err != nil {
				return err
			}
			pin = &RecoveryPin{manager: m, key: key, record: *stored}
			return nil
		}
		return ErrPublisherBusy
	})
	if err != nil {
		return nil, err
	}
	if pin == nil || pin.record.LeaseUntilMS <= time.Now().UnixMilli() {
		return nil, ErrPublisherFenced
	}
	return pin, nil
}

func (p *RecoveryPin) Renew(ctx context.Context, lease time.Duration) error {
	if p == nil || p.manager == nil || lease <= 0 {
		return ErrPublisherFenced
	}
	current, err := p.manager.readRecoveryPin(objmetrics.WithExpectedNotFound(ctx), p.key)
	if err != nil {
		return err
	}
	if current.ConfigID != p.record.ConfigID || current.OwnerID != p.record.OwnerID || current.Token != p.record.Token || current.Index != p.record.Index || current.RootHash != p.record.RootHash || current.LeaseUntilMS <= time.Now().UnixMilli() {
		return ErrPublisherFenced
	}
	current.LeaseUntilMS = time.Now().Add(lease).UnixMilli()
	if err := p.manager.uploadRecoveryPin(ctx, p.key, *current, objstore.WithIfMatch(current.version)); err != nil {
		if p.manager.bucket.IsConditionNotMetErr(err) {
			return ErrPublisherFenced
		}
		return err
	}
	if current.LeaseUntilMS <= time.Now().UnixMilli() {
		return ErrPublisherFenced
	}
	return nil
}

func (p *RecoveryPin) Close(ctx context.Context) error {
	if p == nil || p.manager == nil {
		return nil
	}
	current, err := p.manager.readRecoveryPin(ctx, p.key)
	if err != nil {
		if p.manager.bucket.IsObjNotFoundErr(err) {
			return nil
		}
		return err
	}
	if current.ConfigID != p.record.ConfigID || current.OwnerID != p.record.OwnerID || current.Token != p.record.Token || current.Index != p.record.Index || current.RootHash != p.record.RootHash {
		return ErrPublisherFenced
	}
	current.LeaseUntilMS = time.Now().UnixMilli()
	if err := p.manager.uploadRecoveryPin(ctx, p.key, *current, objstore.WithIfMatch(current.version)); err != nil {
		if p.manager.bucket.IsConditionNotMetErr(err) {
			return ErrPublisherFenced
		}
		return err
	}
	return nil
}

// Root returns the immutable descriptor captured when this recovery pin was
// committed. It remains usable if a stale GC later removes the canonical root
// object after the recovery has selected it.
func (p *RecoveryPin) Root() (*Checkpoint, error) {
	if p == nil || p.manager == nil {
		return nil, ErrPublisherFenced
	}
	return p.manager.recoveryPinRoot(p.record)
}

func (m *Manager) recoveryPinKey(owner string) string {
	hash := sha256.Sum256([]byte(owner))
	return m.key(fmt.Sprintf("checkpoint/recovery-pins/%x", hash))
}

func (m *Manager) uploadRecoveryPin(ctx context.Context, key string, record recoveryPinRecord, options ...objstore.ObjectUploadOption) error {
	record.version = nil
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(data) > maxRootSize+1024 {
		return fmt.Errorf("checkpoint recovery pin exceeds size limit")
	}
	return m.bucket.Upload(ctx, key, bytes.NewReader(data), options...)
}

func (m *Manager) readRecoveryPin(ctx context.Context, key string) (*recoveryPinRecord, error) {
	data, version, err := m.readStableLeaseObject(ctx, key, maxRootSize+1024)
	if err != nil {
		return nil, err
	}
	var record recoveryPinRecord
	if err := decodePersistedJSON(data, &record); err != nil {
		return nil, err
	}
	if record.ConfigID != m.configID || record.OwnerID == "" || record.Token == "" || record.Index == 0 {
		return nil, fmt.Errorf("invalid checkpoint recovery pin")
	}
	if _, err := m.recoveryPinRoot(record); err != nil {
		return nil, fmt.Errorf("invalid checkpoint recovery pin: %w", err)
	}
	record.version = version
	return &record, nil
}

func (m *Manager) confirmRecoveryPin(ctx context.Context, key string, expected recoveryPinRecord) (*recoveryPinRecord, error) {
	stored, err := m.readRecoveryPin(ctx, key)
	if err != nil {
		if m.bucket.IsObjNotFoundErr(err) {
			return nil, ErrPublisherFenced
		}
		return nil, err
	}
	want, err := json.Marshal(expected)
	if err != nil {
		return nil, err
	}
	got, err := json.Marshal(stored)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(want, got) || stored.LeaseUntilMS <= time.Now().UnixMilli() {
		return nil, ErrPublisherFenced
	}
	return stored, nil
}

func (m *Manager) recoveryPinRoot(record recoveryPinRecord) (*Checkpoint, error) {
	hash, err := decodeHash(record.RootHash)
	if err != nil {
		return nil, err
	}
	root := record.Root
	root.RootHash = hash
	if root.Index != record.Index || root.ConfigID != record.ConfigID {
		return nil, fmt.Errorf("checkpoint descriptor mismatch")
	}
	if err := m.validateRoot(root); err != nil {
		return nil, err
	}
	data, err := json.Marshal(root)
	if err != nil || sha256.Sum256(data) != hash {
		return nil, fmt.Errorf("checkpoint descriptor integrity mismatch")
	}
	return &root, nil
}

func (m *Manager) activeRecoveryRoots(ctx context.Context) (map[[32]byte]Checkpoint, error) {
	roots := make(map[[32]byte]Checkpoint)
	now := time.Now().UnixMilli()
	err := m.bucket.Iter(ctx, m.key("checkpoint/recovery-pins"), func(key string) error {
		record, err := m.readRecoveryPin(objmetrics.WithExpectedNotFound(ctx), key)
		if err != nil {
			if m.bucket.IsObjNotFoundErr(err) {
				return nil
			}
			return err
		}
		if record.LeaseUntilMS == 0 {
			return nil
		}
		if record.LeaseUntilMS <= now {
			record.LeaseUntilMS = 0
			if err := m.uploadRecoveryPin(ctx, key, *record, objstore.WithIfMatch(record.version)); err != nil {
				if m.bucket.IsConditionNotMetErr(err) {
					return ErrPublisherBusy
				}
				return err
			}
			return nil
		}
		root, err := m.recoveryPinRoot(*record)
		if err != nil {
			return err
		}
		roots[root.RootHash] = *root
		return nil
	})
	return roots, err
}

// GarbageCollectFrom retains every root at or above floor. The caller must
// supply the validated, published archive RecoveryBase floor and retain its
// root. A zero floor has no authoritative recovery base and is rejected.
func (m *Manager) GarbageCollectFrom(ctx context.Context, retain map[[32]byte]struct{}, keep int, floor uint64, grace time.Duration) error {
	if m.appendOnly {
		return fmt.Errorf("checkpoint garbage collection is disabled for append-only manager")
	}
	if floor == 0 {
		return ErrAuthoritativeRecoveryBaseRequired
	}
	if keep < 1 || grace < 0 {
		return fmt.Errorf("invalid checkpoint GC policy")
	}
	return m.withMaintenanceClaim(ctx, claimCategoryGC, func(ctx context.Context, claim *PublisherClaim) error {
		return m.garbageCollect(ctx, claim, retain, keep, floor, grace)
	})
}

func (m *Manager) withMaintenanceClaim(ctx context.Context, category string, work func(context.Context, *PublisherClaim) error) error {
	ctx = withPublisherClaimCategory(ctx, category)
	claim, err := m.acquireMaintenanceClaim(ctx, "checkpoint-gc", maintenanceLease)
	if err != nil {
		return err
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var claimMu sync.Mutex
	current := claim
	renewErr := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(maintenanceLease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-workCtx.Done():
				return
			case <-ticker.C:
				claimMu.Lock()
				next, renewErrValue := m.RenewPublisherClaim(workCtx, current, maintenanceLease)
				if renewErrValue == nil {
					current = next
				}
				claimMu.Unlock()
				if renewErrValue != nil {
					select {
					case renewErr <- renewErrValue:
					default:
					}
					cancel()
					return
				}
			}
		}
	}()
	err = work(workCtx, claim)
	cancel()
	<-done
	claimMu.Lock()
	claim = current
	claimMu.Unlock()
	releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 5*time.Second)
	releaseCtx = carryPublisherObserver(releaseCtx, ctx)
	releaseCtx = withPublisherClaimCategory(releaseCtx, category)
	releaseErr := m.ReleasePublisherClaim(releaseCtx, claim)
	releaseCancel()
	if releaseErr != nil && !errors.Is(releaseErr, ErrPublisherFenced) && err == nil {
		err = releaseErr
	}
	if err != nil {
		return err
	}
	select {
	case err := <-renewErr:
		return err
	default:
		return nil
	}
}

func (m *Manager) garbageCollect(ctx context.Context, claim *PublisherClaim, retain map[[32]byte]struct{}, keep int, floor uint64, grace time.Duration) error {
	pinned, err := m.activeRecoveryRoots(ctx)
	if err != nil {
		return err
	}
	if err := m.Load(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	var currentHash [32]byte
	if m.certified != nil {
		currentHash = m.certified.RootHash
	}
	m.mu.Unlock()
	if err := m.loadAll(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	checkpoints := append([]Checkpoint(nil), m.checkpoints...)
	keepRoots := make(map[[32]byte]struct{}, len(retain)+len(pinned)+keep)
	for hash := range retain {
		keepRoots[hash] = struct{}{}
	}
	for hash := range pinned {
		keepRoots[hash] = struct{}{}
	}
	if currentHash != ([32]byte{}) {
		keepRoots[currentHash] = struct{}{}
	}
	for i := len(checkpoints) - 1; i >= 0 && len(checkpoints)-i <= keep; i-- {
		keepRoots[checkpoints[i].RootHash] = struct{}{}
	}
	m.mu.Unlock()
	cutoff := time.Now().Add(-grace)
	kept, removed := make([]Checkpoint, 0, len(checkpoints)), make([]Checkpoint, 0)
	for _, root := range checkpoints {
		name := m.key(rootName(root.Index, root.RootHash))
		attributes, err := m.bucket.Attributes(ctx, name)
		if err != nil {
			return err
		}
		_, explicit := keepRoots[root.RootHash]
		if explicit || root.Index >= floor && floor != 0 || attributes.LastModified.After(cutoff) {
			kept = append(kept, root)
			continue
		}
		if err := m.validateMaintenanceClaim(ctx, claim); err != nil {
			return err
		}
		if err := m.bucket.Delete(ctx, name); err != nil && !m.bucket.IsObjNotFoundErr(err) {
			return err
		}
		removed = append(removed, root)
	}
	examined := make(map[[32]byte]struct{}, len(checkpoints))
	keptHashes := make(map[[32]byte]struct{}, len(kept))
	for _, root := range checkpoints {
		examined[root.RootHash] = struct{}{}
	}
	for _, root := range kept {
		keptHashes[root.RootHash] = struct{}{}
	}
	m.mu.Lock()
	current := m.checkpoints[:0]
	for _, root := range m.checkpoints {
		if _, wasExamined := examined[root.RootHash]; !wasExamined {
			current = append(current, root)
		} else if _, keepRoot := keptHashes[root.RootHash]; keepRoot {
			current = append(current, root)
		}
	}
	m.checkpoints = current
	m.sortRoots()
	kept = append([]Checkpoint(nil), m.checkpoints...)
	m.mu.Unlock()
	live := map[string]struct{}{}
	verifiedKeep := map[string]int64{}
	for _, root := range kept {
		for _, file := range root.Files {
			for _, block := range file.Blocks {
				verifiedKeep[blockObjectKey(block)] = block.Size
			}
		}
	}
	for _, root := range append(append([]Checkpoint(nil), kept...), removed...) {
		for _, file := range root.Files {
			for _, block := range file.Blocks {
				live[m.key(blockObjectKey(block))] = struct{}{}
			}
		}
	}
	for _, root := range pinned {
		for _, file := range root.Files {
			for _, block := range file.Blocks {
				verifiedKeep[blockObjectKey(block)] = block.Size
				live[m.key(blockObjectKey(block))] = struct{}{}
			}
		}
	}
	if err := m.pruneVerifiedBlocks(verifiedKeep); err != nil {
		return err
	}
	return m.bucket.IterWithAttributes(ctx, m.key("checkpoint/blocks"), func(attributes objstore.IterObjectAttributes) error {
		if _, ok := parseBlockKey(attributes.Name); !ok {
			return nil
		}
		if _, ok := live[attributes.Name]; ok {
			return nil
		}
		modified, ok := attributes.LastModified()
		if !ok {
			objectAttributes, err := m.bucket.Attributes(ctx, attributes.Name)
			if err != nil {
				return err
			}
			modified = objectAttributes.LastModified
		}
		if modified.After(cutoff) {
			return nil
		}
		if err := m.validateMaintenanceClaim(ctx, claim); err != nil {
			return err
		}
		if err := m.bucket.Delete(ctx, attributes.Name); err != nil && !m.bucket.IsObjNotFoundErr(err) {
			return err
		}
		return nil
	}, objstore.WithUpdatedAt(), objstore.WithRecursiveIter())
}

const maintenanceDeleteMargin = 5 * time.Second

func (m *Manager) validateMaintenanceClaim(ctx context.Context, claim *PublisherClaim) error {
	current, err := m.readPublisherClaim(ctx)
	if err != nil {
		return err
	}
	if claim == nil || current.Purpose != "maintenance" || current.Generation != claim.Generation || current.OwnerID != claim.OwnerID || current.LeaseUntilMS <= time.Now().Add(maintenanceDeleteMargin).UnixMilli() {
		return ErrPublisherFenced
	}
	return nil
}

func (m *Manager) pruneVerifiedBlocks(keep map[string]int64) error {
	m.verifiedMu.Lock()
	defer m.verifiedMu.Unlock()
	if err := m.loadVerifiedBlocks(); err != nil {
		return err
	}
	changed := false
	for hash, size := range m.verified {
		if keep[hash] != size {
			delete(m.verified, hash)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return m.storeVerifiedBlocks()
}

func (m *Manager) readRoot(ctx context.Context, name string, expected [32]byte) (Checkpoint, error) {
	r, err := m.bucket.Get(ctx, name)
	if err != nil {
		return Checkpoint{}, err
	}
	defer r.Close()
	data, err := io.ReadAll(io.LimitReader(r, maxRootSize+1))
	if err != nil || len(data) > maxRootSize || sha256.Sum256(data) != expected {
		return Checkpoint{}, fmt.Errorf("checkpoint root integrity mismatch")
	}
	var root Checkpoint
	if err := decodePersistedJSON(data, &root); err != nil {
		return Checkpoint{}, err
	}
	root.RootHash = expected
	if err := m.validateRoot(root); err != nil {
		return Checkpoint{}, err
	}
	return root, nil
}

func (m *Manager) validateRoot(root Checkpoint) error {
	if m.expectedPolicy.Validate() != nil || root.SQLExecutionPolicy != int(m.expectedPolicy) {
		return sqlpolicy.ErrIncompatible
	}
	if m.expectedPolicy == sqlpolicy.ManagedGraphRequestMaterializationPolicy && (len(root.Files) != 2 || root.Files[0].Role != RoleSQLite || root.Files[1].Role != RoleGraphData) {
		return fmt.Errorf("managed Graph checkpoint requires the exact SQLite/Graph pair")
	}
	if (m.expectedPolicy == sqlpolicy.ManagedSQLKVMaterializationPolicy || m.expectedPolicy == sqlpolicy.ManagedRequestMaterializationPolicy) && (len(root.Files) != 1 || root.Files[0].Role != RoleSQLite) {
		return fmt.Errorf("mixed checkpoint requires exactly one SQLite file")
	}
	if root.ConfigID != m.configID || root.Generation == 0 || root.Index == 0 || root.Size <= 0 || root.Size > maxCheckpointSize || len(root.Files) < 1 || len(root.Files) > 2 {
		return fmt.Errorf("invalid checkpoint root")
	}
	seen, size, blocks := map[string]bool{}, int64(0), 0
	for _, file := range root.Files {
		if seen[file.Role] || file.Role != RoleSQLite && file.Role != RoleGraphData || file.Size <= 0 || len(file.Blocks) == 0 {
			return fmt.Errorf("invalid checkpoint file")
		}
		seen[file.Role] = true
		var fileSize int64
		for i, block := range file.Blocks {
			_, err := decodeHash(block.Hash)
			if err != nil || block.Size <= 0 || block.Size > blockSize || i+1 < len(file.Blocks) && block.Size != blockSize {
				return fmt.Errorf("invalid checkpoint block layout")
			}
			fileSize += block.Size
			blocks++
		}
		if fileSize != file.Size {
			return fmt.Errorf("checkpoint file size mismatch")
		}
		if file.Hash != fileDescriptorHash(file.Blocks) {
			return fmt.Errorf("checkpoint file descriptor mismatch")
		}
		size += file.Size
	}
	if !seen[RoleSQLite] || blocks > maxBlocks || size != root.Size || root.Hash != stateHash(root.Files) {
		return fmt.Errorf("checkpoint root mismatch")
	}
	return nil
}

func stateHash(files []File) [32]byte {
	h := sha256.New()
	for _, file := range files {
		_, _ = io.WriteString(h, file.Role+":"+file.Hash+":"+strconv.FormatInt(file.Size, 10)+"\n")
	}
	var result [32]byte
	copy(result[:], h.Sum(nil))
	return result
}

func fileDescriptorHash(blocks []Block) string {
	h := sha256.New()
	for _, block := range blocks {
		_, _ = io.WriteString(h, block.Hash+":"+strconv.FormatUint(block.Generation, 10)+":"+strconv.FormatInt(block.Size, 10)+"\n")
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (m *Manager) loadVerifiedBlocks() error {
	if m.verified != nil {
		return nil
	}
	m.verified = make(map[string]int64)
	if m.localDir == "" {
		return nil
	}
	data, err := os.ReadFile(path.Join(m.localDir, "checkpoint-verified-blocks.json"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := decodePersistedJSON(data, &m.verified); err != nil {
		return fmt.Errorf("read verified checkpoint blocks: %w", err)
	}
	for object, size := range m.verified {
		if _, ok := parseBlockKey(object); !ok || size <= 0 || size > blockSize {
			return fmt.Errorf("invalid verified checkpoint block cache")
		}
	}
	return nil
}

func (m *Manager) storeVerifiedBlocks() error {
	if m.localDir == "" {
		return nil
	}
	data, err := json.Marshal(m.verified)
	if err != nil {
		return err
	}
	temporary, err := os.CreateTemp(m.localDir, ".checkpoint-verified-blocks-*")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return err
	}
	if _, err := temporary.Write(data); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporaryName, path.Join(m.localDir, "checkpoint-verified-blocks.json")); err != nil {
		return err
	}
	directory, err := os.Open(m.localDir)
	if err != nil {
		return err
	}
	syncErr := directory.Sync()
	closeErr := directory.Close()
	return errors.Join(syncErr, closeErr)
}

func decodePersistedJSON(data []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("trailing JSON data")
	}
	return nil
}

func decodeHash(value string) ([32]byte, error) {
	decoded, err := hex.DecodeString(value)
	if err != nil || len(decoded) != sha256.Size {
		return [32]byte{}, fmt.Errorf("invalid SHA-256 digest")
	}
	var hash [32]byte
	copy(hash[:], decoded)
	return hash, nil
}

func blockKey(hash [32]byte) string { return fmt.Sprintf("checkpoint/blocks/%x.block", hash) }
func blockGenerationKey(hash [32]byte, generation uint64) string {
	return fmt.Sprintf("checkpoint/blocks/%x_%020d.block", hash, generation)
}
func parseBlockKey(name string) ([32]byte, bool) {
	base := path.Base(name)
	if !strings.HasSuffix(base, ".block") {
		return [32]byte{}, false
	}
	base = strings.TrimSuffix(base, ".block")
	hashText, generationText, suffixed := strings.Cut(base, "_")
	if suffixed {
		generation, err := strconv.ParseUint(generationText, 10, 64)
		if err != nil || generation == 0 || generationText != fmt.Sprintf("%020d", generation) {
			return [32]byte{}, false
		}
	}
	hash, err := decodeHash(hashText)
	return hash, err == nil
}
func blockObjectKey(block Block) string {
	hash, _ := decodeHash(block.Hash)
	if block.Generation == 0 {
		return blockKey(hash)
	}
	return blockGenerationKey(hash, block.Generation)
}
func rootName(index uint64, hash [32]byte) string {
	return fmt.Sprintf("checkpoint/roots/%020d_%x.json", index, hash)
}
func parseRootKey(name string) (uint64, [32]byte, bool) {
	parts := strings.SplitN(strings.TrimSuffix(path.Base(name), ".json"), "_", 2)
	if len(parts) != 2 {
		return 0, [32]byte{}, false
	}
	index, err := strconv.ParseUint(parts[0], 10, 64)
	hash, hashErr := decodeHash(parts[1])
	return index, hash, err == nil && hashErr == nil
}
func (m *Manager) key(value string) string {
	if m.prefix == "" {
		return value
	}
	return m.prefix + "/" + value
}
func (m *Manager) sortRoots() {
	sort.Slice(m.checkpoints, func(i, j int) bool {
		if m.checkpoints[i].Index != m.checkpoints[j].Index {
			return m.checkpoints[i].Index < m.checkpoints[j].Index
		}
		return bytes.Compare(m.checkpoints[i].RootHash[:], m.checkpoints[j].RootHash[:]) < 0
	})
}
