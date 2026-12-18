package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
	"github.com/thanos-io/objstore"
)

// ErrArchiveHeadMissing is not authority to bootstrap. Only an independently
// verified, never-published genesis may admit work without an archive HEAD.
var ErrArchiveHeadMissing = errors.New("archive HEAD not yet observed")

var errInlineGeneration = errors.New("inline archives do not support generation seal or fork")

// CheckUnsealed observes the remote HEAD on every call. It is a point-in-time
// read, not a lease for subsequent writes or a substitute for quorum ReadIndex.
func (m *Manager) CheckUnsealed(ctx context.Context) error {
	_, err := m.CheckUnsealedTip(ctx)
	return err
}

// CheckUnsealedTip returns the coverage of the HEAD validated by CheckUnsealed.
// Callers must not combine a successful check with a later Tip observation.
func (m *Manager) CheckUnsealedTip(ctx context.Context) (quepaxa.Slot, error) {
	if m == nil || !m.appendOnly || !m.cas {
		return 0, fmt.Errorf("managed archive check requires append-only CAS")
	}
	if err := m.Load(ctx); err != nil {
		return 0, fmt.Errorf("check managed archive head: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.head.Sealed {
		return 0, ErrArchiveSealed
	}
	if m.headCAS == nil {
		return 0, ErrArchiveHeadMissing
	}
	if m.head.Generation == 0 || m.tip == 0 {
		return 0, fmt.Errorf("empty managed archive head")
	}
	return m.tip, nil
}

// SealForRecovery permanently closes a managed append-only archive to new
// publications. Callers must enforce BeforeAck and separately fence other
// effects. Only the same operation may resume an ambiguous HEAD write.
func (m *Manager) SealForRecovery(ctx context.Context, operationID string) error {
	return m.recoverySeal(ctx, operationID, true)
}

// VerifyRecoverySeal reads the authoritative HEAD without creating or repairing
// a seal. A loaded Manager's cached Sealed bit is not proof of ownership.
func (m *Manager) VerifyRecoverySeal(ctx context.Context, operationID string) error {
	return m.recoverySeal(ctx, operationID, false)
}

func (m *Manager) recoverySeal(ctx context.Context, operationID string, publish bool) error {
	if m == nil || !m.appendOnly || !m.cas || strings.TrimSpace(operationID) == "" {
		return fmt.Errorf("managed archive seal requires append-only CAS and an operation ID")
	}
	owner := sha256.Sum256([]byte(operationID))
	m.transitionMu.Lock()
	defer m.transitionMu.Unlock()
	for attempt := 0; ; attempt++ {
		if err := m.Load(ctx); err != nil {
			return fmt.Errorf("load managed archive for seal: %w", err)
		}
		m.mu.Lock()
		head, version := m.head, m.headCAS
		m.mu.Unlock()
		codec, err := m.registeredArchiveCodec(ctx)
		if err != nil {
			return err
		}
		if head.InlineFormat != (codec == ArchiveCodecInlineS2) {
			return errors.New("managed seal archive format mismatch")
		}
		if err := checkInlineAdmission(ctx, head); err != nil {
			return err
		}
		if version == nil || head.Generation == 0 || head.Tip == 0 {
			return fmt.Errorf("managed archive requires an authoritative nonempty head")
		}
		if head.Sealed {
			if head.SealOwner != owner {
				return fmt.Errorf("%w: recovery operation mismatch", ErrArchiveSealed)
			}
			return nil
		}
		if !publish || attempt >= maxPublishRetries {
			return fmt.Errorf("managed archive has no matching recovery seal")
		}
		head.Sealed, head.SealOwner = true, owner
		data, err := encodeHead(head)
		if err != nil {
			return err
		}
		// The same CAS as ordinary publication orders the final batch and seal.
		// A successful PUT must read back; never re-seal a missing result.
		err = m.bucket.Upload(ctx, m.key("archive/head.bin"), bytes.NewReader(data), objstore.WithIfMatch(version))
		if err == nil {
			publish = false
		} else if !m.bucket.IsConditionNotMetErr(err) {
			return fmt.Errorf("seal managed archive: %w", err)
		}
	}
}

type archiveSealIntent struct {
	Version     int    `json:"version"`
	OperationID string `json:"operation_id"`
}

// Seal permanently stops archive publication for prefix. The caller must
// already have fenced old writers; this CAS only prevents them from making a
// stale archive head authoritative after that fence.
func Seal(ctx context.Context, bucket objstore.Bucket, prefix, operationID string) error {
	if bucket == nil || !supportsCAS(bucket) {
		return fmt.Errorf("archive seal requires conditional object writes")
	}
	if operationID == "" {
		return fmt.Errorf("archive seal requires an operation ID")
	}
	m := NewManager(bucket, prefix, 1)
	defer m.Close()
	if err := m.Load(ctx); err != nil {
		return fmt.Errorf("load archive for seal: %w", err)
	}
	m.mu.Lock()
	head, version := m.head, m.headCAS
	m.mu.Unlock()
	if head.InlineFormat {
		return errInlineGeneration
	}
	if head.Sealed {
		return verifySealIntent(ctx, m, operationID)
	}
	if version == nil || head.Generation == 0 {
		return fmt.Errorf("archive seal requires an authoritative head")
	}
	if err := acquireSealIntent(ctx, m, operationID); err != nil {
		return err
	}

	return m.withPublicationLock(ctx, "archive-seal", func(ctx context.Context) error {
		m.transitionMu.Lock()
		defer m.transitionMu.Unlock()
		var refs []Extent
		for range maxPublishRetries {
			if err := m.Load(ctx); err != nil {
				return err
			}
			m.mu.Lock()
			head, refs, version = m.head, append([]Extent(nil), m.extents...), m.headCAS
			m.mu.Unlock()
			if head.Sealed {
				return verifySealIntent(ctx, m, operationID)
			}
			if version == nil || head.Generation == 0 {
				return fmt.Errorf("archive seal requires an authoritative head")
			}
			head.Sealed = true
			if err := m.publishHead(ctx, head, version); err == nil {
				return m.refreshPublishedHead(ctx, head, version, refs)
			} else if !m.bucket.IsConditionNotMetErr(err) {
				return err
			}
		}
		return fmt.Errorf("archive seal conflicted too many times")
	})
}

func (m *Manager) sealIntentKey() string { return m.key("archive/seal.json") }

func acquireSealIntent(ctx context.Context, m *Manager, operationID string) error {
	want := archiveSealIntent{Version: 1, OperationID: operationID}
	data, err := json.Marshal(want)
	if err != nil {
		return err
	}
	if err := m.bucket.Upload(ctx, m.sealIntentKey(), bytes.NewReader(data), objstore.WithIfNotExists()); err == nil {
		return nil
	} else if !m.bucket.IsConditionNotMetErr(err) {
		return err
	}
	return verifySealIntent(ctx, m, operationID)
}

func verifySealIntent(ctx context.Context, m *Manager, operationID string) error {
	m.mu.Lock()
	managed := m.head.SealOwner != ([32]byte{})
	m.mu.Unlock()
	if managed {
		return ErrArchiveSealed
	}
	r, err := m.bucket.Get(ctx, m.sealIntentKey())
	if err != nil {
		return fmt.Errorf("sealed archive lacks matching recovery operation: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(r, maxHeadSize+1))
	closeErr := r.Close()
	if readErr != nil || closeErr != nil || len(data) > maxHeadSize {
		return fmt.Errorf("read archive seal intent")
	}
	var got archiveSealIntent
	if err := json.Unmarshal(data, &got); err != nil || got.Version != 1 || got.OperationID == "" || got.OperationID != operationID {
		return fmt.Errorf("archive is sealed by a different recovery operation")
	}
	canonical, _ := json.Marshal(got)
	if !bytes.Equal(canonical, data) {
		return fmt.Errorf("invalid archive seal intent")
	}
	return nil
}
