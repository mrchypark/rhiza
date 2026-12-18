package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
)

// EnableArchiveInline enables inline S2 publication for a registered
// generation. Call before starting publication, after validating the roster.
func (m *Manager) EnableArchiveInline(ctx context.Context) error {
	return m.enableArchiveCodec(ctx, ArchiveCodecInlineS2)
}

func (m *Manager) enableArchiveCodec(ctx context.Context, codec string) error {
	registered, err := m.registeredArchiveCodec(ctx)
	if err != nil {
		return err
	}
	if registered != codec {
		return fmt.Errorf("archive compression requires matching immutable %s membership", codec)
	}
	m.compression.Store(true)
	if codec == ArchiveCodecInlineS2 {
		m.inline.Store(true)
	}
	return nil
}

func (m *Manager) registeredArchiveCodec(ctx context.Context) (string, error) {
	if !m.appendOnly || !m.cas {
		return "", errors.New("archive compression requires an append-only manager with conditional writes")
	}
	// The node verifies the exact roster and durability. Independently
	// require the canonical opt-in at this manager's own namespace.
	key := m.key("voters/membership.json")
	r, err := m.bucket.Get(ctx, key)
	if err != nil && m.bucket.IsObjNotFoundErr(err) {
		// Unregistered standalone archives use the ordinary envelope.
		// Managed preflight independently requires an exact registration.
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read archive compression registration: %w", err)
	}
	data, err := readLimitedObject(r, key, 64<<10)
	if err := errors.Join(err, r.Close(), ctx.Err()); err != nil {
		return "", fmt.Errorf("read archive compression registration: %w", err)
	}
	var record MembershipRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return "", fmt.Errorf("decode archive compression registration: %w", err)
	}
	digest, err := hex.DecodeString(record.Membership)
	if err != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != record.Membership ||
		record.Version != MembershipRecordVersion || record.Cluster != path.Base(m.prefix) ||
		record.Cluster == "" || record.Cluster == "." || record.Cluster == ".." || record.Cluster == "/" ||
		(record.Durability != "before-ack" && record.Durability != "async") ||
		!managedCodec(record.ArchiveCodec) || !bytes.Equal(data, mustJSON(record)) {
		return "", errors.New("invalid archive codec registration")
	}
	return record.ArchiveCodec, nil
}
