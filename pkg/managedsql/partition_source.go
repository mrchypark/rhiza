package managedsql

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
)

// PartitionSourceID identifies the common managed history, not an individual
// voter. It is a cache binding, not proof of freshness or authorization.
// Bind the partition and projection separately and use a linearizable Query
// for each fresh snapshot.
func (h *Host) PartitionSourceID() (string, error) {
	if h == nil {
		return "", errors.New("missing managed SQL host")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.node == nil {
		return "", errors.New("managed SQL host not open")
	}
	i := h.identity
	if i.Member.ClusterUID == "" || i.Member.Generation < 0 || i.BootstrapPlanDigest == "" ||
		i.PhysicalBinding == "" || i.Member.SourceBinding != i.PhysicalBinding {
		return "", errors.New("invalid managed partition source identity")
	}
	// The bootstrap plan stays fixed across voter replacement; the member's
	// config digest, Pod UID and WAL identity do not.
	b := []byte("rhiza/partition-source/v1\x00")
	b = binary.BigEndian.AppendUint64(b, uint64(i.Member.Generation))
	for _, field := range []string{i.Member.ClusterUID, i.BootstrapPlanDigest, i.PhysicalBinding} {
		b = binary.BigEndian.AppendUint64(b, uint64(len(field)))
		b = append(b, field...)
	}
	sum := sha256.Sum256(b)
	if h.cfg.ExperimentalGenerationGuard {
		// A GuardOnly replacement gets its own CR UID at generation zero.
		// The learner checks these fields against the *independent* Service.
		return "guard-v1:" + i.Member.ClusterUID + ":" + strconv.FormatInt(int64(i.Member.Generation), 10) + ":" + hex.EncodeToString(sum[:]), nil
	}
	return hex.EncodeToString(sum[:]), nil
}
