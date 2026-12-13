package types

import (
	"crypto/sha256"
	"encoding/binary"
)

// Migration describes one ordered, repeatable schema change.
type Migration struct {
	Version    int64          `json:"version"`
	Name       string         `json:"name"`
	Statements []SQLStatement `json:"statements"`
}

// MigrationChecksum binds the complete supported migration definition.
func MigrationChecksum(m Migration) [32]byte {
	canonical := sha256.New()
	_, _ = canonical.Write([]byte("rhiza/migration\x00"))
	_ = binary.Write(canonical, binary.BigEndian, m.Version)
	field := func(s string) {
		_ = binary.Write(canonical, binary.BigEndian, uint64(len(s)))
		_, _ = canonical.Write([]byte(s))
	}
	field(m.Name)
	_ = binary.Write(canonical, binary.BigEndian, uint64(len(m.Statements)))
	for _, s := range m.Statements {
		field(s.SQL)
	}
	var digest [32]byte
	copy(digest[:], canonical.Sum(nil))
	return digest
}
