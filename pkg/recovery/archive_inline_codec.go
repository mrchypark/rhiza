package recovery

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"strings"
	"unicode"
	"unicode/utf8"
)

// RHZAHD4! wraps one ordinary RHZAHD3! head. The big-endian header
// contains total size, nested head size, inline and owner byte lengths,
// lock generation and expiry. Payload order: nested head, inline, owner,
// then CRC32C over the entire envelope except the checksum itself.
const (
	inlineHeadMagic      = "RHZAHD4!"
	inlineHeadHeaderSize = 8 + 4 + 4 + 2 + 2 + 8 + 8
	maxInlineExtentSize  = 4096
	maxInlineOwnerSize   = 256
	maxInlineHeadSize    = inlineHeadHeaderSize + maxArchiveHeadSize + maxInlineExtentSize + maxInlineOwnerSize + archiveCRCSize
)

func validateInlineHead(head archiveHead) error {
	if len(head.Inline) > maxInlineExtentSize || len(head.Inline) != 0 &&
		(head.TailObject == 0 || sha256.Sum256(head.Inline) != head.TailHash) {
		return errors.New("invalid inline archive tail")
	}
	if lock := head.Maintenance; lock != nil {
		if lock.Generation == 0 || lock.LeaseUntilMS <= 0 || len(lock.OwnerID) == 0 ||
			len(lock.OwnerID) > maxInlineOwnerSize || !utf8.ValidString(lock.OwnerID) ||
			strings.TrimSpace(lock.OwnerID) != lock.OwnerID || strings.IndexFunc(lock.OwnerID, unicode.IsControl) >= 0 {
			return errors.New("invalid inline archive maintenance lock")
		}
	}
	return nil
}

func encodeInlineHead(head archiveHead) ([]byte, error) {
	if err := validateInlineHead(head); err != nil {
		return nil, err
	}
	base, err := encodeExternalHead(head)
	if err != nil {
		return nil, err
	}
	var owner string
	if head.Maintenance != nil {
		owner = head.Maintenance.OwnerID
	}
	size := inlineHeadHeaderSize + len(base) + len(head.Inline) + len(owner) + archiveCRCSize
	buf := make([]byte, size)
	copy(buf, inlineHeadMagic)
	binary.BigEndian.PutUint32(buf[8:12], uint32(size))
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(base)))
	binary.BigEndian.PutUint16(buf[16:18], uint16(len(head.Inline)))
	binary.BigEndian.PutUint16(buf[18:20], uint16(len(owner)))
	if lock := head.Maintenance; lock != nil {
		binary.BigEndian.PutUint64(buf[20:28], lock.Generation)
		binary.BigEndian.PutUint64(buf[28:36], uint64(lock.LeaseUntilMS))
	}
	offset := inlineHeadHeaderSize
	offset += copy(buf[offset:], base)
	offset += copy(buf[offset:], head.Inline)
	offset += copy(buf[offset:], owner)
	binary.BigEndian.PutUint32(buf[offset:], crc32.Checksum(buf[:offset], archiveCRCTable))
	return buf, nil
}

func decodeInlineHead(data []byte) (archiveHead, error) {
	if len(data) < inlineHeadHeaderSize+archiveCRCSize || len(data) > maxInlineHeadSize ||
		string(data[:8]) != inlineHeadMagic || binary.BigEndian.Uint32(data[8:12]) != uint32(len(data)) {
		return archiveHead{}, errors.New("invalid inline archive head header")
	}
	baseLen := binary.BigEndian.Uint32(data[12:16])
	inlineLen := int(binary.BigEndian.Uint16(data[16:18]))
	ownerLen := int(binary.BigEndian.Uint16(data[18:20]))
	end := len(data) - archiveCRCSize
	if baseLen > maxArchiveHeadSize || inlineLen > maxInlineExtentSize || ownerLen > maxInlineOwnerSize ||
		inlineHeadHeaderSize+int(baseLen)+inlineLen+ownerLen != end {
		return archiveHead{}, errors.New("invalid inline archive head length")
	}
	if crc32.Checksum(data[:end], archiveCRCTable) != binary.BigEndian.Uint32(data[end:]) {
		return archiveHead{}, errors.New("inline archive head checksum mismatch")
	}
	// Never recurse into another envelope, even with a valid outer CRC.
	offset := inlineHeadHeaderSize + int(baseLen)
	head, err := decodeExternalHead(data[inlineHeadHeaderSize:offset])
	if err != nil {
		return archiveHead{}, err
	}
	head.InlineFormat = true
	if inlineLen != 0 {
		head.Inline = bytes.Clone(data[offset : offset+inlineLen])
	}
	generation := binary.BigEndian.Uint64(data[20:28])
	lease := int64(binary.BigEndian.Uint64(data[28:36]))
	if ownerLen != 0 || generation != 0 || lease != 0 {
		head.Maintenance = &archiveGCLock{OwnerID: string(data[end-ownerLen : end]), Generation: generation, LeaseUntilMS: lease}
	}
	if err := validateInlineHead(head); err != nil {
		return archiveHead{}, err
	}
	return head, nil
}
