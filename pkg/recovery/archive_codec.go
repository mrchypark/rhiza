package recovery

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"sync"

	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

var extentEncodeBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 64<<10)
		return &b
	},
}

var archiveCRCTable = crc32.MakeTable(crc32.Castagnoli)

var extentMagic = [8]byte{'R', 'H', 'Z', 'A', 'E', 'X', 'T', '2'}
var headMagic = [8]byte{'R', 'H', 'Z', 'A', 'H', 'D', '3', '!'}

const (
	extentHeaderSize = 8 + 4 + 4 + 8 + 8 + 4 + 4 + 32 + 32 + 32 + 8
	headHeaderSize   = 8 + 4 + 4 + 8 + 8 + 8 + 32 + 8 + 32 + 8 + 4 + 4
	archiveCRCSize   = 4
	headHasBase      = 1
	headSealed       = 2
	headHasAnchor    = 4
	headHasSealOwner = 8
)

func archiveDecisionSize(decision quepaxa.DecidedValue) int {
	return 8 + len(decision.Value) + len(decision.Certificate)
}

func validateArchivePayload(value, certificate []byte) error {
	return validateArchivePayloadWithValueValidator(value, certificate, nil)
}

func validateArchivePayloadWithValueValidator(value, certificate []byte, validateValue func([]byte) error) error {
	limit := quepaxa.MaxReplicatedValueBytes
	if validateValue != nil {
		limit = 256 << 10
	}
	if len(value) == 0 || len(value) > limit || len(certificate) == 0 ||
		len(value) > maxExtentPayload || len(certificate) > maxExtentPayload-len(value) {
		return fmt.Errorf("invalid archive decision payload size")
	}
	if validateValue != nil {
		return validateValue(value)
	}
	return nil
}

func encodeExtent(extent Extent) ([]byte, error) {
	return encodeExtentWithValueValidator(extent, nil)
}

func encodeExtentWithValueValidator(extent Extent, validateValue func([]byte) error) ([]byte, error) {
	data, release, err := encodeExtentPooledWithValueValidator(extent, validateValue)
	if err != nil {
		return nil, err
	}
	if release == nil {
		return data, nil
	}
	out := append([]byte(nil), data...)
	release()
	return out, nil
}

func encodeExtentPooledWithValueValidator(extent Extent, validateValue func([]byte) error) ([]byte, func(), error) {
	if extent.Start == 0 || len(extent.Decisions) == 0 || uint64(extent.Start) > math.MaxUint64-uint64(len(extent.Decisions)-1) || extent.End != extent.Start+quepaxa.Slot(len(extent.Decisions))-1 {
		return nil, nil, fmt.Errorf("invalid archive extent range")
	}
	size := extentHeaderSize + archiveCRCSize
	prefix := extent.StartPrefix
	for i, decision := range extent.Decisions {
		if decision.Slot != extent.Start+quepaxa.Slot(i) || validateArchivePayloadWithValueValidator(decision.Value, decision.Certificate, validateValue) != nil || sha256.Sum256(decision.Value) != decision.Hash {
			return nil, nil, fmt.Errorf("invalid archived decision size")
		}
		decisionSize := archiveDecisionSize(decision)
		if decisionSize > maxExtentSize-size {
			return nil, nil, fmt.Errorf("invalid archive extent size")
		}
		size += decisionSize
		prefix = quepaxa.AdvancePrefixHash(prefix, decision.Slot, decision.Hash)
	}
	if size > maxExtentSize || len(extent.Decisions) > maxExtentItems || prefix != extent.EndPrefix {
		return nil, nil, fmt.Errorf("invalid archive extent size")
	}
	var bp *[]byte
	var buf []byte
	if size <= maxPooledExtentBytes {
		bp = extentEncodeBufPool.Get().(*[]byte)
		if cap(*bp) < size {
			*bp = make([]byte, size)
		} else {
			*bp = (*bp)[:size]
		}
		buf = *bp
	} else {
		buf = make([]byte, size)
	}
	copy(buf, extentMagic[:])
	binary.BigEndian.PutUint32(buf[8:12], uint32(size))
	binary.BigEndian.PutUint64(buf[16:24], uint64(extent.ConfigID))
	binary.BigEndian.PutUint64(buf[24:32], uint64(extent.Start))
	binary.BigEndian.PutUint32(buf[32:36], uint32(len(extent.Decisions)))
	copy(buf[40:72], extent.StartPrefix[:])
	copy(buf[72:104], extent.EndPrefix[:])
	copy(buf[104:136], extent.PreviousHash[:])
	binary.BigEndian.PutUint64(buf[136:144], extent.PreviousObject)
	offset := extentHeaderSize
	for _, decision := range extent.Decisions {
		binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(decision.Value)))
		binary.BigEndian.PutUint32(buf[offset+4:offset+8], uint32(len(decision.Certificate)))
		offset += 8
		copy(buf[offset:], decision.Value)
		offset += len(decision.Value)
		copy(buf[offset:], decision.Certificate)
		offset += len(decision.Certificate)
	}
	binary.BigEndian.PutUint32(buf[offset:], crc32.Checksum(buf[:offset], archiveCRCTable))
	var release func()
	if bp != nil {
		release = func() {
			*bp = (*bp)[:0]
			extentEncodeBufPool.Put(bp)
		}
	}
	return buf, release, nil
}

func decodeExtent(data []byte) (Extent, error) {
	return decodeExtentWithValueValidator(data, nil)
}

func decodeExtentWithValueValidator(data []byte, validateValue func([]byte) error) (Extent, error) {
	if len(data) < extentHeaderSize+archiveCRCSize || len(data) > maxExtentSize || string(data[:8]) != string(extentMagic[:]) || binary.BigEndian.Uint32(data[8:12]) != uint32(len(data)) || binary.BigEndian.Uint32(data[12:16]) != 0 || binary.BigEndian.Uint32(data[36:40]) != 0 {
		return Extent{}, fmt.Errorf("invalid archive extent header")
	}
	stored := binary.BigEndian.Uint32(data[len(data)-archiveCRCSize:])
	if crc32.Checksum(data[:len(data)-archiveCRCSize], archiveCRCTable) != stored {
		return Extent{}, fmt.Errorf("archive extent checksum mismatch")
	}
	config := binary.BigEndian.Uint64(data[16:24])
	start := binary.BigEndian.Uint64(data[24:32])
	count := binary.BigEndian.Uint32(data[32:36])
	if config != uint64(uint(config)) || start == 0 || count == 0 || count > maxExtentItems || start > math.MaxUint64-uint64(count-1) {
		return Extent{}, fmt.Errorf("invalid archive extent identity")
	}
	extent := Extent{ConfigID: uint(config), Start: quepaxa.Slot(start), End: quepaxa.Slot(start + uint64(count) - 1), Decisions: make([]quepaxa.DecidedValue, 0, count)}
	copy(extent.StartPrefix[:], data[40:72])
	copy(extent.EndPrefix[:], data[72:104])
	copy(extent.PreviousHash[:], data[104:136])
	extent.PreviousObject = binary.BigEndian.Uint64(data[136:144])
	offset, end := extentHeaderSize, len(data)-archiveCRCSize
	for i := uint32(0); i < count; i++ {
		if end-offset < 8 {
			return Extent{}, fmt.Errorf("truncated archive decision")
		}
		valueLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
		certificateLen := int(binary.BigEndian.Uint32(data[offset+4 : offset+8]))
		offset += 8
		if valueLen == 0 || certificateLen == 0 ||
			valueLen > maxExtentPayload || certificateLen > maxExtentPayload-valueLen || valueLen > end-offset || certificateLen > end-offset-valueLen {
			return Extent{}, fmt.Errorf("invalid archive decision length")
		}
		if err := validateArchivePayloadWithValueValidator(data[offset:offset+valueLen], data[offset+valueLen:offset+valueLen+certificateLen], validateValue); err != nil {
			return Extent{}, err
		}
		value := append([]byte(nil), data[offset:offset+valueLen]...)
		offset += valueLen
		certificate := append([]byte(nil), data[offset:offset+certificateLen]...)
		offset += certificateLen
		extent.Decisions = append(extent.Decisions, quepaxa.DecidedValue{Slot: extent.Start + quepaxa.Slot(i), Hash: sha256.Sum256(value), Value: value, Certificate: certificate})
	}
	if offset != end {
		return Extent{}, fmt.Errorf("trailing archive extent data")
	}
	return extent, nil
}

func encodeHead(head archiveHead) ([]byte, error) {
	if head.InlineFormat {
		return encodeInlineHead(head)
	}
	if head.Inline != nil || head.Maintenance != nil {
		return nil, fmt.Errorf("inline archive state requires inline head format")
	}
	return encodeExternalHead(head)
}

func encodeExternalHead(head archiveHead) ([]byte, error) {
	if head.Tip < head.Base || (head.Tip > head.Base) != (head.TailHash != [32]byte{}) || (head.TailHash == ([32]byte{})) != (head.TailObject == 0) || head.TailObject > head.Generation || head.Tip == head.Base && head.Base > 0 && head.BasePrefix == ([32]byte{}) {
		return nil, fmt.Errorf("invalid archive head range")
	}
	var decisionData []byte
	flags := uint32(0)
	if head.Sealed {
		flags |= headSealed
	}
	if head.Base != 0 {
		if head.BaseAnchor != nil {
			if head.BaseAnchor.Hash == ([32]byte{}) || head.BaseSeal != nil || head.BaseDecision != nil {
				return nil, fmt.Errorf("archive head anchor is incomplete")
			}
			decisionData = head.BaseAnchor.Hash[:]
			flags |= headHasAnchor
		} else {
			if head.BaseSeal == nil || head.BaseDecision == nil || head.BaseSeal.Index != head.Base || head.BaseSeal.PrefixHash != head.BasePrefix {
				return nil, fmt.Errorf("archive head base is incomplete")
			}
			var err error
			decisionData, err = encodeBaseDecision(*head.BaseDecision)
			if err != nil {
				return nil, err
			}
			seal, checkpoint, err := quepaxa.DecodeCheckpointSeal(head.BaseDecision.Value)
			if err != nil || !checkpoint || !checkpointSealsEqual(&seal, head.BaseSeal) {
				return nil, fmt.Errorf("archive base decision does not match checkpoint seal")
			}
			flags |= headHasBase
		}
	} else if head.BaseSeal != nil || head.BaseDecision != nil || head.BaseAnchor != nil || head.BasePrefix != ([32]byte{}) {
		return nil, fmt.Errorf("archive head has payload without base")
	}
	if head.LineageAnchor != nil {
		if head.LineageAnchor.Hash == ([32]byte{}) || head.BaseAnchor != nil && head.LineageAnchor.Hash != head.BaseAnchor.Hash {
			return nil, fmt.Errorf("archive head lineage anchor is incomplete")
		}
		if head.BaseAnchor == nil {
			decisionData = append(decisionData, head.LineageAnchor.Hash[:]...)
			flags |= headHasAnchor
		}
	}
	ownerSize := 0
	if head.SealOwner != ([32]byte{}) {
		if !head.Sealed {
			return nil, fmt.Errorf("unsealed archive has a recovery owner")
		}
		flags |= headHasSealOwner
		ownerSize = sha256.Size
	}
	size := headHeaderSize + len(decisionData) + ownerSize + archiveCRCSize
	if size > maxArchiveHeadSize {
		return nil, fmt.Errorf("archive head exceeds %d bytes", maxArchiveHeadSize)
	}
	buf := make([]byte, size)
	copy(buf, headMagic[:])
	binary.BigEndian.PutUint32(buf[8:12], uint32(size))
	binary.BigEndian.PutUint32(buf[12:16], flags)
	binary.BigEndian.PutUint64(buf[16:24], uint64(head.ConfigID))
	binary.BigEndian.PutUint64(buf[24:32], head.Generation)
	binary.BigEndian.PutUint64(buf[32:40], uint64(head.Base))
	copy(buf[40:72], head.BasePrefix[:])
	binary.BigEndian.PutUint64(buf[72:80], uint64(head.Tip))
	copy(buf[80:112], head.TailHash[:])
	binary.BigEndian.PutUint64(buf[112:120], head.TailObject)
	binary.BigEndian.PutUint32(buf[120:124], 0)
	binary.BigEndian.PutUint32(buf[124:128], uint32(len(decisionData)))
	offset := headHeaderSize
	copy(buf[offset:], decisionData)
	offset += len(decisionData)
	if ownerSize != 0 {
		offset += copy(buf[offset:], head.SealOwner[:])
	}
	binary.BigEndian.PutUint32(buf[offset:], crc32.Checksum(buf[:offset], archiveCRCTable))
	return buf, nil
}

func decodeHead(data []byte) (archiveHead, error) {
	if len(data) >= len(inlineHeadMagic) && string(data[:len(inlineHeadMagic)]) == inlineHeadMagic {
		return decodeInlineHead(data)
	}
	return decodeExternalHead(data)
}

func decodeExternalHead(data []byte) (archiveHead, error) {
	if len(data) < headHeaderSize+archiveCRCSize || len(data) > maxArchiveHeadSize || string(data[:8]) != string(headMagic[:]) || binary.BigEndian.Uint32(data[8:12]) != uint32(len(data)) {
		return archiveHead{}, fmt.Errorf("invalid archive head header")
	}
	flags := binary.BigEndian.Uint32(data[12:16])
	if flags & ^uint32(headHasBase|headSealed|headHasAnchor|headHasSealOwner) != 0 {
		return archiveHead{}, fmt.Errorf("unknown archive head flags")
	}
	stored := binary.BigEndian.Uint32(data[len(data)-archiveCRCSize:])
	if crc32.Checksum(data[:len(data)-archiveCRCSize], archiveCRCTable) != stored {
		return archiveHead{}, fmt.Errorf("archive head checksum mismatch")
	}
	config := binary.BigEndian.Uint64(data[16:24])
	if config != uint64(uint(config)) {
		return archiveHead{}, fmt.Errorf("archive config ID overflows uint")
	}
	head := archiveHead{ConfigID: uint(config), Generation: binary.BigEndian.Uint64(data[24:32]), Base: quepaxa.Slot(binary.BigEndian.Uint64(data[32:40])), Tip: quepaxa.Slot(binary.BigEndian.Uint64(data[72:80])), Sealed: flags&headSealed != 0}
	copy(head.BasePrefix[:], data[40:72])
	copy(head.TailHash[:], data[80:112])
	head.TailObject = binary.BigEndian.Uint64(data[112:120])
	sealLen := int(binary.BigEndian.Uint32(data[120:124]))
	decisionLen := int(binary.BigEndian.Uint32(data[124:128]))
	offset, end := headHeaderSize, len(data)-archiveCRCSize
	if flags&headHasSealOwner != 0 {
		if !head.Sealed || end-offset < sha256.Size {
			return archiveHead{}, fmt.Errorf("invalid archive seal owner")
		}
		end -= sha256.Size
		copy(head.SealOwner[:], data[end:])
		if head.SealOwner == ([32]byte{}) {
			return archiveHead{}, fmt.Errorf("empty archive seal owner")
		}
	}
	if sealLen != 0 || decisionLen > end-offset || offset+decisionLen != end {
		return archiveHead{}, fmt.Errorf("invalid archive head payload length")
	}
	if flags&headHasBase == 0 && flags&headHasAnchor == 0 {
		if head.Base != 0 || sealLen != 0 || decisionLen != 0 || head.BasePrefix != ([32]byte{}) {
			return archiveHead{}, fmt.Errorf("invalid archive head without base")
		}
	} else if flags&headHasAnchor != 0 && flags&headHasBase == 0 {
		if head.Base == 0 || head.BasePrefix == ([32]byte{}) || sealLen != 0 || decisionLen != sha256.Size {
			return archiveHead{}, fmt.Errorf("invalid archive anchor base")
		}
		var hash [32]byte
		copy(hash[:], data[offset:offset+decisionLen])
		head.BaseAnchor, head.LineageAnchor = &archiveAnchorRef{Hash: hash}, &archiveAnchorRef{Hash: hash}
	} else {
		if head.Base == 0 || head.BasePrefix == ([32]byte{}) || decisionLen == 0 {
			return archiveHead{}, fmt.Errorf("invalid archive head recovery base")
		}
		baseDecisionLen := decisionLen
		if flags&headHasAnchor != 0 {
			if baseDecisionLen <= sha256.Size {
				return archiveHead{}, fmt.Errorf("invalid archive lineage anchor")
			}
			baseDecisionLen -= sha256.Size
		}
		decision, err := decodeBaseDecision(data[offset : offset+baseDecisionLen])
		if err != nil {
			return archiveHead{}, err
		}
		seal, checkpoint, err := quepaxa.DecodeCheckpointSeal(decision.Value)
		if err != nil {
			return archiveHead{}, fmt.Errorf("decode archive checkpoint seal: %w", err)
		}
		if !checkpoint {
			return archiveHead{}, fmt.Errorf("archive base payload is not a checkpoint seal")
		}
		head.BaseSeal, head.BaseDecision = &seal, &decision
		if seal.Index != head.Base || seal.PrefixHash != head.BasePrefix {
			return archiveHead{}, fmt.Errorf("archive recovery base does not match head")
		}
		if flags&headHasAnchor != 0 {
			offset += baseDecisionLen
			var hash [32]byte
			copy(hash[:], data[offset:offset+sha256.Size])
			head.LineageAnchor = &archiveAnchorRef{Hash: hash}
		}
	}
	if head.Tip < head.Base || (head.Tip > head.Base) != (head.TailHash != [32]byte{}) || (head.TailHash == ([32]byte{})) != (head.TailObject == 0) || head.TailObject > head.Generation {
		return archiveHead{}, fmt.Errorf("invalid archive head range")
	}
	return head, nil
}

func encodeBaseDecision(decision quepaxa.DecidedValue) ([]byte, error) {
	if validateArchivePayload(decision.Value, decision.Certificate) != nil || sha256.Sum256(decision.Value) != decision.Hash {
		return nil, fmt.Errorf("invalid archive base decision")
	}
	buf := make([]byte, 16+len(decision.Value)+len(decision.Certificate))
	binary.BigEndian.PutUint64(buf[:8], uint64(decision.Slot))
	binary.BigEndian.PutUint32(buf[8:12], uint32(len(decision.Value)))
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(decision.Certificate)))
	copy(buf[16:], decision.Value)
	copy(buf[16+len(decision.Value):], decision.Certificate)
	return buf, nil
}

func decodeBaseDecision(data []byte) (quepaxa.DecidedValue, error) {
	if len(data) < 16 {
		return quepaxa.DecidedValue{}, fmt.Errorf("truncated archive base decision")
	}
	valueLen := int(binary.BigEndian.Uint32(data[8:12]))
	certificateLen := int(binary.BigEndian.Uint32(data[12:16]))
	if valueLen == 0 || certificateLen == 0 || valueLen > quepaxa.MaxReplicatedValueBytes || valueLen > maxExtentPayload ||
		certificateLen > maxExtentPayload-valueLen || valueLen > len(data)-16 || certificateLen != len(data)-16-valueLen {
		return quepaxa.DecidedValue{}, fmt.Errorf("invalid archive base decision length")
	}
	value := append([]byte(nil), data[16:16+valueLen]...)
	return quepaxa.DecidedValue{Slot: quepaxa.Slot(binary.BigEndian.Uint64(data[:8])), Hash: sha256.Sum256(value), Value: value, Certificate: append([]byte(nil), data[16+valueLen:]...)}, nil
}
