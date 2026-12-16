package recovery

import (
	"errors"

	"github.com/klauspost/compress/s2"
)

// RHZAES21 wraps one complete RHZAEXT2 extent in a single S2 block.
// Its leading uvarint declares the decoded size. The object hash covers
// stored bytes; the ordinary extent decoder still validates the inner CRC.
const compressedExtentMagic = "RHZAES21"

func compressArchiveExtent(raw []byte) ([]byte, error) {
	return compressArchiveExtentAtTarget(raw, 0)
}

func compressArchiveExtentAtTarget(raw []byte, target int) ([]byte, error) {
	if len(raw) > maxExtentSize {
		return nil, errors.New("archive extent exceeds compression limit")
	}
	if len(raw) < 256 {
		return raw, nil
	}
	const header = len(compressedExtentMagic)
	stored := make([]byte, header+s2.MaxEncodedLen(len(raw)))
	block := s2.Encode(stored[header:], raw)
	// Only retry a near miss that can change inline placement. Keep the
	// first encoding intact until the alternative actually fits the HEAD.
	if inlineRetrySize(len(raw), header+len(block), target) {
		better := s2.EncodeBetter(nil, raw)
		if header+len(better) <= target && header+len(better) <= len(raw)*7/8 {
			block = stored[header : header+len(better)]
			copy(block, better)
		}
	}
	// Require at least 1/8 savings including the envelope.
	if header+len(block) > len(raw)*7/8 {
		return raw, nil
	}
	copy(stored, compressedExtentMagic)
	return stored[:header+len(block)], nil
}

func inlineRetrySize(raw, encoded, target int) bool {
	return target > 0 && raw > target && raw <= 64<<10 && encoded > target && encoded <= target+target/8
}

func decompressArchiveExtent(stored []byte) ([]byte, error) {
	if len(stored) > maxExtentSize {
		return nil, errors.New("stored archive extent exceeds size limit")
	}
	const header = len(compressedExtentMagic)
	if len(stored) < header || string(stored[:header]) != compressedExtentMagic {
		return stored, nil
	}
	block := stored[header:]
	size, err := s2.DecodedLen(block)
	if err != nil || size < extentHeaderSize+archiveCRCSize || size > maxExtentSize {
		return nil, errors.New("invalid compressed archive extent size")
	}
	// Block decoding consumes the entire input and requires exactly size
	// output bytes. No stream reader, concatenated blocks or background work.
	return s2.Decode(nil, block)
}
