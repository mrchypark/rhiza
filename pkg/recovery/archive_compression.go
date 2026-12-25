package recovery

import (
	"errors"
	"sync"

	"github.com/klauspost/compress/s2"
)

// RHZAES21 wraps one complete RHZAEXT2 extent in a single S2 block.
// Its leading uvarint declares the decoded size. The object hash covers
// stored bytes; the ordinary extent decoder still validates the inner CRC.
const (
	compressedExtentMagic = "RHZAES21"
	maxPooledExtentBytes  = 1 << 20
)

var s2CompressBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 64<<10)
		return &b
	},
}

func compressArchiveExtent(raw []byte) ([]byte, error) {
	data, release, err := compressArchiveExtentPooled(raw)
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

func compressArchiveExtentPooled(raw []byte) ([]byte, func(), error) {
	if len(raw) > maxExtentSize {
		return nil, nil, errors.New("archive extent exceeds compression limit")
	}
	if len(raw) < 256 {
		return raw, nil, nil
	}
	const header = len(compressedExtentMagic)
	need := header + s2.MaxEncodedLen(len(raw))
	var bp *[]byte
	var stored []byte
	if need <= maxPooledExtentBytes {
		bp = s2CompressBufPool.Get().(*[]byte)
		if cap(*bp) < need {
			*bp = make([]byte, need)
		} else {
			*bp = (*bp)[:need]
		}
		stored = *bp
	} else {
		stored = make([]byte, need)
	}
	block := s2.Encode(stored[header:], raw)
	// Require at least 1/8 savings including the envelope.
	if header+len(block) > len(raw)*7/8 {
		if bp != nil {
			*bp = (*bp)[:0]
			s2CompressBufPool.Put(bp)
		}
		return raw, nil, nil
	}
	copy(stored, compressedExtentMagic)
	var release func()
	if bp != nil {
		release = func() {
			*bp = (*bp)[:0]
			s2CompressBufPool.Put(bp)
		}
	}
	return stored[:header+len(block)], release, nil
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
