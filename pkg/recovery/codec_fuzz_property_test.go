package recovery

import (
	"testing"
)

func FuzzDecodeArchiveExtent(f *testing.F) {
	f.Add(extentMagic[:])
	f.Add([]byte(nil))
	f.Add([]byte{0xff, 0x00})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = decodeExtent(data)
	})
}

func FuzzDecodeArchiveHead(f *testing.F) {
	f.Add(headMagic[:])
	f.Add([]byte(nil))
	f.Add([]byte("{}"))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = decodeHead(data)
		_, _ = decodeExternalHead(data)
	})
}

func FuzzDecodeBaseDecision(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte{0, 0, 0, 1})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = decodeBaseDecision(data)
	})
}
