package materializer

import (
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/types"
)

func TestManagedKVPartitionExpiry(t *testing.T) {
	m := managedMaterializer(t)
	key, err := NativePartitionKey("p", "item")
	if err != nil {
		t.Fatal(err)
	}
	managedKVApply(t, m, types.KVCommand{RequestID: "put", Operation: "put", Key: key, Value: []byte("v"), ObservedAtUnixMS: 10, TTLMS: 5, ExpiresAtUnixMS: 15})
	for at, want := range map[int64]int{14: 1, 15: 0, 16: 0} {
		result, slot, err := m.ManagedKVPartitionAt(t.Context(), "p", time.UnixMilli(at))
		if err != nil || slot != 1 || len(result.Rows) != want {
			t.Fatalf("time=%d rows=%d slot=%d error=%v", at, len(result.Rows), slot, err)
		}
		if at < 15 && (result.Rows[0][1] != "item" || result.Rows[0][3] != int64(15)) {
			t.Fatal("logical key or expiry changed")
		}
	}
}
