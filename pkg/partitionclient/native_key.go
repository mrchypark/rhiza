package partitionclient

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/mrchypark/rhiza/internal/partitionread"
)

// NativeKey encodes the key to use for native KV put, CAS, delete and get.
// Reserve the rhiza:kv1: namespace exclusively for keys built here.
func NativeKey(partition, key string) (string, error) {
	return partitionread.NativePartitionKey(partition, key)
}

// A source clock can lag the learner even when its slot has advanced.
// Reject the entire refresh rather than silently editing the source snapshot.
func checkNativeRefresh(s Snapshot, now time.Time) error {
	native := strings.HasPrefix(s.SourceID, "native-kv-v1:")
	if !native && s.Table != "native_kv" {
		return nil
	}
	if !native || s.Table != "native_kv" || !slices.Equal(s.Columns, []string{"partition_id", "key", "value", "expires_at_unix_ms"}) {
		return errors.New("invalid native KV projection")
	}
	at := now.UnixMilli()
	for _, row := range s.Rows {
		if len(row) != 4 {
			return errors.New("invalid native KV row")
		}
		expiry, ok := row[3].(int64)
		if !ok || expiry < 0 || (expiry != 0 && expiry <= at) {
			return errors.New("invalid or expired native KV row")
		}
	}
	return nil
}

// nativeExpiryOnly recognizes the sole allowed change at an identical
// certified slot. A lagging source clock cannot reintroduce an expired key.
func nativeExpiryOnly(old, next Snapshot, now time.Time) bool {
	if old.Table != "native_kv" || !strings.HasPrefix(old.SourceID, "native-kv-v1:") ||
		old.SourceID != next.SourceID || old.Partition != next.Partition || old.Table != next.Table ||
		old.Slot != next.Slot || len(next.Rows) >= len(old.Rows) ||
		!slices.Equal(old.Columns, []string{"partition_id", "key", "value", "expires_at_unix_ms"}) ||
		!slices.Equal(old.Columns, next.Columns) {
		return false
	}
	j := 0
	for _, row := range old.Rows {
		if j < len(next.Rows) && reflect.DeepEqual(row, next.Rows[j]) {
			j++
			continue
		}
		if len(row) != 4 {
			return false
		}
		expiry, ok := row[3].(int64)
		if !ok || expiry <= 0 || expiry > now.UnixMilli() {
			return false
		}
	}
	return j == len(next.Rows)
}
