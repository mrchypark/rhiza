package materializer

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/internal/types"
)

// The separator is outside the raw URL alphabet, so neither nested partition
// names nor separators in user keys can overlap a different partition.
func nativePrefix(partition string) (string, error) {
	if partition == "" || len(partition) > 1024 || !utf8.ValidString(partition) || strings.ContainsRune(partition, 0) {
		return "", errors.New("invalid native KV partition")
	}
	prefix := "rhiza:kv1:" + base64.RawURLEncoding.EncodeToString([]byte(partition)) + ":"
	if len(prefix) >= 1024 {
		return "", errors.New("native KV partition too long")
	}
	return prefix, nil
}

// NativePartitionKey encodes a partition and a nonempty application key
// within the existing KV protocol's 1024-byte physical key limit.
func NativePartitionKey(partition, key string) (string, error) {
	prefix, err := nativePrefix(partition)
	if err != nil {
		return "", err
	}
	if key == "" || len(key) > 1024-len(prefix) {
		return "", errors.New("invalid native KV key length")
	}
	return prefix + key, nil
}

// ManagedKVPartitionAt reads only the selected physical key range. The slot
// and rows come from one SQLite read transaction, including an empty result.
func (m *Materializer) ManagedKVPartitionAt(ctx context.Context, partition string, now time.Time) (_ types.SQLStatementResult, _ uint64, resultErr error) {
	if m.managedProtocol == "" {
		return types.SQLStatementResult{}, 0, errors.New("managed KV profile required")
	}
	prefix, err := nativePrefix(partition)
	if err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	snapshot, err := m.beginSQLiteReadSnapshot(ctx)
	if err != nil {
		return types.SQLStatementResult{}, 0, queryContextCause(ctx, err)
	}
	relay := snapshot.relay
	defer func() {
		_ = snapshot.Close()
		resultErr = relay.mapError(resultErr)
	}()
	// In BINARY collation ';' is the immediate successor to the final ':'.
	upper := prefix[:len(prefix)-1] + ";"
	rows, err := snapshot.conn.QueryContext(relay.ctx,
		"SELECT ? AS partition_id, key, value, expires_at_unix_ms FROM _rhiza_kv WHERE key >= ? AND key < ? AND (expires_at_unix_ms = 0 OR expires_at_unix_ms > ?) ORDER BY key",
		partition, prefix, upper, now.UnixMilli())
	if err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	defer rows.Close()
	result, err := collectRows(rows, MaxReturningRows)
	if err != nil {
		return types.SQLStatementResult{}, 0, err
	}
	for _, row := range result.Rows {
		physical, ok := row[1].(string)
		key, matched := strings.CutPrefix(physical, prefix)
		if !ok || !matched || key == "" || len(physical) > 1024 {
			return types.SQLStatementResult{}, 0, errors.New("invalid native KV partition row")
		}
		row[1] = key
	}
	return result, snapshot.index, nil
}
