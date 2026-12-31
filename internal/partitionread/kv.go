package partitionread

import (
	"encoding/base64"
	"errors"
	"strings"
	"unicode/utf8"
)

// The separator is outside the raw URL alphabet, so neither nested partition
// names nor separators in user keys can overlap a different partition.
func NativePrefix(partition string) (string, error) {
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
	prefix, err := NativePrefix(partition)
	if err != nil {
		return "", err
	}
	if key == "" || len(key) > 1024-len(prefix) {
		return "", errors.New("invalid native KV key length")
	}
	return prefix + key, nil
}
