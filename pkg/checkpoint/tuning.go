package checkpoint

import (
	"fmt"
	"sync/atomic"
	"time"
)

const defaultLocalRPCTimeout = 30 * time.Second

var activeLocalRPCTimeout atomic.Int64

func init() {
	activeLocalRPCTimeout.Store(int64(defaultLocalRPCTimeout))
}

func localRPCTimeoutDuration() time.Duration {
	if v := activeLocalRPCTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultLocalRPCTimeout
}

// ConfigureLocalRPCTimeout validates and sets the local GC/bucket RPC timeout.
func ConfigureLocalRPCTimeout(d time.Duration) error {
	if d < 0 || (d > 0 && (d < 100*time.Millisecond || d > 10*time.Minute)) {
		return fmt.Errorf("local_rpc_timeout %s out of range [100ms, 10m]", d)
	}
	if d > 0 {
		activeLocalRPCTimeout.Store(int64(d))
	}
	return nil
}
