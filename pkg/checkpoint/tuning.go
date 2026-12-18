package checkpoint

import (
	"fmt"
	"time"
)

// ConfigureLocalRPCTimeout validates and sets the local GC/bucket RPC timeout.
func ConfigureLocalRPCTimeout(d time.Duration) error {
	if d < 0 || (d > 0 && (d < 100*time.Millisecond || d > 10*time.Minute)) {
		return fmt.Errorf("local_rpc_timeout %s out of range [100ms, 10m]", d)
	}
	if d > 0 {
		localRPCTimeout = d
	}
	return nil
}
