package network

import (
	"fmt"
	"sync/atomic"
	"time"
)

// Tuning configures network RPC, idle, checkpoint prepare, recovery probe, and
// HTTP request body size limits. Zero values preserve package defaults.
type Tuning struct {
	PeerRPCTimeout           time.Duration
	PeerIdleTimeout          time.Duration
	CheckpointPrepareTimeout time.Duration
	RecoveryStatusTimeout    time.Duration
	RecoveryArchiveTimeout   time.Duration
	MaxRequestBodyBytes      int64
}

const (
	defaultPeerRPCTimeout           = 5 * time.Second
	defaultPeerIdleTimeout          = 30 * time.Second
	defaultCheckpointPrepareTimeout = 5 * time.Minute
	defaultRecoveryStatusTimeout    = 2 * time.Second
	defaultRecoveryArchiveTimeout   = 30 * time.Second
)

var (
	activePeerRPCTimeout           atomic.Int64
	activePeerIdleTimeout          atomic.Int64
	activeCheckpointPrepareTimeout atomic.Int64
	activeRecoveryStatusTimeout    atomic.Int64
	activeRecoveryArchiveTimeout   atomic.Int64
	activeMaxRequestBodyBytes      atomic.Int64
)

func init() {
	activePeerRPCTimeout.Store(int64(defaultPeerRPCTimeout))
	activePeerIdleTimeout.Store(int64(defaultPeerIdleTimeout))
	activeCheckpointPrepareTimeout.Store(int64(defaultCheckpointPrepareTimeout))
	activeRecoveryStatusTimeout.Store(int64(defaultRecoveryStatusTimeout))
	activeRecoveryArchiveTimeout.Store(int64(defaultRecoveryArchiveTimeout))
	activeMaxRequestBodyBytes.Store(MaxRequestBodyBytes)
}

// ConfigureTuning validates and applies network tuning overrides.
func ConfigureTuning(t Tuning) error {
	if t.PeerRPCTimeout < 0 || (t.PeerRPCTimeout > 0 && (t.PeerRPCTimeout < 100*time.Millisecond || t.PeerRPCTimeout > 10*time.Minute)) {
		return fmt.Errorf("peer_rpc_timeout %s out of range [100ms, 10m]", t.PeerRPCTimeout)
	}
	if t.PeerIdleTimeout < 0 || (t.PeerIdleTimeout > 0 && (t.PeerIdleTimeout < time.Second || t.PeerIdleTimeout > time.Hour)) {
		return fmt.Errorf("peer_idle_timeout %s out of range [1s, 1h]", t.PeerIdleTimeout)
	}
	if t.CheckpointPrepareTimeout < 0 || (t.CheckpointPrepareTimeout > 0 && (t.CheckpointPrepareTimeout < time.Second || t.CheckpointPrepareTimeout > time.Hour)) {
		return fmt.Errorf("checkpoint_prepare_timeout %s out of range [1s, 1h]", t.CheckpointPrepareTimeout)
	}
	if t.RecoveryStatusTimeout < 0 || (t.RecoveryStatusTimeout > 0 && (t.RecoveryStatusTimeout < 100*time.Millisecond || t.RecoveryStatusTimeout > 5*time.Minute)) {
		return fmt.Errorf("recovery_status_timeout %s out of range [100ms, 5m]", t.RecoveryStatusTimeout)
	}
	if t.RecoveryArchiveTimeout < 0 || (t.RecoveryArchiveTimeout > 0 && (t.RecoveryArchiveTimeout < time.Second || t.RecoveryArchiveTimeout > 30*time.Minute)) {
		return fmt.Errorf("recovery_archive_timeout %s out of range [1s, 30m]", t.RecoveryArchiveTimeout)
	}
	if t.MaxRequestBodyBytes < 0 || (t.MaxRequestBodyBytes > 0 && t.MaxRequestBodyBytes < 1024) {
		return fmt.Errorf("max_request_body_bytes %d must be at least 1024", t.MaxRequestBodyBytes)
	}
	if t.PeerRPCTimeout > 0 {
		activePeerRPCTimeout.Store(int64(t.PeerRPCTimeout))
	}
	if t.PeerIdleTimeout > 0 {
		activePeerIdleTimeout.Store(int64(t.PeerIdleTimeout))
	}
	if t.CheckpointPrepareTimeout > 0 {
		activeCheckpointPrepareTimeout.Store(int64(t.CheckpointPrepareTimeout))
	}
	if t.RecoveryStatusTimeout > 0 {
		activeRecoveryStatusTimeout.Store(int64(t.RecoveryStatusTimeout))
	}
	if t.RecoveryArchiveTimeout > 0 {
		activeRecoveryArchiveTimeout.Store(int64(t.RecoveryArchiveTimeout))
	}
	if t.MaxRequestBodyBytes > 0 {
		activeMaxRequestBodyBytes.Store(t.MaxRequestBodyBytes)
	}
	return nil
}

func peerRPCTimeout() time.Duration {
	if v := activePeerRPCTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultPeerRPCTimeout
}

func peerIdleTimeout() time.Duration {
	if v := activePeerIdleTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultPeerIdleTimeout
}

func checkpointPrepareTimeout() time.Duration {
	if v := activeCheckpointPrepareTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultCheckpointPrepareTimeout
}

func recoveryStatusTimeout() time.Duration {
	if v := activeRecoveryStatusTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultRecoveryStatusTimeout
}

func recoveryArchiveTimeout() time.Duration {
	if v := activeRecoveryArchiveTimeout.Load(); v > 0 {
		return time.Duration(v)
	}
	return defaultRecoveryArchiveTimeout
}

func maxRequestBodyBytes() int64 {
	if v := activeMaxRequestBodyBytes.Load(); v > 0 {
		return v
	}
	return MaxRequestBodyBytes
}
