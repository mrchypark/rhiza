//go:build rhiza_local_testhooks

package localtesthooks

import "sync"

var retentionObservationState struct {
	sync.RWMutex
	hook func(RetentionObservation)
}

func SetRetentionObservation(hook func(RetentionObservation)) func() {
	retentionObservationState.Lock()
	previous := retentionObservationState.hook
	retentionObservationState.hook = hook
	retentionObservationState.Unlock()
	return func() {
		retentionObservationState.Lock()
		retentionObservationState.hook = previous
		retentionObservationState.Unlock()
	}
}

func ObserveRetention(event RetentionObservation) {
	retentionObservationState.RLock()
	hook := retentionObservationState.hook
	retentionObservationState.RUnlock()
	if hook != nil {
		hook(event)
	}
}
