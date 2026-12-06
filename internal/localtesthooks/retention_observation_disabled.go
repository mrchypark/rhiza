//go:build !rhiza_local_testhooks

package localtesthooks

func SetRetentionObservation(func(RetentionObservation)) func() { return func() {} }
func ObserveRetention(RetentionObservation)                     {}
