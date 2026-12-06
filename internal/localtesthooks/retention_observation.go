package localtesthooks

// RetentionObservation contains no request, credentials, or application value.
type RetentionObservation struct {
	Stage                                      string
	Target, Slot, Applied, Certified, Recorder uint64
	Err                                        error
}
