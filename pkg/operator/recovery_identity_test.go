package operator

import "testing"

func TestRecoveryQueueIdentity(t *testing.T) {
	spec := V1Alpha2RecoverySpec{Target: V1Alpha2Target{Name: "cluster", UID: "cluster-uid"}, ExpectedGeneration: 3}
	const wantHash = "6bb0edf42686f595215d6eb9722561f43faf31059c0abe6cf714bf46eb66f58f"
	if got := recoveryIntentHash(spec); got != wantHash {
		t.Fatalf("intent hash = %s, want %s", got, wantHash)
	}
	const wantOperation = "b20dc3687fbe9f023c1da7aaf5ce7b8721d7d90593c1f2dc7866a3cc907fa938"
	if got := recoveryQueueOperationID("cluster-uid", "request-uid", wantHash); got != wantOperation {
		t.Fatalf("operation ID = %s, want %s", got, wantOperation)
	}
	for _, parts := range [][3]string{{"other", "request-uid", wantHash}, {"cluster-uid", "other", wantHash}, {"cluster-uid", "request-uid", "other"}} {
		if recoveryQueueOperationID(parts[0], parts[1], parts[2]) == wantOperation {
			t.Fatal("identity change did not change operation ID")
		}
	}
	ttl := int64(48 * 60 * 60)
	spec.TTLSecondsAfterFinished = &ttl
	if got := recoveryIntentHash(spec); got != wantHash {
		t.Fatalf("retention changed immutable intent: %s", got)
	}
	backoff := int32(6)
	spec.BackoffLimit = &backoff
	if got := recoveryIntentHash(spec); got != wantHash {
		t.Fatalf("explicit default backoff changed intent: %s", got)
	}
	for name, mutate := range map[string]func(*V1Alpha2RecoverySpec){
		"target":     func(s *V1Alpha2RecoverySpec) { s.Target.UID = "other" },
		"generation": func(s *V1Alpha2RecoverySpec) { s.ExpectedGeneration++ },
		"backoff":    func(s *V1Alpha2RecoverySpec) { v := int32(7); s.BackoffLimit = &v },
		"deadline":   func(s *V1Alpha2RecoverySpec) { v := int64(0); s.ActiveDeadlineSeconds = &v },
	} {
		t.Run(name, func(t *testing.T) {
			changed := spec
			mutate(&changed)
			if recoveryIntentHash(changed) == wantHash {
				t.Fatal("immutable intent change did not change hash")
			}
		})
	}
}
