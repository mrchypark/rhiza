package operator

import (
	"bytes"
	"fmt"
	"log"
	"strings"
	"testing"
	"time"
)

func TestGuardCohortPhase(t *testing.T) {
	var buf bytes.Buffer
	defer log.SetOutput(log.Writer())
	log.SetOutput(&buf)
	ref := V1Alpha2ClusterRef{Namespace: "ns", Name: "source", UID: "uid"}
	for _, tc := range []struct {
		reason, outcome string
		err             error
	}{
		{"stage_target", "pending", fmt.Errorf("%w: private detail", ErrV1Alpha2BootstrapPending)},
		{"managed_production", "pending", ErrV1Alpha2ApplicationInitPending},
		{"writer_verification", "error", fmt.Errorf("private detail")},
		{"pod_readiness", "pending", ErrV1Alpha2BootstrapPending},
		{"ready", "ok", nil},
	} {
		buf.Reset()
		logGuardCohort(ref, "next", tc.reason, time.Now(), tc.err)
		want := "phase=target_cohort namespace=ns cluster=source uid=uid target=next outcome=" + tc.outcome + " reason=" + tc.reason + " elapsed_ms="
		if got := buf.String(); !strings.Contains(got, want) || strings.Contains(got, "private detail") {
			t.Fatalf("unexpected cohort log: %q", got)
		}
	}
}
