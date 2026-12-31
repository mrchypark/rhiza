// Copied into pkg/network only in the Green test image.
package network

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestBlueGreenPeerIncompatibility(t *testing.T) {
	profile := ManagedPeerProfile{
		ApplicationProtocol: sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol,
		BootstrapPlanDigest: strings.Repeat("a", 64),
	}
	green, err := managedProfileALPN(profile, sqlpolicy.ManagedGraphRequestMaterializationPolicy)
	if err != nil || !strings.HasPrefix(green, "rhiza-peer-managed-append-only-ci-green/") {
		t.Fatalf("Green protocol not installed: %q %v", green, err)
	}
	blue := "rhiza-peer-managed-append-only-v1/" + strings.TrimPrefix(green, managedAppendOnlyPeerALPNPrefix+"/")
	for _, protocol := range []string{green, blue} {
		member, _ := managedKVTransportEndpoint(t, protocol)
		config := quepaxa.Cluster{ConfigID: 1, Members: []quepaxa.Member{testMember("cluster", "a", "a-token"), member}}
		tr, err := NewTransportForManagedProfile("cluster", "a", &config, "a-token", profile)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		_, err = tr.ReadTip(ctx, "b")
		cancel()
		_ = tr.Close()
		if protocol == green && err != nil {
			t.Fatalf("Green cannot contact Green: %v", err)
		}
		if protocol == blue && err == nil {
			t.Fatal("Green negotiated Blue's peer protocol")
		}
	}
}
