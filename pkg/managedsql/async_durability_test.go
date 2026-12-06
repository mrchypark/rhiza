package managedsql

import (
	"context"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func TestManagedSQLRejectsInvalidDurabilityBeforeRuntime(t *testing.T) {
	for _, mode := range []types.ObjectStoreDurability{"invalid", "Async", " before-ack"} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := Config{Store: &operator.V1Alpha2StatusStore{}, PodUID: "pod"}
			cfg.Plan.ApplicationProtocol = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
			cfg.Plan.EvidenceFormat = cfg.Plan.ApplicationProtocol
			cfg.Runtime.ObjStoreDurability = mode
			host, err := Open(context.Background(), cfg)
			if host != nil || err == nil || !strings.Contains(err.Error(), "requires before-ack or explicit async durability") {
				t.Fatalf("invalid mode reached runtime: host=%v err=%v", host != nil, err)
			}
		})
	}
}

func TestManagedSQLRejectsDurabilityRetargeting(t *testing.T) {
	configs, _ := sqlCluster(t)
	configs[0].Runtime.ObjStoreDurability = types.ObjectStoreDurabilityAsync
	host, err := Open(context.Background(), configs[0])
	if host != nil || err == nil {
		t.Fatalf("changed installed durability accepted: host=%v err=%v", host != nil, err)
	}
}
