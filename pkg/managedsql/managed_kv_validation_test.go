package managedsql

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
)

func TestManagedKVValidationWriteRecoveryParity(t *testing.T) {
	for _, protocol := range []string{
		sqlpolicy.ManagedRequestApplicationProtocol,
		sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol,
		sqlpolicy.ManagedGraphRequestApplicationProtocol,
		sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol,
		"unsupported",
	} {
		t.Run(protocol, func(t *testing.T) {
			h := &Host{}
			h.cfg.Plan.ApplicationProtocol = protocol
			h.identity.AssignmentID = "assignment"
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			deadline, cancelDeadline := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancelDeadline()
			valid := network.KVMutationRequest{RequestID: string([]byte{0xff, 0x00}), Key: "key", Value: []byte{0, 0xff}}
			changed := h.identity
			changed.AssignmentID = "other"
			for _, test := range []struct {
				name      string
				ctx       context.Context
				identity  node.ManagedStartupIdentity
				operation string
				request   network.KVMutationRequest
				cause     error
				message   string
			}{
				{name: "valid", ctx: context.Background(), identity: h.identity, operation: "put", request: valid},
				{name: "identity", ctx: context.Background(), identity: changed, operation: "put", request: valid, message: "execution identity or application profile changed"},
				{name: "canceled-before-identity", ctx: ctx, identity: changed, cause: context.Canceled},
				{name: "deadline-before-request", ctx: deadline, identity: h.identity, cause: context.DeadlineExceeded},
				{name: "invalid-original", ctx: context.Background(), identity: h.identity, operation: "invalid", request: valid, message: "invalid"},
			} {
				t.Run(test.name, func(t *testing.T) {
					write := h.ValidateManagedKVWrite(test.ctx, test.identity, node.ManagedRuntimeState{AppliedTip: 42}, test.operation, test.request)
					recovery := h.ValidateManagedKVRecovery(test.ctx, test.identity, test.operation, test.request)
					if (write == nil) != (recovery == nil) || write != nil && write.Error() != recovery.Error() {
						t.Fatalf("write=%v recovery=%v", write, recovery)
					}
					if test.cause != nil {
						if !errors.Is(write, test.cause) || !errors.Is(recovery, test.cause) {
							t.Fatalf("lost context cause: write=%v recovery=%v", write, recovery)
						}
						return
					}
					message := test.message
					if protocol == "unsupported" {
						message = "execution identity or application profile changed"
					}
					if message == "" && write != nil || message != "" && (write == nil || !strings.Contains(write.Error(), message)) {
						t.Fatalf("write=%v, want %q", write, message)
					}
				})
			}
		})
	}
}
