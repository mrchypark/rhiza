package materializer

import (
	"errors"
	"fmt"
	"testing"

	latticedb "github.com/mrchypark/latticedb-go"
)

func TestGraphInfrastructureErrorCodeParity(t *testing.T) {
	for _, tc := range []struct {
		code latticedb.ErrorCode
		want bool
	}{
		{latticedb.ErrorOK, false},
		{latticedb.ErrorGeneric, false},
		{latticedb.ErrorIO, true},
		{latticedb.ErrorCorruption, true},
		{latticedb.ErrorNotFound, false},
		{latticedb.ErrorAlreadyExists, false},
		{latticedb.ErrorInvalidArg, false},
		{latticedb.ErrorTxnAborted, false},
		{latticedb.ErrorLockTimeout, false},
		{latticedb.ErrorReadOnly, false},
		{latticedb.ErrorFull, true},
		{latticedb.ErrorVersionMismatch, true},
		{latticedb.ErrorChecksum, true},
		{latticedb.ErrorOutOfMemory, true},
		{latticedb.ErrorUnsupported, false},
		{latticedb.ErrorValueTooLarge, true},
		{latticedb.ErrorDatabaseLocked, true},
		{latticedb.ErrorCode(-999), false},
	} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			for _, err := range []error{
				&latticedb.Error{Code: tc.code, Message: "storage"},
				&latticedb.QueryError{Code: tc.code, Stage: latticedb.QueryErrorStageParse, Message: "query"},
			} {
				if got := isNonBudgetInfrastructureGraphError(fmt.Errorf("wrapped: %w", err)); got != tc.want {
					t.Fatalf("%T code %d: got %v, want %v", err, tc.code, got, tc.want)
				}
			}
		})
	}
	joined := errors.Join(&latticedb.Error{Code: latticedb.ErrorGeneric}, &latticedb.QueryError{Code: latticedb.ErrorIO})
	if !isNonBudgetInfrastructureGraphError(joined) {
		t.Fatal("non-infrastructure database error masked infrastructure query error")
	}
}
