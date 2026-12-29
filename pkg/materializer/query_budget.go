package materializer

import (
	"encoding/base64"
	"fmt"
	"math"

	"github.com/mrchypark/rhiza/internal/types"
)

func checkQueryJSONBudget(result types.SQLStatementResult, limit int) error {
	if queryJSONFits(result, limit) {
		return nil
	}
	size, err := encodedJSONSize(result)
	if err != nil {
		return err
	}
	if size > limit {
		return fmt.Errorf("result exceeds %d encoded bytes", limit)
	}
	return nil
}

// queryJSONFits proves a bounded SQLite result fits without encoding a second
// copy. False means use the exact encoder, never reject based on the estimate.
func queryJSONFits(result types.SQLStatementResult, remaining int) bool {
	// Object keys, punctuation, both outer arrays and two optional int64s.
	remaining -= 128
	for _, name := range result.Columns {
		// Even malformed input needs at most one six-byte escape per byte.
		remaining -= 3 + 6*len(name)
		if remaining < 0 {
			return false
		}
	}
	for _, row := range result.Rows {
		remaining -= 5 // brackets or null, plus comma
		for _, cell := range row {
			switch v := cell.(type) {
			case nil, bool:
				remaining -= 6
			case int64:
				remaining -= 21
			case float64:
				if math.IsNaN(v) || math.IsInf(v, 0) {
					return false
				}
				remaining -= 32 // shortest float64, fixed or exponential, plus comma
			case []byte:
				remaining -= 5 + base64.StdEncoding.EncodedLen(len(v)) // also covers null
			case string:
				remaining -= 3 + 6*len(v)
			default:
				return false
			}
			if remaining < 0 {
				return false
			}
		}
	}
	return remaining >= 0
}
