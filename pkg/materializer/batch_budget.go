package materializer

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

const (
	// ExperimentalBatchArgLimit bounds argument occurrences across the batch.
	// Each individual statement still has at most MaxSQLArgs arguments.
	ExperimentalBatchArgLimit = 16_384
	// ExperimentalBatchInputBytes bounds distinct string and blob payloads.
	// Equal bytes in a string and a blob are two different SQL values.
	ExperimentalBatchInputBytes = 2 << 20
	// ExperimentalBatchWireBytes bounds the complete encoded HTTP body,
	// including JSON structure and escaping. Codecs enforce it separately.
	ExperimentalBatchWireBytes = 17 << 20
)

// ExperimentalBatchBudget accounts for one batch. The zero value is ready
// for use. Do not copy after first use; discard the budget on any Add error.
// Callers must separately reject an empty batch and validate SQL and codecs.
type ExperimentalBatchBudget struct {
	queries, sqlBytes, args int
	expanded, distinct      int
	text, blobs             map[string]struct{}
}

// Add charges one statement and its arguments. SQL is limited to MaxSQLBytes
// in aggregate. Fixed-width scalars charge only the argument count. Each
// occurrence of text, bytes, json.Number spelling or a legacy $rhiza_blob
// base64 spelling charges its input length (MaxCellBytes per cell, 16 MiB
// expanded) before hashing, copying or decoding. JSON numbers normalize to
// scalars. Tagged blobs share the distinct budget with equal decoded []byte.
func (b *ExperimentalBatchBudget) Add(sql string, args []any) error {
	return b.add(context.Background(), sql, args)
}

func (b *ExperimentalBatchBudget) add(ctx context.Context, sql string, args []any) error {
	if b.queries >= ExperimentalQueryBatchLimit {
		return errors.New("invalid batch query count")
	}
	if len(sql) > MaxSQLBytes-b.sqlBytes || strings.TrimSpace(sql) == "" {
		return errors.New("invalid batch SQL size")
	}
	if len(args) > MaxSQLArgs || len(args) > ExperimentalBatchArgLimit-b.args {
		return errors.New("too many batch arguments")
	}
	b.queries++
	b.sqlBytes += len(sql)
	b.args += len(args)
	for _, arg := range args {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := 0
		switch v := arg.(type) {
		case string:
			size = len(v)
		case []byte:
			size = len(v)
		case json.Number:
			size = len(v)
		case map[string]any:
			s, ok := v["$rhiza_blob"].(string)
			if !ok || len(v) != 1 {
				return errors.New("invalid SQL blob argument")
			}
			size = len(s)
		case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
			continue
		default:
			return errors.New("unsupported SQL batch argument")
		}
		if size > MaxCellBytes || size > MaxResultBytes-b.expanded {
			return errors.New("batch arguments exceed expanded size limit")
		}
		b.expanded += size
		switch v := arg.(type) {
		case string:
			if _, seen := b.text[v]; !seen {
				if err := b.charge(len(v)); err != nil {
					return err
				}
				if b.text == nil {
					b.text = make(map[string]struct{})
				}
				b.text[v] = struct{}{}
			}
		case []byte:
			if err := b.addBlob(v); err != nil {
				return err
			}
		case map[string]any:
			decoded, err := sqlArg(v)
			if err != nil {
				return err
			}
			blob, ok := decoded.([]byte)
			if !ok {
				return errors.New("invalid SQL blob argument")
			}
			if err := b.addBlob(blob); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *ExperimentalBatchBudget) charge(size int) error {
	if size > ExperimentalBatchInputBytes-b.distinct {
		return errors.New("batch arguments exceed distinct size limit")
	}
	b.distinct += size
	return nil
}

func (b *ExperimentalBatchBudget) addBlob(v []byte) error {
	if _, seen := b.blobs[string(v)]; seen {
		return nil
	}
	if err := b.charge(len(v)); err != nil {
		return err
	}
	if b.blobs == nil {
		b.blobs = make(map[string]struct{})
	}
	b.blobs[string(v)] = struct{}{}
	return nil
}
