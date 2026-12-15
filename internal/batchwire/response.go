package batchwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

// Mirror materializer.collectRowsWithBudget. These charges dominate the
// encoded lengths, including every length prefix and cell tag.
const (
	statementCharge = 256
	columnCharge    = 32
	rowCharge       = 64
	cellCharge      = 64
)

type resultBudget struct{ rows, remaining int }

func newBudget(n int) resultBudget {
	return resultBudget{materializer.MaxReturningRows, materializer.MaxResultBytes - n*statementCharge}
}

func (b *resultBudget) reserveRows(rows, cols int) bool {
	if rows > b.rows || (cols == 0 && rows != 0) {
		return false
	}
	b.rows -= rows
	b.remaining -= rows * (rowCharge + cols*cellCharge)
	return b.remaining >= 0
}

func (b *resultBudget) charge(v any) bool {
	size := 16
	switch v.(type) {
	case nil:
		size = 1
	case string, []byte:
		size = payloadSize(v)
	}
	if size > materializer.MaxCellBytes || size > b.remaining {
		return false
	}
	b.remaining -= size
	return true
}

// EncodeResponse emits RBS1, result count, applied slot and tip. Each result
// contains a column count and names followed by row count and row-major cells.
func EncodeResponse(ctx context.Context, r network.ExperimentalQueryBatchResponse) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	n := len(r.Results)
	if n == 0 || n > materializer.ExperimentalQueryBatchLimit {
		return nil, errInvalid
	}
	dst := appendCount([]byte(responseMagic), n)
	dst = binary.AppendUvarint(dst, r.AppliedSlot)
	dst = binary.AppendUvarint(dst, r.ConsensusTip)
	b := newBudget(n)
	for _, result := range r.Results {
		cols := len(result.Columns)
		if result.Columns == nil || cols > materializer.MaxSQLResultColumns || !b.reserveRows(len(result.Rows), cols) {
			return nil, errInvalid
		}
		dst = appendCount(dst, cols)
		for _, name := range result.Columns {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(name) > b.remaining-columnCharge || !utf8.ValidString(name) {
				return nil, errInvalid
			}
			b.remaining -= columnCharge + len(name)
			dst = appendString(dst, name)
		}
		dst = appendCount(dst, len(result.Rows))
		for _, row := range result.Rows {
			if len(row) != cols {
				return nil, errInvalid
			}
			for _, v := range row {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if !b.charge(v) {
					return nil, errInvalid
				}
				var err error
				dst, err = appendCell(dst, v)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	if len(dst) > materializer.ExperimentalBatchWireBytes {
		return nil, errInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return dst, nil
}

// DecodeResponse checks the shared row and byte budgets before allocating
// rows. It never returns a prefix of a malformed or canceled response.
func DecodeResponse(ctx context.Context, data []byte, expected int) ([]network.QueryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d, err := start(data, responseMagic)
	if err != nil {
		return nil, err
	}
	n, err := d.count(materializer.ExperimentalQueryBatchLimit)
	if err != nil || n == 0 || n != expected {
		return nil, errInvalid
	}
	slot, err := d.number()
	if err != nil {
		return nil, err
	}
	tip, err := d.number()
	if err != nil {
		return nil, err
	}
	b := newBudget(n)
	results := make([]network.QueryResponse, n)
	for i := range results {
		cols, err := d.count(min(materializer.MaxSQLResultColumns, b.remaining/columnCharge))
		if err != nil {
			return nil, err
		}
		b.remaining -= cols * columnCharge
		names := make([]string, cols)
		for j := range names {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			names[j], err = d.text(b.remaining)
			if err != nil {
				return nil, err
			}
			b.remaining -= len(names[j])
		}
		count, err := d.count(b.rows)
		if err != nil || count*cols > len(d.rest) || !b.reserveRows(count, cols) {
			return nil, errInvalid
		}
		var rows [][]any
		if count != 0 {
			rows = make([][]any, count)
		}
		for j := range rows {
			row := make([]any, cols)
			for k := range row {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				v, err := d.cell(b.remaining)
				if err != nil || !b.charge(v) {
					return nil, errInvalid
				}
				if blob, ok := v.([]byte); ok {
					v = bytes.Clone(blob)
				}
				row[k] = v
			}
			rows[j] = row
		}
		results[i] = network.QueryResponse{Columns: names, Rows: rows, AppliedSlot: slot, ConsensusTip: tip}
	}
	if len(d.rest) != 0 {
		return nil, errInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return results, nil
}
