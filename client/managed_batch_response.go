package client

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

var errBatchResponse = errors.New("invalid query batch response")

// Match the materializer's working-set charges, not just the HTTP body size.
// In particular a short sequence of [] or null must not expand without bound.
const (
	batchStatementCharge = 256
	batchColumnCharge    = 32
	batchRowCharge       = 64
	batchCellCharge      = 64
)

type batchResponseBudget struct {
	ctx         context.Context
	rows, bytes int
}

func (b *batchResponseBudget) array(d *jsontext.Decoder, limit int, item func() error) error {
	if token, err := d.ReadToken(); err != nil || token.Kind() != '[' {
		return errBatchResponse
	}
	for i := 0; d.PeekKind() != ']'; i++ {
		if i >= limit || b.ctx.Err() != nil || d.PeekKind() == 'n' {
			return errBatchResponse
		}
		if err := item(); err != nil {
			return err
		}
	}
	_, err := d.ReadToken()
	return err
}

func (b *batchResponseBudget) columns(d *jsontext.Decoder, out *[]string) error {
	*out = []string{}
	return b.array(d, materializer.MaxSQLResultColumns, func() error {
		tok, err := d.ReadToken()
		if err != nil || tok.Kind() != '"' {
			return errBatchResponse
		}
		s := tok.String()
		b.bytes -= batchColumnCharge + len(s)
		if b.bytes < 0 {
			return errBatchResponse
		}
		*out = append(*out, s)
		return nil
	})
}

// Distinguish an explicitly empty result (rows:null) from a missing field.
type batchResponseRows struct {
	present bool
	values  [][]any
}

func (b *batchResponseBudget) readRows(d *jsontext.Decoder, out *batchResponseRows) error {
	out.present = true
	if d.PeekKind() == 'n' {
		_, err := d.ReadToken()
		return err
	}
	out.values = [][]any{}
	return b.array(d, b.rows, func() error {
		b.rows--
		b.bytes -= batchRowCharge
		if b.bytes < 0 {
			return errBatchResponse
		}
		var row []any
		err := b.array(d, materializer.MaxSQLResultColumns, func() error {
			if b.bytes < batchCellCharge || d.PeekKind() != '{' {
				return errBatchResponse
			}
			var cell v1Cell
			if err := jsonv2.UnmarshalDecode(d, &cell); err != nil {
				return errBatchResponse
			}
			size := 16
			switch v := cell.value.(type) {
			case nil:
				size = 1
			case string:
				size = len(v)
			case []byte:
				size = len(v)
			}
			b.bytes -= batchCellCharge + size
			if size > materializer.MaxCellBytes || b.bytes < 0 {
				return errBatchResponse
			}
			row = append(row, cell.value)
			return nil
		})
		if err != nil || len(row) == 0 {
			return errBatchResponse
		}
		out.values = append(out.values, row)
		return nil
	})
}

// decodeBatchResponse never exposes a prefix. Callers own transport cleanup.
func decodeBatchResponse(ctx context.Context, body []byte, expected int) ([]network.QueryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if expected < 1 || expected > materializer.ExperimentalQueryBatchLimit || len(body) > materializer.ExperimentalBatchWireBytes {
		return nil, errBatchResponse
	}
	b := batchResponseBudget{ctx: ctx, rows: materializer.MaxReturningRows, bytes: materializer.MaxResultBytes - expected*batchStatementCharge}
	var reply struct {
		Results      []network.QueryResponse `json:"results"`
		AppliedSlot  *uint64                 `json:"applied_slot"`
		ConsensusTip *uint64                 `json:"consensus_tip"`
	}
	results := jsonv2.UnmarshalFromFunc(func(d *jsontext.Decoder, out *[]network.QueryResponse) error {
		return b.array(d, expected, func() error {
			var item struct {
				Columns []string          `json:"columns"`
				Rows    batchResponseRows `json:"rows"`
			}
			if err := jsonv2.UnmarshalDecode(d, &item); err != nil || item.Columns == nil || !item.Rows.present {
				return errBatchResponse
			}
			// JSON members can appear in either order.
			for _, row := range item.Rows.values {
				if len(row) != len(item.Columns) {
					return errBatchResponse
				}
			}
			*out = append(*out, network.QueryResponse{Columns: item.Columns, Rows: item.Rows.values})
			return nil
		})
	})
	arrays := jsonv2.JoinUnmarshalers(results, jsonv2.UnmarshalFromFunc(b.columns), jsonv2.UnmarshalFromFunc(b.readRows))
	err := jsonv2.Unmarshal(body, &reply, jsonv2.WithUnmarshalers(arrays), jsonv2.RejectUnknownMembers(true))
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || len(reply.Results) != expected || reply.AppliedSlot == nil || reply.ConsensusTip == nil {
		return nil, errBatchResponse
	}
	for i := range reply.Results {
		reply.Results[i].AppliedSlot = *reply.AppliedSlot
		reply.Results[i].ConsensusTip = *reply.ConsensusTip
	}
	return reply.Results, nil
}
