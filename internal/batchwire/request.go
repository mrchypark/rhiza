package batchwire

import (
	"bytes"
	"context"
	"strings"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/network"
)

// MaxRequestBytes bounds the entire encoded request, including its dictionary.
const MaxRequestBytes = 3 << 20

// EncodeRequest emits RBQ1, statement count, then (SQL, argc, refs...) per
// statement. Index len(dictionary) defines a new cell inline. Lower indexes
// reuse a cell. This makes unused entries and forward references impossible.
func EncodeRequest(ctx context.Context, queries []network.QueryRequest) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(queries) == 0 || len(queries) > materializer.ExperimentalQueryBatchLimit {
		return nil, errInvalid
	}
	dst := appendCount([]byte(requestMagic), len(queries))
	var budget materializer.ExperimentalBatchBudget
	indexes := make(map[string]int)
	var scratch []byte
	for _, q := range queries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if q.Consistency != "" && q.Consistency != "linearizable" {
			return nil, errInvalid
		}
		if err := budget.Add(q.SQL, q.Args); err != nil {
			return nil, err
		}
		if !utf8.ValidString(q.SQL) {
			return nil, errInvalid
		}
		dst = appendCount(appendString(dst, q.SQL), len(q.Args))
		for _, arg := range q.Args {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cell, err := appendCell(scratch[:0], arg)
			if err != nil {
				return nil, err
			}
			scratch = cell
			if index, ok := indexes[string(cell)]; ok {
				dst = appendCount(dst, index)
				continue
			}
			index := len(indexes)
			indexes[string(cell)] = index
			dst = append(appendCount(dst, index), cell...)
		}
	}
	// SQL + distinct payload + at most 14 bytes per argument fit the wire cap.
	if len(dst) > MaxRequestBytes {
		return nil, errInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return dst, nil
}

type dictionary struct {
	values             []any
	seen               map[string]bool
	distinct, expanded int
}

func (dict *dictionary) argument(d *decoder) (any, error) {
	ref, err := d.number()
	if err != nil || ref > uint64(len(dict.values)) {
		return nil, errInvalid
	}
	if int(ref) == len(dict.values) {
		before := d.rest
		value, err := d.cell(min(dict.distinct, dict.expanded))
		if err != nil {
			return nil, err
		}
		// Only canonical encodings are accepted, so the byte key includes both
		// the SQL type and the exact value, including the sign of floating zero.
		key := string(before[:len(before)-len(d.rest)])
		if dict.seen[key] {
			return nil, errInvalid
		}
		dict.seen[key] = true
		dict.distinct -= payloadSize(value)
		dict.values = append(dict.values, value)
	}
	value := dict.values[ref]
	dict.expanded -= payloadSize(value)
	if dict.expanded < 0 {
		return nil, errInvalid
	}
	return value, nil
}

// DecodeRequest accepts only the strong format, without a consistency field.
func DecodeRequest(ctx context.Context, data []byte) ([]network.ExperimentalBatchQuery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(data) > MaxRequestBytes {
		return nil, errInvalid
	}
	d, err := start(data, requestMagic)
	if err != nil {
		return nil, err
	}
	n, err := d.count(materializer.ExperimentalQueryBatchLimit)
	if err != nil || n == 0 {
		return nil, errInvalid
	}
	dict := dictionary{seen: make(map[string]bool), distinct: materializer.ExperimentalBatchInputBytes, expanded: materializer.MaxResultBytes}
	queries := make([]network.ExperimentalBatchQuery, n)
	sqlLeft, argsLeft := materializer.MaxSQLBytes, materializer.ExperimentalBatchArgLimit
	for i := range queries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sql, err := d.text(sqlLeft)
		if err != nil || strings.TrimSpace(sql) == "" {
			return nil, errInvalid
		}
		sqlLeft -= len(sql)
		argc, err := d.count(min(argsLeft, materializer.MaxSQLArgs))
		if err != nil {
			return nil, err
		}
		argsLeft -= argc
		args := make([]any, argc)
		for j := range args {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			args[j], err = dict.argument(d)
			if err != nil {
				return nil, err
			}
		}
		queries[i] = network.ExperimentalBatchQuery{SQL: sql, Args: args}
	}
	if len(d.rest) != 0 {
		return nil, errInvalid
	}
	for _, q := range queries {
		for i, v := range q.Args {
			if blob, ok := v.([]byte); ok {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				q.Args[i] = bytes.Clone(blob)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return queries, nil
}
