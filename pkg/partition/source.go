package partition

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/internal/partitionread"
	"github.com/mrchypark/rhiza/pkg/managedsql"
)

var sourceTable = regexp.MustCompile("^[a-zA-Z][a-zA-Z0-9_]{0,127}$")

// ManagedSource exports one trusted application rowid table with a TEXT
// partition_id column. Configure the table and partition on the voter, never
// from a learner's request. The host rejects oversized results; the query
// deliberately has no LIMIT or pagination across different snapshots.
func ManagedSource(h *managedsql.Host, partition, table string) (Source, error) {
	return managedSource(h, partition, table, nil)
}

// ManagedSourceWithLimits sets an explicit SQL snapshot budget on the voter.
// The maximum is 1,000,000 rows and 64 MiB, including working-memory charges.
// Cell limits and transport limits still apply. Oversized reads fail in full.
func ManagedSourceWithLimits(h *managedsql.Host, partition, table string, maxRows, maxBytes int) (Source, error) {
	limits := partitionread.Limits{Rows: maxRows, Bytes: maxBytes}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	return managedSource(h, partition, table, &limits)
}

func managedSource(h *managedsql.Host, partition, table string, limits *partitionread.Limits) (Source, error) {
	if !sourceTable.MatchString(table) || strings.HasPrefix(strings.ToLower(table), "sqlite_") || strings.EqualFold(table, "native_kv") {
		return nil, errors.New("invalid partition source table")
	}
	if partition == "" || !utf8.ValidString(partition) || strings.ContainsRune(partition, 0) {
		return nil, errors.New("invalid partition id")
	}
	id, err := h.PartitionSourceID()
	if err != nil {
		return nil, err
	}
	return querySource(h.Query, id, partition, table, limits), nil
}

type sourceQuery func(context.Context, managedsql.QueryRequest) (managedsql.QueryResponse, error)

func querySource(query sourceQuery, id, partition, table string, limits *partitionread.Limits) Source {
	sql := "SELECT * FROM \"" + table + "\" WHERE partition_id COLLATE BINARY = ? ORDER BY rowid"
	return func(ctx context.Context) (Snapshot, error) {
		if limits != nil {
			ctx = partitionread.WithLimits(ctx, sql, partition, *limits)
		}
		result, err := query(ctx, managedsql.QueryRequest{
			SQL: sql, Args: []any{partition}, Consistency: "linearizable",
		})
		if err != nil {
			return Snapshot{}, err
		}
		index, err := partitionColumn(result.Columns)
		if err != nil {
			return Snapshot{}, err
		}
		for _, row := range result.Rows {
			if len(row) != len(result.Columns) || row[index] != partition {
				return Snapshot{}, errors.New("partition row mismatch")
			}
		}
		return Snapshot{
			SourceID: id, Partition: partition, Table: table, Slot: result.AppliedSlot,
			Columns: result.Columns, Rows: result.Rows,
		}, nil
	}
}
