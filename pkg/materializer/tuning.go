package materializer

import (
	"fmt"
	"sync/atomic"
	"time"
)

// Tuning configures SQL and graph materializer execution/result limits.
type Tuning struct {
	MaxSQLBytes                   int
	MaxSQLStatements              int
	MaxSQLArgs                    int
	MaxSQLResultColumns           int
	MaxReturningRows              int
	MaxResultBytes                int
	MaxMutationResultBytes        int
	MaxCellBytes                  int
	MaxGraphReachableDepth        int
	MaxGraphReachableEdges        int
	MaxGraphQueryWork             int
	MaxGraphPropertyIndexes       int
	ExperimentalQueryBatchTimeout time.Duration
}

var activeMaxMutationResultBytes atomic.Int64

func init() {
	activeMaxMutationResultBytes.Store(MaxMutationResultBytes)
}

func maxMutationResultBytes() int {
	if v := int(activeMaxMutationResultBytes.Load()); v > 0 {
		return v
	}
	return MaxMutationResultBytes
}

// ConfigureTuning validates and applies materializer limit overrides.
func ConfigureTuning(t Tuning) error {
	ints := []struct {
		name string
		val  int
		min  int
		max  int
	}{
		{"max_sql_bytes", t.MaxSQLBytes, 1024, 64 << 20},
		{"max_sql_statements", t.MaxSQLStatements, 1, 10_000},
		{"max_sql_args", t.MaxSQLArgs, 1, 100_000},
		{"max_sql_result_columns", t.MaxSQLResultColumns, 1, 100_000},
		{"max_returning_rows", t.MaxReturningRows, 1, 10_000_000},
		{"max_result_bytes", t.MaxResultBytes, 1024, 512 << 20},
		{"max_mutation_result_bytes", t.MaxMutationResultBytes, 1024, 64 << 20},
		{"max_cell_bytes", t.MaxCellBytes, 1024, 64 << 20},
		{"max_graph_reachable_depth", t.MaxGraphReachableDepth, 1, 4096},
		{"max_graph_reachable_edges", t.MaxGraphReachableEdges, 1, 100_000_000},
		{"max_graph_query_work", t.MaxGraphQueryWork, 1, 1_000_000_000},
		{"max_graph_property_indexes", t.MaxGraphPropertyIndexes, 1, 4096},
	}
	for _, item := range ints {
		if item.val == 0 {
			continue
		}
		if item.val < item.min || item.val > item.max {
			return fmt.Errorf("%s %d out of range [%d, %d]", item.name, item.val, item.min, item.max)
		}
	}
	if t.ExperimentalQueryBatchTimeout < 0 || (t.ExperimentalQueryBatchTimeout > 0 && (t.ExperimentalQueryBatchTimeout < 10*time.Millisecond || t.ExperimentalQueryBatchTimeout > 5*time.Minute)) {
		return fmt.Errorf("experimental_query_batch_timeout %s out of range [10ms, 5m]", t.ExperimentalQueryBatchTimeout)
	}
	if t.MaxSQLBytes > 0 {
		MaxSQLBytes = t.MaxSQLBytes
	}
	if t.MaxSQLStatements > 0 {
		MaxSQLStatements = t.MaxSQLStatements
	}
	if t.MaxSQLArgs > 0 {
		MaxSQLArgs = t.MaxSQLArgs
	}
	if t.MaxSQLResultColumns > 0 {
		MaxSQLResultColumns = t.MaxSQLResultColumns
	}
	if t.MaxReturningRows > 0 {
		MaxReturningRows = t.MaxReturningRows
	}
	if t.MaxResultBytes > 0 {
		MaxResultBytes = t.MaxResultBytes
	}
	if t.MaxMutationResultBytes > 0 {
		activeMaxMutationResultBytes.Store(int64(t.MaxMutationResultBytes))
	}
	if t.MaxCellBytes > 0 {
		MaxCellBytes = t.MaxCellBytes
	}
	if t.MaxGraphReachableDepth > 0 {
		MaxGraphReachableDepth = t.MaxGraphReachableDepth
	}
	if t.MaxGraphReachableEdges > 0 {
		MaxGraphReachableEdges = t.MaxGraphReachableEdges
	}
	if t.MaxGraphQueryWork > 0 {
		MaxGraphQueryWork = t.MaxGraphQueryWork
	}
	if t.MaxGraphPropertyIndexes > 0 {
		MaxGraphPropertyIndexes = t.MaxGraphPropertyIndexes
	}
	if t.ExperimentalQueryBatchTimeout > 0 {
		ExperimentalQueryBatchTimeout = t.ExperimentalQueryBatchTimeout
	}
	return nil
}
