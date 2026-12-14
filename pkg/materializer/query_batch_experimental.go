package materializer

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/ncruces/go-sqlite3"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
)

// ExperimentalQueryBatchLimit and ExperimentalQueryBatchTimeout bound input
// and request work; SQLite cleanup must still complete before releasing locks.
const ExperimentalQueryBatchLimit = 64
const ExperimentalQueryBatchTimeout = 2 * time.Second

type ExperimentalBatchQuery struct {
	SQL  string
	Args []any
}

// ExperimentalQueryBatchAt executes a predeclared set of reads in one local
// SQLite snapshot. It provides no consensus, durability, or generation proof;
// callers must establish those separately, after this method has returned.
// The entire batch has a shared result budget and returns no partial results.
func (m *Materializer) ExperimentalQueryBatchAt(ctx context.Context, queries []ExperimentalBatchQuery) (output []types.SQLStatementResult, slot uint64, resultErr error) {
	bounded, cancel := context.WithTimeout(ctx, ExperimentalQueryBatchTimeout)
	defer cancel()
	if err := bounded.Err(); err != nil {
		return nil, 0, err
	}
	if len(queries) == 0 || len(queries) > ExperimentalQueryBatchLimit {
		return nil, 0, fmt.Errorf("invalid batch query count")
	}
	totalSQL := 0
	totalArgs, totalArgBytes := 0, 0
	for _, q := range queries {
		if err := bounded.Err(); err != nil {
			return nil, 0, err
		}
		if len(q.SQL) > MaxSQLBytes-totalSQL {
			return nil, 0, fmt.Errorf("invalid batch SQL size")
		}
		totalSQL += len(q.SQL)
		if len(q.Args) > MaxSQLArgs-totalArgs {
			return nil, 0, fmt.Errorf("batch has more than %d arguments", MaxSQLArgs)
		}
		totalArgs += len(q.Args)
		if strings.TrimSpace(q.SQL) == "" {
			return nil, 0, fmt.Errorf("invalid batch SQL size")
		}
		if err := validatePublicSQL(q.SQL); err != nil {
			return nil, 0, err
		}
		for _, value := range q.Args {
			if err := bounded.Err(); err != nil {
				return nil, 0, err
			}
			size := sqlValueSize(value)
			switch v := value.(type) {
			case json.Number:
				size = len(v)
			case map[string]any:
				encoded, ok := v["$rhiza_blob"].(string)
				if !ok || len(v) != 1 {
					return nil, 0, fmt.Errorf("invalid SQL blob argument")
				}
				size = len(encoded)
			}
			if size > MaxCellBytes || size > MaxResultBytes-totalArgBytes {
				return nil, 0, fmt.Errorf("batch arguments exceed size limit")
			}
			totalArgBytes += size
		}
	}
	normalized := make([][]any, len(queries))
	for i, q := range queries {
		if err := bounded.Err(); err != nil {
			return nil, 0, err
		}
		var err error
		normalized[i], err = NormalizeSQLArgs(q.Args)
		if err != nil {
			return nil, 0, err
		}
	}
	snapshot, err := m.beginExperimentalBatchSnapshot(bounded)
	if err != nil {
		return nil, 0, err
	}
	relay := snapshot.relay
	defer func() {
		closeErr := snapshot.Close()
		resultErr = relay.mapError(errors.Join(resultErr, closeErr))
		// The cancellation relay is asynchronous. Check the bounded caller
		// again only after releasing all snapshot locks so a short final query
		// cannot return success while its cancellation is still in transit.
		if resultErr == nil {
			resultErr = bounded.Err()
		}
		if resultErr != nil {
			output, slot = nil, 0
		}
	}()
	// A read-only file does not prevent TEMP writes, PRAGMAs or transaction
	// control. Restrict SQLite's own authorizer, including CTE expansion.
	err = snapshot.conn.Raw(func(raw any) error {
		return raw.(sqlite3driver.Conn).Raw().SetAuthorizer(func(action sqlite3.AuthorizerActionCode, object, name, database, inner string) sqlite3.AuthorizerReturnCode {
			switch action {
			case sqlite3.AUTH_SELECT, sqlite3.AUTH_READ, sqlite3.AUTH_RECURSIVE:
				return sqlite3.AUTH_OK
			case sqlite3.AUTH_FUNCTION:
				if !strings.EqualFold(name, "load_extension") {
					return sqlite3.AUTH_OK
				}
			}
			return sqlite3.AUTH_DENY
		})
	})
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		// Restore before ROLLBACK and discard the connection if restoring fails.
		restoreErr := snapshot.conn.Raw(func(raw any) error {
			if err := setSQLAuthorizer(raw.(sqlite3driver.Conn).Raw(), false, true, false); err != nil {
				return driver.ErrBadConn
			}
			return nil
		})
		resultErr = errors.Join(resultErr, restoreErr)
	}()
	budget := resultBudget{rows: MaxReturningRows, bytes: MaxResultBytes - len(queries)*maxSQLStatementCharge, limit: MaxResultBytes}
	results := make([]types.SQLStatementResult, 0, len(queries))
	for i, q := range queries {
		rows, err := snapshot.conn.QueryContext(relay.ctx, q.SQL, normalized[i]...)
		if err != nil {
			return nil, 0, err
		}
		result, readErr := collectRowsWithBudget(rows, &budget, nil)
		closeErr := rows.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			return nil, 0, err
		}
		results = append(results, result)
		if i == 0 && localtesthooks.Enabled {
			localtesthooks.Hit("materializer:experimental-batch:after-first")
		}
	}
	size, err := encodedJSONSize(results)
	if err != nil {
		return nil, 0, err
	}
	if size > MaxResultBytes {
		return nil, 0, fmt.Errorf("batch result exceeds %d encoded bytes", MaxResultBytes)
	}
	if err := relay.ctx.Err(); err != nil {
		return nil, 0, err
	}
	return results, snapshot.index, nil
}

// Retry nonblocking lock acquisition instead of leaving a goroutine waiting on
// RWMutex after cancellation. Graph-managed snapshots need additional graph
// health locking, so this experimental API deliberately excludes them.
func (m *Materializer) beginExperimentalBatchSnapshot(ctx context.Context) (*sqliteSnapshot, error) {
	relay, err := newSnapshotRelay(ctx)
	if err != nil {
		return nil, err
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if err := relay.ctx.Err(); err != nil {
			relay.close()
			return nil, relay.mapError(err)
		}
		if m.mu.TryRLock() {
			if graphProtocol(m.managedProtocol) {
				m.mu.RUnlock()
				relay.close()
				return nil, fmt.Errorf("experimental batch does not support managed graph")
			}
			if m.graph != nil && !m.graph.mu.TryRLock() {
				m.mu.RUnlock()
			} else {
				var healthErr error
				if m.commitUnknown || m.graph != nil && m.graph.commitUnknown {
					healthErr = ErrGraphCommitUnknown
				}
				if m.graph != nil {
					m.graph.mu.RUnlock()
				}
				if healthErr == nil && m.db == nil {
					healthErr = sql.ErrConnDone
				}
				if healthErr != nil {
					m.mu.RUnlock()
					relay.close()
					return nil, healthErr
				}
				var reader *sql.DB
				if len(m.readers) != 0 {
					reader = m.readers[0]
				}
				snapshot, snapshotErr := beginSQLiteSnapshot(relay.ctx, reader)
				if snapshotErr != nil || m.managedProtocol == "" {
					m.mu.RUnlock()
				} else {
					snapshot.release = m.mu.RUnlock
				}
				if snapshotErr != nil {
					relay.close()
					return nil, relay.mapError(snapshotErr)
				}
				snapshot.relay = relay
				return snapshot, nil
			}
		}
		select {
		case <-relay.ctx.Done():
			err := relay.ctx.Err()
			relay.close()
			return nil, relay.mapError(err)
		case <-ticker.C:
		}
	}
}
