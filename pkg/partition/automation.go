package partition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/ncruces/go-sqlite3"
)

// IndexSpec declares a local SQLite read index rebuilt atomically per view.
type IndexSpec struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique,omitempty"`
}

// Binding declares an application-owned partitioned read model projection.
type Binding struct {
	Partition             string        `json:"partition"`
	Table                 string        `json:"table"`
	Kind                  string        `json:"kind,omitempty"`
	Indexes               []IndexSpec   `json:"indexes,omitempty"`
	RefreshInterval       time.Duration `json:"refreshInterval,omitempty"`
	AllowAsyncLossConsent bool          `json:"allowAsyncLossConsent,omitempty"`
}

// LearnerStatus reports the current local sync readiness and applied position.
type LearnerStatus struct {
	Ready       bool      `json:"ready"`
	AppliedSlot uint64    `json:"appliedSlot"`
	SourceID    string    `json:"sourceID,omitempty"`
	Partition   string    `json:"partition"`
	Table       string    `json:"table"`
	LastRefresh time.Time `json:"lastRefresh,omitempty"`
	LastError   string    `json:"lastError,omitempty"`
}

// Validate checks a declarative partition binding before provisioning or opening.
func (b Binding) Validate() error {
	if b.Partition == "" || !utf8.ValidString(b.Partition) || strings.ContainsRune(b.Partition, 0) {
		return errors.New("invalid partition id")
	}
	if !sourceTable.MatchString(b.Table) || strings.HasPrefix(strings.ToLower(b.Table), "sqlite_") {
		return errors.New("invalid partition table")
	}
	switch b.Kind {
	case "", "sql":
		if strings.EqualFold(b.Table, "native_kv") {
			return errors.New("sql partition binding cannot target native_kv")
		}
	case "native_kv":
		if b.Table != "native_kv" {
			return errors.New("native_kv partition binding must target table native_kv")
		}
		if len(b.Indexes) > 0 {
			return errors.New("native_kv partition binding does not support SQL indexes")
		}
	default:
		return fmt.Errorf("unsupported partition binding kind %q", b.Kind)
	}
	if b.RefreshInterval < 0 {
		return errors.New("negative partition refresh interval")
	}
	seen := make(map[string]bool, len(b.Indexes))
	for _, idx := range b.Indexes {
		if err := validateIndexSpec(idx, b.Table); err != nil {
			return err
		}
		key := strings.ToLower(idx.Name)
		if seen[key] {
			return fmt.Errorf("duplicate partition index %q", idx.Name)
		}
		seen[key] = true
	}
	return nil
}

// BindingFromEnv parses a declarative Binding from RHIZA_PARTITION_* environment variables.
func BindingFromEnv(getenv func(string) string) (Binding, error) {
	if getenv == nil {
		return Binding{}, errors.New("nil getenv")
	}
	b := Binding{
		Partition: getenv("RHIZA_PARTITION"),
		Table:     getenv("RHIZA_PARTITION_TABLE"),
		Kind:      getenv("RHIZA_PARTITION_KIND"),
	}
	if raw := strings.TrimSpace(getenv("RHIZA_PARTITION_REFRESH_SECONDS")); raw != "" {
		sec, err := strconv.Atoi(raw)
		if err != nil || sec < 0 {
			return Binding{}, errors.New("invalid RHIZA_PARTITION_REFRESH_SECONDS")
		}
		b.RefreshInterval = time.Duration(sec) * time.Second
	}
	if raw := strings.TrimSpace(getenv("RHIZA_PARTITION_INDEXES_JSON")); raw != "" && raw != "null" {
		if err := json.Unmarshal([]byte(raw), &b.Indexes); err != nil {
			return Binding{}, fmt.Errorf("invalid RHIZA_PARTITION_INDEXES_JSON: %w", err)
		}
	}
	if raw := strings.TrimSpace(getenv("RHIZA_PARTITION_ALLOW_ASYNC_LOSS_CONSENT")); raw != "" {
		consent, err := strconv.ParseBool(raw)
		if err != nil {
			return Binding{}, errors.New("invalid RHIZA_PARTITION_ALLOW_ASYNC_LOSS_CONSENT")
		}
		b.AllowAsyncLossConsent = consent
	}
	if err := b.Validate(); err != nil {
		return Binding{}, err
	}
	return b, nil
}

// NewGuardedLearnerFromBinding opens a GuardOnly-aware Learner from a Binding,
// propagating AllowAsyncLossConsent and configuring local SQLite read indexes.
func NewGuardedLearnerFromBinding(b Binding, cfg GuardConfig) (*Learner, error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}
	if b.AllowAsyncLossConsent {
		cfg.AllowAsyncLossConsent = true
	}
	l, err := NewGuardedLearner(b.Partition, b.Table, cfg)
	if err != nil {
		return nil, err
	}
	if len(b.Indexes) > 0 {
		if err := l.SetIndexes(b.Indexes...); err != nil {
			_ = l.Close()
			return nil, err
		}
	}
	return l, nil
}

func validateIndexSpec(idx IndexSpec, table string) error {
	if !sourceTable.MatchString(idx.Name) || strings.HasPrefix(strings.ToLower(idx.Name), "sqlite_") {
		return fmt.Errorf("invalid partition index name %q", idx.Name)
	}
	if table != "" && strings.EqualFold(idx.Name, table) {
		return fmt.Errorf("partition index %q cannot match table name", idx.Name)
	}
	if len(idx.Columns) == 0 {
		return fmt.Errorf("partition index %q requires at least one column", idx.Name)
	}
	for _, col := range idx.Columns {
		if !validName(col) {
			return fmt.Errorf("invalid column %q in partition index %q", col, idx.Name)
		}
	}
	return nil
}

func cloneIndexSpecs(in []IndexSpec) []IndexSpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]IndexSpec, len(in))
	for i, idx := range in {
		out[i] = IndexSpec{
			Name:    idx.Name,
			Columns: slices.Clone(idx.Columns),
			Unique:  idx.Unique,
		}
	}
	return out
}

func execIndex(db *sqlite3.Conn, table string, idx IndexSpec) error {
	if err := validateIndexSpec(idx, table); err != nil {
		return err
	}
	cols := make([]string, len(idx.Columns))
	for i, col := range idx.Columns {
		cols[i] = quote(col)
	}
	prefix := "CREATE INDEX "
	if idx.Unique {
		prefix = "CREATE UNIQUE INDEX "
	}
	return db.Exec(prefix + quote(idx.Name) + " ON " + quote(table) + "(" + strings.Join(cols, ",") + ")")
}

// SetIndexes replaces local SQLite indexes atomically. Before the first
// snapshot, index construction is deferred until Sync.
func (l *Learner) SetIndexes(indexes ...IndexSpec) error {
	seen := make(map[string]bool, len(indexes))
	for _, idx := range indexes {
		if err := validateIndexSpec(idx, l.table); err != nil {
			return err
		}
		key := strings.ToLower(idx.Name)
		if seen[key] {
			return fmt.Errorf("duplicate partition index %q", idx.Name)
		}
		seen[key] = true
	}
	cloned := cloneIndexSpecs(indexes)
	l.sqlGate <- struct{}{}
	defer func() { <-l.sqlGate }()
	if v := l.current.Load(); v != nil {
		// Snapshot and kv are immutable. Keep the old database and index
		// configuration usable until the replacement is ready.
		next := &view{Snapshot: v.Snapshot, kv: v.kv, indexes: cloned}
		if v.Table != "native_kv" || v.db != nil || len(cloned) != 0 {
			if err := next.prepareSQL(context.Background()); err != nil {
				return err
			}
		}
		if v.db != nil {
			if err := v.db.Close(); err != nil {
				_ = next.db.Close()
				return err
			}
		}
		l.current.Store(next)
	}
	l.indexes.Store(&cloned)
	return nil
}

func (l *Learner) recordSync(err error) {
	l.statusMu.Lock()
	defer l.statusMu.Unlock()
	if err == nil {
		l.lastRefresh = time.Now().UTC()
		l.lastError = ""
		return
	}
	l.lastError = err.Error()
}

// Status returns the learner's current readiness, applied slot, and last refresh state.
func (l *Learner) Status() LearnerStatus {
	v := l.readableView()
	l.statusMu.Lock()
	lastRefresh := l.lastRefresh
	lastError := l.lastError
	l.statusMu.Unlock()
	out := LearnerStatus{
		Ready:       v != nil && !l.closed.Load(),
		Partition:   l.partition,
		Table:       l.table,
		LastRefresh: lastRefresh,
		LastError:   lastError,
	}
	if v != nil {
		out.AppliedSlot = v.Slot
		out.SourceID = v.SourceID
	}
	return out
}

// RunRefresh runs an initial sync and then periodically refreshes until ctx is canceled
// or the learner is closed. Transient sync failures (including source ErrNotReady)
// are recorded in Status().LastError and retried on subsequent ticks.
func (l *Learner) RunRefresh(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("partition refresh interval must be positive")
	}
	_ = l.Sync(ctx)
	if l.closed.Load() {
		return network.ErrNotReady
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_ = l.Sync(ctx)
			if l.closed.Load() {
				return network.ErrNotReady
			}
		}
	}
}
