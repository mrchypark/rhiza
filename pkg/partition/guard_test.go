package partition

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

type serviceFixture struct {
	selected, retired, service, rv, generation string
	source, digest, value                      string
	slot                                       uint64
	switchDuring, offline, unavailable         bool
	calls                                      int
}

func (f *serviceFixture) replace() {
	f.selected, f.retired, f.rv = "new", "old", "2"
}

func (f *serviceFixture) learner(t *testing.T) *Learner {
	t.Helper()
	l, err := NewGuardedLearner("A", "items", GuardConfig{
		Kubernetes: &operator.Kubernetes{Namespace: "example"},
		Endpoint:   "http://stable:8080/partition", Token: "fixture", ServiceUID: "svc", SourceUID: "old",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
	})
	l.guard.get = func(_ context.Context, path string, out any) error {
		if path != "/api/v1/namespaces/example/services/stable" {
			t.Fatalf("unexpected API path: %s", path)
		}
		if f.unavailable {
			return errors.New("Service unavailable")
		}
		data, err := json.Marshal(map[string]any{
			"kind": "Service", "apiVersion": "v1",
			"metadata": map[string]any{"name": "stable", "namespace": "example", "uid": f.service, "resourceVersion": f.rv,
				"annotations": map[string]string{"rhiza.mrchypark.dev/recovery-source": f.retired}},
			"spec": map[string]any{"type": "ClusterIP", "ports": []any{map[string]any{"port": 8080, "protocol": "TCP"}},
				"selector": map[string]string{"rhiza.mrchypark.dev/cluster-uid": f.selected, "rhiza.mrchypark.dev/generation": f.generation}},
		})
		if err != nil {
			return err
		}
		return json.Unmarshal(data, out)
	}
	l.source = func(ctx context.Context) (Snapshot, error) {
		f.calls++
		if f.switchDuring {
			f.replace()
			f.switchDuring = false
		}
		if f.offline {
			return Snapshot{}, errors.New("no quorum")
		}
		return Snapshot{SourceID: "guard-v1:" + f.source + ":0:" + f.digest, Partition: "A", Table: "items", Slot: f.slot,
			Columns: []string{"partition_id", "key", "value"}, Rows: [][]any{{"A", "item", []byte(f.value)}}}, nil
	}
	return l
}

func initialGuardFixture() *serviceFixture {
	return &serviceFixture{selected: "old", source: "old", service: "svc", rv: "1", generation: "0", slot: 100, value: "first", digest: strings.Repeat("1", 64)}
}

func TestGuardedLearnerSwitch(t *testing.T) {
	f := initialGuardFixture()
	l := f.learner(t)
	check := func(mode, want string) {
		t.Helper()
		got, ok, err := l.Get(t.Context(), "item", mode)
		if want == "" {
			if err == nil || ok || got != nil {
				t.Fatalf("unsafe %s: %q %t %v", mode, got, ok, err)
			}
		} else if err != nil || !ok || string(got) != want {
			t.Fatalf("%s: %q %t %v", mode, got, ok, err)
		}
	}
	check("linearizable", "first")
	f.offline = true
	check("linearizable", "")
	check("local", "first")
	f.offline = false
	f.switchDuring = true
	check("linearizable", "")
	check("local", "")
	// The old voter is alive, still answering successfully via stale DNS.
	check("linearizable", "")
	f.source, f.value, f.slot = "new", "second", 3
	check("linearizable", "second")
	q, err := l.Query(t.Context(), network.QueryRequest{Consistency: "linearizable", SQL: "SELECT value FROM items"})
	if err != nil || q.AppliedSlot != 3 || len(q.Rows) != 1 || string(q.Rows[0][0].([]byte)) != "second" {
		t.Fatalf("target SQL: %+v %v", q, err)
	}
	f.digest = strings.Repeat("2", 64)
	check("linearizable", "")
	f.selected, f.source, f.retired, f.rv = "old", "old", "", "3"
	check("linearizable", "")
	check("local", "second")
	f.selected, f.source, f.retired = "other", "other", "old"
	check("linearizable", "")
}

func TestGuardedLearnerFailsClosed(t *testing.T) {
	for name, mutate := range map[string]func(*serviceFixture){
		"new Service UID":         func(f *serviceFixture) { f.service = "other" },
		"no selector":             func(f *serviceFixture) { f.selected = "" },
		"wrong generation":        func(f *serviceFixture) { f.generation = "1" },
		"missing recovery-source": func(f *serviceFixture) { f.selected, f.source = "new", "new" },
		"forged recovery-source":  func(f *serviceFixture) { f.selected, f.source, f.retired = "new", "new", "attacker" },
		"live unrelated voter":    func(f *serviceFixture) { f.source = "unrelated" },
		"malformed digest":        func(f *serviceFixture) { f.digest = strings.Repeat("x", 64) },
		"no Service read":         func(f *serviceFixture) { f.unavailable = true },
		"rollback slot":           func(f *serviceFixture) { f.slot = 1 },
		"same slot conflict":      func(f *serviceFixture) { f.value = "tampered" },
	} {
		t.Run(name, func(t *testing.T) {
			f := initialGuardFixture()
			l := f.learner(t)
			if err := l.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
			mutate(f)
			if err := l.Sync(t.Context()); err == nil {
				t.Fatal("accepted invalid binding or snapshot")
			}
		})
	}
}

func TestGuardedLearnerRejectsChangedServiceVersion(t *testing.T) {
	f := initialGuardFixture()
	l := f.learner(t)
	source := l.source
	l.source = func(ctx context.Context) (Snapshot, error) { f.rv = "2"; return source(ctx) }
	if err := l.Sync(t.Context()); err == nil {
		t.Fatal("accepted changed resourceVersion")
	}
	if _, _, err := l.Get(t.Context(), "item", "local"); err == nil {
		t.Fatal("unverified view exposed locally")
	}
}
