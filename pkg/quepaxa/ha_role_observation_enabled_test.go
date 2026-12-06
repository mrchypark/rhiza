//go:build rhiza_local_testhooks

package quepaxa

import (
	"reflect"
	"testing"
)

func TestHARoleObservationActualSchedule(t *testing.T) {
	core, wal := localReserveCore(t, t.TempDir(), "local")
	defer wal.Close()
	got, err := core.ObserveHARole()
	if err != nil {
		t.Fatal(err)
	}
	order, err := core.LeaderOrder(got.NextSlot)
	if err != nil {
		t.Fatal(err)
	}
	if got.NodeID != "local" || got.ConfigID != 1 || got.Tip != 0 || got.NextSlot != 1 || !reflect.DeepEqual(got.ProposerOrder, order) {
		t.Fatalf("incorrect Core observation: %+v", got)
	}
	got.ProposerOrder[0] = "caller-mutation"
	again, err := core.ObserveHARole()
	if err != nil || again.ProposerOrder[0] != "local" {
		t.Fatal("observation exposed mutable Core order", err)
	}
}

func TestHARoleObservationScheduleFailureHasNoFallback(t *testing.T) {
	core, wal := localReserveCore(t, t.TempDir(), "local")
	defer wal.Close()
	core.mu.Lock()
	core.tip = Slot(core.explorationEpochs()) * leaderEpochSize
	core.mu.Unlock()
	if _, err := core.LeaderOrder(core.Tip() + 1); err == nil {
		t.Fatal("fixture requires an unavailable agreed schedule")
	}
	if len(core.ProposerOrder()) == 0 {
		t.Fatal("fixture must distinguish the ordinary fallback")
	}
	got, err := core.ObserveHARole()
	if err == nil || !reflect.DeepEqual(got, HARoleObservation{}) {
		t.Fatalf("schedule error became evidence: %+v, %v", got, err)
	}
}

func TestHARoleObservationNextConfiguration(t *testing.T) {
	core, wal := localReserveCore(t, t.TempDir(), "local")
	defer wal.Close()
	core.mu.Lock()
	core.reconfigEnabled = true
	core.tip = 16
	core.configHistory = append(core.configHistory, configEpoch{
		start: 17, cluster: Cluster{ConfigID: 2, Members: []Member{{ID: "next"}, {ID: "local"}}},
	})
	core.mu.Unlock()
	got, err := core.ObserveHARole()
	if err != nil || got.NodeID != "local" || got.Tip != 16 || got.NextSlot != 17 || got.ConfigID != 2 || !reflect.DeepEqual(got.ProposerOrder, []NodeID{"next", "local"}) {
		t.Fatalf("observation did not use next-slot configuration: %+v, %v", got, err)
	}
}

func TestHARoleObservationRejectsUnavailableCore(t *testing.T) {
	for _, core := range []*Core{nil, {}, {nodeID: "local", config: &Cluster{}}, {nodeID: "local", config: &Cluster{Members: []Member{{ID: "local"}}}, tip: ^Slot(0)}} {
		if _, err := core.ObserveHARole(); err == nil {
			t.Fatal("unavailable Core or overflowing next slot accepted")
		}
	}
}

func TestHARoleObservationSameLockSnapshot(t *testing.T) {
	core, wal := localReserveCore(t, t.TempDir(), "local")
	defer wal.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			core.mu.Lock()
			cluster := Cluster{ConfigID: uint(i%2 + 1), Members: []Member{{ID: "local"}}}
			core.config = &cluster
			core.configHistory = []configEpoch{{start: 1, cluster: cluster}}
			core.tip = Slot(cluster.ConfigID - 1)
			core.mu.Unlock()
		}
	}()
	for i := 0; i < 1000; i++ {
		got, err := core.ObserveHARole()
		if err != nil || got.NodeID != "local" || got.NextSlot != got.Tip+1 || got.ConfigID != uint(got.NextSlot) || !reflect.DeepEqual(got.ProposerOrder, []NodeID{"local"}) {
			t.Errorf("mixed Core snapshot: %+v, %v", got, err)
			break
		}
	}
	<-done
}
