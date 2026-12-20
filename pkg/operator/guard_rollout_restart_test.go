package operator

import "testing"

func testGuardReplicaSet(uid, depUID, rev string, specReplicas, statusReplicas float64) object {
	return object{
		"metadata": object{
			"uid":             uid,
			"annotations":     object{"deployment.kubernetes.io/revision": rev},
			"ownerReferences": []any{object{"kind": "Deployment", "uid": depUID, "controller": true}},
		},
		"spec":   object{"replicas": specReplicas},
		"status": object{"replicas": statusReplicas},
	}
}

func TestParseGuardRevision(t *testing.T) {
	for raw, wantOK := range map[string]bool{
		"1":   true,
		"2":   true,
		"42":  true,
		"":    false,
		"0":   false,
		"-1":  false,
		"01":  false,
		"abc": false,
	} {
		_, ok := parseGuardRevision(raw)
		if ok != wantOK {
			t.Fatalf("parseGuardRevision(%q) ok=%t, want %t", raw, ok, wantOK)
		}
	}
}

func TestActiveGuardReplicaSetAfterRolloutRestart(t *testing.T) {
	const depUID = "dep-uid"

	t.Run("accepts active revision 2 with retired zero-replica revision 1", func(t *testing.T) {
		oldRS := testGuardReplicaSet("rs-1", depUID, "1", 0, 0)
		newRS := testGuardReplicaSet("rs-2", depUID, "2", 3, 3)
		got, uid, err := activeGuardReplicaSet([]object{oldRS, newRS}, depUID, "2", 2)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if uid != "rs-2" || str(nested(got, "metadata", "uid")) != "rs-2" {
			t.Fatalf("active RS uid=%q, want rs-2", uid)
		}
	})

	t.Run("rejects older revision with live replicas", func(t *testing.T) {
		oldRS := testGuardReplicaSet("rs-1", depUID, "1", 1, 1)
		newRS := testGuardReplicaSet("rs-2", depUID, "2", 2, 2)
		if _, _, err := activeGuardReplicaSet([]object{oldRS, newRS}, depUID, "2", 2); err == nil {
			t.Fatal("expected error for live retired ReplicaSet")
		}
	})

	t.Run("rejects older revision with nonzero status replicas", func(t *testing.T) {
		oldRS := testGuardReplicaSet("rs-1", depUID, "1", 0, 1)
		newRS := testGuardReplicaSet("rs-2", depUID, "2", 3, 3)
		if _, _, err := activeGuardReplicaSet([]object{oldRS, newRS}, depUID, "2", 2); err == nil {
			t.Fatal("expected error for draining retired ReplicaSet")
		}
	})

	t.Run("rejects missing active revision", func(t *testing.T) {
		oldRS := testGuardReplicaSet("rs-1", depUID, "1", 0, 0)
		if _, _, err := activeGuardReplicaSet([]object{oldRS}, depUID, "2", 2); err == nil {
			t.Fatal("expected error when active revision is missing")
		}
	})

	t.Run("rejects foreign owner", func(t *testing.T) {
		foreignRS := testGuardReplicaSet("rs-1", "other-dep", "1", 0, 0)
		newRS := testGuardReplicaSet("rs-2", depUID, "2", 3, 3)
		if _, _, err := activeGuardReplicaSet([]object{foreignRS, newRS}, depUID, "2", 2); err == nil {
			t.Fatal("expected error for foreign Deployment owner")
		}
	})

	t.Run("rejects revision ahead of deployment", func(t *testing.T) {
		newRS := testGuardReplicaSet("rs-2", depUID, "2", 3, 3)
		aheadRS := testGuardReplicaSet("rs-3", depUID, "3", 0, 0)
		if _, _, err := activeGuardReplicaSet([]object{newRS, aheadRS}, depUID, "2", 2); err == nil {
			t.Fatal("expected error for ReplicaSet revision newer than Deployment")
		}
	})

	t.Run("accepts retired revision with omitted status replicas", func(t *testing.T) {
		oldRS := testGuardReplicaSet("rs-1", depUID, "1", 0, 0)
		delete(asObject(oldRS["status"]), "replicas")
		newRS := testGuardReplicaSet("rs-2", depUID, "2", 3, 3)
		if _, uid, err := activeGuardReplicaSet([]object{oldRS, newRS}, depUID, "2", 2); err != nil || uid != "rs-2" {
			t.Fatalf("unexpected result uid=%q err=%v", uid, err)
		}
	})

	t.Run("rejects retired revision with omitted spec replicas", func(t *testing.T) {
		oldRS := testGuardReplicaSet("rs-1", depUID, "1", 0, 0)
		delete(asObject(oldRS["spec"]), "replicas")
		newRS := testGuardReplicaSet("rs-2", depUID, "2", 3, 3)
		if _, _, err := activeGuardReplicaSet([]object{oldRS, newRS}, depUID, "2", 2); err == nil {
			t.Fatal("expected error for retired ReplicaSet with omitted spec.replicas")
		}
	})

	t.Run("rejects duplicate active revision", func(t *testing.T) {
		rsA := testGuardReplicaSet("rs-2a", depUID, "2", 3, 3)
		rsB := testGuardReplicaSet("rs-2b", depUID, "2", 0, 0)
		if _, _, err := activeGuardReplicaSet([]object{rsA, rsB}, depUID, "2", 2); err == nil {
			t.Fatal("expected error for duplicate active revision ReplicaSets")
		}
	})

	t.Run("rejects empty active revision uid", func(t *testing.T) {
		newRS := testGuardReplicaSet("", depUID, "2", 3, 3)
		if _, _, err := activeGuardReplicaSet([]object{newRS}, depUID, "2", 2); err == nil {
			t.Fatal("expected error for empty active ReplicaSet UID")
		}
	})
}
