package rhiza_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/thanos-io/objstore"
)

// Use the same disposable bucket, credentials, endpoint guards and teardown
// as the provider contract. Never read ambient cloud credentials.
func transitionFixture(t *testing.T) objstore.Bucket {
	t.Helper()
	switch os.Getenv("RHIZA_EMBEDDED_PROVIDER") {
	case "s3", "gcs", "azure":
	default:
		t.Skip("requires an isolated Floci provider")
	}
	cfg := embeddedStoreConfig(t)
	t.Setenv("RHIZA_TRANSITION_PROVIDER", cfg.ObjStoreProvider)
	t.Setenv("RHIZA_TRANSITION_BUCKET", cfg.ObjStoreBucket)
	switch cfg.ObjStoreProvider {
	case "s3":
		t.Setenv("RHIZA_TRANSITION_ENDPOINT", embeddedEndpoint(t))
		t.Setenv("RHIZA_TRANSITION_ACCESS_KEY", cfg.ObjStoreAccessKey)
		t.Setenv("RHIZA_TRANSITION_SECRET_KEY", cfg.ObjStoreSecretKey)
		t.Setenv("RHIZA_TRANSITION_REGION", cfg.ObjStoreRegion)
	case "gcs":
		adc, err := os.ReadFile(os.Getenv("GOOGLE_APPLICATION_CREDENTIALS"))
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("RHIZA_TRANSITION_SERVICE_ACCOUNT", string(adc))
	case "azure":
		t.Setenv("RHIZA_TRANSITION_AZURE_STORAGE_ACCOUNT", cfg.ObjStoreAzureStorageAccount)
		t.Setenv("RHIZA_TRANSITION_AZURE_CONNECTION_STRING", cfg.ObjStoreAzureConnectionString)
	}
	return embeddedBucket(t, cfg)
}

func TestEmbeddedObjectStorageTransition(t *testing.T) {
	b := transitionFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	t.Run("verifyTransition", func(t *testing.T) { checkTransitionProofs(t, ctx, b) })

	source := rhiza.Config{Local: true, NodeID: "local", ClusterID: "original", DataDir: t.TempDir()}
	plan := rhiza.TransitionPlan{Operation: "to-ha", ClusterID: source.ClusterID, Local: true, Sources: []rhiza.TransitionSource{{Pod: "source", PodUID: "local-uid", NodeID: source.NodeID}}}
	var first, second modeWrite
	withModeDBs(t, ctx, []rhiza.Config{source}, "", func(dbs []*rhiza.DB) {
		if _, err := dbs[0].Execute(ctx, rhiza.ExecuteRequest{RequestID: "schema", SQL: "CREATE TABLE items (name TEXT PRIMARY KEY)"}); err != nil {
			t.Fatal(err)
		}
		first = writeModeData(t, ctx, dbs[0], "local")
		if err := rhiza.PublishTransition(ctx, dbs[0], plan.Operation, plan.Sources[0].PodUID); err != nil {
			t.Fatal(err)
		}
	})
	voters := modeVoterConfigs(t)
	if err := rhiza.FetchTransition(ctx, plan.Operation, voters[0]); err == nil {
		t.Fatal("fetched before approval")
	}
	if err := rhiza.FinalizeTransition(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if err := rhiza.FinalizeTransition(ctx, plan); err == nil {
		t.Fatal("replaced immutable ready object")
	}
	for _, cfg := range voters {
		if err := rhiza.FetchTransition(ctx, plan.Operation, cfg); err != nil {
			t.Fatal(err)
		}
	}
	back := rhiza.TransitionPlan{Operation: "to-local", ClusterID: voters[0].ClusterID}
	withModeDBs(t, ctx, voters, "", func(dbs []*rhiza.DB) {
		checkModeData(t, ctx, dbs, first)
		second = writeModeData(t, ctx, dbs[0], "ha")
		checkModeData(t, ctx, dbs, first, second)
		for i, db := range dbs {
			s := rhiza.TransitionSource{Pod: fmt.Sprintf("voter-%d", i), PodUID: fmt.Sprintf("uid-%d", i), NodeID: voters[i].NodeID}
			back.Sources = append(back.Sources, s)
			if err := rhiza.PublishTransition(ctx, db, back.Operation, s.PodUID); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err := rhiza.FinalizeTransition(ctx, back); err != nil {
		t.Fatal(err)
	}
	target := rhiza.Config{Local: true, NodeID: "returned", DataDir: filepath.Join(t.TempDir(), "data")}
	if err := rhiza.FetchTransition(ctx, back.Operation, target); err != nil {
		t.Fatal(err)
	}
	withModeDBs(t, ctx, []rhiza.Config{target}, "", func(dbs []*rhiza.DB) {
		checkModeData(t, ctx, dbs, first, second)
	})
}

// Exercise verifyTransition through the operator API. Use a fresh operation
// per case so a conditional-create collision cannot mask an accepted proof.
func checkTransitionProofs(t *testing.T, ctx context.Context, b objstore.Bucket) {
	t.Helper()
	for _, tc := range []string{"valid", "duplicate-pod", "duplicate-uid", "duplicate-node", "partial", "missing", "wrong-operation", "wrong-uid", "wrong-node", "wrong-cluster", "wrong-mode", "wrong-members", "wrong-tip", "wrong-prefix", "wrong-manifest"} {
		t.Run(tc, func(t *testing.T) {
			p := rhiza.TransitionPlan{Operation: "proof-" + tc, ClusterID: "source"}
			ids := []string{"a", "b", "c"}
			for i, id := range []string{"c", "b", "a"} {
				s := rhiza.TransitionSource{Pod: "pod-" + id, PodUID: "uid-" + id, NodeID: id}
				p.Sources = append(p.Sources, s)
				base := "transitions/" + p.Operation + "/" + s.PodUID + "/"
				manifest := []byte("manifest-" + id)
				r := node.ModeVoterReceipt{Operation: p.Operation, PodUID: s.PodUID, ClusterID: p.ClusterID, NodeID: id, Members: ids, Tip: 42, Prefix: strings.Repeat("ab", 32), ManifestSHA256: fmt.Sprintf("%x", sha256.Sum256(manifest))}
				if i == 2 {
					switch tc {
					case "duplicate-pod":
						p.Sources[i].Pod = p.Sources[0].Pod
					case "duplicate-uid":
						p.Sources[i].PodUID = p.Sources[0].PodUID
					case "duplicate-node":
						p.Sources[i].NodeID = p.Sources[0].NodeID
					case "partial":
						p.Sources = p.Sources[:2]
					case "missing":
						continue
					case "wrong-operation":
						r.Operation = "stale"
					case "wrong-uid":
						r.PodUID = "other"
					case "wrong-node":
						r.NodeID = "other"
					case "wrong-cluster":
						r.ClusterID = "other"
					case "wrong-mode":
						r.Local = true
					case "wrong-members":
						r.Members = ids[:2]
					case "wrong-tip":
						r.Tip++
					case "wrong-prefix":
						r.Prefix = strings.Repeat("cd", 32)
					case "wrong-manifest":
						manifest = []byte("different")
					}
				}
				raw, err := json.Marshal(r)
				if err != nil {
					t.Fatal(err)
				}
				for path, data := range map[string][]byte{"receipt.json": raw, "checkpoint/manifest": manifest} {
					if err := b.Upload(ctx, base+path, bytes.NewReader(data), objstore.WithIfNotExists()); err != nil {
						t.Fatal(err)
					}
				}
			}
			want := tc == "valid"
			if err := rhiza.FinalizeTransition(ctx, p); (err == nil) != want {
				t.Fatalf("expected approval=%t: %v", want, err)
			}
			if exists, err := b.Exists(ctx, "transitions/"+p.Operation+"/ready"); err != nil || exists != want {
				t.Fatalf("ready=%t want=%t: %v", exists, want, err)
			}
		})
	}
}
