package rhiza_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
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

func transitionTestKeys(t *testing.T) (string, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signing, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	verify, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(signing), base64.StdEncoding.EncodeToString(verify)
}

func TestEmbeddedObjectStorageTransition(t *testing.T) {
	b := transitionFixture(t)
	signing, verify := transitionTestKeys(t)
	t.Setenv("RHIZA_TRANSITION_SIGNING_KEY", signing)
	t.Setenv("RHIZA_TRANSITION_VERIFY_KEY", verify)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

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
	t.Run("wrong-verification-key", func(t *testing.T) {
		_, other := transitionTestKeys(t)
		t.Setenv("RHIZA_TRANSITION_VERIFY_KEY", other)
		if err := rhiza.FetchTransition(ctx, plan.Operation, voters[0]); err == nil {
			t.Fatal("accepted approval signed by a different key")
		}
	})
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
	t.Run("verifyTransition", func(t *testing.T) { checkTransitionProofs(t, ctx, b, back) })
}

// Exercise verifyTransition through the operator API. Use a fresh operation
// per case so a conditional-create collision cannot mask an accepted proof.
func checkTransitionProofs(t *testing.T, ctx context.Context, b objstore.Bucket, approved rhiza.TransitionPlan) {
	t.Helper()
	// Replay the exact voter files from the successful HA export, changing
	// only the operation namespace and the evidence under test.
	images := make([]map[string][]byte, len(approved.Sources))
	for i, s := range approved.Sources {
		images[i] = make(map[string][]byte)
		for _, path := range []string{"receipt.json", "checkpoint/manifest", "checkpoint/sqlite", "checkpoint/graph-data"} {
			reader, err := b.Get(ctx, "transitions/"+approved.Operation+"/"+s.PodUID+"/"+path)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(reader)
			if closeErr := reader.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if err != nil || len(data) == 0 {
				t.Fatalf("read %s: %v", path, err)
			}
			images[i][path] = data
		}
	}
	modeCases := map[string]string{
		"missing-mode":   "",
		"null-mode":      "\"local\":null,",
		"duplicate-mode": "\"local\":false,\"local\":false,",
		"misnamed-mode":  "\"Local\":false,",
	}
	for _, tc := range []string{"invalid-payload", "duplicate-pod", "duplicate-uid", "duplicate-node", "partial", "missing", "wrong-operation", "wrong-uid", "wrong-node", "wrong-cluster", "wrong-mode", "wrong-members", "wrong-tip", "wrong-prefix", "wrong-manifest", "missing-mode", "null-mode", "duplicate-mode", "misnamed-mode"} {
		t.Run(tc, func(t *testing.T) {
			p := approved
			p.Operation = "proof-" + tc
			p.Sources = slices.Clone(approved.Sources)
			for i, s := range approved.Sources {
				base := "transitions/" + p.Operation + "/" + s.PodUID + "/"
				var r node.ModeVoterReceipt
				if err := json.Unmarshal(images[i]["receipt.json"], &r); err != nil {
					t.Fatal(err)
				}
				r.Operation = p.Operation
				manifest := images[i]["checkpoint/manifest"]
				sqlite := images[i]["checkpoint/sqlite"]
				if i == 0 && tc == "invalid-payload" {
					sqlite = bytes.Clone(sqlite)
					sqlite[0] ^= 1
				}
				if i == len(approved.Sources)-1 {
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
						r.Members = r.Members[:2]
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
				if replacement, ok := modeCases[tc]; ok && i == len(approved.Sources)-1 {
					field := []byte("\"local\":false,")
					if bytes.Count(raw, field) != 1 {
						t.Fatal("expected one explicit HA mode in voter receipt")
					}
					raw = bytes.Replace(raw, field, []byte(replacement), 1)
				}
				for path, data := range map[string][]byte{"receipt.json": raw, "checkpoint/manifest": manifest, "checkpoint/sqlite": sqlite, "checkpoint/graph-data": images[i]["checkpoint/graph-data"]} {
					if err := b.Upload(ctx, base+path, bytes.NewReader(data), objstore.WithIfNotExists()); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := rhiza.FinalizeTransition(ctx, p); err == nil {
				t.Fatal("accepted invalid proof")
			}
			if exists, err := b.Exists(ctx, "transitions/"+p.Operation+"/ready"); err != nil || exists {
				t.Fatalf("ready=%t want=false: %v", exists, err)
			}
		})
	}
}
