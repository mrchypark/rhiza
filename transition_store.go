package rhiza

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	storage "github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/pkg/materializer"
	"github.com/mrchypark/rhiza/pkg/node"
	"github.com/thanos-io/objstore"
)

// TransitionSource identifies one expected, independently stopped process.
type TransitionSource struct {
	Pod    string `json:"pod"`
	PodUID string `json:"podUID"`
	NodeID string `json:"nodeID"`
}

// TransitionPlan is the operator's trusted source inventory, not a count of live Pods.
type TransitionPlan struct {
	Operation string             `json:"operation"`
	ClusterID string             `json:"clusterID"`
	Local     bool               `json:"local"`
	Sources   []TransitionSource `json:"sources"`
}

var transitionID = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$")

func transitionBucket(ctx context.Context) (*storage.MeteredBucket, error) {
	env := func(key string) string { return os.Getenv("RHIZA_TRANSITION_" + key) }
	cfg := storage.Config{Provider: storage.Provider(env("PROVIDER")), Bucket: env("BUCKET")}
	switch cfg.Provider {
	case "", storage.ProviderS3:
		u, err := url.Parse(env("ENDPOINT"))
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return nil, errors.New("expected transition S3 endpoint with scheme and host")
		}
		cfg.Provider = storage.ProviderS3
		cfg.Endpoint, cfg.Insecure = u.Host, u.Scheme == "http"
		cfg.AccessKey, cfg.SecretKey = env("ACCESS_KEY"), env("SECRET_KEY")
		if cfg.AccessKey == "" || cfg.SecretKey == "" {
			return nil, errors.New("transition S3 credentials required")
		}
		cfg.Region = env("REGION")
		if cfg.Region == "" {
			cfg.Region = "us-east-1"
		}
	case storage.ProviderGCS:
		cfg.ServiceAccount = env("SERVICE_ACCOUNT")
		if cfg.ServiceAccount == "" {
			return nil, errors.New("explicit transition service account required")
		}
	case storage.ProviderAzure:
		cfg.AzureStorageAccount = env("AZURE_STORAGE_ACCOUNT")
		cfg.AzureConnectionString = env("AZURE_CONNECTION_STRING")
		if cfg.AzureStorageAccount == "" || cfg.AzureConnectionString == "" {
			return nil, errors.New("explicit transition Azure storage account and connection string required")
		}
	default:
		return nil, errors.New("unsupported transition provider")
	}
	return storage.NewBucketWithoutProvisioning(ctx, cfg)
}

func transitionRoot(op string) string { return "transitions/" + op + "/" }

var transitionFiles = []string{"sqlite", "graph-data", "manifest"}

// PublishTransition closes a drained voter and uploads immutable checkpoint
// objects before its receipt. Use a fresh operation and the downward API Pod UID.
// An error after shutdown requires manual intervention; never restart automatically.
func PublishTransition(ctx context.Context, db *DB, operation, podUID string) (err error) {
	if !transitionID.MatchString(operation) || !transitionID.MatchString(podUID) {
		return errors.New("invalid transition identity")
	}
	b, err := transitionBucket(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, b.Close()) }()
	tmp, err := os.MkdirTemp("", "rhiza-export-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(tmp)) }()
	dir := filepath.Join(tmp, "cut")
	if err = CloseTransitionVoter(ctx, db, operation, podUID, dir); err != nil {
		return err
	}
	base := transitionRoot(operation) + podUID + "/"
	for _, path := range []string{"checkpoint/sqlite", "checkpoint/graph-data", "checkpoint/manifest", "receipt.json"} {
		f, e := os.Open(filepath.Join(dir, path))
		if e != nil {
			return e
		}
		if e = errors.Join(b.Upload(ctx, base+path, f, objstore.WithIfNotExists()), f.Close()); e != nil {
			return fmt.Errorf("upload transition %s: %w", path, e)
		}
	}
	return nil
}

func transitionCopy(ctx context.Context, b objstore.Bucket, key string, dst io.Writer, limit int64) error {
	r, err := b.Get(ctx, key)
	if err != nil {
		return err
	}
	n, err := io.Copy(dst, io.LimitReader(r, limit+1))
	if err = errors.Join(err, r.Close()); err != nil {
		return err
	}
	if n > limit {
		return errors.New("oversize transition object")
	}
	return nil
}

func transitionData(ctx context.Context, b objstore.Bucket, key string) ([]byte, error) {
	var buf bytes.Buffer
	if err := transitionCopy(ctx, b, key, &buf, 64<<10); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeTransitionReceipt(data []byte, r *node.ModeVoterReceipt) error {
	// HA is explicitly false, never the zero value of missing or null evidence.
	var mode struct {
		Local *bool `json:"local"`
	}
	if err := json.Unmarshal(data, &mode); err != nil {
		return err
	}
	if mode.Local == nil {
		return errors.New("transition receipt requires explicit local mode")
	}
	return json.Unmarshal(data, r, json.RejectUnknownMembers(true))
}

func verifyTransition(ctx context.Context, b objstore.Bucket, p TransitionPlan) (node.ModeVoterReceipt, error) {
	var selected node.ModeVoterReceipt
	if !transitionID.MatchString(p.Operation) || p.ClusterID == "" || (p.Local && len(p.Sources) != 1) || (!p.Local && len(p.Sources) < 3) {
		return selected, errors.New("invalid transition plan")
	}
	ids := make([]string, len(p.Sources))
	for i, s := range p.Sources {
		if !transitionID.MatchString(s.PodUID) || s.NodeID == "" || s.Pod == "" {
			return selected, errors.New("missing source identity")
		}
		for _, other := range p.Sources[:i] {
			if s.PodUID == other.PodUID || s.Pod == other.Pod || s.NodeID == other.NodeID {
				return selected, errors.New("duplicate transition source")
			}
		}
		ids[i] = s.NodeID
	}
	slices.Sort(ids)
	for i, s := range p.Sources {
		var r node.ModeVoterReceipt
		base := transitionRoot(p.Operation) + s.PodUID + "/"
		data, err := transitionData(ctx, b, base+"receipt.json")
		if err != nil {
			return selected, fmt.Errorf("read voter receipt: %w", err)
		}
		if err := decodeTransitionReceipt(data, &r); err != nil {
			return selected, fmt.Errorf("decode voter receipt: %w", err)
		}
		if r.Operation != p.Operation || r.PodUID != s.PodUID || r.NodeID != s.NodeID || r.ClusterID != p.ClusterID || r.Local != p.Local || !slices.Equal(ids, r.Members) || r.Tip == 0 || len(r.Prefix) != 64 || (i > 0 && (r.Tip != selected.Tip || r.Prefix != selected.Prefix)) {
			return selected, errors.New("transition source identity or final history mismatch")
		}
		hash := sha256.New()
		if err := transitionCopy(ctx, b, base+"checkpoint/manifest", hash, 4096); err != nil {
			return selected, err
		}
		if hex.EncodeToString(hash.Sum(nil)) != r.ManifestSHA256 {
			return selected, errors.New("transition manifest mismatch")
		}
		if i == 0 {
			selected = r
		}
	}
	return selected, nil
}

// FinalizeTransition is for the operator only, after verifying all process
// exits and preventing recreation. Only the operator may create the ready key.
func FinalizeTransition(ctx context.Context, p TransitionPlan) (err error) {
	b, err := transitionBucket(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, b.Close()) }()
	r, err := verifyTransition(ctx, b, p)
	if err != nil {
		return err
	}
	keyBytes, err := base64.StdEncoding.DecodeString(os.Getenv("RHIZA_TRANSITION_SIGNING_KEY"))
	if err != nil {
		return errors.New("invalid transition signing key")
	}
	key, err := x509.ParsePKCS8PrivateKey(keyBytes)
	private, ok := key.(ed25519.PrivateKey)
	if err != nil || !ok {
		return errors.New("operator requires a PKCS8 Ed25519 key")
	}
	verify, err := transitionPublicKey()
	if err != nil || !private.Public().(ed25519.PublicKey).Equal(verify) {
		return errors.New("transition signing and verification keys do not match")
	}
	if err := withTransitionFiles(ctx, b, r, nil); err != nil {
		return fmt.Errorf("verify selected checkpoint: %w", err)
	}
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	data, err := json.Marshal(transitionApproval{Receipt: body, Signature: ed25519.Sign(private, approvalMessage(body))})
	if err != nil {
		return err
	}
	return b.Upload(ctx, transitionRoot(p.Operation)+"ready", bytes.NewReader(data), objstore.WithIfNotExists())
}

type transitionApproval struct {
	Receipt   []byte
	Signature []byte
}

func approvalMessage(body []byte) []byte {
	return append([]byte("rhiza/transition/approved/v1\x00"), body...)
}

func transitionPublicKey() (ed25519.PublicKey, error) {
	raw, err := base64.StdEncoding.DecodeString(os.Getenv("RHIZA_TRANSITION_VERIFY_KEY"))
	if err != nil {
		return nil, errors.New("invalid transition verification key")
	}
	key, err := x509.ParsePKIXPublicKey(raw)
	public, ok := key.(ed25519.PublicKey)
	if err != nil || !ok {
		return nil, errors.New("transition requires an Ed25519 verification key")
	}
	return public, nil
}

// FetchTransition imports the operator-selected checkpoint for one fresh
// target. Start serving only after every target succeeded. Keep sources offline.
func FetchTransition(ctx context.Context, operation string, c Config) (err error) {
	if !transitionID.MatchString(operation) || c.PreparedStartup != nil {
		return errors.New("invalid transition request")
	}
	b, err := transitionBucket(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, b.Close()) }()
	var approval transitionApproval
	data, err := transitionData(ctx, b, transitionRoot(operation)+"ready")
	if err != nil {
		return fmt.Errorf("transition is not approved: %w", err)
	}
	if err := json.Unmarshal(data, &approval, json.RejectUnknownMembers(true)); err != nil {
		return fmt.Errorf("decode operator approval: %w", err)
	}
	public, err := transitionPublicKey()
	if err != nil {
		return err
	}
	var r node.ModeVoterReceipt
	if !ed25519.Verify(public, approvalMessage(approval.Receipt), approval.Signature) || decodeTransitionReceipt(approval.Receipt, &r) != nil {
		return errors.New("invalid operator approval")
	}
	if r.Operation != operation || !transitionID.MatchString(r.PodUID) || r.Local == c.Local || (!c.Local && len(c.Members) < 3) {
		return errors.New("wrong transition target or operation")
	}
	return withTransitionFiles(ctx, b, r, func(files []materializer.CheckpointFile, cut node.ModeCut) error {
		return installModeTarget(ctx, c, files, cut)
	})
}

func withTransitionFiles(ctx context.Context, b objstore.Bucket, r node.ModeVoterReceipt, install func([]materializer.CheckpointFile, node.ModeCut) error) (err error) {
	dir, err := os.MkdirTemp("", "rhiza-import-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	for _, name := range transitionFiles {
		f, e := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return e
		}
		limit := int64(32 << 30)
		if name == "manifest" {
			limit = 4096
		}
		if e = errors.Join(transitionCopy(ctx, b, transitionRoot(r.Operation)+r.PodUID+"/checkpoint/"+name, f, limit), f.Close()); e != nil {
			return e
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "manifest"))
	if err != nil {
		return err
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != r.ManifestSHA256 {
		return errors.New("unapproved checkpoint manifest")
	}
	local, files, cut, err := node.ReadModeCheckpoint(ctx, dir)
	if err != nil {
		return err
	}
	if local != r.Local || cut.Tip != r.Tip || hex.EncodeToString(cut.Prefix[:]) != r.Prefix {
		return errors.New("unapproved checkpoint history")
	}
	if install == nil {
		return nil
	}
	return install(files, cut)
}
