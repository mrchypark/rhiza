package hainit

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedbootstrap"
	"github.com/mrchypark/rhiza/pkg/operator"
)

// IsInitCommand reports whether cmd is a managed Pod init/readiness subcommand
// served by the multi-call rhiza-operator / rhiza-ha-init binary.
func IsInitCommand(cmd string) bool {
	switch cmd {
	case "prepare-pvc", "await-pvc", "check-ready", "await-bootstrap-plan", "prepare-identity":
		return true
	default:
		return false
	}
}

// Run executes a managed Pod init/readiness command. It returns an error when
// the command fails or is not a valid init command.
func Run(args []string) error {
	if len(args) == 1 && args[0] == "prepare-pvc" {
		return PreparePVC("/data/rhiza", "/dev/termination-log")
	}
	if len(args) == 1 && args[0] == "await-pvc" {
		return AwaitPVC("/data/rhiza", "/roster/roster.json", "/handoff/config.json")
	}
	EnsureWritableTempDir(operator.V1Alpha2BootstrapDataDir)
	if len(args) > 0 && args[0] == "check-ready" {
		return runCheckReady(args[1:])
	}
	if len(args) > 0 && args[0] == "await-bootstrap-plan" {
		return runAwait(args[1:])
	}
	if len(args) == 0 || args[0] != "prepare-identity" {
		return errors.New("expected prepare-identity command")
	}
	flags := flag.NewFlagSet("prepare-identity", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	crUID := flags.String("cr-uid", "", "")
	generation := flags.Int64("generation", -1, "")
	podUID := flags.String("pod-uid", "", "")
	persistent := flags.Bool("managed-pvc", false, "")
	checkPin := flags.Bool("verify-guard-pin-access", false, "")
	namespace := flags.String("namespace", "", "")
	crName := flags.String("cr-name", "", "")
	podName := flags.String("pod-name", "", "")
	identityPath := flags.String("identity-file", operator.V1Alpha2BootstrapIdentityPath, "")
	messagePath := flags.String("termination-message", "/dev/termination-log", "")
	if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 {
		return errors.New("invalid prepare-identity arguments")
	}
	cluster, err := types.ManagedClusterID(*crUID, *generation)
	if err != nil {
		return err
	}
	if *checkPin {
		ref := operator.V1Alpha2ClusterRef{Namespace: os.Getenv("POD_NAMESPACE"), Name: os.Getenv("RHIZA_CLUSTER_NAME"), UID: *crUID}
		if *persistent || *generation != 0 {
			return errors.New("invalid guarded replacement")
		}
		kube, err := operator.NewInCluster(ref.Namespace)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := operator.VerifyGuardPinAccess(ctx, kube, ref); err != nil {
			return err
		}
	}
	if *identityPath == "" || *messagePath == "" || *identityPath == *messagePath {
		return errors.New("distinct identity and termination paths required")
	}
	var registration managedbootstrap.PVCRegistration
	uid := *podUID
	if *persistent {
		if *namespace == "" || *crName == "" || *podName == "" || *podUID == "" || *generation != 0 {
			return errors.New("managed PVC requires an exact live Pod and cluster reference")
		}
		kube, err := operator.NewInCluster(*namespace)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		ref := operator.V1Alpha2ClusterRef{Name: *crName, Namespace: *namespace, UID: *crUID}
		registration, *identityPath, err = managedbootstrap.PreparePVCRegistration(ctx, kube, ref, *podName, *podUID, *identityPath)
		if err != nil {
			return err
		}
		uid = registration.RegistrationUID
	}
	node, err := types.ManagedNodeID(uid)
	if err != nil {
		return err
	}
	token, err := PrepareIdentityFile(*identityPath, string(cluster), string(node))
	if err != nil {
		return err
	}
	public := rhiza.PeerPublicKey(string(cluster), string(node), token)
	report, err := json.Marshal(struct {
		Version         int             `json:"version"`
		PublicKey       rhiza.PublicKey `json:"publicKey"`
		RegistrationUID string          `json:"registrationUID,omitempty"`
		ClaimUID        string          `json:"claimUID,omitempty"`
	}{1, public, registration.RegistrationUID, registration.ClaimUID})
	if err != nil || len(report) > 512 {
		return errors.New("invalid public identity report")
	}
	identityInfo, err := os.Stat(*identityPath)
	if err != nil {
		return err
	}
	messageInfo, err := os.Stat(*messagePath)
	if err == nil && os.SameFile(identityInfo, messageInfo) {
		return errors.New("termination message aliases identity file")
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(*messagePath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open termination message: %w", err)
	}
	_, writeErr := f.Write(report)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	return errors.Join(writeErr, f.Close())
}

// EnsureWritableTempDir sets TMPDIR to fallbackParent/.tmp when the default
// temp directory is not writable.
func EnsureWritableTempDir(fallbackParent string) {
	if probe, err := os.MkdirTemp("", "rhiza-tmp-probe-*"); err == nil {
		_ = os.RemoveAll(probe)
		return
	}
	if fallbackParent == "" {
		return
	}
	dir := filepath.Join(fallbackParent, ".tmp")
	if os.MkdirAll(dir, 0o700) == nil {
		_ = os.Setenv("TMPDIR", dir)
	}
}

func runCheckReady(args []string) error {
	flags := flag.NewFlagSet("check-ready", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	profilePath := flags.String("runtime-profile", operator.V1Alpha2ManagedRuntimeProfilePath, "")
	listen := flags.String("listen", "http://127.0.0.1:8080/readyz", "")
	tlsCert := flags.String("tls-cert-file", "", "")
	tlsKey := flags.String("tls-key-file", "", "")
	caFile := flags.String("tls-ca-file", "", "")
	serverName := flags.String("tls-server-name", "127.0.0.1", "")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return errors.New("invalid check-ready arguments")
	}
	f, err := os.Open(*profilePath)
	if err != nil {
		return errors.New("managed profile unavailable")
	}
	profile, err := operator.DecodeV1Alpha2RuntimeProfile(f)
	err = errors.Join(err, f.Close())
	if err != nil {
		return errors.New("invalid managed profile")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	client, err := ManagedReadyClient(ManagedTLSPaths{CertFile: *tlsCert, KeyFile: *tlsKey, ClientCAFile: *caFile}, *caFile, *serverName)
	if err != nil {
		return err
	}
	return CheckReady(ctx, client, *listen, profile.Storage.AdminToken)
}

func runAwait(args []string) error {
	flags := flag.NewFlagSet("await-bootstrap-plan", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	uid := flags.String("cr-uid", "", "")
	generation := flags.Int64("generation", -1, "")
	podUID := flags.String("pod-uid", "", "")
	ns := flags.String("namespace", os.Getenv("POD_NAMESPACE"), "")
	name := flags.String("cluster-name", os.Getenv("RHIZA_CLUSTER_NAME"), "")
	pod := flags.String("pod-name", os.Getenv("POD_NAME"), "")
	identity := flags.String("identity-file", operator.V1Alpha2BootstrapIdentityPath, "")
	output := flags.String("handoff-file", "/var/lib/rhiza/bootstrap.json", "")
	repairOutput := flags.String("repair-handoff-file", managedbootstrap.RepairHandoffPath, "")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *ns == "" || *name == "" || *pod == "" || *identity == "" || *output == "" || filepath.Clean(*identity) == filepath.Clean(*output) {
		return errors.New("invalid await-bootstrap-plan arguments")
	}
	kube, err := operator.NewInCluster(*ns)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	return managedbootstrap.AwaitBootstrapWithRepair(ctx, kube, operator.V1Alpha2ClusterRef{Name: *name, Namespace: *ns, UID: *uid}, *generation, *pod, *podUID, *identity, *output, *repairOutput)
}
