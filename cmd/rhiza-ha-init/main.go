package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/mrchypark/rhiza/internal/hainit"
	"github.com/mrchypark/rhiza/pkg/managedbootstrap"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func ensureWritableTempDir(fallbackParent string) {
	hainit.EnsureWritableTempDir(fallbackParent)
}

func run(args []string) error {
	if len(args) > 0 && args[0] == "serve-managed-sql" {
		hainit.EnsureWritableTempDir(operator.V1Alpha2BootstrapDataDir)
		return runServe(args[1:])
	}
	return hainit.Run(args)
}

func runServe(args []string) error {
	flags := flag.NewFlagSet("serve-managed-sql", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	profilePath := flags.String("runtime-profile", operator.V1Alpha2ManagedRuntimeProfilePath, "")
	listen := flags.String("listen", "127.0.0.1:8080", "")
	identity := flags.String("identity-file", operator.V1Alpha2BootstrapIdentityPath, "")
	handoff := flags.String("handoff-file", operator.V1Alpha2BootstrapHandoffPath, "")
	repairHandoff := flags.String("repair-handoff-file", repairHandoffPath, "")
	tlsCert := flags.String("tls-cert-file", "", "")
	tlsKey := flags.String("tls-key-file", "", "")
	clientCA := flags.String("tls-client-ca-file", "", "")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return errors.New("invalid serve-managed-sql arguments")
	}
	tlsPaths := managedTLSPaths{CertFile: *tlsCert, KeyFile: *tlsKey, ClientCAFile: *clientCA}
	if err := validateManagedTLSPaths(tlsPaths); err != nil {
		return err
	}
	host, port, err := net.SplitHostPort(*listen)
	portNum, portErr := strconv.Atoi(port)
	if err != nil || net.ParseIP(host) == nil || portErr != nil || portNum < 1 || portNum > 65535 {
		return errors.New("invalid managed SQL listen address")
	}
	ref := operator.V1Alpha2ClusterRef{Name: os.Getenv("RHIZA_CLUSTER_NAME"), Namespace: os.Getenv("POD_NAMESPACE"), UID: os.Getenv("RHIZA_CLUSTER_UID")}
	pod, podUID := os.Getenv("POD_NAME"), os.Getenv("POD_UID")
	if ref.Name == "" || ref.Namespace == "" || ref.UID == "" || pod == "" || podUID == "" {
		return errors.New("managed execution identity required")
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
	kube, err := operator.NewInCluster(ref.Namespace)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, cleanup, err := managedbootstrap.LoadConfig(ctx, managedbootstrap.ConfigRequest{Kube: kube, Ref: ref, PodName: pod, PodUID: podUID, IdentityPath: *identity, BootstrapPath: *handoff, RepairPath: *repairHandoff, Profile: profile})
	if err != nil {
		return err
	}
	return errors.Join(serveManagedWithTLS(ctx, cfg, *listen, tlsPaths), cleanup())
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
