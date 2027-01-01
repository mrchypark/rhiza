package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/mrchypark/rhiza/pkg/hainit"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func main() {
	if filepath.Base(os.Args[0]) == "rhiza-ha-init" || (len(os.Args) > 1 && hainit.IsInitCommand(os.Args[1])) {
		if err := hainit.Run(os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && (os.Args[1] == "transition" || os.Args[1] == "mode-controller") {
		runCommand := runTransition
		if os.Args[1] == "mode-controller" {
			runCommand = runModeController
		}
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		err := runCommand(ctx, os.Args[2:])
		cancel()
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Fatal(err)
		}
		return
	}
	namespace := flag.String("namespace", os.Getenv("POD_NAMESPACE"), "operator control namespace for leader election and the default watch")
	watchNamespaces := flag.String("watch-namespaces", os.Getenv("RHIZA_OPERATOR_WATCH_NAMESPACES"), "comma-separated managed cluster namespaces, or *; defaults to the control namespace")
	defaultConcurrency := 8
	if raw := os.Getenv("RHIZA_OPERATOR_CONCURRENCY"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			log.Fatalf("invalid RHIZA_OPERATOR_CONCURRENCY %q: %v", raw, err)
		}
		defaultConcurrency = parsed
	}
	concurrency := flag.Int("concurrency", defaultConcurrency, "concurrent cluster reconciliations per scan (1..256)")
	deleteNamespaces := flag.String("delete-namespaces", os.Getenv("RHIZA_OPERATOR_DELETE_NAMESPACES"), "legacy option; initialization does not delete Pods")
	poll := flag.Duration("poll-interval", 10*time.Second, "Kubernetes reconciliation poll interval")
	profile := flag.String("managed-runtime-profile", os.Getenv("RHIZA_MANAGED_RUNTIME_PROFILE"), "private runtime.json file selecting the managed SQL reference host")
	leaderElection := flag.Bool("leader-election", true, "use a namespace Lease for active-standby operation")
	leaseName := flag.String("lease-name", "rhiza-operator", "Lease name for leader election")
	identity := flag.String("identity", os.Getenv("POD_NAME"), "unique operator identity")
	healthListen := flag.String("health-listen", ":8081", "HTTP listen address for health and metrics")
	defaults := operator.DefaultOperatorTimeouts()
	httpTimeout := flag.Duration("http-timeout", defaults.HTTPTimeout, "HTTP client timeout for Kubernetes and operator calls")
	probeTimeout := flag.Duration("probe-timeout", defaults.ProbeTimeout, "per-voter recovery probe HTTP timeout")
	membershipTimeout := flag.Duration("membership-timeout", defaults.MembershipTimeout, "cluster membership RPC timeout")
	maxFenceTimeout := flag.Duration("max-fence-timeout", defaults.MaxFenceTimeout, "maximum fencing HTTP timeout")
	leaseDuration := flag.Duration("lease-duration", defaults.LeaseDuration, "leader election lease duration")
	renewDeadline := flag.Duration("renew-deadline", defaults.RenewDeadline, "leader election renew deadline")
	retryPeriod := flag.Duration("retry-period", defaults.RetryPeriod, "leader election retry period")
	replicaCheckWait := flag.Duration("replica-check-wait", defaults.ReplicaCheckWait, "replica scale check wait timeout")
	replicaCheckTTL := flag.Duration("replica-check-ttl", defaults.ReplicaCheckTTL, "replica scale check TTL")
	modePollInterval := flag.Duration("mode-poll-interval", defaults.ModePollInterval, "mode transition controller poll interval")
	quietWindowMinSeconds := flag.Int64("independent-quiet-window-min-seconds", defaults.IndependentQuietWindowMinSeconds, "minimum quiet window seconds for independent fencing attestation")
	attestationClockSkew := flag.Duration("attestation-clock-skew", defaults.AttestationClockSkew, "maximum allowed clock skew on fencing attestations")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected operator arguments")
	}
	if *poll <= 0 {
		log.Fatal("poll interval must be positive")
	}
	if err := operator.ConfigureReconcileConcurrency(*concurrency); err != nil {
		log.Fatal(err)
	}
	if err := operator.ConfigureOperatorTimeouts(operator.OperatorTimeouts{
		HTTPTimeout:                      *httpTimeout,
		ProbeTimeout:                     *probeTimeout,
		MembershipTimeout:                *membershipTimeout,
		MaxFenceTimeout:                  *maxFenceTimeout,
		LeaseDuration:                    *leaseDuration,
		RenewDeadline:                    *renewDeadline,
		RetryPeriod:                      *retryPeriod,
		ReplicaCheckWait:                 *replicaCheckWait,
		ReplicaCheckTTL:                  *replicaCheckTTL,
		ModePollInterval:                 *modePollInterval,
		IndependentQuietWindowMinSeconds: *quietWindowMinSeconds,
		AttestationClockSkew:             *attestationClockSkew,
	}); err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	options := runtimeOptions{LeaderElection: *leaderElection, LeaseName: *leaseName, Identity: *identity, HealthListen: *healthListen, WatchNamespaces: *watchNamespaces}
	if err := runConfigured(ctx, *namespace, *poll, *deleteNamespaces, options, *profile); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, namespace string, poll time.Duration, deleteNamespaces string, profilePaths ...string) error {
	return runConfigured(ctx, namespace, poll, deleteNamespaces, runtimeOptions{}, profilePaths...)
}

type runtimeOptions struct {
	WatchNamespaces string
	LeaderElection  bool
	LeaseName       string
	Identity        string
	HealthListen    string
}

func runConfigured(ctx context.Context, namespace string, poll time.Duration, deleteNamespaces string, options runtimeOptions, profilePaths ...string) error {
	if os.Getenv("RHIZA_AUTOMATIC_RECOVERY") == "true" {
		return fmt.Errorf("legacy automatic recovery is unavailable")
	}
	profilePath := os.Getenv("RHIZA_MANAGED_RUNTIME_PROFILE")
	if len(profilePaths) > 1 {
		return fmt.Errorf("multiple managed runtime profiles")
	}
	if len(profilePaths) == 1 {
		profilePath = profilePaths[0]
	}
	if options.WatchNamespaces != "" && profilePath != "" {
		return fmt.Errorf("watch namespaces requires cluster-local runtimeProfileRef, not an installed profile")
	}
	var profile operator.V1Alpha2RuntimeProfile
	if profilePath != "" {
		var err error
		profile, err = readManagedRuntimeProfile(profilePath)
		if err != nil {
			return err
		}
	}
	kube, err := operator.NewInCluster(namespace)
	if err != nil {
		return fmt.Errorf("configure Kubernetes client: %w", err)
	}
	namespaces, err := operator.ParseV1Alpha2WatchNamespaces(options.WatchNamespaces, kube.Namespace)
	if err != nil {
		return err
	}
	deleteScope := options.WatchNamespaces
	if profilePath != "" {
		deleteScope = kube.Namespace
	}
	if err := kube.ConfigureDeletion(deleteScope, kube.Namespace); err != nil {
		return fmt.Errorf("configure deletion scope: %w", err)
	}
	health := &operatorHealth{}
	if err := startOperatorHealth(ctx, options.HealthListen, health); err != nil {
		return fmt.Errorf("start operator health server: %w", err)
	}
	health.ready.Store(true)
	reconcile := func(ctx context.Context) error {
		if profilePath != "" {
			return operator.RunV1Alpha2ManagedInitialization(ctx, kube, poll, profile)
		}
		return operator.RunV1Alpha2NamespacedInitialization(ctx, kube, poll, namespaces)
	}
	if !options.LeaderElection {
		health.leader.Store(true)
		defer health.leader.Store(false)
		return reconcile(ctx)
	}
	identity := options.Identity
	if identity == "" {
		identity, err = os.Hostname()
		if err != nil || identity == "" {
			return fmt.Errorf("operator identity is required")
		}
	}
	leaseName := options.LeaseName
	if leaseName == "" {
		leaseName = "rhiza-operator"
	}
	return operator.RunLeaderElection(ctx, kube, identity, leaseName, func(ctx context.Context) error {
		health.leader.Store(true)
		defer health.leader.Store(false)
		return reconcile(ctx)
	})
}

func readManagedRuntimeProfile(path string) (operator.V1Alpha2RuntimeProfile, error) {
	f, err := os.Open(path)
	if err != nil {
		return operator.V1Alpha2RuntimeProfile{}, fmt.Errorf("cannot open private managed runtime profile")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0027 != 0 {
		return operator.V1Alpha2RuntimeProfile{}, fmt.Errorf("managed runtime profile must be a private regular file")
	}
	return operator.DecodeV1Alpha2RuntimeProfile(f)
}
