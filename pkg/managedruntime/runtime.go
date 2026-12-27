// Package managedruntime runs the managed HA host inside the application
// process. The application keeps its own image, command and listener; this
// package owns engine startup and the background replacement loop.
package managedruntime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/managedbootstrap"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/operator"
)

// RuntimeRequest carries the verified managed identity needed to open one
// in-process host. No HTTP listener is created; the managed profile must still
// satisfy the existing peer and administrative authentication requirements.
type RuntimeRequest struct {
	Kube                                    *operator.Kubernetes
	Ref                                     operator.V1Alpha2ClusterRef
	PodName, PodUID                         string
	IdentityPath, BootstrapPath, RepairPath string
	Profile                                 operator.V1Alpha2RuntimeProfile
}

// Runtime owns an open managed Host and its replacement loop.
type Runtime struct {
	host      *managedsql.Host
	cancel    context.CancelFunc
	cleanup   func() error
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

// Open loads managed configuration and opens the host. Only ordinary hosts
// reconcile replacements; guarded writers require their original membership.
func Open(ctx context.Context, req RuntimeRequest) (*Runtime, error) {
	if err := validate(req); err != nil {
		return nil, err
	}
	cfg, cleanup, err := managedbootstrap.LoadConfig(ctx, managedbootstrap.ConfigRequest{
		Kube:          req.Kube,
		Ref:           req.Ref,
		PodName:       req.PodName,
		PodUID:        req.PodUID,
		IdentityPath:  req.IdentityPath,
		BootstrapPath: req.BootstrapPath,
		RepairPath:    req.RepairPath,
		Profile:       req.Profile,
	})
	if err != nil {
		return nil, err
	}
	host, err := managedsql.Open(ctx, cfg)
	if err != nil {
		if host != nil {
			err = errors.Join(err, host.Close())
		}
		if cleanup != nil {
			return nil, errors.Join(err, cleanup())
		}
		return nil, err
	}
	loopCtx, cancel := context.WithCancel(ctx)
	rt := &Runtime{host: host, cancel: cancel, cleanup: cleanup, done: make(chan struct{})}
	go func() {
		defer close(rt.done)
		RunReplacementLoop(loopCtx, host, cfg)
	}()
	return rt, nil
}

// Host returns the in-process engine for SQL, KV and Graph requests.
func (r *Runtime) Host() *managedsql.Host { return r.host }

// Close stops the replacement loop before closing the host and cleaning up
// owned local state. It is safe to call after the parent context was cancelled.
func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		r.cancel()
		<-r.done
		if r.host != nil {
			r.closeErr = r.host.Close()
		}
		if r.cleanup != nil {
			r.closeErr = errors.Join(r.closeErr, r.cleanup())
		}
	})
	return r.closeErr
}

func validate(req RuntimeRequest) error {
	if req.Kube == nil || req.Ref.Name == "" || req.Ref.Namespace == "" || req.Ref.UID == "" {
		return errors.New("managed cluster identity required")
	}
	if req.PodName == "" || req.PodUID == "" {
		return errors.New("managed pod identity required")
	}
	if req.IdentityPath == "" || req.BootstrapPath == "" || req.RepairPath == "" {
		return errors.New("managed bootstrap paths required")
	}
	return nil
}

// OpenFromEnvironment reads the identity injected by the operator into every
// managed Pod and opens the in-process runtime. Missing values fail closed.
func OpenFromEnvironment(ctx context.Context) (*Runtime, error) {
	req, err := requestFromEnvironment()
	if err != nil {
		return nil, err
	}
	return Open(ctx, req)
}

func requestFromEnvironment() (RuntimeRequest, error) {
	ref := operator.V1Alpha2ClusterRef{
		Name:      os.Getenv("RHIZA_CLUSTER_NAME"),
		Namespace: os.Getenv("POD_NAMESPACE"),
		UID:       os.Getenv("RHIZA_CLUSTER_UID"),
	}
	pod, podUID := os.Getenv("POD_NAME"), os.Getenv("POD_UID")
	if ref.Name == "" || ref.Namespace == "" || ref.UID == "" || pod == "" || podUID == "" {
		return RuntimeRequest{}, errors.New("managed execution identity required")
	}
	f, err := os.Open(operator.V1Alpha2ManagedRuntimeProfilePath)
	if err != nil {
		return RuntimeRequest{}, errors.New("managed profile unavailable")
	}
	profile, err := operator.DecodeV1Alpha2RuntimeProfile(f)
	err = errors.Join(err, f.Close())
	if err != nil {
		return RuntimeRequest{}, errors.New("invalid managed profile")
	}
	kube, err := operator.NewInCluster(ref.Namespace)
	if err != nil {
		return RuntimeRequest{}, err
	}
	return RuntimeRequest{
		Kube:          kube,
		Ref:           ref,
		PodName:       pod,
		PodUID:        podUID,
		IdentityPath:  operator.V1Alpha2BootstrapIdentityPath,
		BootstrapPath: operator.V1Alpha2BootstrapHandoffPath,
		RepairPath:    managedbootstrap.RepairHandoffPath,
		Profile:       profile,
	}, nil
}

var (
	replacementAttemptTimeout = 3 * time.Minute
	replacementBaseDelay      = 2 * time.Second
	replacementMaxBackoff     = 15 * time.Second
)

func replacementRetryDelay(consecutiveFailures int) time.Duration {
	delay := replacementBaseDelay
	for i := 1; i < consecutiveFailures && delay < replacementMaxBackoff; i++ {
		delay *= 2
		if delay > replacementMaxBackoff {
			delay = replacementMaxBackoff
		}
	}
	return delay
}

// RunReplacementLoop reconciles managed membership until ctx is cancelled.
// The caller must wait for it to return before closing host.
func RunReplacementLoop(ctx context.Context, host *managedsql.Host, cfg managedsql.Config) {
	if host == nil {
		return
	}
	ctx = localtesthooks.WithManagedControlLoop(ctx)
	reconcile := func(ctx context.Context) (string, error) {
		return reconcileReplacement(ctx, host, cfg)
	}
	logLabel := "managed replacement"
	last := ""
	consecutiveFailures := 0
	for {
		if ctx.Err() != nil {
			return
		}
		attempt, cancel := context.WithTimeout(ctx, replacementAttemptTimeout)
		stage, err := reconcile(attempt)
		cancel()
		outcome := stage + ":ok"
		if err != nil {
			outcome = fmt.Sprintf("%s:%T", stage, err)
			consecutiveFailures++
		} else {
			consecutiveFailures = 0
		}
		if outcome != last && ctx.Err() == nil {
			// Only fixed stage and error type are logged, never SDK/profile content.
			log.Printf("%s %s", logLabel, outcome)
			last = outcome
		}
		wait := replacementRetryDelay(consecutiveFailures) + time.Duration(rand.IntN(1000))*time.Millisecond
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func reconcileReplacement(ctx context.Context, host *managedsql.Host, cfg managedsql.Config) (string, error) {
	stage, err := host.ReconcileExternalReplicas(ctx)
	if err != nil || stage != "disabled" && stage != "idle" && stage != "ordinary-repair" {
		return stage, err
	}
	a, err := operator.LoadV1Alpha2Admission(ctx, cfg.Store, cfg.Ref)
	if err != nil {
		return "authority", err
	}
	if r, ok := a.Repair(); ok && r.State == "Closed" {
		plan, err := host.PlanVoterReplacement(ctx, operator.V1Alpha2RepairPodRequest{}, nil)
		if err != nil {
			return "closed-candidate-blocked", err
		}
		if plan == nil {
			return "idle", nil
		}
		stage := "closed-remove"
		if r.PreparedHandoff != nil {
			stage = "closed-learner-add"
		}
		return stage, host.ReplaceVoter(ctx, *plan)
	}
	_, port, err := net.SplitHostPort(cfg.Runtime.PeerAddr)
	if err != nil {
		return "discovery", err
	}
	peerPort, err := strconv.Atoi(port)
	if err != nil {
		return "discovery", err
	}
	pods, err := operator.ObserveV1Alpha2ManagedPods(ctx, cfg.Store, cfg.Ref, peerPort)
	if err != nil {
		return "discovery", err
	}
	present := make([]types.NodeID, 0, len(pods))
	for _, pod := range pods {
		present = append(present, pod.Member.NodeID)
	}
	for _, pod := range pods {
		if !pod.Candidate {
			continue
		}
		plan, err := host.PlanVoterReplacement(ctx, pod.Member, present)
		if err != nil {
			return "plan", err
		}
		if plan != nil {
			return "replace", host.ReplaceVoter(ctx, *plan)
		}
	}
	return "idle", nil
}
