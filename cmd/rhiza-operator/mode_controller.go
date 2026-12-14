package main

import (
	"context"
	"errors"
	"os"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func runModeController(ctx context.Context, args []string) error {
	ns := os.Getenv("POD_NAMESPACE")
	if ns == "" || len(args) > 1 || len(args) == 1 && args[0] == "" {
		return errors.New("usage: set POD_NAMESPACE and run rhiza-operator mode-controller [name]")
	}
	for _, v := range []string{"BUCKET", "VERIFY_KEY", "SIGNING_KEY"} {
		if os.Getenv("RHIZA_TRANSITION_"+v) == "" {
			return errors.New("missing mode controller transfer or signing configuration")
		}
	}
	k, err := operator.NewInCluster(ns)
	if err != nil {
		return err
	}
	name := ""
	if len(args) == 1 {
		name = args[0]
	}
	return operator.RunModeController(ctx, k, name, finalizeMode)
}

func finalizeMode(ctx context.Context, cluster string, w operator.WorkloadTransition) error {
	plan := rhiza.TransitionPlan{Operation: w.Operation, ClusterID: cluster, Local: w.Kind == "Deployment"}
	for _, p := range w.Pods {
		plan.Sources = append(plan.Sources, rhiza.TransitionSource{Pod: p.Pod, PodUID: p.PodUID, NodeID: p.NodeID})
	}
	return rhiza.FinalizeTransition(ctx, plan)
}
