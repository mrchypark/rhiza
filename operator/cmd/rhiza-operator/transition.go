package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func runTransition(ctx context.Context, args []string) error {
	if len(args) != 0 {
		return errors.New("usage: rhiza-operator transition")
	}
	ns := os.Getenv("POD_NAMESPACE")
	if ns == "" {
		return errors.New("transition requires POD_NAMESPACE")
	}
	f, err := os.Open("/plan/plan.json")
	if err != nil {
		return fmt.Errorf("open transition plan: %w", err)
	}
	defer f.Close()
	kube, err := operator.NewInCluster(ns)
	if err != nil {
		return err
	}
	return finalizeTransitionJob(ctx, f, kube, rhiza.FinalizeTransition)
}

func finalizeTransitionJob(ctx context.Context, r io.Reader, kube *operator.Kubernetes, finalize func(context.Context, rhiza.TransitionPlan) error) error {
	// Require an explicit mode; a missing Local must not silently select HA.
	var input struct {
		Operation string                   `json:"operation"`
		ClusterID string                   `json:"clusterID"`
		Local     *bool                    `json:"local"`
		Sources   []rhiza.TransitionSource `json:"sources"`
	}
	const maxPlan = 1 << 20
	data, err := io.ReadAll(io.LimitReader(r, maxPlan+1))
	if err != nil || len(data) > maxPlan || json.Unmarshal(data, &input, json.RejectUnknownMembers(true)) != nil ||
		strings.TrimSpace(input.Operation) == "" || strings.TrimSpace(input.ClusterID) == "" || input.Local == nil ||
		len(input.Sources) == 0 || *input.Local && len(input.Sources) != 1 {
		return errors.New("invalid transition plan")
	}
	pods, uids, nodes := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, s := range input.Sources {
		if strings.TrimSpace(s.PodUID) == "" || strings.TrimSpace(s.NodeID) == "" || pods[s.Pod] || uids[s.PodUID] || nodes[s.NodeID] {
			return errors.New("invalid or duplicate transition source")
		}
		pods[s.Pod], uids[s.PodUID], nodes[s.NodeID] = true, true, true
	}
	for i, s := range input.Sources {
		if err := operator.VerifyTransitionPod(ctx, kube, s.Pod, s.PodUID); err != nil {
			return fmt.Errorf("transition source %d: %w", i, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return finalize(ctx, rhiza.TransitionPlan{Operation: input.Operation, ClusterID: input.ClusterID, Local: *input.Local, Sources: input.Sources})
}
