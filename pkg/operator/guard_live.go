package operator

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/pkg/network"
	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

const guardLiveBlueGreen = "LiveBlueGreen"

// The gateway acknowledges a *traffic* drain, never a storage fence. The
// existing transition CAS and authenticated archive seal remain mandatory.
// Pin the one mutable ConfigMap across the exchange. A restart can resume
// the same operation but must never overwrite another handoff.
func drainLiveGateway(ctx context.Context, k *Kubernetes, service, serviceUID, source, target, operation string) error {
	if !validNamespace(service) || serviceUID == "" || source == "" || target == "" || source == target || !validInitDigest(operation) {
		return fmt.Errorf("invalid live handoff identity")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	name := service + "-handoff"
	path := "/api/v1/namespaces/" + k.Namespace + "/configmaps/" + name
	var uid string
	for {
		var cm object
		if err := k.Get(ctx, path, &cm); err != nil {
			return fmt.Errorf("get live handoff: %w", err)
		}
		meta, data := asObject(cm["metadata"]), asObject(cm["data"])
		if cm["kind"] != "ConfigMap" || cm["apiVersion"] != "v1" || cm["immutable"] == true ||
			meta["namespace"] != k.Namespace || meta["name"] != name || meta["deletionTimestamp"] != nil ||
			str(meta["uid"]) == "" || uid != "" && meta["uid"] != uid || str(meta["resourceVersion"]) == "" ||
			data["serviceUID"] != serviceUID || data["sourceUID"] != source {
			return fmt.Errorf("live handoff binding mismatch")
		}
		first := uid == ""
		uid = str(meta["uid"])
		switch {
		case first && len(data) == 2:
			data["operation"], data["targetUID"], data["phase"] = operation, target, "drain"
			delete(meta, "managedFields")
			if err := k.Put(ctx, path, cm, nil); err != nil {
				return fmt.Errorf("request live drain: %w", err)
			}
			continue
		case data["operation"] != operation || data["targetUID"] != target || data["phase"] != "drain":
			return fmt.Errorf("another or invalid live handoff")
		case data["ack"] == operation && len(data) == 6:
			return nil
		case len(data) != 5:
			return fmt.Errorf("unexpected live handoff acknowledgement")
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for live drain: %w", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// flushLiveSourceArchive asks verified source voters (after write drain) to
// synchronously flush their object-store archive through their CertifiedTip,
// returning the HMAC-verified tip. A single responder suffices when it proves
// Quorum=true (linearizable ReadIndex); if a reserved transition forced the
// local-tip fallback (Quorum=false), a voter quorum of distinct responders is
// required and the maximum CertifiedTip across that quorum is returned so
// quorum intersection covers the highest committed Async slot.
func flushLiveSourceArchive(ctx context.Context, client *http.Client, pods []object, source V1Alpha2BeforeAckTarget, adminToken string) (uint64, error) {
	if client == nil || adminToken == "" || len(pods) == 0 {
		return 0, fmt.Errorf("live archive flush requires verified source pods and admin token")
	}
	expectedVoters := guardExpectedVoterIDs(source)
	quorum := len(expectedVoters)/2 + 1
	voterSet := make(map[opcontract.NodeID]bool, len(expectedVoters))
	for _, id := range expectedVoters {
		voterSet[id] = true
	}
	fallbackVoters := make(map[opcontract.NodeID]uint64, quorum)
	var fallbackMaxTip uint64
	var lastErr error
	for _, pod := range pods {
		if !guardProbeRunning(pod) {
			continue
		}
		podIP := str(nested(pod, "status", "podIP"))
		nodeID, err := opcontract.ManagedNodeID(str(nested(pod, "metadata", "uid")))
		if err != nil || podIP == "" {
			continue
		}
		var nonce [32]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return 0, err
		}
		challenge := hex.EncodeToString(nonce[:])
		callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		port := podRecoveryProbePort(pod)
		endpoint := "http://" + net.JoinHostPort(podIP, strconv.Itoa(port)) + "/recovery/probe?nonce=" + url.QueryEscape(challenge) + "&flush=1"
		req, err := http.NewRequestWithContext(callCtx, http.MethodGet, endpoint, nil)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		req.Header.Set("Authorization", "Bearer "+adminToken)
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		var probe network.RecoveryProbe
		decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(&probe)
		_ = resp.Body.Close()
		cancel()
		if resp.StatusCode != http.StatusOK || decodeErr != nil {
			lastErr = fmt.Errorf("source pod %s flush probe status=%d err=%v", nodeID, resp.StatusCode, decodeErr)
			continue
		}
		if !network.VerifyRecoveryProbe(probe, challenge, adminToken) ||
			probe.Status.ClusterID != string(source.Bootstrap.ClusterID) ||
			probe.Status.NodeID != string(nodeID) ||
			!probe.Status.Ready || probe.Status.CertifiedTip == 0 {
			lastErr = fmt.Errorf("source pod %s flush probe failed verification", nodeID)
			continue
		}
		if probe.Status.Quorum {
			return probe.Status.CertifiedTip, nil
		}
		if voterSet[opcontract.NodeID(nodeID)] {
			fallbackVoters[opcontract.NodeID(nodeID)] = probe.Status.CertifiedTip
			if probe.Status.CertifiedTip > fallbackMaxTip {
				fallbackMaxTip = probe.Status.CertifiedTip
			}
			if len(fallbackVoters) >= quorum {
				return fallbackMaxTip, nil
			}
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no running source pod available for live archive flush (fallback voters=%d/%d)", len(fallbackVoters), quorum)
	}
	return 0, lastErr
}

// hasLiveHandoffConfigMap reports whether an external handoff-gateway
// ConfigMap (<service>-handoff) exists in the operator's namespace. When
// absent (404), LiveBlueGreen uses embedded pod-native /recovery/drain and
// /recovery/handoff directly on the Blue application pods.
func hasLiveHandoffConfigMap(ctx context.Context, k *Kubernetes, service string) (bool, error) {
	if !validNamespace(service) {
		return false, fmt.Errorf("invalid live handoff service name")
	}
	var cm object
	path := "/api/v1/namespaces/" + k.Namespace + "/configmaps/" + service + "-handoff"
	if err := k.Get(ctx, path, &cm); err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			return false, nil
		}
		return false, fmt.Errorf("check live handoff ConfigMap: %w", err)
	}
	return true, nil
}

// drainLiveSourcePods asks all running verified source Blue pods in parallel
// to drain in-flight HTTP writes via POST /recovery/drain (authenticated with
// AdminToken). Every running source pod must confirm drained=true before the
// operator proceeds to seal the source archive.
func drainLiveSourcePods(ctx context.Context, client *http.Client, pods []object, adminToken, operation, targetUID string) error {
	if client == nil || adminToken == "" || !validInitDigest(operation) || targetUID == "" {
		return fmt.Errorf("embedded live drain requires verified source pods, admin token, operation, and target UID")
	}
	type targetPod struct {
		endpoint string
		name     string
	}
	var targets []targetPod
	for _, pod := range pods {
		if !guardProbeRunning(pod) {
			continue
		}
		podIP := str(nested(pod, "status", "podIP"))
		if podIP == "" {
			continue
		}
		port := podRecoveryProbePort(pod)
		targets = append(targets, targetPod{
			endpoint: "http://" + net.JoinHostPort(podIP, strconv.Itoa(port)) + "/recovery/drain",
			name:     str(nested(pod, "metadata", "name")),
		})
	}
	if len(targets) == 0 {
		return fmt.Errorf("no running source pod available for embedded live drain")
	}
	payload, err := json.Marshal(struct {
		Operation string `json:"operation"`
		TargetUID string `json:"targetUID"`
	}{
		Operation: operation,
		TargetUID: targetUID,
	})
	if err != nil {
		return err
	}
	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	for i, tp := range targets {
		wg.Add(1)
		go func(idx int, t targetPod) {
			defer wg.Done()
			callCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(callCtx, http.MethodPost, t.endpoint, bytes.NewReader(payload))
			if err != nil {
				errs[idx] = fmt.Errorf("drain %s: %w", t.name, err)
				return
			}
			req.Header.Set("Authorization", "Bearer "+adminToken)
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				errs[idx] = fmt.Errorf("drain %s: %w", t.name, err)
				return
			}
			var out struct {
				Drained   bool   `json:"drained"`
				Operation string `json:"operation"`
				Phase     string `json:"phase"`
			}
			decErr := json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(&out)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK || decErr != nil || !out.Drained || out.Operation != operation || (out.Phase != "drained" && out.Phase != "green") {
				errs[idx] = fmt.Errorf("drain %s failed: status=%d drained=%v phase=%q err=%v", t.name, resp.StatusCode, out.Drained, out.Phase, decErr)
			}
		}(i, tp)
	}
	wg.Wait()
	if joined := errors.Join(errs...); joined != nil {
		// Best-effort abort on all target pods (including any that timed out
		// while still draining) so a partial drain never leaves live Blue pods
		// stuck in draining/drained phase before archive seal.
		abortEndpoints := make([]string, len(targets))
		for i, tp := range targets {
			abortEndpoints[i] = strings.TrimSuffix(tp.endpoint, "/recovery/drain") + "/recovery/drain-abort"
		}
		postLiveDrainAbort(context.Background(), client, abortEndpoints, adminToken, payload)
		return joined
	}
	return nil
}

// abortLiveSourcePodsDrain best-effort posts /recovery/drain-abort to all
// running verified source pods so a pre-seal failure after drainLiveSourcePods
// never leaves live Blue pods stuck holding client writes.
func abortLiveSourcePodsDrain(ctx context.Context, client *http.Client, pods []object, adminToken, operation, targetUID string) {
	if client == nil || adminToken == "" || !validInitDigest(operation) || targetUID == "" {
		return
	}
	var endpoints []string
	for _, pod := range pods {
		if !guardProbeRunning(pod) {
			continue
		}
		podIP := str(nested(pod, "status", "podIP"))
		if podIP == "" {
			continue
		}
		port := podRecoveryProbePort(pod)
		endpoints = append(endpoints, "http://"+net.JoinHostPort(podIP, strconv.Itoa(port))+"/recovery/drain-abort")
	}
	if len(endpoints) == 0 {
		return
	}
	payload, err := json.Marshal(struct {
		Operation string `json:"operation"`
		TargetUID string `json:"targetUID"`
	}{
		Operation: operation,
		TargetUID: targetUID,
	})
	if err != nil {
		return
	}
	postLiveDrainAbort(ctx, client, endpoints, adminToken, payload)
}

func postLiveDrainAbort(ctx context.Context, client *http.Client, endpoints []string, adminToken string, payload []byte) {
	var abortWG sync.WaitGroup
	for _, ep := range endpoints {
		abortWG.Add(1)
		go func(endpoint string) {
			defer abortWG.Done()
			abortCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(abortCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
			if err != nil {
				return
			}
			req.Header.Set("Authorization", "Bearer "+adminToken)
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
				_ = resp.Body.Close()
			}
		}(ep)
	}
	abortWG.Wait()
}

// notifyLiveSourcePodsHandoff pushes verified Ready Green pod endpoints to all
// running Blue source pods in parallel before Service cutover so Blue pods
// immediately forward queued writes and late-arriving requests to Green.
// Returns an error if any running source pod fails to acknowledge handoff so
// the reconcile can retry before committing the Service selector change.
func notifyLiveSourcePodsHandoff(ctx context.Context, client *http.Client, sourcePods, targetPods []object, adminToken, operation, targetUID string) error {
	if client == nil || adminToken == "" || !validInitDigest(operation) || targetUID == "" {
		return fmt.Errorf("live handoff notification requires client, admin token, operation, and target UID")
	}
	var greenAddrs []string
	for _, pod := range targetPods {
		if !guardProbeRunning(pod) {
			continue
		}
		podIP := str(nested(pod, "status", "podIP"))
		if podIP == "" {
			continue
		}
		greenAddrs = append(greenAddrs, net.JoinHostPort(podIP, strconv.Itoa(podRecoveryProbePort(pod))))
	}
	if len(greenAddrs) == 0 {
		return fmt.Errorf("no running Green target pod available for live handoff notification")
	}
	type sourceTarget struct {
		endpoint string
		name     string
	}
	var sources []sourceTarget
	for _, pod := range sourcePods {
		if !guardProbeRunning(pod) {
			continue
		}
		podIP := str(nested(pod, "status", "podIP"))
		if podIP == "" {
			continue
		}
		sources = append(sources, sourceTarget{
			endpoint: "http://" + net.JoinHostPort(podIP, strconv.Itoa(podRecoveryProbePort(pod))) + "/recovery/handoff",
			name:     str(nested(pod, "metadata", "name")),
		})
	}
	if len(sources) == 0 {
		return nil
	}
	payload, err := json.Marshal(struct {
		Operation string   `json:"operation"`
		TargetUID string   `json:"targetUID"`
		Targets   []string `json:"targets"`
	}{
		Operation: operation,
		TargetUID: targetUID,
		Targets:   greenAddrs,
	})
	if err != nil {
		return err
	}
	errs := make([]error, len(sources))
	var wg sync.WaitGroup
	for i, src := range sources {
		wg.Add(1)
		go func(idx int, s sourceTarget) {
			defer wg.Done()
			callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(callCtx, http.MethodPost, s.endpoint, bytes.NewReader(payload))
			if err != nil {
				errs[idx] = fmt.Errorf("handoff notify %s: %w", s.name, err)
				return
			}
			req.Header.Set("Authorization", "Bearer "+adminToken)
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				log.Printf("guard_live_handoff_notify pod=%s err=%v", s.name, err)
				errs[idx] = fmt.Errorf("handoff notify %s: %w", s.name, err)
				return
			}
			var out struct {
				HandedOff bool `json:"handedOff"`
			}
			decErr := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&out)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK || decErr != nil || !out.HandedOff {
				log.Printf("guard_live_handoff_notify pod=%s status=%d handedOff=%v err=%v", s.name, resp.StatusCode, out.HandedOff, decErr)
				errs[idx] = fmt.Errorf("handoff notify %s failed: status=%d handedOff=%v err=%v", s.name, resp.StatusCode, out.HandedOff, decErr)
			}
		}(i, src)
	}
	wg.Wait()
	return errors.Join(errs...)
}
