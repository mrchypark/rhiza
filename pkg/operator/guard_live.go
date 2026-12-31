package operator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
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

// flushLiveSourceArchive asks a live verified source voter (after write drain)
// to synchronously flush its object-store archive through its linearizable
// ConsensusTip, returning the HMAC-verified CertifiedTip. Used on Async
// clusters so planned LiveBlueGreen never loses unarchived ACKs on seal.
func flushLiveSourceArchive(ctx context.Context, client *http.Client, pods []object, source V1Alpha2BeforeAckTarget, adminToken string) (uint64, error) {
	if client == nil || adminToken == "" || len(pods) == 0 {
		return 0, fmt.Errorf("live archive flush requires verified source pods and admin token")
	}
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
			!probe.Status.Ready || !probe.Status.Quorum || probe.Status.CertifiedTip == 0 {
			lastErr = fmt.Errorf("source pod %s flush probe failed verification", nodeID)
			continue
		}
		return probe.Status.CertifiedTip, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no running source pod available for live archive flush")
	}
	return 0, lastErr
}
