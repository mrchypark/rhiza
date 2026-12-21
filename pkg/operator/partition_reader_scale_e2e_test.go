//go:build partition_scale_e2e

package operator

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

type probeMetrics struct {
	Mode               string  `json:"mode"`
	Partition          string  `json:"partition,omitempty"`
	Table              string  `json:"table,omitempty"`
	Kind               string  `json:"kind,omitempty"`
	RequestsTotal      uint64  `json:"requests_total,omitempty"`
	BytesSentTotal     uint64  `json:"bytes_sent_total,omitempty"`
	SyncsTotal         uint64  `json:"syncs_total,omitempty"`
	SyncErrorsTotal    uint64  `json:"sync_errors_total,omitempty"`
	BytesReceivedTotal uint64  `json:"bytes_received_total,omitempty"`
	RSSBytes           uint64  `json:"rss_bytes"`
	CPUSeconds         float64 `json:"cpu_seconds"`
}

type phaseReport struct {
	Phase                  string         `json:"phase"`
	DesiredReaders         int32          `json:"desired_readers"`
	ReadyReaders           int            `json:"ready_readers"`
	WindowSeconds          float64        `json:"window_seconds"`
	VoterReplicas          int32          `json:"voter_replicas"`
	VoterReadyReplicas     int32          `json:"voter_ready_replicas"`
	VoterPodUIDs           []string       `json:"voter_pod_uids"`
	VoterRestarts          int32          `json:"voter_restarts"`
	SourceRequests         uint64         `json:"source_requests_total"`
	SourceRequestsDelta    uint64         `json:"source_requests_delta"`
	SourceRequestsPerSec   float64        `json:"source_requests_per_sec"`
	SourceBytesSent        uint64         `json:"source_bytes_sent_total"`
	SourceBytesSentDelta   uint64         `json:"source_bytes_sent_delta"`
	SourceBytesSentPerSec  float64        `json:"source_bytes_sent_per_sec"`
	SourceRSSBytes         uint64         `json:"source_rss_bytes"`
	SourceCPUSeconds       float64        `json:"source_cpu_seconds"`
	ReaderSyncsTotal       uint64         `json:"reader_syncs_total"`
	ReaderErrorsTotal      uint64         `json:"reader_errors_total"`
	ReaderBytesReceived    uint64         `json:"reader_bytes_received_total"`
	ReaderRSSBytesTotal    uint64         `json:"reader_rss_bytes_total"`
	ReaderCPUSeconds       float64        `json:"reader_cpu_seconds_total"`
	Readers                []probeMetrics `json:"readers"`
	Timestamp              time.Time      `json:"timestamp"`
}

func newEnvKubernetesClient(t *testing.T) *Kubernetes {
	t.Helper()
	baseURL := os.Getenv("RHIZA_E2E_APISERVER")
	ns := os.Getenv("RHIZA_E2E_NAMESPACE")
	caFile := os.Getenv("RHIZA_E2E_CA_FILE")
	tokenFile := os.Getenv("RHIZA_E2E_TOKEN_FILE")
	if baseURL == "" || ns == "" || caFile == "" || tokenFile == "" {
		t.Fatal("RHIZA_E2E_APISERVER, RHIZA_E2E_NAMESPACE, RHIZA_E2E_CA_FILE, and RHIZA_E2E_TOKEN_FILE are required")
	}
	caData, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatalf("read CA file: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caData) {
		t.Fatal("CA file contains no certificates")
	}
	k := &Kubernetes{
		BaseURL:   baseURL,
		Namespace: ns,
		TokenFile: tokenFile,
		Client: &http.Client{
			Timeout:   20 * time.Second,
			Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}},
		},
	}
	if err := k.ConfigureDeletion(ns, ns); err != nil {
		t.Fatalf("configure deletion: %v", err)
	}
	return k
}

func k8sProxyGetJSON(ctx context.Context, kube *Kubernetes, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, kube.BaseURL+path, nil)
	if err != nil {
		return err
	}
	tok, err := os.ReadFile(kube.TokenFile)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+string(bytes.TrimSpace(tok)))
	resp, err := kube.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("GET %s returned HTTP %d: %s", path, resp.StatusCode, string(body))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func listPodsBySelector(ctx context.Context, kube *Kubernetes, selector string) ([]map[string]any, error) {
	var list struct {
		Items []map[string]any `json:"items"`
	}
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods?labelSelector=%s", kube.Namespace, selector)
	if err := k8sProxyGetJSON(ctx, kube, path, &list); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func podReady(pod map[string]any) bool {
	status, _ := pod["status"].(map[string]any)
	conds, _ := status["conditions"].([]any)
	for _, c := range conds {
		cm, _ := c.(map[string]any)
		if cm["type"] == "Ready" && cm["status"] == "True" {
			return true
		}
	}
	return false
}

func podUIDsAndRestarts(pods []map[string]any) ([]string, int32) {
	uids := make([]string, 0, len(pods))
	var restarts int32
	for _, p := range pods {
		if meta, ok := p["metadata"].(map[string]any); ok {
			if uid, ok := meta["uid"].(string); ok {
				uids = append(uids, uid)
			}
		}
		if status, ok := p["status"].(map[string]any); ok {
			if cstatuses, ok := status["containerStatuses"].([]any); ok {
				for _, cs := range cstatuses {
					csm, _ := cs.(map[string]any)
					if rc, ok := csm["restartCount"].(float64); ok {
						restarts += int32(rc)
					}
				}
			}
		}
	}
	sort.Strings(uids)
	return uids, restarts
}

func waitReadyPods(ctx context.Context, kube *Kubernetes, selector string, want int) ([]map[string]any, error) {
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		pods, err := listPodsBySelector(ctx, kube, selector)
		if err == nil {
			var ready []map[string]any
			for _, p := range pods {
				if meta, ok := p["metadata"].(map[string]any); ok {
					if _, deleting := meta["deletionTimestamp"]; deleting {
						continue
					}
				}
				if podReady(p) {
					ready = append(ready, p)
				}
			}
			if len(ready) == want && len(pods) == want {
				return ready, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(1 * time.Second):
		}
	}
	return nil, fmt.Errorf("timed out waiting for %d ready pods matching %s", want, selector)
}

func fetchPodMetrics(ctx context.Context, kube *Kubernetes, podName string) (probeMetrics, error) {
	var m probeMetrics
	path := fmt.Sprintf("/api/v1/namespaces/%s/pods/http:%s:8080/proxy/metrics", kube.Namespace, podName)
	if err := k8sProxyGetJSON(ctx, kube, path, &m); err != nil {
		return m, err
	}
	return m, nil
}

func TestPartitionReaderScalingK8sE2E(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	kube := newEnvKubernetesClient(t)
	clusterName := os.Getenv("RHIZA_E2E_CLUSTER_NAME")
	clusterUID := os.Getenv("RHIZA_E2E_CLUSTER_UID")
	probeImage := os.Getenv("RHIZA_E2E_PROBE_IMAGE")
	credsSecret := os.Getenv("RHIZA_E2E_READER_SECRET")
	profileSecret := os.Getenv("RHIZA_E2E_PROFILE_SECRET")
	metricsOut := os.Getenv("RHIZA_E2E_METRICS_OUT")
	if clusterName == "" || clusterUID == "" || probeImage == "" || credsSecret == "" || profileSecret == "" {
		t.Fatal("missing required RHIZA_E2E_* environment variables")
	}

	ref := V1Alpha2ClusterRef{
		Namespace: kube.Namespace,
		Name:      clusterName,
		UID:       clusterUID,
	}
	profile := V1Alpha2RuntimeProfile{
		ProfileSecretName: profileSecret,
	}

	// Verify initial 3-voter fixture is healthy and snapshot its Pod UIDs.
	voterSel := "app%3Dvoter"
	initialVoterPods, err := waitReadyPods(ctx, kube, voterSel, 3)
	if err != nil {
		t.Fatalf("initial voters not ready: %v", err)
	}
	baseVoterUIDs, baseRestarts := podUIDsAndRestarts(initialVoterPods)
	if len(baseVoterUIDs) != 3 || baseRestarts != 0 {
		t.Fatalf("unexpected baseline voters: uids=%v restarts=%d", baseVoterUIDs, baseRestarts)
	}

	sourcePodName, _ := initialVoterPods[0]["metadata"].(map[string]any)["name"].(string)

	reconcileAndMeasure := func(phaseName string, readerReplicas int32, waitWindow time.Duration) phaseReport {
		t.Helper()
		spec := V1Alpha2ClusterSpec{
			PartitionReaders: []V1Alpha2PartitionReaderSpec{{
				Name:                   "hot-items",
				Partition:              "A",
				Table:                  "read_items",
				Kind:                   "sql",
				Replicas:               readerReplicas,
				RefreshIntervalSeconds: 1,
				Image:                  probeImage,
				CredentialsSecretName:  credsSecret,
			}},
		}
		if err := ReconcileV1Alpha2PartitionReaders(ctx, kube, ref, spec, profile); err != nil {
			t.Fatalf("%s reconcile failed: %v", phaseName, err)
		}
		readerSel := fmt.Sprintf("%s%%3D%s", partitionReaderRoleLabel, partitionReaderRoleValue)
		readerPods, err := waitReadyPods(ctx, kube, readerSel, int(readerReplicas))
		if err != nil {
			t.Fatalf("%s readers not ready: %v", phaseName, err)
		}

		sampleSources := func(pods []map[string]any) (uint64, uint64, uint64, float64) {
			var reqs, bytesSent, rss uint64
			var cpu float64
			for _, vp := range pods {
				name, _ := vp["metadata"].(map[string]any)["name"].(string)
				m, err := fetchPodMetrics(ctx, kube, name)
				if err != nil {
					t.Fatalf("%s fetch source metrics from %s: %v", phaseName, name, err)
				}
				reqs += m.RequestsTotal
				bytesSent += m.BytesSentTotal
				rss += m.RSSBytes
				cpu += m.CPUSeconds
			}
			return reqs, bytesSent, rss, cpu
		}

		// Snapshot baseline counters once all target reader pods are Ready.
		beforeVoters, err := listPodsBySelector(ctx, kube, voterSel)
		if err != nil {
			t.Fatalf("%s list voters (before window): %v", phaseName, err)
		}
		srcReqsBefore, srcBytesBefore, _, _ := sampleSources(beforeVoters)
		readerBefore := make(map[string]probeMetrics, len(readerPods))
		for _, rp := range readerPods {
			name, _ := rp["metadata"].(map[string]any)["name"].(string)
			m, err := fetchPodMetrics(ctx, kube, name)
			if err != nil {
				t.Fatalf("%s fetch reader baseline metrics from %s: %v", phaseName, name, err)
			}
			readerBefore[name] = m
		}

		windowStart := time.Now()
		time.Sleep(waitWindow)
		elapsed := time.Since(windowStart).Seconds()
		if elapsed <= 0 {
			elapsed = waitWindow.Seconds()
		}

		// Verify voter roster/quorum pods did not restart or churn.
		voterPods, err := listPodsBySelector(ctx, kube, voterSel)
		if err != nil {
			t.Fatalf("%s list voters: %v", phaseName, err)
		}
		voterUIDs, voterRestarts := podUIDsAndRestarts(voterPods)
		if len(voterUIDs) != 3 {
			t.Fatalf("%s voter count changed: got %d want 3", phaseName, len(voterUIDs))
		}
		for i := range baseVoterUIDs {
			if voterUIDs[i] != baseVoterUIDs[i] {
				t.Fatalf("%s voter pod UID changed: before=%v after=%v", phaseName, baseVoterUIDs, voterUIDs)
			}
		}
		if voterRestarts != 0 {
			t.Fatalf("%s voter restarts detected: %d", phaseName, voterRestarts)
		}

		// Aggregate source metrics across all 3 voter/source pods and compute window deltas/rates.
		srcReqs, srcBytes, srcRSS, srcCPU := sampleSources(voterPods)
		srcReqsDelta := srcReqs - srcReqsBefore
		srcBytesDelta := srcBytes - srcBytesBefore

		report := phaseReport{
			Phase:                 phaseName,
			DesiredReaders:        readerReplicas,
			ReadyReaders:          len(readerPods),
			WindowSeconds:         elapsed,
			VoterReplicas:         3,
			VoterReadyReplicas:    int32(len(voterPods)),
			VoterPodUIDs:          voterUIDs,
			VoterRestarts:         voterRestarts,
			SourceRequests:        srcReqs,
			SourceRequestsDelta:   srcReqsDelta,
			SourceRequestsPerSec:  float64(srcReqsDelta) / elapsed,
			SourceBytesSent:       srcBytes,
			SourceBytesSentDelta:  srcBytesDelta,
			SourceBytesSentPerSec: float64(srcBytesDelta) / elapsed,
			SourceRSSBytes:        srcRSS,
			SourceCPUSeconds:      srcCPU,
			Timestamp:             time.Now().UTC(),
		}

		for _, rp := range readerPods {
			name, _ := rp["metadata"].(map[string]any)["name"].(string)
			m, err := fetchPodMetrics(ctx, kube, name)
			if err != nil {
				t.Fatalf("%s fetch reader metrics from %s: %v", phaseName, name, err)
			}
			if m.SyncErrorsTotal != 0 {
				t.Fatalf("%s reader %s reported sync errors: %d", phaseName, name, m.SyncErrorsTotal)
			}
			if m.RSSBytes == 0 {
				t.Fatalf("%s reader %s reported zero RSS", phaseName, name)
			}
			if prev, ok := readerBefore[name]; ok && m.SyncsTotal <= prev.SyncsTotal {
				t.Fatalf("%s reader %s did not sync during %.1fs window: before=%d after=%d", phaseName, name, elapsed, prev.SyncsTotal, m.SyncsTotal)
			}
			report.Readers = append(report.Readers, m)
			report.ReaderSyncsTotal += m.SyncsTotal
			report.ReaderErrorsTotal += m.SyncErrorsTotal
			report.ReaderBytesReceived += m.BytesReceivedTotal
			report.ReaderRSSBytesTotal += m.RSSBytes
			report.ReaderCPUSeconds += m.CPUSeconds
		}
		t.Logf("phase=%s readers=%d window=%.2fs syncs=%d bytes_recv=%d reader_rss=%d reader_cpu=%.3fs src_reqs=%d(delta=%d,%.2f/s) src_bytes=%d(delta=%d,%.0fB/s) src_rss=%d src_cpu=%.3fs voters=%d(restarts=%d) sample_source=%s",
			report.Phase, report.ReadyReaders, report.WindowSeconds, report.ReaderSyncsTotal, report.ReaderBytesReceived,
			report.ReaderRSSBytesTotal, report.ReaderCPUSeconds, report.SourceRequests, report.SourceRequestsDelta, report.SourceRequestsPerSec,
			report.SourceBytesSent, report.SourceBytesSentDelta, report.SourceBytesSentPerSec,
			report.SourceRSSBytes, report.SourceCPUSeconds, report.VoterReadyReplicas, report.VoterRestarts, sourcePodName)
		return report
	}

	var reports []phaseReport
	r1 := reconcileAndMeasure("scale-1", 1, 6*time.Second)
	reports = append(reports, r1)
	r3 := reconcileAndMeasure("scale-3", 3, 6*time.Second)
	reports = append(reports, r3)
	if r3.SourceRequestsPerSec <= r1.SourceRequestsPerSec {
		t.Fatalf("expected source request rate to grow from scale-1 (%.2f/s) to scale-3 (%.2f/s)", r1.SourceRequestsPerSec, r3.SourceRequestsPerSec)
	}
	if r3.SourceBytesSentPerSec <= r1.SourceBytesSentPerSec {
		t.Fatalf("expected source byte rate to grow from scale-1 (%.0f B/s) to scale-3 (%.0f B/s)", r1.SourceBytesSentPerSec, r3.SourceBytesSentPerSec)
	}
	rDown := reconcileAndMeasure("scale-down-1", 1, 6*time.Second)
	reports = append(reports, rDown)

	// Prune partition readers and confirm voters remain intact.
	if err := ReconcileV1Alpha2PartitionReaders(ctx, kube, ref, V1Alpha2ClusterSpec{}, profile); err != nil {
		t.Fatalf("prune reconcile failed: %v", err)
	}
	readerSel := fmt.Sprintf("%s%%3D%s", partitionReaderRoleLabel, partitionReaderRoleValue)
	if _, err := waitReadyPods(ctx, kube, readerSel, 0); err != nil {
		t.Fatalf("readers not pruned: %v", err)
	}
	finalVoters, err := waitReadyPods(ctx, kube, voterSel, 3)
	if err != nil {
		t.Fatalf("voters unhealthy after prune: %v", err)
	}
	finalUIDs, finalRestarts := podUIDsAndRestarts(finalVoters)
	if finalRestarts != 0 {
		t.Fatalf("voter restarts after prune: %d", finalRestarts)
	}
	for i := range baseVoterUIDs {
		if finalUIDs[i] != baseVoterUIDs[i] {
			t.Fatalf("voter UIDs changed after prune: before=%v after=%v", baseVoterUIDs, finalUIDs)
		}
	}

	if metricsOut != "" {
		if err := os.MkdirAll(filepath.Dir(metricsOut), 0o755); err != nil {
			t.Fatalf("mkdir metrics dir: %v", err)
		}
		data, err := json.MarshalIndent(map[string]any{
			"cluster":         clusterName,
			"cluster_uid":     clusterUID,
			"baseline_voters": baseVoterUIDs,
			"phases":          reports,
			"pruned":          true,
		}, "", "  ")
		if err != nil {
			t.Fatalf("marshal metrics: %v", err)
		}
		if err := os.WriteFile(metricsOut, data, 0o600); err != nil {
			t.Fatalf("write metrics: %v", err)
		}
	}
}
