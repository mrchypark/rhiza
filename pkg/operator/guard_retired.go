package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultRetiredRetention        = 48 * time.Hour
	defaultRetiredOverdueThreshold = 24 * time.Hour
	managedPDBForbiddenRetryDelay  = 5 * time.Minute
)

// V1Alpha2RetiredStatus records when a guarded old-generation RhizaCluster was
// superseded by a cutover successor and whether its retired Deployment has been
// garbage-collected after the retention window.
type V1Alpha2RetiredStatus struct {
	RetiredAt         time.Time  `json:"retiredAt"`
	SuccessorUID      string     `json:"successorUID"`
	DeploymentCleaned bool       `json:"deploymentCleaned"`
	CleanedAt         *time.Time `json:"cleanedAt,omitempty"`
}

type retiredClusterMetricState struct {
	namespace           string
	deploymentRemaining bool
	overdue             bool
}

type managedPDBCleanupState struct {
	namespace  string
	checked    bool
	retryAfter time.Time
	warned     bool
}

var (
	retiredClustersMu         sync.Mutex
	retiredClustersByUID      = map[string]retiredClusterMetricState{}
	managedPDBCleanupMu       sync.Mutex
	managedPDBCleanupByUID    = map[string]managedPDBCleanupState{}
	retiredDeploymentsCleaned atomic.Uint64
	retiredDeleteWarned       sync.Map // key: cluster UID
	retiredDeleteIssued       sync.Map // key: cluster UID
	retiredClock              = func() time.Time { return time.Now().UTC() }
)

// GuardRetiredMetrics returns point-in-time counts of retired old-generation
// clusters, retired clusters whose 0/3 Deployment still exists, overdue
// uncleaned Deployments past their retention threshold, and total retired
// Deployments cleaned by TTL GC since operator startup.
func GuardRetiredMetrics() (total, remaining, overdue int, cleanedTotal uint64) {
	retiredClustersMu.Lock()
	for _, st := range retiredClustersByUID {
		total++
		if st.deploymentRemaining {
			remaining++
		}
		if st.overdue {
			overdue++
		}
	}
	retiredClustersMu.Unlock()
	return total, remaining, overdue, retiredDeploymentsCleaned.Load()
}

func recordRetiredClusterMetric(ref V1Alpha2ClusterRef, deploymentRemaining, overdue bool) {
	retiredClustersMu.Lock()
	retiredClustersByUID[ref.UID] = retiredClusterMetricState{
		namespace:           ref.Namespace,
		deploymentRemaining: deploymentRemaining,
		overdue:             overdue,
	}
	retiredClustersMu.Unlock()
}

func clearRetiredClusterMetric(uid string) {
	retiredClustersMu.Lock()
	delete(retiredClustersByUID, uid)
	retiredClustersMu.Unlock()
	retiredDeleteWarned.Delete(uid)
	retiredDeleteIssued.Delete(uid)
}

func clearManagedPDBCleanupState(uid string) {
	managedPDBCleanupMu.Lock()
	delete(managedPDBCleanupByUID, uid)
	managedPDBCleanupMu.Unlock()
}

func pruneRetiredClusters(scopeNamespace string, seenUID map[string]bool) {
	retiredClustersMu.Lock()
	for uid, st := range retiredClustersByUID {
		if (scopeNamespace == "" || st.namespace == scopeNamespace) && !seenUID[uid] {
			delete(retiredClustersByUID, uid)
			retiredDeleteWarned.Delete(uid)
			retiredDeleteIssued.Delete(uid)
		}
	}
	retiredClustersMu.Unlock()
	managedPDBCleanupMu.Lock()
	for uid, st := range managedPDBCleanupByUID {
		if (scopeNamespace == "" || st.namespace == scopeNamespace) && !seenUID[uid] {
			delete(managedPDBCleanupByUID, uid)
		}
	}
	managedPDBCleanupMu.Unlock()
}

func parseV1Alpha2RetiredStatus(s V1Alpha2StatusSnapshot) (*V1Alpha2RetiredStatus, bool) {
	var status map[string]json.RawMessage
	if err := json.Unmarshal(s.object["status"], &status); err != nil {
		return nil, false
	}
	raw := status["retired"]
	if len(raw) == 0 || string(raw) == "null" {
		return nil, false
	}
	var retired V1Alpha2RetiredStatus
	if err := json.Unmarshal(raw, &retired); err != nil || retired.RetiredAt.IsZero() || retired.SuccessorUID == "" {
		return nil, false
	}
	return &retired, true
}

func retiredRetentionDuration(spec V1Alpha2ClusterSpec) (retention time.Duration, autoDelete bool) {
	if spec.ProvisionalRetentionSeconds == nil {
		return defaultRetiredRetention, true
	}
	if *spec.ProvisionalRetentionSeconds <= 0 {
		return 0, false
	}
	return time.Duration(*spec.ProvisionalRetentionSeconds) * time.Second, true
}

// findGuardClusterByUID locates the live RhizaCluster with targetUID in ns.
func findGuardClusterByUID(ctx context.Context, k *Kubernetes, ns, targetUID string) (V1Alpha2StatusSnapshot, bool, error) {
	if !validNamespace(ns) || targetUID == "" {
		return V1Alpha2StatusSnapshot{}, false, nil
	}
	store := &V1Alpha2StatusStore{Kube: k}
	base := "/apis/rhiza.mrchypark.dev/v1alpha2/namespaces/" + ns + "/rhizaclusters?limit=250"
	token := ""
	tokens := map[string]bool{}
	for {
		listPath := base
		if token != "" {
			listPath += "&continue=" + url.QueryEscape(token)
		}
		var page struct {
			Metadata struct{ Continue string }
			Items    []json.RawMessage
		}
		if err := k.Get(ctx, listPath, &page); err != nil {
			return V1Alpha2StatusSnapshot{}, false, err
		}
		for _, item := range page.Items {
			var obj map[string]json.RawMessage
			if json.Unmarshal(item, &obj) != nil {
				continue
			}
			var meta v1alpha2BootstrapMetadata
			if json.Unmarshal(obj["metadata"], &meta) != nil || meta.UID != targetUID || meta.DeletionTimestamp != nil {
				continue
			}
			snap, err := store.snapshot(V1Alpha2ClusterRef{Namespace: meta.Namespace, Name: meta.Name, UID: meta.UID}, obj)
			if err != nil {
				return V1Alpha2StatusSnapshot{}, false, err
			}
			return snap, true, nil
		}
		token = page.Metadata.Continue
		if token == "" {
			return V1Alpha2StatusSnapshot{}, false, nil
		}
		if tokens[token] {
			return V1Alpha2StatusSnapshot{}, false, fmt.Errorf("repeated list continuation")
		}
		tokens[token] = true
	}
}

func successorLineageEntryForSource(successor V1Alpha2StatusSnapshot, sourceUID string) (guardCompletion, bool) {
	history, err := guardHistory(successor)
	if err != nil {
		return guardCompletion{}, false
	}
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].SourceUID == sourceUID && !history[i].CompletedAt.IsZero() {
			return history[i], true
		}
	}
	return guardCompletion{}, false
}

// reconcileRetiredGuardCluster handles a retired old-generation RhizaCluster
// after Service cutover to a newer generation:
//  1. Records status.retired (retiredAt, successorUID, deploymentCleaned) for
//     clear operational visibility.
//  2. Updates Prometheus gauges (rhiza_operator_retired_*) so monitoring never
//     confuses retired 0/3 Deployments with active outages and alerts on overdue
//     uncleaned resources.
//  3. After the retention window (spec.provisionalRetentionSeconds, default 48h;
//     0 disables auto-delete) and once the live successor is armed with durable
//     lineage history covering this source UID, deletes the retired Deployment
//     using its exact UID precondition (never touching S3 archives or the CR).
func reconcileRetiredGuardCluster(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, profile V1Alpha2RuntimeProfile, snapshot V1Alpha2StatusSnapshot, spec V1Alpha2ClusterSpec) error {
	existing, hasExisting := parseV1Alpha2RetiredStatus(snapshot)
	if hasExisting && existing.DeploymentCleaned {
		_, autoDelete := retiredRetentionDuration(spec)
		if autoDelete || !spec.PodDisruptionBudgetEnabled() {
			reason := "retired"
			if !spec.PodDisruptionBudgetEnabled() {
				reason = "disabled"
			}
			if depName, err := V1Alpha2GenesisDeploymentName(ref.UID); err == nil {
				cleanupManagedPDB(ctx, kube, ref, depName, "Deployment", snapshot.Authority().Binding.DeploymentUID, reason)
			}
		}
		recordRetiredClusterMetric(ref, false, false)
		return nil
	}

	adm, err := parseV1Alpha2Admission(snapshot)
	if err != nil {
		// Uncommitted or pre-evidence clusters (e.g., applicationInit.state=Unused)
		// are never retired cutover predecessors.
		clearRetiredClusterMetric(ref.UID)
		return nil
	}

	svc, err := guardedService(ctx, kube, "/api/v1/namespaces/"+ref.Namespace+"/services/"+profile.Service)
	if err != nil {
		return err
	}
	successorUID := str(nested(svc, "spec", "selector", guardClusterLabel))
	if successorUID == "" || successorUID == ref.UID {
		clearRetiredClusterMetric(ref.UID)
		return nil
	}

	now := retiredClock()
	var successorArmed bool
	var lineageCompletedAt time.Time
	if succSnap, found, err := findGuardClusterByUID(ctx, kube, ref.Namespace, successorUID); err == nil && found {
		if entry, ok := successorLineageEntryForSource(succSnap, ref.UID); ok {
			lineageCompletedAt = entry.CompletedAt.UTC()
			if succAdm, admErr := parseV1Alpha2Admission(succSnap); admErr == nil && !hasV1Alpha2Transition(succAdm.Transition()) && succAdm.Authority().Generation == 0 {
				successorArmed = true
			}
		}
	}

	// Require durable evidence that ref was actually retired by a cutover
	// before stamping status.retired or reporting retired metrics.
	if !hasExisting && lineageCompletedAt.IsZero() && !hasV1Alpha2Transition(adm.Transition()) {
		clearRetiredClusterMetric(ref.UID)
		return nil
	}

	retired := V1Alpha2RetiredStatus{
		RetiredAt:         now,
		SuccessorUID:      successorUID,
		DeploymentCleaned: false,
	}
	if !lineageCompletedAt.IsZero() {
		retired.RetiredAt = lineageCompletedAt
	}
	if hasExisting {
		retired = *existing
		if retired.SuccessorUID == "" {
			retired.SuccessorUID = successorUID
		}
	}

	depName, err := V1Alpha2GenesisDeploymentName(ref.UID)
	if err != nil {
		return err
	}
	if !spec.PodDisruptionBudgetEnabled() {
		cleanupManagedPDB(ctx, kube, ref, depName, "Deployment", adm.Authority().Binding.DeploymentUID, "disabled")
	}
	var dep object
	depPath := "/apis/apps/v1/namespaces/" + ref.Namespace + "/deployments/" + depName
	depExists := true
	if err := kube.Get(ctx, depPath, &dep); err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			depExists = false
		} else {
			return err
		}
	}

	retention, autoDelete := retiredRetentionDuration(spec)
	overdueThreshold := retention
	if !autoDelete {
		overdueThreshold = defaultRetiredOverdueThreshold
	}
	pastRetention := now.Sub(retired.RetiredAt) >= overdueThreshold

	if !depExists {
		if autoDelete {
			cleanupManagedPDB(ctx, kube, ref, depName, "Deployment", adm.Authority().Binding.DeploymentUID, "retired")
		}
		if _, issued := retiredDeleteIssued.LoadAndDelete(ref.UID); issued {
			retiredDeploymentsCleaned.Add(1)
		}
		cleanedAt := now
		retired.DeploymentCleaned = true
		retired.CleanedAt = &cleanedAt
		if _, err := persistRetiredStatus(ctx, kube, snapshot, retired); err != nil {
			return err
		}
		recordRetiredClusterMetric(ref, false, false)
		return nil
	}

	// Ensure status.retired is persisted on the retired CR before retention elapses.
	if !hasExisting {
		updated, err := persistRetiredStatus(ctx, kube, snapshot, retired)
		if err != nil {
			return err
		}
		snapshot = updated
	}

	if autoDelete && pastRetention && successorArmed && nested(dep, "metadata", "deletionTimestamp") == nil {
		depUID := str(nested(dep, "metadata", "uid"))
		if depUID != "" && guardOwner(dep, "RhizaCluster", ref.UID) {
			if err := kube.DeleteDeployment(ctx, ref.Namespace, depName, depUID); err != nil {
				var apiErr *APIError
				if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
					depExists = false
				} else {
					if _, warned := retiredDeleteWarned.LoadOrStore(ref.UID, true); !warned {
						log.Printf("guard_retired_deployment_cleanup_skipped cluster=%s/%s uid=%s deployment=%s err=%v",
							ref.Namespace, ref.Name, ref.UID, depName, err)
					}
					recordRetiredClusterMetric(ref, true, true)
					return nil
				}
			} else {
				retiredDeleteIssued.Store(ref.UID, true)
				// Confirm the Deployment actually disappeared (404) before marking
				// cleanup complete. A Deployment with a finalizer may remain
				// terminating after DELETE succeeds and must stay reported as
				// remaining/overdue until a subsequent GET returns 404.
				var after object
				if getErr := kube.Get(ctx, depPath, &after); getErr != nil {
					var apiErr *APIError
					if errors.As(getErr, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
						depExists = false
					}
				}
			}
			if !depExists {
				cleanupManagedPDB(ctx, kube, ref, depName, "Deployment", adm.Authority().Binding.DeploymentUID, "retired")
				if _, issued := retiredDeleteIssued.LoadAndDelete(ref.UID); issued {
					retiredDeploymentsCleaned.Add(1)
				}
				log.Printf("guard_retired_deployment_cleaned cluster=%s/%s uid=%s deployment=%s successor_uid=%s retired_at=%s",
					ref.Namespace, ref.Name, ref.UID, depName, successorUID, retired.RetiredAt.Format(time.RFC3339))
				cleanedAt := now
				retired.DeploymentCleaned = true
				retired.CleanedAt = &cleanedAt
				if _, err := persistRetiredStatus(ctx, kube, snapshot, retired); err != nil {
					return err
				}
				recordRetiredClusterMetric(ref, false, false)
				return nil
			}
		}
	}

	recordRetiredClusterMetric(ref, true, pastRetention)
	return nil
}

func persistRetiredStatus(ctx context.Context, kube *Kubernetes, snapshot V1Alpha2StatusSnapshot, retired V1Alpha2RetiredStatus) (V1Alpha2StatusSnapshot, error) {
	adm, err := parseV1Alpha2Admission(snapshot)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	raw, err := json.Marshal(retired)
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	store := adm.status.store
	if store == nil {
		store = &V1Alpha2StatusStore{Kube: kube}
		adm.status.store = store
	}
	updated, obs, err := updateV1Alpha2AdmissionStatus(ctx, store, adm, func(status, _ map[string]json.RawMessage) {
		status["retired"] = raw
	})
	if err != nil {
		return V1Alpha2StatusSnapshot{}, err
	}
	if obs != V1Alpha2CASApplied {
		return V1Alpha2StatusSnapshot{}, fmt.Errorf("persist retired status: %s", obs)
	}
	return updated.status, nil
}

func managedPDBMatchesCluster(pdb object, ref V1Alpha2ClusterRef, depName, workloadKind, workloadUID string) bool {
	pdbName := depName + "-pdb"
	var got struct {
		APIVersion, Kind string
		Metadata         struct {
			Name, Namespace, UID string
			Labels               map[string]string
			OwnerReferences      []v1alpha2BootstrapOwner
			DeletionTimestamp    *string
		}
		Spec map[string]json.RawMessage
	}
	b, err := json.Marshal(pdb)
	if err != nil || json.Unmarshal(b, &got) != nil {
		return false
	}
	if got.APIVersion != "policy/v1" || got.Kind != "PodDisruptionBudget" ||
		got.Metadata.Name != pdbName || got.Metadata.Namespace != ref.Namespace ||
		got.Metadata.UID == "" || got.Metadata.DeletionTimestamp != nil {
		return false
	}
	if len(got.Metadata.Labels) != 2 || got.Metadata.Labels[guardClusterLabel] != ref.UID || got.Metadata.Labels[guardGenerationLabel] != "0" {
		return false
	}
	wantSelector, _ := json.Marshal(map[string]any{
		"matchLabels": map[string]string{
			guardClusterLabel:    ref.UID,
			guardGenerationLabel: "0",
		},
	})
	if !sameJSON(got.Spec["maxUnavailable"], json.RawMessage("1")) ||
		len(got.Spec["minAvailable"]) != 0 ||
		!sameJSON(got.Spec["selector"], wantSelector) {
		return false
	}
	if len(got.Metadata.OwnerReferences) > 0 {
		meta := v1alpha2BootstrapMetadata{OwnerReferences: got.Metadata.OwnerReferences}
		if bootstrapOwner(meta, V1Alpha2APIVersion, "RhizaCluster", ref.Name, ref.UID) {
			return true
		}
		if workloadUID != "" && workloadKind != "" && bootstrapOwner(meta, "apps/v1", workloadKind, depName, workloadUID) {
			return true
		}
		return false
	}
	return true
}

func cleanupManagedPDB(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, depName, workloadKind, workloadUID, reason string) {
	now := retiredClock()
	managedPDBCleanupMu.Lock()
	st := managedPDBCleanupByUID[ref.UID]
	if st.checked || (!st.retryAfter.IsZero() && now.Before(st.retryAfter)) {
		managedPDBCleanupMu.Unlock()
		return
	}
	managedPDBCleanupMu.Unlock()

	logPrefix := "guard_retired_pdb"
	if reason == "disabled" {
		logPrefix = "managed_pdb"
	}
	markChecked := func() {
		managedPDBCleanupMu.Lock()
		managedPDBCleanupByUID[ref.UID] = managedPDBCleanupState{namespace: ref.Namespace, checked: true}
		managedPDBCleanupMu.Unlock()
	}
	recordForbidden := func(pdbName string, err error) {
		managedPDBCleanupMu.Lock()
		cur := managedPDBCleanupByUID[ref.UID]
		shouldWarn := !cur.warned
		managedPDBCleanupByUID[ref.UID] = managedPDBCleanupState{
			namespace:  ref.Namespace,
			retryAfter: now.Add(managedPDBForbiddenRetryDelay),
			warned:     true,
		}
		managedPDBCleanupMu.Unlock()
		if shouldWarn {
			log.Printf("%s_cleanup_skipped cluster=%s/%s uid=%s pdb=%s err=%v",
				logPrefix, ref.Namespace, ref.Name, ref.UID, pdbName, err)
		}
	}

	pdbName := depName + "-pdb"
	pdbPath := "/apis/policy/v1/namespaces/" + ref.Namespace + "/poddisruptionbudgets/" + pdbName
	var pdb object
	if err := kube.Get(ctx, pdbPath, &pdb); err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			markChecked()
			return
		}
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusForbidden {
			recordForbidden(pdbName, err)
			return
		}
		return
	}
	if nested(pdb, "metadata", "deletionTimestamp") != nil {
		return
	}
	pdbUID := str(nested(pdb, "metadata", "uid"))
	if pdbUID == "" || !managedPDBMatchesCluster(pdb, ref, depName, workloadKind, workloadUID) {
		return
	}
	if err := kube.DeletePodDisruptionBudget(ctx, ref.Namespace, pdbName, pdbUID); err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			markChecked()
			return
		}
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusForbidden {
			recordForbidden(pdbName, err)
			return
		}
		managedPDBCleanupMu.Lock()
		cur := managedPDBCleanupByUID[ref.UID]
		shouldWarn := !cur.warned
		cur.namespace = ref.Namespace
		cur.warned = true
		managedPDBCleanupByUID[ref.UID] = cur
		managedPDBCleanupMu.Unlock()
		if shouldWarn {
			log.Printf("%s_cleanup_skipped cluster=%s/%s uid=%s pdb=%s err=%v",
				logPrefix, ref.Namespace, ref.Name, ref.UID, pdbName, err)
		}
		return
	}
	var after object
	if getErr := kube.Get(ctx, pdbPath, &after); getErr != nil {
		var apiErr *APIError
		if errors.As(getErr, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
			markChecked()
			log.Printf("%s_cleaned cluster=%s/%s uid=%s pdb=%s",
				logPrefix, ref.Namespace, ref.Name, ref.UID, pdbName)
		}
	}
}
