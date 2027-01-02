package operator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

const (
	partitionReaderClusterLabel = "rhiza.mrchypark.dev/reader-cluster-uid"
	partitionReaderRoleLabel    = "rhiza.mrchypark.dev/role"
	partitionReaderRoleValue    = "partition-reader"
	partitionReaderNameLabel    = "rhiza.mrchypark.dev/reader"
	partitionReaderDefaultPort  = int32(8080)
)

var partitionTablePattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,127}$`)

func validatePartitionReaderStructural(readers []V1Alpha2PartitionReaderSpec) error {
	if len(readers) > 32 {
		return fmt.Errorf("too many partition readers (%d > 32)", len(readers))
	}
	seen := make(map[string]bool, len(readers))
	seenSecrets := make(map[string]bool, len(readers))
	for _, r := range readers {
		if !validNamespace(r.Name) {
			return fmt.Errorf("invalid partition reader name %q", r.Name)
		}
		if seen[r.Name] {
			return fmt.Errorf("duplicate partition reader %q", r.Name)
		}
		seen[r.Name] = true
		if r.Partition == "" || len(r.Partition) > 256 || !utf8.ValidString(r.Partition) || strings.ContainsRune(r.Partition, 0) {
			return fmt.Errorf("partition reader %q requires a valid partition", r.Name)
		}
		if !partitionTablePattern.MatchString(r.Table) || strings.HasPrefix(strings.ToLower(r.Table), "sqlite_") {
			return fmt.Errorf("partition reader %q has invalid table %q", r.Name, r.Table)
		}
		switch r.Kind {
		case "", "sql":
			if strings.EqualFold(r.Table, "native_kv") {
				return fmt.Errorf("partition reader %q with kind %q cannot target native_kv", r.Name, r.Kind)
			}
		case "native_kv":
			if r.Table != "native_kv" {
				return fmt.Errorf("partition reader %q with kind native_kv must target table native_kv", r.Name)
			}
			if len(r.Indexes) > 0 {
				return fmt.Errorf("partition reader %q with kind native_kv does not support SQL indexes", r.Name)
			}
		default:
			return fmt.Errorf("partition reader %q has unsupported kind %q", r.Name, r.Kind)
		}
		if err := validatePartitionReaderIndexes(r.Name, r.Table, r.Indexes); err != nil {
			return err
		}
		if r.Replicas < 0 || r.Replicas > 64 {
			return fmt.Errorf("partition reader %q replicas %d out of bounds", r.Name, r.Replicas)
		}
		if r.RefreshIntervalSeconds < 0 || r.RefreshIntervalSeconds > 86400 {
			return fmt.Errorf("partition reader %q refreshIntervalSeconds out of bounds", r.Name)
		}
		if r.Port < 0 || r.Port > 65535 {
			return fmt.Errorf("partition reader %q port %d out of bounds", r.Name, r.Port)
		}
		if r.SourceServiceName != "" && !validNamespace(r.SourceServiceName) {
			return fmt.Errorf("partition reader %q has invalid sourceServiceName %q", r.Name, r.SourceServiceName)
		}
		if strings.TrimSpace(r.Image) == "" || utf8.RuneCountInString(r.Image) > 512 {
			return fmt.Errorf("partition reader %q requires a valid image", r.Name)
		}
		if r.CredentialsSecretName == "" || len(r.CredentialsSecretName) > 253 || !v1alpha2Name.MatchString(r.CredentialsSecretName) {
			return fmt.Errorf("partition reader %q requires a valid credentialsSecretName", r.Name)
		}
		if seenSecrets[r.CredentialsSecretName] {
			return fmt.Errorf("partition reader %q cannot share credentialsSecretName %q", r.Name, r.CredentialsSecretName)
		}
		seenSecrets[r.CredentialsSecretName] = true
	}
	return nil
}

func validatePartitionReaderIndexes(readerName, table string, indexes []V1Alpha2PartitionIndexSpec) error {
	if len(indexes) > 32 {
		return fmt.Errorf("partition reader %q exceeds max 32 indexes", readerName)
	}
	seenIdx := make(map[string]bool, len(indexes))
	for _, idx := range indexes {
		if !partitionTablePattern.MatchString(idx.Name) || strings.HasPrefix(strings.ToLower(idx.Name), "sqlite_") || strings.EqualFold(idx.Name, table) {
			return fmt.Errorf("partition reader %q has invalid index name %q", readerName, idx.Name)
		}
		key := strings.ToLower(idx.Name)
		if seenIdx[key] {
			return fmt.Errorf("partition reader %q has duplicate index %q", readerName, idx.Name)
		}
		seenIdx[key] = true
		if len(idx.Columns) == 0 {
			return fmt.Errorf("partition reader %q index %q requires at least one column", readerName, idx.Name)
		}
		for _, col := range idx.Columns {
			if col == "" || len(col) > 128 || strings.ContainsRune(col, 0) || strings.HasPrefix(strings.ToLower(col), "sqlite_") {
				return fmt.Errorf("partition reader %q index %q has invalid column %q", readerName, idx.Name, col)
			}
		}
	}
	return nil
}

func validatePartitionReaderSpecs(ref V1Alpha2ClusterRef, readers []V1Alpha2PartitionReaderSpec, profile V1Alpha2RuntimeProfile) error {
	if err := validatePartitionReaderStructural(readers); err != nil {
		return err
	}
	for _, r := range readers {
		if len(partitionReaderResourceName(ref.Name, r.Name)) > 63 {
			return fmt.Errorf("partition reader %q resource name exceeds 63 characters", r.Name)
		}
		if profile.ProfileSecretName != "" && r.CredentialsSecretName == profile.ProfileSecretName {
			return fmt.Errorf("partition reader %q must not mount the runtime profile Secret %q", r.Name, r.CredentialsSecretName)
		}
		if profile.Storage.ObjStoreDurability == opcontract.ObjectStoreDurabilityAsync && !r.AllowAsyncLossConsent {
			return fmt.Errorf("partition reader %q requires allowAsyncLossConsent under Async durability", r.Name)
		}
	}
	return nil
}

// ReconcileV1Alpha2PartitionReaders provisions non-voting partition reader
// Deployments and read Services independently of voter membership and quorum,
// and prunes orphaned resources when readers are removed or emptied.
func ReconcileV1Alpha2PartitionReaders(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, spec V1Alpha2ClusterSpec, profile V1Alpha2RuntimeProfile) error {
	if kube == nil || !validNamespace(ref.Namespace) || !validNamespace(ref.Name) || ref.UID == "" {
		if len(spec.PartitionReaders) == 0 {
			return nil
		}
		return fmt.Errorf("invalid partition reader cluster reference")
	}
	if len(spec.PartitionReaders) > 0 {
		if err := validatePartitionReaderSpecs(ref, spec.PartitionReaders, profile); err != nil {
			return err
		}
	}
	desiredNames := make(map[string]bool, len(spec.PartitionReaders))
	for _, r := range spec.PartitionReaders {
		desiredNames[partitionReaderResourceName(ref.Name, r.Name)] = true
		if err := reconcilePartitionReaderDeployment(ctx, kube, ref, r, profile); err != nil {
			return err
		}
		if err := reconcilePartitionReaderService(ctx, kube, ref, r); err != nil {
			return err
		}
	}
	if err := pruneOrphanedPartitionReaders(ctx, kube, ref, desiredNames); err != nil {
		return err
	}
	return nil
}

func partitionReaderResourceName(clusterName, readerName string) string {
	return clusterName + "-reader-" + readerName
}

func partitionReaderLabels(clusterUID, readerName string) map[string]string {
	return map[string]string{
		partitionReaderClusterLabel: clusterUID,
		partitionReaderRoleLabel:    partitionReaderRoleValue,
		partitionReaderNameLabel:    readerName,
	}
}

func reconcilePartitionReaderDeployment(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, r V1Alpha2PartitionReaderSpec, profile V1Alpha2RuntimeProfile) error {
	name := partitionReaderResourceName(ref.Name, r.Name)
	port := r.Port
	if port <= 0 {
		port = partitionReaderDefaultPort
	}
	refresh := r.RefreshIntervalSeconds
	if refresh <= 0 {
		refresh = 5
	}
	kind := r.Kind
	if kind == "" {
		kind = "sql"
	}
	srcSvc := r.SourceServiceName
	if srcSvc == "" {
		srcSvc = ref.Name
	}
	durability := string(profile.Storage.ObjStoreDurability)
	if durability == "" {
		durability = string(opcontract.ObjectStoreDurabilityBeforeAck)
	}
	indexesJSON, err := json.Marshal(r.Indexes)
	if err != nil {
		return err
	}
	labels := partitionReaderLabels(ref.UID, r.Name)
	desired := map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ref.Namespace,
			"labels":    labels,
			"ownerReferences": []map[string]any{{
				"apiVersion": V1Alpha2APIVersion,
				"kind":       "RhizaCluster",
				"name":       ref.Name,
				"uid":        ref.UID,
				"controller": true,
			}},
		},
		"spec": map[string]any{
			"replicas": r.Replicas,
			"selector": map[string]any{"matchLabels": labels},
			"template": map[string]any{
				"metadata": map[string]any{"labels": labels},
				"spec": map[string]any{
					"automountServiceAccountToken": false,
					"securityContext": map[string]any{
						"runAsNonRoot": true,
						"seccompProfile": map[string]any{
							"type": "RuntimeDefault",
						},
					},
					"containers": []map[string]any{{
						"name":  "partition-reader",
						"image": strings.TrimSpace(r.Image),
						"securityContext": map[string]any{
							"allowPrivilegeEscalation": false,
							"capabilities": map[string]any{
								"drop": []string{"ALL"},
							},
						},
						"ports": []map[string]any{{
							"name":          "http",
							"containerPort": port,
							"protocol":      "TCP",
						}},
						"readinessProbe": map[string]any{
							"httpGet": map[string]any{
								"path": "/readyz",
								"port": port,
							},
						},
						"env": []map[string]any{
							{"name": "RHIZA_PARTITION", "value": r.Partition},
							{"name": "RHIZA_PARTITION_TABLE", "value": r.Table},
							{"name": "RHIZA_PARTITION_KIND", "value": kind},
							{"name": "RHIZA_PARTITION_REFRESH_SECONDS", "value": strconv.FormatInt(int64(refresh), 10)},
							{"name": "RHIZA_PARTITION_SOURCE_SERVICE", "value": srcSvc},
							{"name": "RHIZA_PARTITION_SOURCE_UID", "value": ref.UID},
							{"name": "RHIZA_PARTITION_DURABILITY", "value": durability},
							{"name": "RHIZA_PARTITION_INDEXES_JSON", "value": string(indexesJSON)},
							{"name": "RHIZA_PARTITION_ALLOW_ASYNC_LOSS_CONSENT", "value": strconv.FormatBool(r.AllowAsyncLossConsent)},
							{
								"name": "RHIZA_PARTITION_TOKEN",
								"valueFrom": map[string]any{
									"secretKeyRef": map[string]any{
										"name": r.CredentialsSecretName,
										"key":  "token",
									},
								},
							},
						},
					}},
				},
			},
		},
	}
	collectionPath := "/apis/apps/v1/namespaces/" + url.PathEscape(ref.Namespace) + "/deployments"
	itemPath := collectionPath + "/" + url.PathEscape(name)
	return upsertPartitionReaderObject(ctx, kube, ref, collectionPath, itemPath, desired, nil)
}

func reconcilePartitionReaderService(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, r V1Alpha2PartitionReaderSpec) error {
	name := partitionReaderResourceName(ref.Name, r.Name)
	port := r.Port
	if port <= 0 {
		port = partitionReaderDefaultPort
	}
	labels := partitionReaderLabels(ref.UID, r.Name)
	desired := map[string]any{
		"apiVersion": "v1",
		"kind":       "Service",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ref.Namespace,
			"labels":    labels,
			"ownerReferences": []map[string]any{{
				"apiVersion": V1Alpha2APIVersion,
				"kind":       "RhizaCluster",
				"name":       ref.Name,
				"uid":        ref.UID,
				"controller": true,
			}},
		},
		"spec": map[string]any{
			"type":     "ClusterIP",
			"selector": labels,
			"ports": []map[string]any{{
				"name":       "http",
				"port":       port,
				"targetPort": port,
				"protocol":   "TCP",
			}},
		},
	}
	collectionPath := "/api/v1/namespaces/" + url.PathEscape(ref.Namespace) + "/services"
	itemPath := collectionPath + "/" + url.PathEscape(name)
	return upsertPartitionReaderObject(ctx, kube, ref, collectionPath, itemPath, desired, func(existing, desired map[string]any) {
		oldSpec, _ := existing["spec"].(map[string]any)
		newSpec, _ := desired["spec"].(map[string]any)
		if oldSpec == nil || newSpec == nil {
			return
		}
		if ip, ok := oldSpec["clusterIP"]; ok {
			newSpec["clusterIP"] = ip
		}
		if ips, ok := oldSpec["clusterIPs"]; ok {
			newSpec["clusterIPs"] = ips
		}
	})
}

func upsertPartitionReaderObject(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, collectionPath, itemPath string, desired map[string]any, preserve func(existing, desired map[string]any)) error {
	var existing map[string]any
	err := kube.Get(ctx, itemPath, &existing)
	if err != nil {
		if !apiNotFound(err) {
			return err
		}
		return kube.Post(ctx, collectionPath, desired, nil)
	}
	if !partitionReaderOwnedBy(existing, ref) {
		return fmt.Errorf("existing resource %s is not owned by partition reader cluster %s", itemPath, ref.UID)
	}
	if oldMeta, ok := existing["metadata"].(map[string]any); ok {
		if newMeta, ok := desired["metadata"].(map[string]any); ok {
			if rv, ok := oldMeta["resourceVersion"].(string); ok && rv != "" {
				newMeta["resourceVersion"] = rv
			}
			if oldAnn, ok := oldMeta["annotations"].(map[string]any); ok && len(oldAnn) > 0 {
				merged := make(map[string]any, len(oldAnn))
				for k, v := range oldAnn {
					merged[k] = v
				}
				if newAnn, ok := newMeta["annotations"].(map[string]any); ok {
					for k, v := range newAnn {
						merged[k] = v
					}
				}
				newMeta["annotations"] = merged
			}
		}
	}
	if preserve != nil {
		preserve(existing, desired)
	}
	if partitionReaderObjectMatches(existing, desired) {
		return nil
	}
	return kube.Put(ctx, itemPath, desired, nil)
}

func partitionReaderObjectMatches(existing, desired map[string]any) bool {
	rawDesired, err := json.Marshal(desired)
	if err != nil {
		return false
	}
	var normDesired map[string]any
	if err := json.Unmarshal(rawDesired, &normDesired); err != nil {
		return false
	}
	wantMeta, _ := normDesired["metadata"].(map[string]any)
	gotMeta, _ := existing["metadata"].(map[string]any)
	if wantMeta == nil || gotMeta == nil {
		return false
	}
	if !exactMapMatch(wantMeta["labels"], gotMeta["labels"]) ||
		!partitionReaderOwnerRefsMatch(wantMeta["ownerReferences"], gotMeta["ownerReferences"]) {
		return false
	}
	wantSpec, _ := normDesired["spec"].(map[string]any)
	gotSpec, _ := existing["spec"].(map[string]any)
	if wantSpec == nil || gotSpec == nil {
		return false
	}
	switch normDesired["kind"] {
	case "Deployment":
		return partitionReaderDeploymentSpecMatches(wantSpec, gotSpec)
	case "Service":
		return partitionReaderServiceSpecMatches(wantSpec, gotSpec)
	default:
		return false
	}
}

func partitionReaderOwnerRefsMatch(wantRaw, gotRaw any) bool {
	want, okW := wantRaw.([]any)
	got, okG := gotRaw.([]any)
	if !okW || !okG || len(want) != len(got) {
		return false
	}
	for i := range want {
		w, okW := want[i].(map[string]any)
		g, okG := got[i].(map[string]any)
		if !okW || !okG {
			return false
		}
		for _, k := range []string{"apiVersion", "kind", "name", "uid", "controller"} {
			if w[k] != g[k] {
				return false
			}
		}
	}
	return true
}

func partitionReaderDeploymentSpecMatches(want, got map[string]any) bool {
	if want["replicas"] != got["replicas"] {
		return false
	}
	wantSel, _ := want["selector"].(map[string]any)
	gotSel, _ := got["selector"].(map[string]any)
	if wantSel == nil || gotSel == nil || !exactMapMatch(wantSel["matchLabels"], gotSel["matchLabels"]) || hasNonEmptyField(gotSel, "matchExpressions") {
		return false
	}
	wantTpl, _ := want["template"].(map[string]any)
	gotTpl, _ := got["template"].(map[string]any)
	if wantTpl == nil || gotTpl == nil {
		return false
	}
	wantTplMeta, _ := wantTpl["metadata"].(map[string]any)
	gotTplMeta, _ := gotTpl["metadata"].(map[string]any)
	if wantTplMeta == nil || gotTplMeta == nil || !exactMapMatch(wantTplMeta["labels"], gotTplMeta["labels"]) {
		return false
	}
	wantPod, _ := wantTpl["spec"].(map[string]any)
	gotPod, _ := gotTpl["spec"].(map[string]any)
	if wantPod == nil || gotPod == nil {
		return false
	}
	if wantPod["automountServiceAccountToken"] != gotPod["automountServiceAccountToken"] ||
		!exactMapMatch(wantPod["securityContext"], gotPod["securityContext"]) {
		return false
	}
	for _, disallowed := range []string{"hostNetwork", "hostPID", "hostIPC", "shareProcessNamespace", "hostAliases", "hostUsers", "serviceAccountName", "serviceAccount", "initContainers", "ephemeralContainers", "volumes"} {
		if hasNonEmptyField(gotPod, disallowed) {
			return false
		}
	}
	wantContainers, okW := wantPod["containers"].([]any)
	gotContainers, okG := gotPod["containers"].([]any)
	if !okW || !okG || len(wantContainers) != len(gotContainers) {
		return false
	}
	for i := range wantContainers {
		wc, okW := wantContainers[i].(map[string]any)
		gc, okG := gotContainers[i].(map[string]any)
		if !okW || !okG {
			return false
		}
		if wc["name"] != gc["name"] || wc["image"] != gc["image"] ||
			!exactMapMatch(wc["securityContext"], gc["securityContext"]) ||
			!exactValueMatch(wc["ports"], gc["ports"]) ||
			!exactValueMatch(wc["env"], gc["env"]) ||
			!partitionReaderReadinessProbeMatches(wc["readinessProbe"], gc["readinessProbe"]) {
			return false
		}
		for _, disallowed := range []string{"command", "args", "envFrom", "volumeMounts", "volumeDevices", "lifecycle", "livenessProbe", "startupProbe", "workingDir", "stdin", "tty"} {
			if hasNonEmptyField(gc, disallowed) {
				return false
			}
		}
	}
	return true
}

func partitionReaderReadinessProbeMatches(wantRaw, gotRaw any) bool {
	want, okW := wantRaw.(map[string]any)
	got, okG := gotRaw.(map[string]any)
	if !okW || !okG {
		return false
	}
	wantHTTP, okW := want["httpGet"].(map[string]any)
	gotHTTP, okG := got["httpGet"].(map[string]any)
	if !okW || !okG {
		return false
	}
	for k, v := range gotHTTP {
		switch k {
		case "path", "port":
			if v != wantHTTP[k] {
				return false
			}
		case "scheme":
			if v != "HTTP" {
				return false
			}
		default:
			return false
		}
	}
	if gotHTTP["path"] != wantHTTP["path"] || gotHTTP["port"] != wantHTTP["port"] {
		return false
	}
	defaults := map[string]float64{
		"initialDelaySeconds": 0,
		"periodSeconds":       10,
		"timeoutSeconds":      1,
		"successThreshold":    1,
		"failureThreshold":    3,
	}
	for k, v := range got {
		if k == "httpGet" {
			continue
		}
		def, ok := defaults[k]
		if !ok {
			return false
		}
		n, ok := v.(float64)
		if !ok || n != def {
			return false
		}
	}
	return true
}

func partitionReaderServiceSpecMatches(want, got map[string]any) bool {
	if want["type"] != got["type"] ||
		!exactMapMatch(want["selector"], got["selector"]) ||
		!exactValueMatch(want["ports"], got["ports"]) {
		return false
	}
	for _, disallowed := range []string{"externalIPs", "publishNotReadyAddresses", "externalName"} {
		if hasNonEmptyField(got, disallowed) {
			return false
		}
	}
	return true
}

func hasNonEmptyField(m map[string]any, key string) bool {
	v, ok := m[key]
	if !ok || v == nil {
		return false
	}
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	default:
		return true
	}
}

func exactMapMatch(wantRaw, gotRaw any) bool {
	want, okW := wantRaw.(map[string]any)
	got, okG := gotRaw.(map[string]any)
	if !okW || !okG || len(want) != len(got) {
		return false
	}
	for k, v := range want {
		gv, exists := got[k]
		if !exists || !exactValueMatch(v, gv) {
			return false
		}
	}
	return true
}

func exactValueMatch(want, got any) bool {
	switch w := want.(type) {
	case map[string]any:
		return exactMapMatch(w, got)
	case []any:
		g, ok := got.([]any)
		if !ok || len(w) != len(g) {
			return false
		}
		for i := range w {
			if !exactValueMatch(w[i], g[i]) {
				return false
			}
		}
		return true
	default:
		return want == got
	}
}

func partitionReaderOwnedBy(existing map[string]any, ref V1Alpha2ClusterRef) bool {
	meta, ok := existing["metadata"].(map[string]any)
	if !ok {
		return false
	}
	labels, _ := meta["labels"].(map[string]any)
	if labels == nil || labels[partitionReaderRoleLabel] != partitionReaderRoleValue || labels[partitionReaderClusterLabel] != ref.UID {
		return false
	}
	owners, ok := meta["ownerReferences"].([]any)
	if !ok {
		return false
	}
	for _, raw := range owners {
		owner, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		ctrl, _ := owner["controller"].(bool)
		if ctrl && owner["kind"] == "RhizaCluster" && owner["uid"] == ref.UID {
			return true
		}
	}
	return false
}

func pruneOrphanedPartitionReaders(ctx context.Context, kube *Kubernetes, ref V1Alpha2ClusterRef, desiredNames map[string]bool) error {
	selector := url.QueryEscape(partitionReaderClusterLabel + "=" + ref.UID + "," + partitionReaderRoleLabel + "=" + partitionReaderRoleValue)
	type resourceCollection struct {
		path      string
		deleteObj func(context.Context, string, string, string) error
	}
	collections := []resourceCollection{
		{
			path:      "/apis/apps/v1/namespaces/" + url.PathEscape(ref.Namespace) + "/deployments",
			deleteObj: kube.DeleteDeployment,
		},
		{
			path:      "/api/v1/namespaces/" + url.PathEscape(ref.Namespace) + "/services",
			deleteObj: kube.DeleteService,
		},
	}
	for _, col := range collections {
		var list struct {
			Items []map[string]any `json:"items"`
		}
		err := kube.Get(ctx, col.path+"?labelSelector="+selector, &list)
		if err != nil {
			if apiNotFound(err) || (len(desiredNames) == 0 && apiForbidden(err)) {
				continue
			}
			return err
		}
		for _, item := range list.Items {
			meta, _ := item["metadata"].(map[string]any)
			name, _ := meta["name"].(string)
			uid, _ := meta["uid"].(string)
			ns, _ := meta["namespace"].(string)
			if name == "" || uid == "" || desiredNames[name] || (ns != "" && ns != ref.Namespace) || meta["deletionTimestamp"] != nil {
				continue
			}
			if !partitionReaderOwnedBy(item, ref) {
				continue
			}
			delErr := col.deleteObj(ctx, ref.Namespace, name, uid)
			if delErr != nil && !apiNotFound(delErr) {
				return delErr
			}
		}
	}
	return nil
}

func apiForbidden(err error) bool {
	var e *APIError
	return errors.As(err, &e) && e.StatusCode == http.StatusForbidden
}
