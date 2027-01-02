package operator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"path"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

const V1Alpha2APIVersion = "rhiza.mrchypark.dev/v1alpha2"

// Status is opaque: no authority or evidence format is selected by this API.
type V1Alpha2Cluster struct {
	APIVersion string                     `json:"apiVersion"`
	Kind       string                     `json:"kind"`
	Metadata   map[string]json.RawMessage `json:"metadata"`
	Spec       V1Alpha2ClusterSpec        `json:"spec"`
	Status     json.RawMessage            `json:"status,omitempty"`
}

type V1Alpha2PodDisruptionBudgetSpec struct {
	Enabled *bool `json:"enabled,omitempty"`
}

type V1Alpha2ClusterSpec struct {
	PersistentVolume            *V1Alpha2PersistentVolume        `json:"persistentVolume,omitempty"`
	RuntimeProfileRef           *V1Alpha2RuntimeProfileRef       `json:"runtimeProfileRef,omitempty"`
	ApplicationProtocol         string                           `json:"applicationProtocol,omitempty"`
	GenesisIntent               *string                          `json:"genesisIntent,omitempty"`
	SeedSource                  *V1Alpha2SeedSource              `json:"seedSource,omitempty"`
	LogicalID                   string                           `json:"logicalID"`
	Replicas                    *int32                           `json:"replicas"`
	Workload                    V1Alpha2Workload                 `json:"workload"`
	AutomaticRecovery           string                           `json:"automaticRecovery,omitempty"`
	FailureGraceSeconds         *int64                           `json:"failureGraceSeconds,omitempty"`
	ProvisionalRetentionSeconds *int64                           `json:"provisionalRetentionSeconds,omitempty"`
	DeletionPolicy              string                           `json:"deletionPolicy,omitempty"`
	PodDisruptionBudget         *V1Alpha2PodDisruptionBudgetSpec `json:"podDisruptionBudget,omitempty"`
	PartitionReaders            []V1Alpha2PartitionReaderSpec    `json:"partitionReaders,omitempty"`
}

func (s V1Alpha2ClusterSpec) PodDisruptionBudgetEnabled() bool {
	return s.PodDisruptionBudget == nil || s.PodDisruptionBudget.Enabled == nil || *s.PodDisruptionBudget.Enabled
}

// V1Alpha2PartitionIndexSpec declares a local SQLite read index on a partition reader.
type V1Alpha2PartitionIndexSpec struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique,omitempty"`
}

// V1Alpha2PartitionReaderSpec declares an independent non-voting partition reader workload.
type V1Alpha2PartitionReaderSpec struct {
	Name                   string                       `json:"name"`
	Partition              string                       `json:"partition"`
	Table                  string                       `json:"table"`
	Kind                   string                       `json:"kind,omitempty"`
	Replicas               int32                        `json:"replicas"`
	RefreshIntervalSeconds int32                        `json:"refreshIntervalSeconds,omitempty"`
	Image                  string                       `json:"image"`
	Port                   int32                        `json:"port,omitempty"`
	SourceServiceName      string                       `json:"sourceServiceName,omitempty"`
	CredentialsSecretName  string                       `json:"credentialsSecretName"`
	AllowAsyncLossConsent  bool                         `json:"allowAsyncLossConsent,omitempty"`
	Indexes                []V1Alpha2PartitionIndexSpec `json:"indexes,omitempty"`
}

// V1Alpha2SeedMember identifies one original source bootstrap voter whose
// public identity is verified against the source archive's generation anchor.
type V1Alpha2SeedMember struct {
	ID        opcontract.NodeID `json:"id"`
	PublicKey quepaxa.PublicKey `json:"publicKey"`
}

// V1Alpha2SeedSource identifies an existing verified object-store archive
// prefix to fork/seed a brand-new RhizaCluster from when genesisIntent == "Seed".
type V1Alpha2SeedSource struct {
	SourcePrefix           string               `json:"sourcePrefix"`
	ExpectedAnchorHash     string               `json:"expectedAnchorHash"`
	SourceBootstrapMembers []V1Alpha2SeedMember `json:"sourceBootstrapMembers"`
}

// ManagedPVC pairs per-ordinal claims with a persistent voter cluster.
func (s V1Alpha2ClusterSpec) ManagedPVC() bool {
	return s.PersistentVolume != nil
}

// V1Alpha2PersistentVolume requests one retained claim per voter.
type V1Alpha2PersistentVolume struct {
	Size             string `json:"size"`
	StorageClassName string `json:"storageClassName,omitempty"`
}

// Runtime profiles are Secret references local to the RhizaCluster namespace.
type V1Alpha2RuntimeProfileRef struct {
	Name string `json:"name"`
	Key  string `json:"key,omitempty"`
}

// Only this intentionally narrow template subset is supported. Unknown pod
// fields and init containers are rejected.
type V1Alpha2Workload struct {
	PodTemplate V1Alpha2PodTemplate `json:"podTemplate"`
}
type V1Alpha2PodTemplate struct {
	Metadata *V1Alpha2PodMetadata `json:"metadata,omitempty"`
	Spec     V1Alpha2PodSpec      `json:"spec"`
}
type V1Alpha2PodMetadata struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}
type V1Alpha2PodSpec struct {
	Containers                    []V1Alpha2Container `json:"containers"`
	Volumes                       []json.RawMessage   `json:"volumes,omitempty"`
	NodeSelector                  map[string]string   `json:"nodeSelector,omitempty"`
	Tolerations                   []json.RawMessage   `json:"tolerations,omitempty"`
	Affinity                      json.RawMessage     `json:"affinity,omitempty"`
	PriorityClassName             string              `json:"priorityClassName,omitempty"`
	TerminationGracePeriodSeconds *int64              `json:"terminationGracePeriodSeconds,omitempty"`
}
type V1Alpha2Container struct {
	Name           string                  `json:"name"`
	Image          string                  `json:"image"`
	Resources      json.RawMessage         `json:"resources,omitempty"`
	Ports          []V1Alpha2ContainerPort `json:"ports,omitempty"`
	ReadinessProbe *V1Alpha2Probe          `json:"readinessProbe,omitempty"`
	VolumeMounts   []V1Alpha2VolumeMount   `json:"volumeMounts,omitempty"`
	Command        []string                `json:"command,omitempty"`
	Args           []string                `json:"args,omitempty"`
	Env            []V1Alpha2EnvVar        `json:"env,omitempty"`
}
type V1Alpha2EnvVar struct {
	Name      string          `json:"name"`
	Value     *string         `json:"value,omitempty"`
	ValueFrom json.RawMessage `json:"valueFrom,omitempty"`
}
type V1Alpha2VolumeMount struct {
	Name             string `json:"name"`
	MountPath        string `json:"mountPath"`
	SubPath          string `json:"subPath,omitempty"`
	ReadOnly         bool   `json:"readOnly,omitempty"`
	MountPropagation string `json:"mountPropagation,omitempty"`
}

type V1Alpha2ContainerPort struct {
	Name          string `json:"name,omitempty"`
	ContainerPort int32  `json:"containerPort"`
	Protocol      string `json:"protocol,omitempty"`
}

type V1Alpha2Probe struct {
	HTTPGet             *V1Alpha2HTTPGet `json:"httpGet,omitempty"`
	InitialDelaySeconds *int32           `json:"initialDelaySeconds,omitempty"`
	PeriodSeconds       *int32           `json:"periodSeconds,omitempty"`
	TimeoutSeconds      *int32           `json:"timeoutSeconds,omitempty"`
	SuccessThreshold    *int32           `json:"successThreshold,omitempty"`
	FailureThreshold    *int32           `json:"failureThreshold,omitempty"`
}
type V1Alpha2HTTPGet struct {
	Path string `json:"path,omitempty"`
	Port int32  `json:"port"`
}

type V1Alpha2Recovery struct {
	APIVersion string                     `json:"apiVersion"`
	Kind       string                     `json:"kind"`
	Metadata   map[string]json.RawMessage `json:"metadata"`
	Spec       V1Alpha2RecoverySpec       `json:"spec"`
	Status     json.RawMessage            `json:"status,omitempty"`
}
type V1Alpha2RecoverySpec struct {
	Target                  V1Alpha2Target `json:"target"`
	ExpectedGeneration      int64          `json:"expectedGeneration"`
	BackoffLimit            *int32         `json:"backoffLimit,omitempty"`
	ActiveDeadlineSeconds   *int64         `json:"activeDeadlineSeconds,omitempty"`
	TTLSecondsAfterFinished *int64         `json:"ttlSecondsAfterFinished,omitempty"`
}
type V1Alpha2Target struct {
	Name string `json:"name"`
	UID  string `json:"uid"`
}

var v1alpha2Name = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
var v1alpha2EnvName = regexp.MustCompile(`^[-._a-zA-Z][-._a-zA-Z0-9]*$`)
var pvcSize = regexp.MustCompile("^[1-9][0-9]{0,5}(Mi|Gi|Ti)$")

// Match Go's Unicode whitespace set explicitly so admission can use the same rule.
var v1alpha2NonBlank = regexp.MustCompile(`[^\t\n\v\f\r \x{0085}\x{00A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}]`)

func ValidateV1Alpha2Cluster(c V1Alpha2Cluster) error {
	if c.Spec.ManagedPVC() {
		v := c.Spec.PersistentVolume
		if !pvcSize.MatchString(v.Size) || v.StorageClassName != "" && !validV1Alpha2ProfileSecretName(v.StorageClassName) {
			return fmt.Errorf("invalid persistent volume size or storage class")
		}
		if c.Spec.GenesisIntent == nil || *c.Spec.GenesisIntent != "Create" || c.Spec.RuntimeProfileRef == nil || c.Spec.ApplicationProtocol == "" || len(c.Spec.Workload.PodTemplate.Spec.Containers) == 0 || c.Spec.AutomaticRecovery != "" && c.Spec.AutomaticRecovery != "OFF" {
			return fmt.Errorf("persistent voters require Create, runtime profile, application protocol, at least one container and automaticRecovery OFF")
		}
	}
	if ref := c.Spec.RuntimeProfileRef; ref != nil {
		if !validV1Alpha2ProfileSecretName(ref.Name) || !validRuntimeProfileKey(runtimeProfileKey(ref)) {
			return fmt.Errorf("invalid same-namespace runtime profile Secret reference")
		}
	}
	// Structural decoding is also used to inspect historical recovery intent.
	// Installed runtime capability is checked separately before initialization.
	if c.Spec.ApplicationProtocol != "" && c.Spec.ApplicationProtocol != opcontract.ManagedApplicationProtocolSQLKV {
		if _, _, err := opcontract.ManagedApplicationPolicy(c.Spec.ApplicationProtocol); err != nil {
			return fmt.Errorf("unsupported application protocol")
		}
	}
	if c.Spec.ApplicationProtocol != "" && (c.Spec.GenesisIntent == nil || !validV1Alpha2GenesisIntent(*c.Spec.GenesisIntent)) {
		return fmt.Errorf("mixed application protocol requires new genesis intent")
	}
	if c.APIVersion != V1Alpha2APIVersion || c.Kind != "RhizaCluster" {
		return fmt.Errorf("expected v1alpha2 RhizaCluster")
	}
	if !v1alpha2NonBlank.MatchString(c.Spec.LogicalID) || utf8.RuneCountInString(c.Spec.LogicalID) > 256 {
		return fmt.Errorf("logicalID is required")
	}
	if c.Spec.GenesisIntent != nil && !validV1Alpha2GenesisIntent(*c.Spec.GenesisIntent) {
		return fmt.Errorf("invalid genesisIntent")
	}
	if c.Spec.GenesisIntent != nil && *c.Spec.GenesisIntent == "Seed" {
		if err := validateV1Alpha2SeedSpec(c.Spec); err != nil {
			return err
		}
	} else if c.Spec.SeedSource != nil {
		return fmt.Errorf("seedSource requires genesisIntent Seed")
	}
	if c.Spec.Replicas == nil || *c.Spec.Replicas < 3 || *c.Spec.Replicas > 64 {
		return fmt.Errorf("replicas must be between 3 and 64")
	}
	if c.Spec.AutomaticRecovery != "" && c.Spec.AutomaticRecovery != "OFF" && c.Spec.AutomaticRecovery != "A" && c.Spec.AutomaticRecovery != "B" {
		return fmt.Errorf("invalid automaticRecovery")
	}
	if c.Spec.DeletionPolicy != "" && c.Spec.DeletionPolicy != "Orphan" && c.Spec.DeletionPolicy != "Delete" {
		return fmt.Errorf("invalid deletionPolicy")
	}
	if v := c.Spec.FailureGraceSeconds; v != nil && (*v < 0 || *v > math.MaxInt64/int64(time.Second)) {
		return fmt.Errorf("invalid failureGraceSeconds")
	}
	if v := c.Spec.ProvisionalRetentionSeconds; v != nil && (*v < 0 || *v > math.MaxInt64/int64(time.Second)) {
		return fmt.Errorf("invalid provisionalRetentionSeconds")
	}
	if c.Spec.PodDisruptionBudget != nil && c.Spec.PodDisruptionBudget.Enabled == nil {
		return fmt.Errorf("podDisruptionBudget.enabled is required")
	}
	if err := validateV1Alpha2PodTemplate(c.Spec.Workload.PodTemplate); err != nil {
		return err
	}
	return validatePartitionReaderStructural(c.Spec.PartitionReaders)
}

func validateV1Alpha2PodTemplate(tpl V1Alpha2PodTemplate) error {
	if err := validateV1Alpha2PodMetadata(tpl.Metadata); err != nil {
		return err
	}
	podSpec := tpl.Spec
	if podSpec.TerminationGracePeriodSeconds != nil && *podSpec.TerminationGracePeriodSeconds < 30 {
		return fmt.Errorf("terminationGracePeriodSeconds must be >= 30")
	}
	if len(bytes.TrimSpace(podSpec.Affinity)) > 0 {
		var aff map[string]json.RawMessage
		if decodeV1Alpha2(podSpec.Affinity, &aff) != nil {
			return fmt.Errorf("invalid podTemplate.spec.affinity")
		}
	}
	for _, rawTol := range podSpec.Tolerations {
		var tol map[string]json.RawMessage
		if decodeV1Alpha2(rawTol, &tol) != nil {
			return fmt.Errorf("invalid podTemplate.spec.tolerations entry")
		}
	}
	seenVols, err := validateV1Alpha2Volumes(podSpec.Volumes)
	if err != nil {
		return err
	}
	containers := podSpec.Containers
	// This phase-one template resource bound is not proof of voter membership.
	if len(containers) == 0 || len(containers) > 64 {
		return fmt.Errorf("podTemplate requires between 1 and 64 containers")
	}
	seen := make(map[string]bool, len(containers))
	for _, container := range containers {
		if len(container.Name) > 63 || !v1alpha2Name.MatchString(container.Name) || strings.Contains(container.Name, ".") || !v1alpha2NonBlank.MatchString(container.Image) || utf8.RuneCountInString(container.Image) > 2048 || seen[container.Name] || strings.HasPrefix(container.Name, "rhiza-") {
			return fmt.Errorf("invalid, duplicate, or reserved container name or image")
		}
		if err := validateV1Alpha2Container(container, seenVols); err != nil {
			return err
		}
		seen[container.Name] = true
	}
	return nil
}

func validateV1Alpha2PodMetadata(m *V1Alpha2PodMetadata) error {
	if m == nil {
		return nil
	}
	for k := range m.Labels {
		if strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
			return fmt.Errorf("reserved pod label key %q", k)
		}
	}
	for k := range m.Annotations {
		if strings.HasPrefix(k, "rhiza.mrchypark.dev/") {
			return fmt.Errorf("reserved pod annotation key %q", k)
		}
	}
	return nil
}

func validateV1Alpha2Volumes(volumes []json.RawMessage) (map[string]bool, error) {
	seen := make(map[string]bool, len(volumes))
	for _, raw := range volumes {
		var vol struct {
			Name string `json:"name"`
		}
		if json.Unmarshal(raw, &vol) != nil || vol.Name == "" {
			return nil, fmt.Errorf("invalid pod volume entry: name is required")
		}
		if vol.Name == "rhiza-data" || vol.Name == "rhiza-runtime-profile" || vol.Name == "tmp" || strings.HasPrefix(vol.Name, "kube-api-access-") {
			return nil, fmt.Errorf("reserved pod volume name %q", vol.Name)
		}
		if seen[vol.Name] {
			return nil, fmt.Errorf("duplicate pod volume name %q", vol.Name)
		}
		seen[vol.Name] = true
	}
	return seen, nil
}

func validateV1Alpha2Container(c V1Alpha2Container, volumes map[string]bool) error {
	if len(bytes.TrimSpace(c.Resources)) > 0 {
		var res map[string]json.RawMessage
		if decodeV1Alpha2(c.Resources, &res) != nil || len(res) == 0 {
			return fmt.Errorf("invalid container resources")
		}
		for k := range res {
			if k != "requests" && k != "limits" {
				return fmt.Errorf("unsupported container resources key %q", k)
			}
		}
	}
	var httpPort, peerPort int32
	for _, p := range c.Ports {
		if p.ContainerPort < 1 || p.ContainerPort > 65535 {
			return fmt.Errorf("invalid container port %d", p.ContainerPort)
		}
		proto := strings.ToUpper(p.Protocol)
		if proto == "" {
			proto = "TCP"
		}
		if proto != "TCP" && proto != "UDP" {
			return fmt.Errorf("unsupported container port protocol %q", p.Protocol)
		}
		switch p.Name {
		case "http", "":
			if proto != "TCP" {
				return fmt.Errorf("http container port must use TCP")
			}
			if httpPort != 0 {
				return fmt.Errorf("duplicate http container port")
			}
			httpPort = p.ContainerPort
		case "peer-quic":
			if proto != "UDP" {
				return fmt.Errorf("peer-quic container port must use UDP")
			}
			if peerPort != 0 {
				return fmt.Errorf("duplicate peer-quic container port")
			}
			peerPort = p.ContainerPort
		default:
			return fmt.Errorf("unsupported container port name %q", p.Name)
		}
	}
	if httpPort != 0 && peerPort != 0 && httpPort == peerPort {
		return fmt.Errorf("http and peer-quic container ports must differ")
	}
	if p := c.ReadinessProbe; p != nil {
		if p.HTTPGet != nil && (p.HTTPGet.Port < 1 || p.HTTPGet.Port > 65535 || (p.HTTPGet.Path != "" && !strings.HasPrefix(p.HTTPGet.Path, "/"))) {
			return fmt.Errorf("invalid readinessProbe httpGet")
		}
		if p.InitialDelaySeconds != nil && *p.InitialDelaySeconds < 0 {
			return fmt.Errorf("invalid readinessProbe initialDelaySeconds")
		}
		if p.PeriodSeconds != nil && *p.PeriodSeconds <= 0 {
			return fmt.Errorf("invalid readinessProbe periodSeconds")
		}
		if p.TimeoutSeconds != nil && *p.TimeoutSeconds <= 0 {
			return fmt.Errorf("invalid readinessProbe timeoutSeconds")
		}
		if p.SuccessThreshold != nil && *p.SuccessThreshold <= 0 {
			return fmt.Errorf("invalid readinessProbe successThreshold")
		}
		if p.FailureThreshold != nil && *p.FailureThreshold <= 0 {
			return fmt.Errorf("invalid readinessProbe failureThreshold")
		}
	}
	for _, m := range c.VolumeMounts {
		if m.Name == "" || m.MountPath == "" || !strings.HasPrefix(m.MountPath, "/") {
			return fmt.Errorf("volumeMount name and absolute mountPath are required")
		}
		if m.MountPropagation != "" && m.MountPropagation != "None" {
			return fmt.Errorf("unsupported volumeMount mountPropagation %q", m.MountPropagation)
		}
		if m.Name == "rhiza-data" || m.Name == "rhiza-runtime-profile" || m.Name == "tmp" || strings.HasPrefix(m.Name, "kube-api-access-") {
			return fmt.Errorf("reserved volumeMount name %q", m.Name)
		}
		if volumes != nil && !volumes[m.Name] {
			return fmt.Errorf("volumeMount %q references unknown volume", m.Name)
		}
		cleaned := path.Clean(m.MountPath)
		if isReservedMountPath(cleaned) {
			return fmt.Errorf("reserved volumeMount mountPath %q", m.MountPath)
		}
	}
	if err := validateV1Alpha2Env(c.Env); err != nil {
		return err
	}
	return nil
}

func validateV1Alpha2Env(env []V1Alpha2EnvVar) error {
	if len(env) > 64 {
		return fmt.Errorf("container env exceeds 64 entries")
	}
	seen := map[string]bool{}
	for _, e := range env {
		if e.Name == "" || len(e.Name) > 253 || !v1alpha2EnvName.MatchString(e.Name) || seen[e.Name] {
			return fmt.Errorf("invalid or duplicate container env name")
		}
		switch e.Name {
		case "POD_UID", "POD_NAME", "POD_NAMESPACE", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID":
			return fmt.Errorf("reserved container env name %q", e.Name)
		}
		seen[e.Name] = true
		if e.Value != nil && len(e.ValueFrom) > 0 {
			return fmt.Errorf("container env must set value or valueFrom")
		}
		if e.Value != nil && len(*e.Value) > 8192 {
			return fmt.Errorf("container env value is too large")
		}
		if len(e.ValueFrom) == 0 {
			continue
		}
		var source map[string]json.RawMessage
		if decodeV1Alpha2(e.ValueFrom, &source) != nil || len(source) != 1 {
			return fmt.Errorf("invalid container env valueFrom")
		}
		for key, raw := range source {
			switch key {
			case "secretKeyRef", "configMapKeyRef":
				var ref struct {
					Name     string
					Key      string
					Optional *bool
				}
				if json.Unmarshal(raw, &ref) != nil || ref.Name == "" || len(ref.Name) > 253 || !v1alpha2Name.MatchString(ref.Name) || ref.Key == "" || len(ref.Key) > 253 {
					return fmt.Errorf("invalid container env %s", key)
				}
			case "fieldRef":
				var ref struct {
					APIVersion string
					FieldPath  string
				}
				if json.Unmarshal(raw, &ref) != nil || ref.FieldPath == "" || len(ref.FieldPath) > 253 || ref.APIVersion != "" && ref.APIVersion != "v1" {
					return fmt.Errorf("invalid container env fieldRef")
				}
			default:
				return fmt.Errorf("unsupported container env source")
			}
		}
	}
	return nil

}

func isReservedMountPath(cleaned string) bool {
	switch cleaned {
	case "/", "/var", "/var/lib", "/etc", "/etc/rhiza", "/var/run", "/var/run/secrets", "/var/run/secrets/kubernetes.io":
		return true
	}
	return cleaned == "/var/lib/rhiza" || strings.HasPrefix(cleaned, "/var/lib/rhiza/") ||
		cleaned == "/etc/rhiza/managed" || strings.HasPrefix(cleaned, "/etc/rhiza/managed/") ||
		cleaned == "/tmp" || strings.HasPrefix(cleaned, "/tmp/") ||
		cleaned == "/var/run/secrets/kubernetes.io/serviceaccount" || strings.HasPrefix(cleaned, "/var/run/secrets/kubernetes.io/serviceaccount/")
}

func ValidateV1Alpha2Recovery(r V1Alpha2Recovery) error {
	if r.APIVersion != V1Alpha2APIVersion || r.Kind != "RhizaRecovery" {
		return fmt.Errorf("expected v1alpha2 RhizaRecovery")
	}
	if len(r.Spec.Target.Name) > 253 || !v1alpha2Name.MatchString(r.Spec.Target.Name) || !v1alpha2NonBlank.MatchString(r.Spec.Target.UID) {
		return fmt.Errorf("target name and UID are required")
	}
	if r.Spec.ExpectedGeneration < 0 {
		return fmt.Errorf("expectedGeneration must be nonnegative")
	}
	if v := r.Spec.BackoffLimit; v != nil && *v < 0 {
		return fmt.Errorf("backoffLimit must be nonnegative")
	}
	if v := r.Spec.ActiveDeadlineSeconds; v != nil && *v <= 0 {
		return fmt.Errorf("activeDeadlineSeconds must be positive")
	}
	if v := r.Spec.TTLSecondsAfterFinished; v != nil && *v < 0 {
		return fmt.Errorf("ttlSecondsAfterFinished must be nonnegative")
	}
	return nil
}

func ValidateV1Alpha2ClusterUpdate(old, next V1Alpha2Cluster) error {
	if err := ValidateV1Alpha2Cluster(old); err != nil {
		return fmt.Errorf("invalid old cluster: %w", err)
	}
	if err := ValidateV1Alpha2Cluster(next); err != nil {
		return err
	}
	if err := validateV1Alpha2MetadataUpdate(old.Metadata, next.Metadata); err != nil {
		return err
	}
	previous := old.Spec
	comparableNext := next.Spec
	if previous.ManagedPVC() && next.Spec.ManagedPVC() {
		previous = normalizePVCDefaults(previous)
		comparableNext = normalizePVCDefaults(comparableNext)
		previous.Replicas = comparableNext.Replicas
		previous.PodDisruptionBudget = comparableNext.PodDisruptionBudget
		previous.PartitionReaders = comparableNext.PartitionReaders
	}
	if !reflect.DeepEqual(old.Spec.PersistentVolume, next.Spec.PersistentVolume) || old.Spec.PersistentVolume != nil && !reflect.DeepEqual(previous, comparableNext) {
		return fmt.Errorf("persistent voter configuration is immutable")
	}
	if *old.Spec.Replicas != *next.Spec.Replicas {
		status, err := jsonObject(old.Status)
		if err != nil || len(status["genesis"]) == 0 || bytes.Equal(bytes.TrimSpace(status["genesis"]), []byte("null")) {
			return fmt.Errorf("replicas cannot change before genesis")
		}
	}
	if !reflect.DeepEqual(old.Spec.Workload, next.Spec.Workload) && len(old.Status) > 0 && !bytes.Equal(bytes.TrimSpace(old.Status), []byte("null")) {
		if status, err := jsonObject(old.Status); err == nil {
			if auth, err := jsonObject(status["authority"]); err == nil && hasV1Alpha2Transition(auth["transition"]) {
				return fmt.Errorf("workload cannot change while a recovery transition is reserved")
			}
		}
	}
	if !sameRuntimeProfileRef(old.Spec.RuntimeProfileRef, next.Spec.RuntimeProfileRef) || !reflect.DeepEqual(old.Spec.GenesisIntent, next.Spec.GenesisIntent) || !reflect.DeepEqual(old.Spec.SeedSource, next.Spec.SeedSource) || old.Spec.LogicalID != next.Spec.LogicalID || old.Spec.ApplicationProtocol != next.Spec.ApplicationProtocol || !compatibleWorkloadUpdate(old.Spec.Workload, next.Spec.Workload) || !validNoPVCImageUpdate(old.Spec.Workload, next.Spec.Workload) {
		return fmt.Errorf("unsupported cluster identity or workload update")
	}
	return nil
}

func normalizePVCDefaults(s V1Alpha2ClusterSpec) V1Alpha2ClusterSpec {
	if s.AutomaticRecovery == "" {
		s.AutomaticRecovery = "OFF"
	}
	if s.FailureGraceSeconds == nil {
		v := int64(30)
		s.FailureGraceSeconds = &v
	}
	if s.DeletionPolicy == "" {
		s.DeletionPolicy = "Orphan"
	}
	if s.ProvisionalRetentionSeconds == nil {
		v := int64(172800)
		s.ProvisionalRetentionSeconds = &v
	}
	return s
}

func sameRuntimeProfileRef(old, next *V1Alpha2RuntimeProfileRef) bool {
	if old == nil || next == nil {
		return old == nil && next == nil
	}
	return old.Name == next.Name && runtimeProfileKey(old) == runtimeProfileKey(next)
}

// Only the first container is positional. Peer ports remain bound to their
// original container names, including across sidecar list edits.
func compatibleWorkloadUpdate(old, next V1Alpha2Workload) bool {
	a, b := old.PodTemplate.Spec.Containers, next.PodTemplate.Spec.Containers
	if len(a) == 0 || len(b) == 0 || a[0].Name != b[0].Name {
		return false
	}
	peers := make(map[string]int32)
	for _, c := range a {
		if port := peerPortOf(c.Ports); port != 0 {
			peers[c.Name] = port
		}
	}
	for _, c := range b {
		if peers[c.Name] != peerPortOf(c.Ports) {
			return false
		}
		delete(peers, c.Name)
	}
	return len(peers) == 0
}

func validNoPVCImageUpdate(old, next V1Alpha2Workload) bool {
	a, b := old.PodTemplate.Spec.Containers, next.PodTemplate.Spec.Containers
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	images := make(map[string]string, len(a))
	for _, c := range a {
		images[c.Name] = c.Image
	}
	for _, c := range b {
		if images[c.Name] != c.Image && !pinnedGuardImage(c.Image) {
			return false
		}
	}
	return true
}

func peerPortOf(ports []V1Alpha2ContainerPort) int32 {
	for _, p := range ports {
		if p.Name == "peer-quic" {
			return p.ContainerPort
		}
	}
	return 0
}

func effectiveBackoff(v *int32) int32 {
	if v == nil {
		return 6
	}
	return *v
}
func ValidateV1Alpha2RecoveryUpdate(old, next V1Alpha2Recovery) error {
	if err := ValidateV1Alpha2Recovery(old); err != nil {
		return fmt.Errorf("invalid old recovery: %w", err)
	}
	if err := ValidateV1Alpha2Recovery(next); err != nil {
		return err
	}
	if err := validateV1Alpha2MetadataUpdate(old.Metadata, next.Metadata); err != nil {
		return err
	}
	if old.Spec.Target != next.Spec.Target || old.Spec.ExpectedGeneration != next.Spec.ExpectedGeneration || effectiveBackoff(old.Spec.BackoffLimit) != effectiveBackoff(next.Spec.BackoffLimit) || !reflect.DeepEqual(old.Spec.ActiveDeadlineSeconds, next.Spec.ActiveDeadlineSeconds) {
		return fmt.Errorf("recovery intent and effective budget are immutable")
	}
	return nil
}

// Identical metadata is not proof of live identity or authorization. The
// runtime must independently verify the target against the live object.
func validateV1Alpha2MetadataUpdate(old, next map[string]json.RawMessage) error {
	for _, key := range []string{"name", "namespace", "uid"} {
		oldRaw, oldOK := old[key]
		nextRaw, nextOK := next[key]
		if !oldOK {
			continue
		}
		if !nextOK || bytes.Equal(bytes.TrimSpace(oldRaw), []byte("null")) || bytes.Equal(bytes.TrimSpace(nextRaw), []byte("null")) {
			return fmt.Errorf("metadata.%s must remain present and nonempty", key)
		}
		var oldValue, nextValue string
		if err := json.Unmarshal(oldRaw, &oldValue); err != nil {
			return fmt.Errorf("invalid old metadata.%s: %w", key, err)
		}
		if err := json.Unmarshal(nextRaw, &nextValue); err != nil {
			return fmt.Errorf("invalid new metadata.%s: %w", key, err)
		}
		if !v1alpha2NonBlank.MatchString(oldValue) || !v1alpha2NonBlank.MatchString(nextValue) || oldValue != nextValue {
			return fmt.Errorf("metadata.%s is immutable", key)
		}
	}
	return nil
}

// DecodeV1Alpha2Cluster and DecodeV1Alpha2Recovery reject unsupported wire
// fields. In particular target.namespace cannot silently become same-namespace.
func DecodeV1Alpha2Cluster(data []byte) (V1Alpha2Cluster, error) {
	var c V1Alpha2Cluster
	if err := decodeV1Alpha2(data, &c); err != nil {
		return c, err
	}
	return c, ValidateV1Alpha2Cluster(c)
}

// V1Alpha2ClusterBootstrapProbe is the narrow RhizaCluster contract consumed
// by embedded runtimes, Managed PVC pod checks, and bootstrap init containers.
// Operator-only spec fields (such as podDisruptionBudget or future operator
// extensions) are intentionally excluded so runtime binaries stay compatible
// with newer operator CRDs while DecodeV1Alpha2Cluster keeps strict full-spec
// validation for the operator controller.
type V1Alpha2ClusterBootstrapProbe struct {
	APIVersion          string
	Kind                string
	Metadata            map[string]json.RawMessage
	LogicalID           string
	GenesisIntent       string
	ApplicationProtocol string
	Replicas            int32
	PersistentVolume    *V1Alpha2PersistentVolume
	Status              json.RawMessage
}

// ManagedPVC reports whether the probed cluster declares persistent voter claims.
func (p V1Alpha2ClusterBootstrapProbe) ManagedPVC() bool {
	return p.PersistentVolume != nil
}

// DecodeV1Alpha2ClusterBootstrapProbe validates the top-level RhizaCluster
// envelope and every runtime-consumed spec field while tolerating unknown
// operator-only spec fields. Retired legacy spec keys and case-variant spoofs
// of runtime-consumed or retired keys remain strictly rejected.
func DecodeV1Alpha2ClusterBootstrapProbe(data []byte) (V1Alpha2ClusterBootstrapProbe, error) {
	var env struct {
		APIVersion string                     `json:"apiVersion"`
		Kind       string                     `json:"kind"`
		Metadata   map[string]json.RawMessage `json:"metadata"`
		Spec       map[string]json.RawMessage `json:"spec"`
		Status     json.RawMessage            `json:"status,omitempty"`
	}
	if err := decodeV1Alpha2(data, &env); err != nil {
		return V1Alpha2ClusterBootstrapProbe{}, err
	}
	if env.APIVersion != V1Alpha2APIVersion || env.Kind != "RhizaCluster" {
		return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("expected v1alpha2 RhizaCluster")
	}
	if env.Metadata == nil {
		return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("cluster metadata is required")
	}
	if env.Spec == nil {
		return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("cluster spec is required")
	}
	retiredLegacyKeys := map[string]struct{}{
		"membership":     {},
		"fence":          {},
		"statefulset":    {},
		"container":      {},
		"adoptclusterid": {},
		"automatic":      {},
		"policy":         {},
		"bootstrap":      {},
		"clusterdomain":  {},
		"anchorid":       {},
		"httpport":       {},
		"peerport":       {},
		"voterpods":      {},
		"votercount":     {},
	}
	canonicalRuntimeKeys := map[string]string{
		"logicalid":           "logicalID",
		"genesisintent":       "genesisIntent",
		"replicas":            "replicas",
		"applicationprotocol": "applicationProtocol",
		"persistentvolume":    "persistentVolume",
		"runtimeprofileref":   "runtimeProfileRef",
		"automaticrecovery":   "automaticRecovery",
	}
	seenLower := make(map[string]string, len(env.Spec))
	for k := range env.Spec {
		lower := strings.ToLower(k)
		if prev, dup := seenLower[lower]; dup {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("duplicate spec field %q / %q", prev, k)
		}
		seenLower[lower] = k
		if _, retired := retiredLegacyKeys[lower]; retired {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("unsupported legacy spec field %q", k)
		}
		if canonical, runtimeKey := canonicalRuntimeKeys[lower]; runtimeKey && k != canonical {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("non-canonical spec field %q (expected %q)", k, canonical)
		}
	}
	isNull := func(raw json.RawMessage) bool {
		return len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
	}
	var logicalID string
	if raw := env.Spec["logicalID"]; isNull(raw) || json.Unmarshal(raw, &logicalID) != nil || !v1alpha2NonBlank.MatchString(logicalID) || utf8.RuneCountInString(logicalID) > 256 {
		return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("logicalID is required")
	}
	var genesisIntent string
	if raw := env.Spec["genesisIntent"]; isNull(raw) || json.Unmarshal(raw, &genesisIntent) != nil || !validV1Alpha2GenesisIntent(genesisIntent) {
		return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("invalid genesisIntent")
	}
	var replicas int32
	if raw := env.Spec["replicas"]; isNull(raw) || json.Unmarshal(raw, &replicas) != nil || replicas < 3 || replicas > 64 {
		return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("replicas must be between 3 and 64")
	}
	var protocol string
	if raw, present := env.Spec["applicationProtocol"]; present {
		if isNull(raw) || json.Unmarshal(raw, &protocol) != nil || protocol == "" {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("unsupported application protocol")
		}
		if protocol != opcontract.ManagedApplicationProtocolSQLKV {
			if _, _, err := opcontract.ManagedApplicationPolicy(protocol); err != nil {
				return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("unsupported application protocol")
			}
		}
	}
	var pv *V1Alpha2PersistentVolume
	if raw, present := env.Spec["persistentVolume"]; present && !isNull(raw) {
		var parsed V1Alpha2PersistentVolume
		if err := decodeV1Alpha2(raw, &parsed); err != nil {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("invalid persistent volume: %w", err)
		}
		if !pvcSize.MatchString(parsed.Size) || parsed.StorageClassName != "" && !validV1Alpha2ProfileSecretName(parsed.StorageClassName) {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("invalid persistent volume size or storage class")
		}
		var profileRef V1Alpha2RuntimeProfileRef
		rawRef, hasRef := env.Spec["runtimeProfileRef"]
		if !hasRef || isNull(rawRef) || decodeV1Alpha2(rawRef, &profileRef) != nil || !validV1Alpha2ProfileSecretName(profileRef.Name) || !validRuntimeProfileKey(runtimeProfileKey(&profileRef)) {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("persistent voters require Create, runtime profile, application protocol and automaticRecovery OFF")
		}
		var autoRec string
		if rawAuto, hasAuto := env.Spec["automaticRecovery"]; hasAuto {
			if isNull(rawAuto) || json.Unmarshal(rawAuto, &autoRec) != nil {
				return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("invalid automaticRecovery")
			}
		}
		if genesisIntent != "Create" || protocol == "" || (autoRec != "" && autoRec != "OFF") {
			return V1Alpha2ClusterBootstrapProbe{}, fmt.Errorf("persistent voters require Create, runtime profile, application protocol and automaticRecovery OFF")
		}
		pv = &parsed
	}
	return V1Alpha2ClusterBootstrapProbe{
		APIVersion:          env.APIVersion,
		Kind:                env.Kind,
		Metadata:            env.Metadata,
		LogicalID:           logicalID,
		GenesisIntent:       genesisIntent,
		ApplicationProtocol: protocol,
		Replicas:            replicas,
		PersistentVolume:    pv,
		Status:              env.Status,
	}, nil
}
func DecodeV1Alpha2Recovery(data []byte) (V1Alpha2Recovery, error) {
	var r V1Alpha2Recovery
	if err := decodeV1Alpha2(data, &r); err != nil {
		return r, err
	}
	var raw struct {
		Spec map[string]json.RawMessage `json:"spec"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return r, err
	}
	if v, ok := raw.Spec["expectedGeneration"]; !ok || bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
		return r, fmt.Errorf("expectedGeneration is required")
	}
	return r, ValidateV1Alpha2Recovery(r)
}
func decodeV1Alpha2(data []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}
