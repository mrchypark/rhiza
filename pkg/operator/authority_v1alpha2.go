package operator

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/mrchypark/rhiza/pkg/network"
	opcontract "github.com/mrchypark/rhiza/pkg/operatorcontract"
)

// V1Alpha2WriteRequest is the stable identity of one protected mutation.
type V1Alpha2WriteRequest struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Fingerprint string `json:"fingerprint"`
}

type v1alpha2PendingRequest struct {
	V1Alpha2WriteRequest
	PriorEvidence json.RawMessage             `json:"priorEvidence"`
	OriginalSQL   pendingSQLItem              `json:"originalSQL,omitempty"`
	OriginalKV    json.RawMessage             `json:"originalKV,omitempty"`
	Reservation   *v1alpha2ReservationContext `json:"reservation,omitempty"`
}

const maxPendingSQLBytes = 32 << 10

// A binary SQL item crosses the CRD JSON boundary as a single base64 string.
// Distinguish an omitted original from null, empty or noncanonical evidence.
type pendingSQLItem []byte

func (item *pendingSQLItem) UnmarshalJSON(raw []byte) error {
	var encoded string
	if *item != nil || json.Unmarshal(raw, &encoded) != nil || encoded == "" || len(encoded) > base64.StdEncoding.EncodedLen(maxPendingSQLBytes) {
		return fmt.Errorf("invalid pending SQL envelope")
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(data) > maxPendingSQLBytes || base64.StdEncoding.EncodeToString(data) != encoded {
		return fmt.Errorf("invalid pending SQL base64")
	}
	*item = data
	return nil
}

// A mixed original cannot be reattached to another live authority on reload.
type v1alpha2ReservationContext struct {
	Namespace     string `json:"namespace"`
	Name          string `json:"name"`
	UID           string `json:"uid"`
	LogicalID     string `json:"logicalID"`
	Generation    int64  `json:"generation"`
	DeploymentUID string `json:"deploymentUID"`
	StorageID     string `json:"storageID"`
}

// The retained context is still verified when inspecting historical UNKNOWN.
func reservationContext(view V1Alpha2AuthorityView) *v1alpha2ReservationContext {
	return &v1alpha2ReservationContext{Namespace: view.Owner.Namespace, Name: view.Owner.Name, UID: view.Owner.UID, LogicalID: view.Owner.LogicalID, Generation: view.Generation, DeploymentUID: view.Binding.DeploymentUID, StorageID: view.Binding.StorageID}
}

// V1Alpha2AdmissionSnapshot contains one observed authority, not future permission.
type V1Alpha2AdmissionSnapshot struct {
	status     V1Alpha2StatusSnapshot
	evidence   json.RawMessage
	pending    *v1alpha2PendingRequest
	transition json.RawMessage
}

func (s V1Alpha2AdmissionSnapshot) Authority() V1Alpha2AuthorityView { return s.status.Authority() }
func (s V1Alpha2AdmissionSnapshot) TargetVoterCount() (int, error) {
	return s.status.TargetVoterCount()
}
func (s V1Alpha2AdmissionSnapshot) EverApplicationReserved() bool {
	return s.status.EverApplicationReserved()
}
func (s V1Alpha2AdmissionSnapshot) Evidence() json.RawMessage { return bytes.Clone(s.evidence) }
func (s V1Alpha2AdmissionSnapshot) Pending() (V1Alpha2WriteRequest, bool) {
	if s.pending == nil {
		return V1Alpha2WriteRequest{}, false
	}
	return s.pending.V1Alpha2WriteRequest, true
}
func (s V1Alpha2AdmissionSnapshot) Transition() json.RawMessage { return bytes.Clone(s.transition) }

// PendingKV returns a detached logical intent, not permission to submit it.
func (s V1Alpha2AdmissionSnapshot) PendingKV() (opcontract.KVCommand, bool, error) {
	if s.pending == nil || len(s.pending.OriginalKV) == 0 {
		return opcontract.KVCommand{}, false, nil
	}
	command, err := decodePendingKV(s.pending.OriginalKV, s.pending.V1Alpha2WriteRequest)
	return command, err == nil, err
}

func decodePendingKV(raw json.RawMessage, request V1Alpha2WriteRequest) (opcontract.KVCommand, error) {
	command, err := opcontract.DecodeManagedKVOriginal(raw)
	if err != nil {
		return opcontract.KVCommand{}, err
	}
	id, err := opcontract.ManagedKVPendingWireID(command.RequestID)
	if err != nil {
		return opcontract.KVCommand{}, err
	}
	fingerprint, err := opcontract.ManagedKVFingerprint(command)
	if err != nil || request.Kind != "kv" || request.ID != id || request.Fingerprint != fmt.Sprintf("%x", fingerprint) {
		return opcontract.KVCommand{}, fmt.Errorf("pending KV fingerprint mismatch")
	}
	return command, nil
}

// PendingSQL returns the retained original SQL request; old pending requests may
// have no payload and need the original client to resubmit it.
func (s V1Alpha2AdmissionSnapshot) PendingSQL() (network.ExecuteRequest, bool, error) {
	if s.pending == nil || len(s.pending.OriginalSQL) == 0 {
		return network.ExecuteRequest{}, false, nil
	}
	r, err := decodePendingSQL(s.pending.OriginalSQL, s.pending.V1Alpha2WriteRequest)
	return r, err == nil, err
}

func sqlRequestFingerprint(req network.ExecuteRequest) ([32]byte, error) {
	return opcontract.SQLFingerprint(opcontract.SQLCommand{RequestID: req.RequestID, SQL: req.SQL, Args: req.Args, WantRows: req.WantRows, RequireOne: req.RequireOne, Statements: req.Statements})
}

func decodePendingSQL(raw []byte, request V1Alpha2WriteRequest) (network.ExecuteRequest, error) {
	var r network.ExecuteRequest
	if len(raw) == 0 || len(raw) > maxPendingSQLBytes {
		return r, fmt.Errorf("invalid pending SQL size")
	}
	commands, ok, err := opcontract.DecodeSQLBatch(opcontract.AssembleSQLBatch([][]byte{raw}))
	if err != nil || !ok || len(commands) != 1 || commands[0].Migration != nil {
		return r, fmt.Errorf("invalid pending SQL command")
	}
	command := commands[0]
	canonical, err := opcontract.EncodeSQLBatchItem(command)
	if err != nil || !bytes.Equal(canonical, raw) {
		return r, fmt.Errorf("noncanonical pending SQL command")
	}
	r = network.ExecuteRequest{RequestID: command.RequestID, SQL: command.SQL, Args: command.Args, WantRows: command.WantRows, RequireOne: command.RequireOne, Statements: command.Statements}
	if err := network.ValidateExecuteRequest(r); err != nil {
		return r, err
	}
	f, err := sqlRequestFingerprint(r)
	if err != nil || request.Kind != "sql" || request.ID != r.RequestID || request.Fingerprint != fmt.Sprintf("%x", f) {
		return r, fmt.Errorf("pending SQL fingerprint mismatch")
	}
	return r, nil
}

// LoadV1Alpha2Admission allows inspection of pending state for recovery. It
// never turns missing evidence into a fresh authority.
func LoadV1Alpha2Admission(ctx context.Context, store *V1Alpha2StatusStore, ref V1Alpha2ClusterRef) (V1Alpha2AdmissionSnapshot, error) {
	if store == nil {
		return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("missing authority store")
	}
	s, err := store.Load(ctx, ref)
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, err
	}
	return parseV1Alpha2Admission(s)
}

func validV1Alpha2WriteRequest(r V1Alpha2WriteRequest) bool {
	return len(r.Kind) <= 128 && len(r.ID) <= 256 && len(r.Fingerprint) <= 256 && v1alpha2NonBlank.MatchString(r.Kind) && v1alpha2NonBlank.MatchString(r.ID) && v1alpha2NonBlank.MatchString(r.Fingerprint)
}

func parseV1Alpha2Admission(s V1Alpha2StatusSnapshot) (V1Alpha2AdmissionSnapshot, error) {
	if err := validateManagedMixedProfile(s.object); err != nil {
		return V1Alpha2AdmissionSnapshot{}, err
	}
	protocol, _ := mixedApplicationProtocol(s.object)
	status, err := jsonObject(s.object["status"])
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, err
	}
	for _, key := range []string{"pendingWrite", "pendingRequest", "transition", "evidence"} {
		if _, exists := status[key]; exists {
			return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("ambiguous top-level %s", key)
		}
	}
	auth, err := jsonObject(status["authority"])
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, err
	}
	evidence := auth["evidence"]
	if len(evidence) == 0 || bytes.Equal(bytes.TrimSpace(evidence), []byte("null")) || !json.Valid(evidence) {
		return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("missing application evidence")
	}
	var pending bool
	if len(auth["pendingWrite"]) == 0 || bytes.Equal(bytes.TrimSpace(auth["pendingWrite"]), []byte("null")) || json.Unmarshal(auth["pendingWrite"], &pending) != nil {
		return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("invalid pending write")
	}
	var request *v1alpha2PendingRequest
	if pending && !s.everApplicationReserved {
		return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("pending write lacks reservation history")
	}
	if raw, ok := auth["pendingRequest"]; ok {
		var r v1alpha2PendingRequest
		if !pending || decodeV1Alpha2(raw, &r) != nil || !validV1Alpha2WriteRequest(r.V1Alpha2WriteRequest) || !sameJSON(r.PriorEvidence, evidence) {
			return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("invalid pending request")
		}
		if protocol == "" && r.Reservation != nil {
			return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("reservation context requires mixed protocol")
		}
		if len(r.OriginalSQL) > 0 {
			if _, err := decodePendingSQL(r.OriginalSQL, r.V1Alpha2WriteRequest); err != nil {
				return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("invalid pending SQL: %w", err)
			}
		}
		if len(r.OriginalKV) > 0 {
			if protocol != opcontract.ManagedApplicationProtocolSQLKV || len(r.OriginalSQL) > 0 {
				return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("invalid pending original union")
			}
			if _, err := decodePendingKV(r.OriginalKV, r.V1Alpha2WriteRequest); err != nil {
				return V1Alpha2AdmissionSnapshot{}, err
			}
		}
		if protocol == opcontract.ManagedApplicationProtocolSQLKV && !((r.Kind == "sql" && len(r.OriginalSQL) > 0 && len(r.OriginalKV) == 0) || (r.Kind == "kv" && len(r.OriginalKV) > 0 && len(r.OriginalSQL) == 0)) {
			return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("mixed pending requires exactly one typed original")
		}
		request = &r
	} else if pending {
		return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("pending request identity missing")
	}
	transition := auth["transition"]
	if len(transition) > 0 && !bytes.Equal(bytes.TrimSpace(transition), []byte("null")) {
		if _, err := jsonObject(transition); err != nil {
			return V1Alpha2AdmissionSnapshot{}, fmt.Errorf("invalid transition")
		}
	}
	return V1Alpha2AdmissionSnapshot{status: s, evidence: bytes.Clone(evidence), pending: request, transition: bytes.Clone(transition)}, nil
}

// V1Alpha2CASObservation distinguishes a direct response from a diagnostic
// matching readback; matching readback does not establish writer ownership.
type V1Alpha2CASObservation string

const (
	V1Alpha2CASApplied          V1Alpha2CASObservation = "Applied"
	V1Alpha2CASMatchingReadback V1Alpha2CASObservation = "MatchingReadbackUnknown"
	V1Alpha2CASUnknown          V1Alpha2CASObservation = "Unknown"
)

func hasV1Alpha2Transition(raw json.RawMessage) bool {
	return len(raw) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func updateV1Alpha2Admission(ctx context.Context, store *V1Alpha2StatusStore, old V1Alpha2AdmissionSnapshot, change func(map[string]json.RawMessage)) (V1Alpha2AdmissionSnapshot, V1Alpha2CASObservation, error) {
	return updateV1Alpha2AdmissionStatus(ctx, store, old, func(status, auth map[string]json.RawMessage) { change(auth) })
}

func updateV1Alpha2AdmissionStatus(ctx context.Context, store *V1Alpha2StatusStore, old V1Alpha2AdmissionSnapshot, change func(map[string]json.RawMessage, map[string]json.RawMessage)) (V1Alpha2AdmissionSnapshot, V1Alpha2CASObservation, error) {
	if store == nil || old.status.store != store || old.status.object == nil || old.status.resourceVersion == "" {
		return V1Alpha2AdmissionSnapshot{}, "", fmt.Errorf("invalid admission snapshot")
	}
	p, err := store.path(old.status.ref)
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, "", err
	}
	status, err := jsonObject(old.status.object["status"])
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, "", err
	}
	auth, err := jsonObject(status["authority"])
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, "", err
	}
	change(status, auth)
	status["authority"], err = json.Marshal(auth)
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, "", err
	}
	statusRaw, err := json.Marshal(status)
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, "", err
	}
	obj := make(map[string]json.RawMessage, len(old.status.object))
	for k, v := range old.status.object {
		obj[k] = v
	}
	obj["status"] = statusRaw
	if err := validateManagedMixedTransition(old.status.object, obj); err != nil {
		return V1Alpha2AdmissionSnapshot{}, "", err
	}
	if err := validateManagedMixedProfile(obj); err != nil {
		return V1Alpha2AdmissionSnapshot{}, "", err
	}
	var response map[string]json.RawMessage
	err = store.Kube.Put(ctx, p+"/status", obj, &response)
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusConflict {
		return V1Alpha2AdmissionSnapshot{}, "", fmt.Errorf("%w: %w", ErrV1Alpha2StatusConflict, err)
	}
	if err == nil {
		snap, e := store.snapshot(old.status.ref, response)
		if e == nil && snap.resourceVersion != old.status.resourceVersion && sameJSON(snap.object["status"], statusRaw) {
			result, e := parseV1Alpha2Admission(snap)
			if e == nil {
				return result, V1Alpha2CASApplied, nil
			}
		}
	}
	live, readErr := store.Load(ctx, old.status.ref)
	if readErr == nil && live.resourceVersion != old.status.resourceVersion && sameJSON(live.object["status"], statusRaw) {
		result, e := parseV1Alpha2Admission(live)
		if e == nil {
			return result, V1Alpha2CASMatchingReadback, fmt.Errorf("%w: matching readback does not establish ownership", ErrV1Alpha2StatusOutcomeUnknown)
		}
	}
	if err != nil {
		return V1Alpha2AdmissionSnapshot{}, V1Alpha2CASUnknown, fmt.Errorf("%w: admission update outcome unknown: %w", ErrV1Alpha2StatusOutcomeUnknown, err)
	}
	return V1Alpha2AdmissionSnapshot{}, V1Alpha2CASUnknown, fmt.Errorf("%w: admission update outcome unknown", ErrV1Alpha2StatusOutcomeUnknown)
}
