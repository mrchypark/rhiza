// Package operatorcontract exposes the minimal public type and helper surface
// that the Rhiza Kubernetes operator requires from Rhiza core without importing
// any internal/* packages. Keeping this boundary explicit allows the operator
// controller to move cleanly into an independent Go submodule (operator/go.mod).
package operatorcontract

import (
	"context"
	"encoding/json"

	"github.com/mrchypark/rhiza/internal/objstore"
	"github.com/mrchypark/rhiza/internal/sqlpolicy"
	"github.com/mrchypark/rhiza/internal/types"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

// Object-store types and helpers.
type (
	Config        = objstore.Config
	MeteredBucket = objstore.MeteredBucket
	Provider      = objstore.Provider
)

const (
	ProviderS3    = objstore.ProviderS3
	ProviderGCS   = objstore.ProviderGCS
	ProviderAzure = objstore.ProviderAzure
)

// ValidateConfig validates an object-store configuration.
func ValidateConfig(cfg Config) error {
	return objstore.ValidateConfig(cfg)
}

// NewBucketWithoutProvisioning opens an object-store bucket without attempting
// to create buckets/containers.
func NewBucketWithoutProvisioning(ctx context.Context, cfg Config) (*MeteredBucket, error) {
	return objstore.NewBucketWithoutProvisioning(ctx, cfg)
}

// ManagedNamespacePrefixes computes the isolated object-store prefixes for a
// managed cluster generation.
func ManagedNamespacePrefixes(root, uid string, generation int64, assignment, cluster string) (configPrefix, finalPrefix string, err error) {
	return objstore.ManagedNamespacePrefixes(root, uid, generation, assignment, cluster)
}

// SQL materialization policy types and protocol constants.
type MaterializationPolicy = sqlpolicy.MaterializationPolicy

const (
	ManagedRequestAppendOnlyApplicationProtocol      = sqlpolicy.ManagedRequestAppendOnlyApplicationProtocol
	ManagedGraphRequestAppendOnlyApplicationProtocol = sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol
	ManagedGraphRequestMaterializationPolicy         = sqlpolicy.ManagedGraphRequestMaterializationPolicy
)

// Core managed-cluster types and constants.
type (
	ClusterID              = types.ClusterID
	ExecutionConfig        = types.ExecutionConfig
	GraphNodePropertyIndex = types.GraphNodePropertyIndex
	KVCommand              = types.KVCommand
	NodeID                 = types.NodeID
	ObjectStoreDurability  = types.ObjectStoreDurability
	SQLCommand             = types.SQLCommand
)

const (
	ObjectStoreDurabilityAsync      = types.ObjectStoreDurabilityAsync
	ObjectStoreDurabilityBeforeAck  = types.ObjectStoreDurabilityBeforeAck
	ManagedApplicationProtocolSQLKV = types.ManagedApplicationProtocolSQLKV
	MaxManagedKVOriginalBytes       = types.MaxManagedKVOriginalBytes
)

func AssembleSQLBatch(items [][]byte) []byte {
	return types.AssembleSQLBatch(items)
}

func DecodeManagedKVOriginal(raw json.RawMessage) (KVCommand, error) {
	return types.DecodeManagedKVOriginal(raw)
}

func DecodeSQLBatch(value []byte) ([]SQLCommand, bool, error) {
	return types.DecodeSQLBatch(value)
}

func EncodeSQLBatchItem(c SQLCommand) ([]byte, error) {
	return types.EncodeSQLBatchItem(c)
}

func ManagedApplicationPolicy(protocol string) (MaterializationPolicy, uint64, error) {
	return types.ManagedApplicationPolicy(protocol)
}

func ManagedBootstrapPlanDigestForProtocol(clusterID string, members []quepaxa.Member, physicalBinding, evidenceFormat string, durability ObjectStoreDurability, reconfiguration bool, protocol string) (string, error) {
	return types.ManagedBootstrapPlanDigestForProtocol(clusterID, members, physicalBinding, evidenceFormat, durability, reconfiguration, protocol)
}

func ManagedClusterID(crUID string, generation int64) (ClusterID, error) {
	return types.ManagedClusterID(crUID, generation)
}

func ManagedKVFingerprint(command KVCommand) ([32]byte, error) {
	return types.ManagedKVFingerprint(command)
}

func ManagedKVPendingWireID(requestID string) (string, error) {
	return types.ManagedKVPendingWireID(requestID)
}

func ManagedNodeID(podUID string) (NodeID, error) {
	return types.ManagedNodeID(podUID)
}

func ManagedStorageBinding(c ExecutionConfig) (string, error) {
	return types.ManagedStorageBinding(c)
}

func SQLFingerprint(command SQLCommand) ([32]byte, error) {
	return types.SQLFingerprint(command)
}

func ValidateManagedGraphExecutionPolicy(value []byte) error {
	return types.ValidateManagedGraphExecutionPolicy(value)
}

func ValidateManagedGraphIndexes(protocol string, indexes []GraphNodePropertyIndex) error {
	return types.ValidateManagedGraphIndexes(protocol, indexes)
}
