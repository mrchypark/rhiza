package operator

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
)

// ValidGuardBearerToken is the byte-level credential format accepted by the
// scoped reference host. It validates format, not cryptographic entropy.
func ValidGuardBearerToken(token string) bool {
	if len(token) == 0 || len(token) > 4096 {
		return false
	}
	for i := 0; i < len(token); i++ {
		if token[i] < 0x21 || token[i] > 0x7e {
			return false
		}
	}
	return true
}

// V1Alpha2GuardSQLSecret identifies one immutable, single-key SQL Secret.
// SHA256 is the lower-case hexadecimal digest of the credential bytes.
type V1Alpha2GuardSQLSecret struct {
	Name   string `json:"name"`
	Key    string `json:"key"`
	UID    string `json:"uid"`
	SHA256 string `json:"sha256"`
}

// verifyGuardedSQLSecret is only a point-in-time observation. It does not
// revoke already mounted credentials or authorize SQL traffic by itself.
func verifyGuardedSQLSecret(ctx context.Context, k *Kubernetes, binding V1Alpha2GuardSQLSecret, profileSecretName, adminToken string) error {
	invalid := errors.New("unverified SQL credential Secret")
	want, decodeErr := hex.DecodeString(binding.SHA256)
	if k == nil || !validNamespace(k.Namespace) || !validGuardSQLSecret(binding, profileSecretName) || decodeErr != nil || adminToken == "" {
		return invalid
	}
	var secret struct {
		APIVersion string                    `json:"apiVersion"`
		Kind       string                    `json:"kind"`
		Immutable  bool                      `json:"immutable"`
		Metadata   v1alpha2BootstrapMetadata `json:"metadata"`
		Data       map[string][]byte         `json:"data"`
	}
	if err := k.Get(ctx, "/api/v1/namespaces/"+k.Namespace+"/secrets/"+binding.Name, &secret); err != nil {
		return invalid
	}
	if secret.APIVersion != "v1" || secret.Kind != "Secret" || !secret.Immutable || secret.Metadata.Namespace != k.Namespace || secret.Metadata.Name != binding.Name || secret.Metadata.UID != binding.UID || secret.Metadata.DeletionTimestamp != nil || len(secret.Data) != 1 {
		return invalid
	}
	token, ok := secret.Data[binding.Key]
	if !ok || len(token) < 32 || !ValidGuardBearerToken(string(token)) {
		return invalid
	}
	digest := sha256.Sum256(token)
	adminDigest := sha256.Sum256([]byte(adminToken))
	if subtle.ConstantTimeCompare(digest[:], want) != 1 || subtle.ConstantTimeCompare(digest[:], adminDigest[:]) == 1 {
		return invalid
	}
	return nil
}

// VerifyGuardSQLSecret checks the current Kubernetes object against a pinned
// identity. A successful call is point-in-time evidence, not a lease or fence.
func VerifyGuardSQLSecret(ctx context.Context, k *Kubernetes, binding V1Alpha2GuardSQLSecret, profileSecretName, adminToken string) error {
	return verifyGuardedSQLSecret(ctx, k, binding, profileSecretName, adminToken)
}

func validGuardSQLSecret(binding V1Alpha2GuardSQLSecret, profileSecretName string) bool {
	digest, err := hex.DecodeString(binding.SHA256)
	return validV1Alpha2ProfileSecretName(binding.Name) && binding.Name != profileSecretName && validRuntimeProfileKey(binding.Key) && binding.UID != "" && v1alpha2NonBlank.MatchString(binding.UID) && err == nil && len(digest) == sha256.Size && hex.EncodeToString(digest) == binding.SHA256 && binding.SHA256 != "0000000000000000000000000000000000000000000000000000000000000000"
}
