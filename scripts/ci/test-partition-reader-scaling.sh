#!/bin/sh
set -eu
umask 077

: "${RUNNER_TEMP:=$(mktemp -d "${TMPDIR:-/tmp}/rhiza-pr-scale.XXXXXXXX")}"
: "${GITHUB_RUN_ID:=local}"
: "${GITHUB_RUN_ATTEMPT:=1}"

logs="$RUNNER_TEMP/partition-reader-scaling"
mkdir -p "$logs"
nonce=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
[ "${#nonce}" -eq 16 ] || { echo 'random nonce unavailable' >&2; exit 1; }
cluster="pr-scale-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}-${nonce}"
context="kind-$cluster"
namespace="pr-scale-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
probe_image="rhiza-partition-probe:e2e-${nonce}"
kubeconfig="$RUNNER_TEMP/pr-scale-$nonce.kubeconfig"
tokenfile="$RUNNER_TEMP/pr-scale-$nonce.token"
cafile="$RUNNER_TEMP/pr-scale-$nonce.ca"
builddir="$RUNNER_TEMP/pr-scale-build-$nonce"
owned=0

cleanup() {
  result=$?
  trap - EXIT HUP INT TERM
  if [ "$owned" -eq 1 ]; then
    kubectl --kubeconfig "$kubeconfig" --context "$context" -n "$namespace" get pods,svc,deploy,rhizaclusters -o wide > "$logs/resources.txt" 2>&1 || :
    kubectl --kubeconfig "$kubeconfig" --context "$context" -n "$namespace" describe pods > "$logs/pod-describe.txt" 2>&1 || :
    kubectl --kubeconfig "$kubeconfig" --context "$context" -n "$namespace" logs -l app=voter --all-containers --tail=50 > "$logs/voter-logs.txt" 2>&1 || :
    kubectl --kubeconfig "$kubeconfig" --context "$context" -n "$namespace" logs -l rhiza.mrchypark.dev/role=partition-reader --all-containers --tail=50 > "$logs/reader-logs.txt" 2>&1 || :
    if ! kind delete cluster --name "$cluster" > "$logs/delete.txt" 2>&1; then
      echo "failed to delete owned cluster $cluster; see delete.txt" >&2
      result=1
    fi
  fi
  rm -rf "$builddir"
  rm -f "$kubeconfig" "$tokenfile" "$cafile"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

arch=$(go env GOARCH)
mkdir -p "$builddir"
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -o "$builddir/probe" ./scripts/ci/partition-reader-scaling/probe
chmod 0755 "$builddir/probe"
cp scripts/ci/partition-reader-scaling/probe/Dockerfile "$builddir/Dockerfile"
docker build -t "$probe_image" "$builddir" > "$logs/docker-build.txt" 2>&1

kind create cluster --name "$cluster" --kubeconfig "$kubeconfig" --wait 120s > "$logs/create.txt" 2>&1
owned=1
kind load docker-image "$probe_image" --name "$cluster" > "$logs/load-image.txt" 2>&1

k() { kubectl --kubeconfig "$kubeconfig" --context "$context" "$@"; }

k apply -f deploy/operator/cluster-crd.yaml > "$logs/crd.txt" 2>&1
k create namespace "$namespace" > "$logs/ns.txt" 2>&1

# Create secrets (dummy profile Secret + reader credentials Secret with unique token).
reader_token=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
k -n "$namespace" create secret generic runtime --from-literal=runtime.json='{}' > "$logs/secrets.txt" 2>&1
k -n "$namespace" create secret generic reader-creds --from-literal=token="$reader_token" >> "$logs/secrets.txt" 2>&1

# Create a minimal RhizaCluster CR solely to obtain a real API-server UID for ownerReferences.
cat <<EOF | k -n "$namespace" apply -f - > "$logs/cr.txt" 2>&1
apiVersion: rhiza.mrchypark.dev/v1alpha2
kind: RhizaCluster
metadata:
  name: scale-demo
spec:
  logicalID: scale-demo
  replicas: 3
  workload:
    podTemplate:
      spec:
        containers:
          - name: app
            image: ${probe_image}
EOF
cluster_uid=$(k -n "$namespace" get rhizacluster scale-demo -o jsonpath='{.metadata.uid}')
[ -n "$cluster_uid" ] || { echo 'failed to read RhizaCluster UID' >&2; exit 1; }

# Deploy 3-replica voter/source fixture Deployment + Service.
cat <<EOF | k -n "$namespace" apply -f - > "$logs/voters.txt" 2>&1
apiVersion: apps/v1
kind: Deployment
metadata:
  name: scale-demo-voters
  labels:
    app: voter
spec:
  replicas: 3
  selector:
    matchLabels:
      app: voter
  template:
    metadata:
      labels:
        app: voter
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: voter
          image: ${probe_image}
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: ["ALL"]
          env:
            - name: PROBE_MODE
              value: source
            - name: SOURCE_PAYLOAD_BYTES
              value: "65536"
            - name: SOURCE_PARTITION_TOKEN
              valueFrom:
                secretKeyRef:
                  name: reader-creds
                  key: token
          ports:
            - name: http
              containerPort: 8080
          readinessProbe:
            httpGet:
              path: /readyz
              port: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: scale-demo
spec:
  selector:
    app: voter
  ports:
    - name: http
      port: 8080
      targetPort: 8080
EOF

# Create a temporary test ServiceAccount + token + RoleBinding for the Go test driver.
k -n "$namespace" create serviceaccount scale-driver > "$logs/rbac.txt" 2>&1
k -n "$namespace" create clusterrolebinding "scale-driver-${nonce}" --clusterrole=cluster-admin --serviceaccount="${namespace}:scale-driver" >> "$logs/rbac.txt" 2>&1
k -n "$namespace" create token scale-driver --duration=30m > "$tokenfile"
k config view --raw --minify -o jsonpath='{.clusters[0].cluster.certificate-authority-data}' | base64 -d > "$cafile"
apiserver=$(k config view --minify -o jsonpath='{.clusters[0].cluster.server}')

test_rc=0
RHIZA_E2E_APISERVER="$apiserver" \
RHIZA_E2E_NAMESPACE="$namespace" \
RHIZA_E2E_CA_FILE="$cafile" \
RHIZA_E2E_TOKEN_FILE="$tokenfile" \
RHIZA_E2E_CLUSTER_NAME="scale-demo" \
RHIZA_E2E_CLUSTER_UID="$cluster_uid" \
RHIZA_E2E_PROBE_IMAGE="$probe_image" \
RHIZA_E2E_READER_SECRET="reader-creds" \
RHIZA_E2E_PROFILE_SECRET="runtime" \
RHIZA_E2E_METRICS_OUT="$logs/partition-reader-scaling-metrics.json" \
  go test -v -tags partition_scale_e2e ./pkg/operator -run '^TestPartitionReaderScalingK8sE2E$' -count=1 -timeout=5m > "$logs/test.txt" 2>&1 || test_rc=$?
cat "$logs/test.txt"
exit "$test_rc"
