#!/bin/sh
# PR-only native image smoke. This checks HTTP routing, not an SSE stream.
set -eu
namespace=gateway-smoke
forward_pid=
cleanup() {
  if [ -n "$forward_pid" ]; then
    kill "$forward_pid" 2>/dev/null || :
    wait "$forward_pid" 2>/dev/null || :
    if kill -0 "$forward_pid" 2>/dev/null; then
      echo 'ERROR: owned port-forward process remains' >&2
      return 1
    fi
  fi
}
finish() {
  result=$?
  trap - EXIT
  cleanup || result=1
  exit "$result"
}
trap finish EXIT
trap 'exit 1' HUP INT TERM
exec > "$EVIDENCE/gateway-smoke.log" 2>&1
# Import the actual delivered archive into kind's separate containerd store.
node=rhiza-gateway-smoke-control-plane
archive="$EVIDENCE/rhiza-operator-arm64.oci.tar"
manifest=$(jq -er .manifest_digest "$EVIDENCE/candidate.json")
image_id=$(jq -er .image_id "$EVIDENCE/candidate.json")
docker exec -i "$node" ctr -n k8s.io images import --all-platforms - < "$archive"
import_ref=$(docker exec "$node" ctr -n k8s.io images ls | awk -v digest="$manifest" 'NR > 1 && $3 == digest { print $1; exit }')
test -n "$import_ref"
test "sha256:$(docker exec "$node" ctr -n k8s.io content get "$manifest" | sha256sum | cut -d ' ' -f 1)" = "$manifest"
test "$(docker exec "$node" ctr -n k8s.io content get "$manifest" | jq -er .config.digest)" = "$image_id"
test "sha256:$(docker exec "$node" ctr -n k8s.io content get "$image_id" | sha256sum | cut -d ' ' -f 1)" = "$image_id"
import_tag=docker.io/library/rhiza-operator:imported-arm64
docker exec "$node" ctr -n k8s.io images tag "$import_ref" "$import_tag"
docker exec "$node" ctr -n k8s.io images ls | awk -v ref="$import_tag" -v digest="$manifest" '$1 == ref && $3 == digest { found=1 } END { exit !found }'
kubectl create namespace "$namespace"
kubectl -n "$namespace" apply -f - <<'EOF'
apiVersion: v1
kind: ServiceAccount
metadata:
  name: gateway
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: gateway
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["get", "update"]
  - apiGroups: [""]
    resources: ["services", "pods"]
    verbs: ["get", "list"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: gateway
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: gateway
subjects:
  - kind: ServiceAccount
    name: gateway
---
apiVersion: v1
kind: Pod
metadata:
  name: blue
  labels:
    rhiza.mrchypark.dev/cluster-uid: blue
    rhiza.mrchypark.dev/generation: "0"
spec:
  containers:
    - name: backend
      image: busybox:1.36.1
      command: ["sh", "-c", "mkdir -p /tmp/www; echo gateway-read-ok > /tmp/www/events; exec httpd -f -p 8080 -h /tmp/www"]
      ports:
        - name: http
          containerPort: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: test-service
spec:
  selector:
    rhiza.mrchypark.dev/cluster-uid: blue
    rhiza.mrchypark.dev/generation: "0"
  ports:
    - port: 8080
      targetPort: 8080
EOF
kubectl -n "$namespace" wait --for=condition=Ready pod/blue --timeout=120s
service_uid=$(kubectl -n "$namespace" get service test-service -o jsonpath='{.metadata.uid}')
kubectl -n "$namespace" create configmap test-service-handoff --from-literal="serviceUID=$service_uid" --from-literal=sourceUID=blue
kubectl -n "$namespace" apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: gateway
spec:
  serviceAccountName: gateway
  containers:
    - name: gateway
      image: $import_tag
      imagePullPolicy: Never
      command: ["/usr/local/libexec/rhiza-ha-init"]
      args: ["serve-handoff-gateway", "--listen=0.0.0.0:8080", "--service=test-service", "--service-uid=$service_uid", "--source-uid=blue", "--wait=1s", "--read-paths=GET:/events"]
EOF
kubectl -n "$namespace" wait --for=condition=Ready pod/gateway --timeout=120s
pod_image_id=$(kubectl -n "$namespace" get pod gateway -o jsonpath='{.status.containerStatuses[0].imageID}')
case "$pod_image_id" in
  *"$manifest"|*"$image_id") printf 'Gateway Pod imageID: %s\n' "$pod_image_id" ;;
  *) printf 'ERROR: unexpected gateway Pod imageID: %s\n' "$pod_image_id" >&2; exit 1 ;;
esac
kubectl -n "$namespace" port-forward pod/gateway 18080:8080 &
forward_pid=$!
ready=false
for attempt in $(seq 1 30); do
  printf 'waiting for gateway read, attempt %s\n' "$attempt"
  if curl -fsS http://127.0.0.1:18080/events | grep -Fxq gateway-read-ok; then ready=true; break; fi
  sleep 1
done
test "$ready" = true
test "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/recovery/probe)" = 400
test "$(curl --path-as-is -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/recovery//probe)" = 400
test "$(curl --path-as-is -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/%72ecovery/probe)" = 400
# Draining retains allowlisted reads, while non-allowlisted GETs are writes.
digest=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
kubectl -n "$namespace" patch configmap test-service-handoff --type merge -p "{\"data\":{\"phase\":\"drain\",\"operation\":\"$digest\",\"targetUID\":\"green\"}}"
drained=false
for attempt in $(seq 1 30); do
  printf 'waiting for drain acknowledgement, attempt %s\n' "$attempt"
  if [ "$(kubectl -n "$namespace" get configmap test-service-handoff -o jsonpath='{.data.ack}')" = "$digest" ]; then drained=true; break; fi
  sleep 1
done
test "$drained" = true
curl -fsS http://127.0.0.1:18080/events | grep -Fxq gateway-read-ok
test "$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/auth/callback)" = 503
test "$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/agents/authorized-keys)" = 503
printf 'Gateway candidate %s: imported ARM64 image %s, allowlisted HTTP read, blocked recovery aliases and two drained GET writes verified; not an SSE test\n' "$REVISION" "$manifest"
