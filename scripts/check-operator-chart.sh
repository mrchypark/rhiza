#!/bin/sh
# Offline render and parity check. No kubeconfig or running cluster required.
set -eu
cd "$(dirname "$0")/.."
chart=deploy/helm/rhiza-operator
for file in cluster-crd.yaml crd.yaml; do
  cmp "deploy/operator/$file" "$chart/crds/$file"
done
helm lint --strict "$chart"
work=$(mktemp -d)
trap 'rm -f "$work/base" "$work/chart" "$work/override" "$work/docs" "$work/expected" "$work/actual"; rmdir "$work"' EXIT
trap 'exit 1' HUP INT TERM
kubectl kustomize deploy/operator-managed > "$work/base"
helm template check "$chart" --namespace chart-test --include-crds > "$work/chart"

# Helm manages the namespace externally. Scope cluster RBAC names to it.
yq -o=json -I=0 '.' "$work/base" > "$work/docs"
jq -Ss '
  map(select(.kind != "Namespace")
    | if .metadata.namespace == "rhiza" then .metadata.namespace = "chart-test" else . end
    | if .subjects then .subjects |= map(if .namespace == "rhiza" then .namespace = "chart-test" else . end) else . end
    | if .kind == "ClusterRole" or .kind == "ClusterRoleBinding" or .kind == "ValidatingAdmissionPolicy" or .kind == "ValidatingAdmissionPolicyBinding" then .metadata.name += "-chart-test" else . end
    | if .kind == "ClusterRoleBinding" then .roleRef.name += "-chart-test" else . end
    | if .kind == "ValidatingAdmissionPolicyBinding" then .spec.policyName += "-chart-test" | .spec.matchResources.namespaceSelector.matchLabels["kubernetes.io/metadata.name"] = "chart-test" else . end
    | if .kind == "ValidatingAdmissionPolicy" then .spec.validations |= map(.expression |= gsub("system:serviceaccount:rhiza:rhiza-operator"; "system:serviceaccount:chart-test:rhiza-operator")) else . end)
  | sort_by(.kind, .metadata.name)
' "$work/docs" > "$work/expected"
yq -o=json -I=0 '.' "$work/chart" > "$work/docs"
jq -Ss 'sort_by(.kind, .metadata.name)' "$work/docs" > "$work/actual"
diff -u "$work/expected" "$work/actual"

helm template check "$chart" --namespace other --set replicaCount=2 \
  --set image.repository=registry.example/operator --set-string image.tag=candidate > "$work/override"
yq -o=json -I=0 '.' "$work/override" > "$work/docs"
jq -es '
  all(.[]; .kind != "CustomResourceDefinition" and .kind != "Secret") and
  ([.[] | select(.kind == "Deployment") | [.metadata.namespace, .spec.replicas, .spec.template.spec.containers[0].image]]
    == [["other", 2, "registry.example/operator:candidate"]])
' "$work/docs" >/dev/null
echo "Managed operator chart matches the managed overlay with documented overrides."
