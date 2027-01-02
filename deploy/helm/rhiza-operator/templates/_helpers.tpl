{{/*
Validate, trim, and deduplicate .Values.watchNamespaces.
Returns a newline-separated list of non-empty namespaces (excluding "*").
Fails rendering if "*" is combined with any other namespace entry.
*/}}
{{- define "rhiza-operator.watchNamespacesExtra" -}}
{{- $raw := trim (.Values.watchNamespaces | default "") -}}
{{- if and $raw (ne $raw "*") -}}
{{- $seen := dict -}}
{{- $out := list -}}
{{- range $part := splitList "," $raw -}}
{{- $ns := trim $part -}}
{{- if eq $ns "*" -}}
{{- fail "watchNamespaces cannot combine '*' with other namespace names" -}}
{{- end -}}
{{- if and $ns (ne $ns $.Release.Namespace) (not (hasKey $seen $ns)) -}}
{{- $_ := set $seen $ns true -}}
{{- $out = append $out $ns -}}
{{- end -}}
{{- end -}}
{{- join "\n" $out -}}
{{- end -}}
{{- end -}}

{{/*
Shared operator RBAC rules for watched namespaces (excludes leader-election leases,
which stay restricted to the control namespace Role).
*/}}
{{- define "rhiza-operator.watchRules" -}}
- apiGroups: [""]
  resources: [pods]
  verbs: [get, list, create, delete]
- apiGroups: [""]
  resources: [secrets]
  verbs: [get, create, delete]
- apiGroups: [""]
  resources: [serviceaccounts]
  resourceNames: [rhiza-managed-host]
  verbs: [get]
- apiGroups: [""]
  resources: [configmaps]
  verbs: [get]
- apiGroups: [""]
  resources: [services]
  verbs: [get, list, create, update, delete]
- apiGroups: [rhiza.mrchypark.dev]
  resources: [rhizaclusters]
  verbs: [get, list, watch]
- apiGroups: [rhiza.mrchypark.dev]
  resources: [rhizaclusters/status]
  verbs: [get, update]
- apiGroups: [apps]
  resources: [deployments]
  verbs: [get, list, create, update, delete]
- apiGroups: [apps]
  resources: [deployments/scale]
  verbs: [update]
- apiGroups: [apps]
  resources: [replicasets]
  verbs: [get]
- apiGroups: [policy]
  resources: [poddisruptionbudgets]
  verbs: [get, create, delete]
{{- end -}}
