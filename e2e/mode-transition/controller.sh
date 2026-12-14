# shellcheck shell=sh
# Sourced by run.sh controller. The caller installs mode-crd.yaml once in
# its isolated cluster. Everything created here is namespace-local.
: "${mode:?expected controller or watch}" "${first:?expected transition bucket}"
setup_controller() {
  k get crd rhizamodetransitions.rhiza.mrchypark.dev >/dev/null
  k create -f "$(dirname "$0")/../../deploy/operator/mode-rbac.yaml"
  jq -n '{apiVersion:"v1",kind:"Service",metadata:{name:"ha"},
    spec:{clusterIP:"None",selector:{app:"ha"},ports:[{protocol:"UDP",port:9090}]}}' | k create -f -
  if [ "$mode" = watch ]; then
    controller_process "" "$first"
    k wait --for=condition=Ready pod/watcher --timeout=120s
    pin_uid watcher
  fi
}

# The unnamed controller stays up across both CRs; named controllers run
# one Job per CR. Both use the same namespace-scoped RBAC and signer.
controller_process() {
  jq -n --arg op "$1" --arg bucket "$2" --arg image "$RHIZA_MODE_IMAGE" '
    {restartPolicy:"Never",serviceAccountName:"rhiza-mode-controller",enableServiceLinks:false,
     containers:[{name:"operator",image:$image,imagePullPolicy:"IfNotPresent",
       command:(["/operator","mode-controller"] + (if $op=="" then [] else [$op] end)),
       envFrom:[{secretRef:{name:"settings"}},{secretRef:{name:"transition-signer"}}],
       env:[{name:"POD_NAMESPACE",valueFrom:{fieldRef:{fieldPath:"metadata.namespace"}}},
            {name:"RHIZA_TRANSITION_BUCKET",value:$bucket}]}]} as $spec |
    if $op=="" then {apiVersion:"v1",kind:"Pod",metadata:{name:"watcher"},spec:$spec}
    else {apiVersion:"batch/v1",kind:"Job",metadata:{name:$op},spec:{
      backoffLimit:0,activeDeadlineSeconds:480,template:{spec:$spec}}} end' | k create -f -
}

# The source is already armed for its operation before scale-down. No
# template changes (and thus no rollout) are allowed on that live source.
# EmptyDir represents a fresh disposable disk, never a production PVC.
workload() {
  jq -n --arg kind "$1" --arg name "$2" --arg phase "$3" --arg bucket "$4" \
    --arg operation "$5" --argjson replicas "$6" --arg acks "${7:-}" --arg image "$RHIZA_MODE_IMAGE" '
    {apiVersion:"apps/v1",kind:$kind,metadata:{name:$name,labels:{"rhiza.io/mode-transition":$operation}},
     spec:({replicas:$replicas,selector:{matchLabels:{app:$name}},
       template:{metadata:{labels:{app:$name}},spec:{
         terminationGracePeriodSeconds:120,automountServiceAccountToken:false,enableServiceLinks:false,
         volumes:[{name:"work",emptyDir:{}}],
         containers:[{name:"fixture",image:$image,imagePullPolicy:"IfNotPresent",command:["/fixture",$phase],
           envFrom:[{secretRef:{name:"settings"}}],
           env:[{name:"POD_UID",valueFrom:{fieldRef:{fieldPath:"metadata.uid"}}},
                {name:"FIXTURE_MANAGED",value:"true"},
                {name:"RHIZA_TRANSITION_BUCKET",value:$bucket},{name:"ACKS",value:$acks}],
           readinessProbe:{exec:{command:["/fixture","ready"]},periodSeconds:2,timeoutSeconds:3},
           volumeMounts:[{name:"work",mountPath:"/work"}]}]}}}
       + (if $kind=="StatefulSet" then {serviceName:"ha",podManagementPolicy:"Parallel"}
          else {strategy:{type:"Recreate"}} end))}' | k create -f -
}

pin_workload() {
  k get pods -l "app=$1" -o json | jq -er --argjson n "$2" '
    select((.items|length)==$n) | .items[].metadata.name'
}

pin_uid() {
  uid=$(k get pod "$1" -o jsonpath='{.metadata.uid}')
  [ -n "$uid" ]
  pod_uids=$(printf '%s' "$pod_uids" | jq -ce --arg pod "$1" --arg uid "$uid" '.[$pod]=$uid')
}

start_controller() {
  if [ "$3" = true ]; then
    source_app=$4 target_app=ha count=3
  else
    source_app=ha target_app=$4 count=1
  fi
  k get pods -l "app=$target_app" -o json | jq -e '.items==[]' >/dev/null
  # A just-created zero-replica target still needs its generation observed.
  for resource in "deployment/$4" statefulset/ha; do
    generation=$(k get "$resource" -o jsonpath='{.metadata.generation}')
    k wait --for="jsonpath={.status.observedGeneration}=$generation" "$resource" --timeout=90s
  done
  jq -n --arg op "$1" --arg id "$2" --argjson local "$3" --arg deployment "$4" --argjson ids "$6" '
    {apiVersion:"rhiza.mrchypark.dev/v1alpha1",kind:"RhizaModeTransition",metadata:{name:$op},
     spec:{operation:$op,clusterID:$id,sourceLocal:$local,deployment:$deployment,
           statefulSet:"ha",haReplicas:3,sourceNodeIDs:$ids}}' | k create -f -
  if [ "$mode" = controller ]; then controller_process "$1" "$5"; fi
  # Check both cohorts in the same list snapshot before releasing any
  # roster barriers. Finalizer/exit evidence is verified by the controller.
  for _ in $(seq 1 240); do
    state=$(k get rhizamodetransition "$1" -o jsonpath='{.status.phase}')
    [ "$state" != Failed ] || return 1
    pods=$(k get pods -o json)
    counts=$(printf '%s' "$pods" | jq -er --arg src "$source_app" --arg dst "$target_app" '
      def pods($app): .items[]|select(.metadata.labels.app==$app);
      ([pods($dst)]|length) as $n |
      if $n>0 and any(pods($src); .status.phase!="Succeeded") then error("overlapping source and target Pods") else $n end')
    [ "$counts" != "$count" ] || return 0
    sleep 1
  done
  return 1
}

finish_controller() {
  if [ "$mode" = watch ]; then
    k wait --for='jsonpath={.status.phase}=Succeeded' "rhizamodetransition/$1" --timeout=180s
    pinned_pod watcher | jq -e '.status.containerStatuses[0] | .ready and .restartCount==0'
    k get jobs -o json | jq -e '.items==[]'
  else
    k wait --for=condition=complete "job/$1" --timeout=180s
  fi
  k get rhizamodetransition "$1" -o json | jq -e --argjson uids "$pod_uids" '
    .status.phase=="Succeeded" and .status.observedGeneration==.metadata.generation and
    (.status.source.Pods | map(.NodeID))==.spec.sourceNodeIDs and
    all(.status.source.Pods[]; .PodUID==$uids[.Pod] and (.ContainerID|length)>0)'
  k get pods -l "app=$2" -o json | jq -e '.items==[]'
  k get deployment,statefulset -o json | jq -e --arg src "$2" --arg dst "$3" --argjson n "$4" '
    INDEX(.items[];.metadata.name) |
    .[$src].spec.replicas==0 and .[$dst].spec.replicas==$n and .[$dst].status.readyReplicas==$n'
  targets=$(pin_workload "$3" "$4")
  for target in $targets; do
    pinned_pod "$target" | jq -e '.status.containerStatuses[0] | .ready and .restartCount==0'
  done
}
