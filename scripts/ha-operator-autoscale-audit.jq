# Successful root/status responses form the replica/RV history, not just /scale writes.
def epoch: sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601;
def history($resource; $uid; $name):
  [.[] | select(.objectRef.resource==$resource and .objectRef.name==$name)]
  | if any(.[]; .responseObject.metadata.uid!=$uid) then error("target identity changed") else . end
  | sort_by([(.responseObject.metadata.resourceVersion|tonumber), (if .verb=="create" then 0 elif .objectRef.subresource=="scale" then 1 else 2 end)])
  | if length==0 or .[0].verb!="create" or .[0].responseObject.spec.replicas!=3
    then error("missing initial root create at three replicas") else . end
  | reduce .[] as $e ({replicas:3,rv:null,events:[]};
      ($e.responseObject.spec.replicas) as $n |
      ($e.responseObject.metadata.resourceVersion) as $rv |
      if ($n|type)!="number" or $n<3 or $n>5 or ($rv|test("^[1-9][0-9]*$")|not)
      then error("invalid replica/RV response") else . end |
      ($n!=.replicas) as $changed |
      if $changed and (($e.objectRef.subresource//"")!="scale" or
        $e.requestObject.spec.replicas!=$n or
        ($e.requestObject.metadata.resourceVersion|type)!="string" or
        $e.requestObject.metadata.resourceVersion!=.rv or
        ($rv|tonumber)<=(.rv|tonumber))
      then error("replica change bypassed guarded scale history") else . end |
      .events += [{auditID:$e.auditID,time:$e.requestReceivedTimestamp,resource:$resource,
        subresource:($e.objectRef.subresource//""),verb:$e.verb,actor:$e.user.username,
        userAgent:$e.userAgent,uid:$uid,previousRV:.rv,requestRV:($e.requestObject|if type=="object" then .metadata.resourceVersion//null else null end),
        responseRV:$rv,from:.replicas,to:$n,changed:$changed,request:$e.requestObject,response:$e.responseObject}] |
      .replicas=$n | .rv=$rv)
  | .events;

map(select(.stage=="ResponseComplete" and .responseStatus.code>=200 and .responseStatus.code<300))
| map(select(.objectRef.namespace=="rhiza")) as $all
| ($all | history("rhizaclusters"; $uid; "sql")) as $cr
| ($all | history("deployments"; $deployment; $deploymentName)) as $dep
| [$cr[]|select(.subresource=="scale")] as $crscale
| [$dep[]|select(.subresource=="scale")] as $depscale
| [$all[]|select(.objectRef.resource=="horizontalpodautoscalers")] as $controllers
| if (($windows|map(.controller)) != ["hpa","keda"] and ($windows|map(.controller)) != ["hpa"] and ($windows|map(.controller)) != ["keda"]) or
     ([$controllers[]|select(.verb=="create")|.responseObject.metadata.uid]|sort)!=($windows|map(.hpaUID)|sort) or
     (($windows|length)==2 and ($windows[0].hpaUID==$windows[1].hpaUID or ($windows[0].deletedAt|epoch)>($windows[1].createdAt|epoch))) or
     (all($depscale[];.actor=="system:serviceaccount:rhiza:rhiza-operator")|not) or
     (all($crscale[];(.actor==$actor and (.userAgent|startswith("kube-controller-manager/"))) or
       (.actor=="system:serviceaccount:keda:keda-operator" and .from==3 and .to==3))|not)
  then error("scale actor or exclusive HPA lifetime failed") else . end
| [$windows[] as $w |
    if ($w.hpaUID|length)==0 or
       ([$controllers[]|select(.verb=="delete" and .objectRef.name==$w.hpaName and (.requestReceivedTimestamp|epoch)>=($w.createdAt|epoch) and (.requestReceivedTimestamp|epoch)<=($w.deletedAt|epoch))]|length)!=1 or
       (all($controllers[]|select(.objectRef.name==$w.hpaName and .verb!="delete");.responseObject.metadata.uid==$w.hpaUID)|not) or
       (all([$w.initial,$w.up,$w.down][];
         .metadata.uid==$w.hpaUID and .metadata.name==$w.hpaName and
         .spec.scaleTargetRef=={apiVersion:"rhiza.mrchypark.dev/v1alpha2",kind:"RhizaCluster",name:"sql"} and
         (if $w.controller=="keda" then any(.metadata.ownerReferences[]?;.uid==$w.ownerUID and .controller==true) else (.metadata.ownerReferences//[]|length)==0 end))|not) or
       [$w.initial.status.desiredReplicas,$w.up.status.desiredReplicas,$w.down.status.desiredReplicas]!=[3,5,3] or
       (any($w.events[];.involvedObject.uid==$w.hpaUID and .reason=="SuccessfulRescale" and (.message|test("New size: 5;")))|not) or
       (any($w.events[];.involvedObject.uid==$w.hpaUID and .reason=="SuccessfulRescale" and (.message|test("New size: 3;")))|not)
    then error("HPA identity/status/event evidence failed") else . end |
    [$crscale[]|select((.time|epoch)>=($w.createdAt|epoch) and (.time|epoch)<=($w.deletedAt|epoch))] as $writes |
    [$writes[]|select(.changed)] as $changes |
    [$changes[]|select(.to>.from)] as $up |
    [$changes[]|select(.to<.from)] as $down |
    [$depscale[]|select(.changed and (.time|epoch)>=($w.createdAt|epoch) and (.time|epoch)<=($w.deletedAt|epoch))] as $moves |
    if ($up|length)==0 or ($down|length)==0 or $up[0].from!=3 or $up[-1].to!=5 or $down[0].from!=5 or $down[-1].to!=3 or
       ($changes|map(.auditID))!=(($up+$down)|map(.auditID)) or
       ($moves|map(.to))!=[4,5,4,3] or
       (all($changes[];.actor==$actor)|not) or
       (all(($changes+$moves)[];
         if .to>.from then (.time|epoch)>=($w.upAt|epoch) and (.time|epoch)<=($w.downAt|epoch)+1
         else (.time|epoch)>=($w.downAt|epoch)-1 end)|not)
    then error("scale changes do not match this HPA lifetime/phase/goal") else . end |
    {controller:$w.controller,hpaUID:$w.hpaUID,ownerUID:$w.ownerUID,createdAt:$w.createdAt,deletedAt:$w.deletedAt,
     upAt:$w.upAt,upGoal:5,downAt:$w.downAt,downGoal:3,nativeHPAWrites:$writes,deploymentMoves:$moves}
  ] as $cases
| if ([$cases[].nativeHPAWrites[]|select(.changed)]|length)!=([$crscale[]|select(.changed)]|length) or
     ([$cases[].deploymentMoves[]]|length)!=([$depscale[]|select(.changed)]|length)
  then error("scale change outside audited HPA lifetime") else . end
| {nativeHPAActor:$actor,cases:$cases,rootAndStatusReplicaHistory:($cr+$dep),
   kedaMinimumWrites:[$crscale[]|select(.actor!=$actor)]}
