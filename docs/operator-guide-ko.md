# Rhiza 운영자 안내서: Kubernetes에서 설치하고 관리하기

이 안내서는 운영자 `0.1.x`와 `rhiza.mrchypark.dev/v1alpha2` API를 기준으로 합니다. [RhizaCluster](../deploy/operator/cluster-crd.yaml)는 네임스페이스 단위로 생성하며 v1alpha2만 제공합니다. 이전 버전의 리소스를 자동으로 변환하거나 기존 클러스터를 인수하지 않습니다.

운영자와 코어는 따로 릴리스합니다. [Chart.yaml](../deploy/helm/rhiza-operator/Chart.yaml)의 `version`은 Helm 차트 버전이고 `appVersion`은 같은 버전에 `v`를 붙인 운영자 이미지 태그입니다. [예제 앱](../examples/managed-embedded-app/README.md)의 `managedruntime.OpenAppFromEnvironment`에 사용할 코어 버전은 [호환성 표](../deploy/operator/compatibility.json)에서 확인하세요. 운영자 `0.1.x`는 코어 `0.55.x`, `0.56.x`, `0.57.x`를 지원합니다.

운영자는 저장소와 네트워크, Secret, RBAC, 이미지, 복제본 수와 장애 대응을 관리합니다. 앱 개발자는 [임베딩 안내서](embedded-operator.md)에 따라 프로세스 내부에서 런타임을 열고 요청과 종료를 처리합니다. 운영자가 임의의 앱 이미지를 지정한다고 Rhiza가 자동으로 내장되지는 않습니다.

### Rust 앱 연결

[Rust 예제](../sdk/rust/examples/app.rs)는 같은 바이너리로 직접 실행과 관리형 실행을 선택합니다.
[Rust SDK](../sdk/rust/README.md) 0.57.2을 사용하고, 사전 빌드한 네이티브 라이브러리를 사용할 때도 같은 버전으로 맞추세요.
관리형 전용 앱에서는 `rhizadb::ManagedDb::open_from_env()?`를 계속 사용할 수 있습니다.

1. 앱에서 `let mut app = rhizadb::App::open_from_env()?;`로 엽니다. 별도 사이드카나 `start_operator` 호출은 필요 없습니다.
2. 관리형 배포에서는 CR에 앱 이미지를 지정합니다. 모드를 덮어쓰지 마세요.
   개발 PC에서만 Local로 실행하려면
   `RHIZA_APP_MODE=direct`, `RHIZA_LOCAL=true`, `RHIZA_DATA_DIR`을 프로세스 시작 전에 지정하세요.
3. `app.ready()?`가 참이 된 뒤 요청을 받습니다. 준비 상태가 쿼럼을 보장하지는 않습니다.
   쓰기 결과가 불명확하면 원래 요청 ID와 내용을 보관하고 상태를 확인하세요. 다른 ID로 다시 쓰지 마세요.
4. 종료 시 새 요청을 차단하고 진행 중인 요청을 마친 뒤 `app.close()?`의 결과를 확인합니다.

## 1. 배포 방식 선택

| 원하는 구성 | RhizaCluster 설정 | 생성되는 워크로드와 데이터 보관 |
| --- | --- | --- |
| 처음 설치하는 관리형 클러스터 | `applicationProtocol` 지정, `persistentVolume` 생략 | Deployment. Pod마다 `emptyDir`(데이터 8Gi, 임시 파일 기본 256Mi, 최대 8192Mi)를 사용하며 공유 오브젝트 스토리지가 필수입니다. |
| 관리형 PVC | 위 구성에 `persistentVolume` 추가 (`applicationProtocol` 필수) | StatefulSet. 투표 노드(voter)마다 별도 PVC와 피어 Service를 사용합니다. 공유 오브젝트 스토리지도 필요합니다. |

아래 절차는 첫 번째 구성에서 참조 호스트를 실행합니다. 관리형 앱을 직접 만든 경우에는 [앱 CR 예시](../deploy/operator-managed/embedded-application.example.yaml)의 이미지와 HTTP 준비 상태 검사를 실제 앱에 맞춥니다. 현재 프로필은 `EmbeddedRuntime` 필드를 받지 않습니다. 예시의 `orders` 네임스페이스를 사용하려면 먼저 감시 대상과 권한을 추가하세요.

## 2. 새 클러스터 설치

저장소 루트에서 실행합니다. 현재 Kubernetes 컨텍스트와 CRD 설치 권한을 확인하고, 기존 설치와 이름·저장소가 겹치지 않게 합니다. 아래 예시에서는 운영자와 앱 모두 `rhiza` 네임스페이스를 사용합니다.

### 운영자 설치 방법은 하나만 선택

- [기본 매니페스트](../deploy/operator/kustomization.yaml)는 `cluster-crd.yaml` CRD와 RBAC, 운영자 Deployment를 포함합니다. 네임스페이스와 클러스터에서 가져올 수 있는 이미지가 필요합니다. 기본 이미지 `rhiza-operator:latest`는 로컬 이름입니다. 프로필 파일을 지정하지 않으면 바이너리는 기본적으로 자신의 네임스페이스에서 CR별 Secret을 조회합니다.
- [관리형 Kustomize 구성](../deploy/operator-managed/kustomization.yaml)은 기본 구성을 가져와 네임스페이스와 버전이 지정된 이미지를 추가하며 운영자 네임스페이스를 감시합니다.
- Helm을 사용하면 `deploy/helm/rhiza-operator` 차트에서 렌더링한 CRD, RBAC, 네임스페이스, 이미지와 시작 인수를 먼저 검토하세요. 같은 리소스를 Kustomize로도 관리하지 마세요. 기존 CRD가 있는 경우 먼저 배포 대상 스키마와 대조하세요.

**Helm 설치**: [차트](../deploy/helm/rhiza-operator/README.md)는 기본적으로 릴리스 네임스페이스만 감시하며, 필요 시 `watchNamespaces` 값에 쉼표로 구분한 네임스페이스 목록이나 `"*"`를 지정해 다중/전체 네임스페이스를 감시할 수 있습니다. `image.repository`와 `image.tag`로 운영자 이미지를 변경할 수 있고 `replicaCount=2`로 대기 운영자를 둘 수 있습니다. 자격 증명은 Helm 값으로 전달하지 않습니다.

```sh
helm template rhiza deploy/helm/rhiza-operator -n rhiza --include-crds
helm install rhiza deploy/helm/rhiza-operator -n rhiza --create-namespace --wait
kubectl -n rhiza rollout status deployment/rhiza-operator --timeout=180s
```

Helm은 누락된 CRD를 설치하지만 기존 CRD를 갱신하거나 롤백하지 않습니다. 클러스터 전체의 CRD 소유자와 스키마·저장 버전·백업을 검토하세요. 별도 관리자가 일치하는 CRD를 설치했다면 `--skip-crds`를 사용합니다. 릴리스를 제거하면 호스트 계정과 RBAC도 제거됩니다.

**Kustomize 설치**: Helm으로 설치했다면 다음 단계를 건너뜁니다.

```sh
kubectl config current-context
kubectl kustomize deploy/operator-managed
kubectl apply --validate=strict -k deploy/operator-managed
kubectl wait --for=condition=Established --timeout=120s crd/rhizaclusters.rhiza.mrchypark.dev
kubectl -n rhiza rollout status deployment/rhiza-operator --timeout=180s
```

### 저장소와 Secret 준비

기존 버킷 또는 컨테이너에 전용 접두사와 접근 권한을 준비합니다. NoPVC 클러스터는 [NoPVC 가드 프로필 예시](../deploy/operator-managed/profile.nopvc.example.json)(관리형 PVC는 [프로필 예시](../deploy/operator-managed/profile.example.json))를 저장소 밖의 비공개 파일로 복사하고 모든 자리표시자를 바꿉니다. 파일, Secret 원문, 토큰을 Git이나 로그에 남기지 마세요.

- `ApplicationProtocol`과 `EvidenceFormat`은 CR의 `applicationProtocol`과 같은 문자열입니다. `ProfileSecretName`은 아래 예시에서 `runtime`입니다. NoPVC 클러스터는 `@sha256:` 다이제스트로 고정한 `InitImage`와 `WriterImage`, 독립 `Service`, `Policy`, 그리고 변경 불가능한 Secret(`immutable: true`)이 필수입니다. `InitImage`의 `rhiza-ha-init`은 초기화용이며 SQL 서버를 실행할 수 없습니다. Kustomize에서 운영자 이미지를 바꿔도 Secret이나 별도 CR의 이미지는 바뀌지 않습니다.
- `PeerPort`는 1~65535 중 HTTP와 다른 포트를 선택합니다(예: UDP 9000). `Storage.enable_reconfiguration`은 `true`로 설정하고 `Storage.admin_token`에는 별도 난수 토큰을 넣습니다.
- 관리형 Graph(정책 10)는 최초 생성 전에 변경 불가능한 `runtime.json` Secret의 기존 `Storage` 객체에 `"local_graph_node_property_indexes":[{"label":"BenchmarkNode","property":"id"}]`를 추가할 수 있습니다. 환경 변수로 덮어쓰지 않습니다. label과 property는 비어 있지 않은 UTF-8 문자열이며 중복 제거 전 최대 64개입니다. 정책 9에서는 비어 있지 않은 목록을 거부합니다.
- 이 인덱스는 조회를 최적화할 뿐, 속성값의 중복을 막는 `UNIQUE` 제약이 아닙니다.
- 모든 voter와 재시작·가드 복원 대상은 순서와 중복까지 같은 선언을 사용해야 합니다. 공통 부트스트랩과 멤버 설정 해시에 선언이 포함됩니다. 생략과 빈 배열은 기존 기본값을 유지합니다. 기존 세대의 인덱스 목록을 바꾸거나 교체 세대에서 추가·삭제하는 방식은 지원하지 않습니다.
- 인덱스가 설정된 경우 `PrepareV1Alpha2WholeGenerationRecovery`는 원본 세대를 중단하기 전에 복구 요청을 거부합니다. 이 경우 가드 복구 경로를 사용하세요.
- `Storage.objstore_provider`는 `s3`, `gcs`, `azure` 중 하나입니다. `objstore_bucket`은 필수입니다. `objstore_prefix`에는 공통 경로를 지정하며, 운영자가 CR UID와 초기화 정보로 저장소 경로를 구분합니다. `objstore_dir` 또는 공유 파일시스템은 이 경로에서 사용할 수 없습니다.
- S3는 `objstore_endpoint`에 URL 대신 `host[:port]`를 입력하고 리전과 접근 키를 설정합니다. TLS가 기본입니다. GCS는 `objstore_service_account`, Azure는 `objstore_azure_storage_account`와 해당 인증 방식을 사용합니다. [저장소 설정](embedded-object-storage.md)을 참고하세요. 프로필 검증만으로 버킷 접근이나 실제 쓰기가 확인되지는 않습니다.
- NoPVC 클러스터에서는 `Storage.objstore_durability`를 `"before-ack"` 또는 `"async"`로 **명시**해야 합니다(생략 시 검증 실패). NoPVC에서 `"async"`를 선택하면 `automaticRecovery: "OFF"`여도 `Policy.allowDataLoss: true`를 함께 설정해야 초기화 검증을 통과하며, 복구 시 아카이브에 미게시된 쓰기 손실을 명시적으로 감수하게 됩니다. 관리형 PVC에서는 생략 시 `"before-ack"`가 기본값입니다. `before-ack`는 응답 전에 해당 결정을 아카이브에 반영해야 하며, `async`는 아카이브가 뒤처지므로 저장소만으로 복원할 때 성공 응답을 받은 쓰기도 잃을 수 있습니다.

### 클러스터 생성과 확인

[참조 호스트 CR](../deploy/operator/automatic-example.yaml)은 이름과 달리 자동 재해 복구를 켜지 않습니다. 새 클러스터용입니다. 파일 경로는 실제 비공개 파일로 바꿉니다.

[호환성 표](../deploy/operator/compatibility.json)에 맞는 소스에서 [참조 서버 이미지 빌드 절차](../deploy/operator-managed/README.md#build-the-reference-workload)를 따르세요. `Dockerfile.operator`의 `--target managed-reference`로 빌드한 이미지는 운영자 릴리스에서 별도로 배포하지 않습니다. 예제 CR을 `/private/cluster.yaml`로 복사하고 `registry.invalid/rhiza-managed-reference:replace-me`를 직접 검증한 참조 서버 이미지의 `저장소@sha256:다이제스트`로 교체합니다.

```sh
kubectl -n rhiza create secret generic runtime --from-file=runtime.json=/private/runtime.json \
  --dry-run=client -o yaml | kubectl patch --local -f - --type=merge -p '{"immutable":true}' -o yaml | kubectl apply -f -
kubectl apply --dry-run=server --validate=strict -f /private/cluster.yaml
kubectl apply --validate=strict -f /private/cluster.yaml
kubectl -n rhiza get rhizacluster rhiza -o jsonpath='{.status.bootstrapPlan.clusterID}{"\n"}{.status.authority.generation}{"\n"}{.status.appliedVoterCount}{"\n"}'
uid=$(kubectl -n rhiza get rhizacluster rhiza -o jsonpath='{.metadata.uid}')
kubectl -n rhiza get deployment,statefulset,pod,pdb -l "rhiza.mrchypark.dev/cluster-uid=$uid"
```

초기화에는 여러 번의 조정이 필요합니다. `status.genesis`, `bootstrapPlan`과 `authority`가 생성되고, 워크로드의 소유자 UID가 CR UID와 일치하며, Pod 세 개가 Ready인지 확인합니다. 운영자의 `/readyz`는 데이터베이스 준비 상태가 아닙니다. `status.bootstrapPlan.members`는 초기 구성이지 현재 투표 노드 목록이 아닙니다.

참조 호스트의 기본 HTTP 포트는 8080입니다. 일반 Deployment에 클라이언트 Service가 자동 생성되지는 않습니다. 다만 NoPVC 클러스터에서는 [guarded-recovery-rbac.yaml](../deploy/operator/guarded-recovery-rbac.yaml)(네임스페이스와 `Service` 이름 일치)을 적용하고, 프로필의 `Service` 이름으로 `rhiza.mrchypark.dev/cluster-uid: "<uid>"` 및 `rhiza.mrchypark.dev/generation: "0"` 셀렉터를 가진 전용 ClusterIP Service를 생성해야 프로덕션 조정과 스케일링이 정상 진행됩니다([가드 복구 안내](guarded-before-ack-recovery.md#source-and-routing)). 승인된 환경에서 Ready Pod 하나에 `kubectl -n rhiza port-forward pod/POD_NAME 18080:8080`으로 연결하고, 별도 터미널에서 다음을 확인합니다. `/private/header`에는 `Authorization: Bearer <관리 토큰>` 한 줄만 넣고 읽기 권한을 제한합니다. 확인 후 포트 포워딩을 종료합니다.

```sh
curl -fsS -H @/private/header http://127.0.0.1:18080/readyz
curl -fsS -H @/private/header -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT 1","consistency":"linearizable"}' http://127.0.0.1:18080/query
```

각각 HTTP 204와 값 1을 기대합니다. 이 검사는 쓰기 내구성이나 장애 복구 시험이 아닙니다. 앱을 내장했다면 해당 앱의 상태 검사 및 읽기 API를 사용합니다.

### 다른 네임스페이스와 PVC

- 운영자 `--namespace`는 리더 선출용 Lease가 있는 제어 네임스페이스로 유지합니다. [대상 ClusterRole](../deploy/operator-managed/watch-rbac.yaml)을 설치하고 [대상별 예시](../deploy/operator-managed/target-namespace.example.yaml)의 네임스페이스, 운영자 계정 소속, 호스트의 `resourceNames`를 맞춘 뒤 적용합니다. 대상마다 Secret과 CR을 생성합니다. 운영자 인수는 `--watch-namespaces=app-a,app-b`처럼 전체 목록으로 바꿉니다. 이 옵션은 `--managed-runtime-profile`과 함께 쓸 수 없습니다. `*`와 [전체 범위 권한](../deploy/operator-managed/watch-all.example.yaml)은 모든 네임스페이스의 Secret 접근까지 허용하므로 기본값으로 사용하지 마세요.
- 관리형 PVC에는 [추가 RBAC](../deploy/operator-managed/managed-pvc-rbac.example.yaml)와 동적 프로비저닝이 가능한 파일시스템 StorageClass를 준비합니다. CR에 예를 들어 `persistentVolume: {size: 20Gi}`를 추가하며 `applicationProtocol`과 `genesisIntent: Create`가 함께 필요합니다. 각 PVC는 ReadWriteOnce이며 축소·삭제 후에도 보존합니다. 기존 다른 소유자의 PVC를 인수하거나 임의로 연결하지 않습니다.

## 3. 복제본 수 변경과 자동 확장

관리형 클러스터(NoPVC 및 관리형 PVC)에서 초기화가 끝나면 `kubectl -n rhiza scale rhizacluster/rhiza --replicas=4`처럼 CR의 `/scale`만 변경합니다. 운영자가 생성한 워크로드를 직접 조정하지 마세요. 운영자와 호스트는 한 번에 한 노드씩 멤버십을 변경합니다. 축소하려면 현재 단계에 대응하는 새로운 증명이 필요합니다. 아래의 가드 복구 경로도 재구성이 켜져 있으면 같은 승인 단계를 사용합니다. 진행 중인 스케일 단계와 호환 배포를 동시에 시작하지 않습니다. 호환 배포 중에 들어온 스케일 제안은 배포 완료 후 다시 평가합니다.

```sh
kubectl -n rhiza get rhizacluster rhiza -w \
  -o custom-columns='TARGET:.spec.replicas,PODS:.status.replicas,VOTERS:.status.appliedVoterCount,STEP:.status.replicaStep.to,REPAIR:.status.repair.state'
```

`status.replicas`는 워크로드가 보고한 수이며 Ready 수나 인증된 투표 노드 수가 아닙니다. `appliedVoterCount`와 목표가 일치하고 `replicaStep`이 정리되며 실제 Pod와 선형화 가능한 읽기가 정상인지 확인합니다. `status.selector`는 자동 확장기가 메트릭을 수집할 Pod를 선택합니다.

메트릭 API와 대상 CR의 `/scale` 읽기·변경 권한을 준비합니다. 아래 **둘 중 하나만** 별도 파일로 저장하고 임계값을 실제 사용량에 맞춘 뒤 `kubectl apply --validate=strict -f FILE`로 적용합니다. KEDA 방식은 ScaledObject CRD와 KEDA 컨트롤러도 필요합니다. GitOps가 `spec.replicas`를 되돌리거나 별도 HPA가 동시에 쓰지 않게 합니다.

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: {name: rhiza-memory, namespace: rhiza}
spec:
  scaleTargetRef: {apiVersion: rhiza.mrchypark.dev/v1alpha2, kind: RhizaCluster, name: rhiza}
  minReplicas: 3
  maxReplicas: 5
  metrics:
    - type: Resource
      resource:
        name: memory
        target: {type: AverageValue, averageValue: 512Mi}
```

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: {name: rhiza-memory, namespace: rhiza}
spec:
  scaleTargetRef: {apiVersion: rhiza.mrchypark.dev/v1alpha2, kind: RhizaCluster, name: rhiza}
  minReplicaCount: 3
  maxReplicaCount: 5
  triggers:
    - type: memory
      metricType: AverageValue
      metadata: {value: "512Mi"}
```

`kubectl -n rhiza describe hpa`에서 대상, 메트릭, 이벤트를 확인합니다. KEDA라면 `kubectl -n rhiza describe scaledobject rhiza-memory`도 봅니다. [기존 기능 시험](reviews/operator-autoscale-validation.md)은 특정 리비전에서 두 방식으로 3→4→5→4→3을 확인했습니다. 이 예시의 임계값이나 다른 환경의 처리량을 보장하지 않습니다.

## 4. RhizaCluster 필드

모두 `spec` 아래에 둡니다. 스키마상 필수 필드는 `logicalID`, `replicas`, `workload`입니다. [초기화 코드](../pkg/operator/initializer_v1alpha2.go)가 추가로 요구하는 값도 지정해야 합니다.

| 필드 | 값과 동작 |
| --- | --- |
| `logicalID` | 공백만으로 구성되지 않은 1~256자 문자열입니다. 생성 후 변경할 수 없습니다. CR 이름이나 UID를 대신하지 않습니다. |
| `genesisIntent` | 새로 만들 때 `Create`를 지정합니다. 생성 후 추가·변경·제거할 수 없습니다. |
| `applicationProtocol` | 관리형은 `rhiza-managed-request-append-only/v1`(정책 9) 또는 `rhiza-managed-request-graph-append-only/v1`(정책 10)을 선택합니다. 생성 후 고정됩니다. `persistentVolume`을 지정할 때도 필수입니다. |
| `runtimeProfileRef.name`, `.key` | 같은 네임스페이스의 Secret 이름과 키입니다. 기본 키는 `runtime.json`입니다. 참조는 생성 후 고정됩니다. 프로필은 64KiB 이하 JSON 객체이며 알 수 없는 필드와 중복 키를 허용하지 않습니다. |
| `replicas` | 3~64입니다. 초기화가 끝나기 전에 변경할 수 없습니다. `voterCount`는 사용하지 않습니다. |
| `persistentVolume.size`, `.storageClassName` | PVC를 사용할 때 크기는 1~999999 뒤에 `Mi`, `Gi` 또는 `Ti`를 붙입니다. 스토리지 클래스 이름은 선택 사항입니다. 생성 후 저장 방식 전환은 불가합니다. 관리형 PVC에서는 `replicas`, `podDisruptionBudget`, `partitionReaders`만 변경할 수 있습니다. |
| `workload.podTemplate` | 아래의 제한된 Pod 템플릿을 사용합니다. 완전한 Kubernetes PodSpec이 아닙니다. |
| `automaticRecovery` | 기본값은 문자열 `"OFF"`입니다. `A`와 `B`는 별도 가드 복구 경로에서 자동 판단을 요청합니다. PVC에서는 `"OFF"`만 허용합니다. |
| `provisionalRetentionSeconds` | 0~9223372036초, 기본 172800초(48시간)입니다. 컷오버 완료 후 후속 세대가 `armed`되고 계보(`recoveryHistory`)가 기록된 상태에서 이 기간이 지나면 퇴역한 구세대 `Deployment`와 해당 관리형 `PodDisruptionBudget`(`<deployment>-pdb`)을 자동 삭제합니다(`0`이면 자동 삭제를 비활성화하고 24시간 경과 후 `overdue` 메트릭으로 보고합니다). S3 아카이브와 구세대 CR 계보는 삭제하지 않습니다. |
| `deletionPolicy` | 기본 `Orphan` 또는 `Delete`입니다. 신규 생성 관리형 PDB는 해당 세대 워크로드(`Deployment`/`StatefulSet`)를 소유자로 참조해 워크로드 삭제 시 Kubernetes GC가 함께 정리하며, 업그레이드 이전의 레거시 PDB(`Orphan` 무소유 또는 `Delete` CR 소유)도 하위 호환으로 수용됩니다. 기본값이어도 생성된 워크로드는 CR을 소유자로 참조하므로 CR 삭제가 워크로드 보존을 보장하지 않습니다. 어느 값도 외부 저장소 삭제 권한이 아닙니다. |
| `podDisruptionBudget.enabled` | 생략 시 기본 활성(`true`)이며 세대별 `maxUnavailable: 1` 관리형 PDB를 생성합니다. `podDisruptionBudget: {enabled: false}`를 지정하면 관리형 PDB를 생성하지 않고(기존 관리형 PDB가 있으면 정리), 활성화 시점의 `poddisruptionbudgets` 권한 검사도 건너뜁니다. CR에 `spec.podDisruptionBudget`을 명시하려면 Core `v0.57.2+`(내장 Go 앱, Rust SDK `rhizadb`, 단독 `managed-reference` 워크로드 포함)와 운영자/`InitImage` `v0.1.13+`가 필요합니다(Core `<= v0.57.1`에서는 생략 시 기본 활성 동작 유지, `v0.57.2+`부터 런타임 부트스트랩 프로브와 관리형 PVC 파드 검증은 운영자 전용 `spec` 필드를 분리 처리). (`v0.1.12` 이하로 운영자를 롤백하려면 먼저 CR에서 `spec.podDisruptionBudget`을 제거하고 워크로드 소유 `*-pdb` 객체를 삭제해야 합니다.) |

### workload.podTemplate 상세

- `metadata.labels`와 `metadata.annotations`는 각각 최대 64개입니다. `rhiza.mrchypark.dev/` 접두사는 예약되어 있습니다.
- `spec.nodeSelector`, `tolerations`, `affinity`, `priorityClassName`과 `terminationGracePeriodSeconds`(최소 30초)를 지정할 수 있습니다. 기본 분산 규칙은 강제가 아닙니다. 노드·가용 영역 배치를 따로 확인하세요.
- `spec.containers`는 1~64개입니다. 첫 컨테이너가 앱이며 이름과 첫 위치는 고정입니다. 각 컨테이너에는 고유한 `name`과 `image`가 필요하며 이름은 `rhiza-`로 시작할 수 없습니다. `resources.requests`와 `resources.limits`를 지원합니다.
- NoPVC 내장 앱의 사이드카 변경은 기본적으로 Guarded BlueGreen 세대 전환입니다. 호환되는 변경은 아래의 `Rolling`도 선택할 수 있습니다. 먼저 운영자와 같은 버전의 `RhizaCluster` CRD를 명시적으로 업데이트하세요. Helm 업그레이드만으로는 기존 CRD가 갱신되지 않습니다.
- Guard 프로필, 다이제스트로 고정한 기본 앱·초기화 이미지, 세대 전환에 사용할 고정 Service가 필요합니다. 복구 전환이 예약되지 않았는지 확인하세요.
- 운영자는 CR의 `metadata.generation: 1`에서 원본을 검증한 뒤 `status.guardSourceIdentity`를 기록합니다. 이 값은 변경하거나 삭제할 수 없습니다. 후속 클러스터는 `profile.CommittedPodTemplate`을 사용합니다. 이미 generation이 1을 넘은 기존 CR에 두 근거가 모두 없으면 사이드카 구조를 변경할 수 없습니다.
- 사이드카를 추가·삭제하거나 이름, 순서, 설정을 바꾸려면 CR에 원하는 전체 목록을 지정하세요. 새 이름(이름 변경 포함)과 이미지 변경에는 0이 아닌 SHA-256 다이제스트(`저장소@sha256:소문자16진수64자리`)가 필요합니다. 기존 `peer-quic` 포트를 다른 컨테이너로 옮길 수 없습니다. PVC 워크로드는 변경할 수 없습니다.
- `ports`는 최대 4개입니다. HTTP는 `http`/TCP, 피어는 `peer-quic`/UDP로 각각 하나씩 지정하세요. 피어 포트는 프로필과 일치해야 하며 생성 후 번호를 바꿀 수 없습니다. 두 포트는 달라야 합니다.
- 참조 호스트는 예제의 `command`, `args`, `readinessProbe.httpGet`을 유지합니다. 운영자가 `serve-managed-sql`을 대신 지정하지 않습니다. 내장 앱에는 `readinessProbe.httpGet.port`와 앱의 경로(`path`)를 지정하세요. `initialDelaySeconds`, `periodSeconds`, `timeoutSeconds`, `successThreshold`, `failureThreshold`를 조정할 수 있습니다.
- 내장 앱의 `env`는 최대 64개로 이름이 고유해야 합니다. `value` 또는 `valueFrom`의 `secretKeyRef`, `configMapKeyRef`, `fieldRef`를 사용합니다. 주입되는 `POD_UID`, `POD_NAME`, `POD_NAMESPACE`, `RHIZA_CLUSTER_NAME`, `RHIZA_CLUSTER_UID`를 재정의하지 마세요. 가드 NoPVC 워크로드에서는 `RHIZA_APP_MODE=managed`를 제외한 `RHIZA_` 접두사 변수가 예약됩니다.
- 보조 `spec.volumes`는 최대 64개, 컨테이너 `volumeMounts`는 최대 32개입니다. `name`과 절대 경로 `mountPath`를 지정하고 필요하면 `subPath`, `readOnly`를 사용합니다. `mountPropagation`은 생략하거나 `None`으로 둡니다. `rhiza-data`, `rhiza-runtime-profile`, `tmp`, `kube-api-access-*` 및 데이터·프로필·임시 파일·서비스 계정 경로를 침범하지 마세요. `initContainers`, `ephemeralContainers`, `envFrom`, `volumeDevices`는 지원하지 않습니다.

## 5. 보안, 배포 변경과 장애 진단

- `rhiza-operator`는 기본 권한으로 네임스페이스 안의 Secret을 조회·생성·삭제할 수 있습니다. `rhiza-managed-host`에는 Secret API 권한이 없지만 프로필을 파일로 받고 CR 상태를 갱신할 수 있습니다. 신뢰 경계가 다르면 네임스페이스와 저장소 IAM을 분리하고 호스트의 CR 및 status 권한을 `resourceNames`로 제한합니다. CR과 워크로드 수정 권한도 신뢰할 수 있는 주체로 제한합니다.
- 피어 간 UDP, Kubernetes API, DNS, 저장소 접근을 허용하고 참조 호스트의 HTTP 관리 인터페이스와 운영자 8081 포트는 외부에 공개하지 않습니다. Bearer 토큰은 전송 내용을 암호화하지 않습니다. 호스트가 사용하는 사설 네트워크와 전송 보호를 별도로 설계합니다.
- NoPVC 클러스터의 컨테이너 이미지나 템플릿 변경은 인플레이스 교체를 허용하지 않으며, 아래의 Guarded `BlueGreen` · `LiveBlueGreen` · `Rolling` 경로를 사용합니다. 관리형 PVC는 워크로드 템플릿 변경을 지원하지 않습니다. Secret 내용 변경은 저장소 이전이나 무중단 키 교체 절차가 아닙니다.
- 초기화가 멈추면 `kubectl -n rhiza logs deployment/rhiza-operator --tail=100`과 `kubectl -n rhiza describe pod POD_NAME`에서 프로필 불일치, RBAC, 이미지, 스케줄링, 초기화 컨테이너와 볼륨 이벤트를 확인합니다. 운영자는 기본 10초 간격으로 목록을 다시 확인합니다. 운영자의 `/metrics`에서 `rhiza_operator_ready`와 `rhiza_operator_leader`를 구분하세요. 리더 선출용 Lease는 데이터베이스 투표권이나 복구 권한을 주지 않습니다.
- Pod 하나가 사라졌지만 쿼럼이 살아 있으면 일반 관리형 호스트의 멤버 교체와 따라잡기 진행을 확인합니다. 관리형 PDB의 `maxUnavailable: 1`은 자발적 축출을 제한할 뿐입니다. 새 Pod가 Ready라고 기존 투표 노드가 안전하게 제외됐다고 판단하지 마세요. `status.repair`, `replicaStep`, `replicaCheck`가 멈추면 상태를 직접 지우지 말고 UID·세대·단계와 오류를 기록합니다.

### GuardOnly NoPVC에서 앱과 사이드카 배포하기

| 선택 | 언제 사용하나요? | 바뀌는 대상 |
| --- | --- | --- |
| `Rolling` | 신구 앱이 같은 프로토콜과 데이터 형식으로 동시에 읽고 쓸 수 있고, 이전 앱도 새 버전이 쓴 데이터를 읽을 수 있을 때 | 같은 CR·Deployment·Service에서 Pod를 한 개씩 교체합니다. 아카이브를 봉인하지 않습니다. |
| `LiveBlueGreen` | 신구 프로세스를 한 쿼럼에 섞을 수 없지만 전환 중 HTTP 요청 오류 없이 무중단 컷오버가 필요할 때 (`BeforeAck` 또는 `Async`, 앱 HTTP 포트 유지) | 새 세대(Green)를 준비한 뒤 기존 세대(Blue) 쓰기를 드레인하고 컷오버합니다. `managedruntime.WithGuardProbe`는 내장 핸드오프(`WithLiveHandoff`)를 자동 연결해 별도 Gateway Pod 없이 Blue Pod가 대기 요청을 Green으로 전달합니다(대용량 스트리밍 업로드 등 필요 시 별도 `serve-handoff-gateway` 선택 가능). 컷오버 완료 후 Green의 `status.recoveryHistory`와 Blue의 `status.retired`가 기록되며, `provisionalRetentionSeconds` 경과 후 퇴역 Deployment·PDB가 자동 정리됩니다. |
| `BlueGreen` 또는 주석 없음 | 신구 프로세스를 한 쿼럼에 섞을 수 없지만 새 앱이 기존 복원 지점을 읽을 수 있을 때 | 새 세대를 준비하고 기존 세대를 봉인한 뒤 최종 복원·검증을 거쳐 Service를 전환합니다. 봉인 후 전환까지 중단이 있습니다. |
| 재해 복구(DR) | 쿼럼 장애가 지속되거나 운영자가 명시적으로 새 세대 복구를 요청할 때 | 마지막으로 확정한 앱과 복원 가능한 데이터를 사용합니다. 배포 중인 새 이미지를 자동 채택하지 않습니다. |

운영자가 앱 호환성을 추론하지 않습니다. 호환성 확인은 배포 담당자가 합니다. 예를 들어 이전 앱이 반드시 읽는 열을 먼저 삭제하면 안 됩니다. 배포 전후에 호환되는 스키마를 먼저 추가하고, 모든 앱의 전환과 복구 계획을 확인한 다음 별도 단계에서 이전 스키마를 제거하세요. 기존 저장 형식 자체를 읽을 수 없는 이미지는 BlueGreen으로도 자동 변환되지 않습니다.

**Rolling 전제 조건**

- Rolling은 현재 합의에 참여하는 voter가 3~63개일 때만 시작합니다. 교체 중 새 voter를 먼저 추가한 뒤 이전 voter를 제외하므로 한 자리가 필요합니다. 64개 구성에서는 BlueGreen을 선택하거나 먼저 63개로 축소하고 실제 멤버십 변경이 끝난 뒤 배포하세요. `spec.replicas`를 바꾸는 것만으로는 축소가 완료되지 않습니다.
- 새 운영자가 만든 NoPVC GuardOnly 클러스터에서 프로필의 `Storage.enable_reconfiguration`을 켭니다. 기존 모든 voter가 Ready이고, 인증된 복구 프로브가 동일한 쿼럼 구성과 Pod별 피어 주소를 보고해야 합니다. 첫 앱 이름, 피어 포트와 앱 HTTP 포트를 유지합니다.
- 운영자가 앱 컨테이너에 넣는 `lifecycle.preStop.sleep.seconds: 5`를 Kubernetes가 지원해야 합니다. 이전 버전에서 생성한 Pod에 이 훅이 없으면 먼저 BlueGreen으로 새 세대를 만드세요. 사용자가 직접 수명 주기 훅을 추가하지 않습니다.
- 앱의 준비 검사는 새 Pod가 쿼럼에 정식 편입되고 실제 요청을 처리할 수 있을 때만 성공해야 합니다. 단순히 HTTP 서버가 켜진 것만 확인하는 검사는 사용할 수 없습니다. `maxSurge: 0`, `maxUnavailable: 1`, `minReadySeconds: 5`를 사용합니다. 5초는 엔드포인트 변경 전파를 기다리는 여유 시간이지 합의 완료 증거가 아닙니다.

예를 들어 현재 Service가 가리키는 CR 이름이 `rhiza`인 경우, 실제 배포 이미지의 고정 다이제스트를 넣어 아래처럼 한 번의 패치로 요청합니다. 주석은 **RhizaCluster의 metadata**에 둡니다. Pod 템플릿이나 Service에 두지 않습니다.

```sh
kubectl -n rhiza patch rhizacluster rhiza --type=json -p='[
  {"op":"add","path":"/metadata/annotations/rhiza.mrchypark.dev~1upgrade-strategy","value":"Rolling"},
  {"op":"replace","path":"/spec/workload/podTemplate/spec/containers/0/image","value":"registry.example.com/app@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}
]'
kubectl -n rhiza get rhizacluster rhiza -w -o 'custom-columns=CR:.metadata.name,PENDING:.status.authority.guardRolloutPending,COMMITTED:.status.authority.guardRollout'
```

위 JSON Patch는 `metadata.annotations` 맵이 이미 있는 경우입니다. 맵이 없으면 첫 연산만 `{"op":"add","path":"/metadata/annotations","value":{"rhiza.mrchypark.dev/upgrade-strategy":"Rolling"}}`으로 바꿉니다. 새 사이드카를 추가할 때는 두 번째 연산을 `add`, 경로를 `/spec/workload/podTemplate/spec/containers/-`, 값은 `name`과 다이제스트 고정 `image`가 있는 컨테이너 객체로 지정합니다. 주석은 이후 배포에도 적용되므로 호환되지 않는 변경을 요청할 때는 같은 패치에서 `BlueGreen`으로 바꿉니다.

운영자가 승인한 템플릿은 변경 불가능한 Secret에 보관합니다. 최초 할당과 기존 Pod가 사용하는 프로필 Secret은 바뀌지 않습니다. `guardRolloutPending`에 표시된 값이 `guardRollout`으로 확정되고 대기 값이 비워졌는지, 모든 Pod가 원하는 이미지로 Ready 상태인지 확인하세요. 이 값들은 템플릿과 클러스터 신원에 묶인 식별자이지 이미지 다이제스트가 아닙니다. 승인 이후 추가한 CR 변경은 현재 배포를 덮어쓰지 않습니다. 상태 필드나 Secret을 직접 편집·삭제하지 마세요.

정상 배포에서 쿼럼을 유지하더라도 추가 노드 장애, 엔드포인트 전파 지연, 기존 연결 재사용이나 장기 스트림까지 무중단을 보장하지 않습니다. 앱은 종료 신호를 받으면 새 요청을 중단하고 진행 중 요청을 정리해야 합니다. 응답이 끊긴 쓰기는 새 요청 ID로 재시도하지 말고 원본 요청 ID와 내용으로 결과를 확인하세요.

**배포가 멈춘 경우**: 먼저 Pod 이벤트, 이미지 접근 권한, 프로브, 멤버십 복구 진행 상태를 확인합니다. 예를 들어 이미지 다운로드 오류는 가능한 한 해당 다이제스트의 접근 문제부터 해결합니다. 새 이미지를 임의로 덮어쓰거나 Deployment를 직접 되돌리지 마세요. 정상 완료가 불가능하고 복구 비용을 수용하기로 했다면 아래처럼 현재 Service의 선택자와 원본 CR UID가 일치하는지 직접 대조한 뒤 **Service**에 수동 복구를 요청합니다. 예시의 `public-sql`은 실제 프로필의 `Service` 이름으로 바꿉니다.

```sh
kubectl -n rhiza get svc public-sql -o jsonpath='{.spec.selector}'
kubectl -n rhiza get rhizacluster rhiza -o jsonpath='{.metadata.uid}'
kubectl -n rhiza annotate service public-sql rhiza.mrchypark.dev/recover-source-uid=확인한-원본-CR-UID
```

이 절차는 무중단 롤백이 아니라 **새 세대로 전환하는 재해 복구**입니다. 전환 중 중단이 있고 Async에서는 성공 응답한 미게시 쓰기도 유실될 수 있습니다. 운영자가 승인한 이전·신규 ReplicaSet과 각 Pod의 소유 관계, 원본 프로필, 복원 지점을 확인할 수 없다면 진행하지 않습니다. Service 전환과 새 CR의 `status.recoveryHistory`를 확인한 뒤 새 CR을 대상으로 수정된 이미지를 배포합니다.

## 6. 재해 복구의 경계

NoPVC 환경의 자동/수동 재해 복구는 별도의 `RhizaRecovery` CR이 아니라 `RhizaCluster`와 독립 `Service`의 어노테이션 경로를 사용합니다.

내장 앱의 가드 복구 설정은 일반 내장 배포와 다릅니다. 가드를 지원하는 운영자·초기화 이미지·앱을 함께 사용하세요. 최상위 `WriterImage`에 앱 다이제스트를 지정하고, `Service`와 `Policy`를 함께 설정합니다. 앱이 사용자 인증을 담당하며 운영자의 관리자 토큰을 사용자 인증에 쓰면 안 됩니다. 운영자가 주입하는 `RHIZA_GENERATION_GUARD`와 클러스터 식별자를 덮어쓰지 마세요.

앱의 HTTP 준비 검사와 인증된 `GET /recovery/probe`는 같은 포트를 사용합니다. 독립 Service는 이 포트를 대상으로 하는 TCP 포트를 최소 하나 이상 노출해야 하며(피어 포트는 노출 금지) 복구 경로는 운영자만 접근하도록 제한하세요. 모든 원본 Pod가 Ready이고 인증된 쿼럼 응답이 확인되어야 자동 복구가 활성화됩니다. 최초 경로 오류로는 활성화되지 않지만 활성화 이후의 지속적인 통신 장애는 복구를 유발할 수 있습니다. 수동 요청은 이 최초 확인을 요구하지 않습니다. 대상의 모든 Pod가 Ready이고 인증된 복구 지점 확인이 끝나야 Service가 전환됩니다.

별도의 [가드 복구 절차](guarded-before-ack-recovery.md)는 새로 구성한 참조 호스트 또는 가드 지원 내장 앱에서 사용합니다. 변경 불가능한 프로필 Secret, 다이제스트로 고정한 초기화·쓰기 이미지, 독립 Service, 격리된 쓰기 권한과 [추가 RBAC](../deploy/operator/guarded-recovery-rbac.yaml)가 필요합니다. PVC는 지원하지 않습니다. 배포 변경은 위 절차를 따르고, 승인된 확장·축소는 공통 `ReplicaStep` 경로를 사용합니다. 수동 요청은 Service의 원본 UID 주석을 사용합니다. `A`와 `B` 모두 쿼럼을 일정 시간 확인하지 못하면 자동 판단을 시작할 수 있습니다. 운영자만 네트워크에서 단절돼도 발생할 수 있습니다. Async 경로는 성공한 쓰기의 손실을 명시적으로 허용해야 합니다.

일반 구성에서 쿼럼을 잃으면 새 쓰기와 자동 변경을 중지하고 원래의 디스크, 아카이브, 미확정 요청과 권한 증거를 보존하세요. Pod 삭제 응답은 격리된 프로세스의 종료 증거가 아닙니다. 기존 쓰기 주체 전체의 종료, 재생성 방지, 진행 중인 저장소 작업 완료와 복원 범위 및 새 쿼럼의 권한을 확인할 수 없다면 복구를 진행하지 마세요. 상태나 잠금을 직접 편집하거나 같은 이름으로 CR을 다시 만들어 복구하지 않습니다.
