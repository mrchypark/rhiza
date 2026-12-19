# 같은 임베디드 앱에서 Local·NoPVC·PVC 선택하기

[예제 앱](../examples/managed-embedded-app/main.go)은 Rhiza를 같은 Go 프로세스에서 연다.
한 번 빌드한 앱 이미지를 Local 또는 세 가지 HA 방식으로 실행한다. 데이터베이스 사이드카는 없다.
이 문서는 개발 중인 기능을 설명한다. **앱·오퍼레이터·init 이미지·CRD는 같은 소스 리비전으로 준비한다.**
기존 이미지의 태그만 바꾸거나 임의의 임베디드 앱에 환경 변수만 추가하면 된다는 의미는 아니다.
앱에 예제의 두 시작 경로가 있어야 한다.

| 구성 | 실행 경로 | 데이터가 남는 곳 |
| --- | --- | --- |
| Local | `direct` + `RHIZA_LOCAL=true` | 단일 프로세스의 데이터 디렉터리 |
| Local + 백업 | 위 설정 + 앱의 `RHIZA_OBJSTORE_*` | 로컬 디스크와 게시된 백업 |
| 관리형 NoPVC HA | 기본 `managed`, CR에 `persistentVolume` 없음 | Deployment의 임시 디스크와 필수 공유 오브젝트 스토리지 |
| 관리형 PVC HA | `managed`, CR에 `persistentVolume`·`replicas`·`applicationProtocol` 지정 | StatefulSet의 voter별 영구 디스크와 필수 공유 오브젝트 스토리지 |
| 고정 PVC HA | `direct`, CR에 `persistentVolume`·`replicas` 지정, `applicationProtocol` 생략 | StatefulSet의 voter별 영구 디스크. Secret의 `RHIZA_OBJSTORE_*`로 아카이브 선택 가능 |

모든 `RhizaCluster`에 `spec.replicas`(3–64)를 지정한다. 생성 시 이 값이 최초 voter 수다.
초기화가 끝난 관리형 클러스터에서만 같은 필드로 목표 수를 바꿀 수 있다.
저장 방식과 멤버십 관리 방식은 생성 후 변경할 수 없다.

## Local과 관리형 NoPVC

Local은 오퍼레이터가 필요 없다. 다음은 앱 컨테이너 환경의 예다.

```yaml
env:
  - {name: RHIZA_APP_MODE, value: direct}
  - {name: RHIZA_LOCAL, value: "true"}
  - {name: RHIZA_DATA_DIR, value: /data/rhiza}
```

배포자가 단일 writer를 보장하고 peer·멤버·리스너 설정을 비워 둔다.
디스크를 유지하려면 직접 볼륨을 마운트한다. 백업을 원하면 아래 S3 환경 키를 **앱에**
주입한다. 이전 writer가 종료된 뒤 같은 백업 설정과 비어 있는 새 데이터 경로로 시작하면
`rhiza.Open`이 복원한다. [Local 백업·복원](embedded-object-storage.md)을 참고한다.

관리형 NoPVC는 [직접 임베딩 CR](../deploy/operator-managed/embedded-application.example.yaml)과
[관리형 설치 안내](embedded-operator.md)를 따른다. 앱의 `RHIZA_APP_MODE`와
`RHIZA_PVC_CONFIG`를 설정하지 않는다. 관리형 프로필은 `EmbeddedRuntime: true`,
`Storage`의 공유 저장소·인증·admin token과 `before-ack`를 사용한다.
앱은 `managedruntime.OpenFromEnvironment`로 열며, 정상 쿼럼에서 새 디스크의
교체 후보를 처리하는 관리형 루프가 있다. 고정 PVC 전용 프로필을 사용하지 않는다.

## 관리형 PVC HA 배포

[임베디드 앱 CR](../deploy/operator-managed/embedded-application.example.yaml)을 복사해
새 클러스터의 `spec`에 다음 값을 넣는다. 예제의 `workload`는 유지하고 앱 이미지를 교체한다.

```yaml
spec:
  logicalID: orders
  genesisIntent: Create
  replicas: 3
  persistentVolume:
    size: 10Gi
  applicationProtocol: rhiza-managed-request-append-only/v1
  runtimeProfileRef: {name: orders-runtime, key: runtime.json}
  automaticRecovery: "OFF"
  deletionPolicy: Orphan
```

- **프로필:** NoPVC와 같은 [관리형 프로필](../deploy/operator-managed/profile.example.json)에
  `EmbeddedRuntime: true`를 추가한다. `ProfileSecretName`은 `orders-runtime`,
  `ApplicationProtocol`은 CR과 동일하게, `PeerPort`는 앱의 UDP 포트와 맞춘다.
  `InitImage`를 교체하고 `Storage`에 전용 prefix·인증·admin token과
  `enable_reconfiguration: true`를 설정한다. 고정 PVC의 `RHIZA_PVC_CONFIG`는 사용하지 않는다.
- **권한:** [대상 네임스페이스 예제](../deploy/operator-managed/target-namespace.example.yaml)의
  Host Role 두 곳에서 `resourceNames: [database]`를 `[orders]`로 바꾼다.
  관리형 기본 권한에 [관리형 PVC RBAC](../deploy/operator-managed/managed-pvc-rbac.example.yaml)를
  추가하고 두 파일의 대상 네임스페이스와 ServiceAccount를 실제 배포와 맞춘다.
  Host와 오퍼레이터는 StatefulSet·PVC·Service를 조회한다. StatefulSet 생성과
  `statefulsets/scale` 갱신은 오퍼레이터만 수행한다. Host는 해당 CR의 status 갱신 권한도 필요하다.
- **확장·축소:** 초기 구성은 유지된다. 초기화 후에는 `spec.replicas`만
  3–64 범위에서 변경한다. HPA 또는 KEDA의 대상은 StatefulSet이 아니라
  `rhiza.mrchypark.dev/v1alpha2`의 `RhizaCluster/orders`다. 목표를 3→5로 바꾸면
  오퍼레이터가 쿼럼 승인을 거쳐 한 번에 한 대씩 조정한다. 목표값만으로 편입 완료를
  판단하지 말고 실제 voter 구성과 앱 읽기·쓰기를 확인한다.
- **재시작:** 순번별 Service의 ClusterIP가 peer 주소다. 같은 PVC로 Pod가 교체되면
  현재 Pod UID로 소유 관계를 확인하고 기존 등록 신원과 WAL을 재사용한다.
  축소로 탈퇴가 확정된 순번을 다시 늘리면 이전 디렉터리를 남기고 새 신원을 쓴다.
  초기 등록이 중단됐거나 멤버 변경 결과가 확정되지 않은 경우, 마지막 변경이 중단된
  경우(`Aborted`)에는 자동 재합류가 막힐 수 있다. 등록 파일·WAL을 삭제해 우회하지 않는다.
  마운트 정책 변경 전에 이미 `0660`으로 바뀐 등록·신원 파일은 계속 거부한다.
  정책 변경은 기존 파일의 무결성이나 비밀성을 복원하지 않는다.
  `automaticRecovery: "OFF"`는 쿼럼 상실 시 자동 세대 복구를 끄는 설정이다.

### 관리형 PVC의 목표 수 제어

기본은 수동이다. **수동·HPA·KEDA 중 하나만** `RhizaCluster/scale`의 목표 수를 관리한다.
고정 PVC에는 적용하지 않는다. 예제의 네임스페이스와 CR 이름은 모두 `orders`다.

```sh
kubectl -n orders scale rhizacluster/orders --replicas=5
```

자동 조정은 선택 사항이다. 아래 두 예제 모두 Metrics Server 등으로
`metrics.k8s.io`의 Pod 메모리 지표를 제공해야 한다(`kubectl -n orders top pods`로 확인).
Pod당 평균 목표 `256Mi`는 실제 부하에 맞춰 조정한다. 자동 조정 중에는 수동 명령이나
GitOps로 `spec.replicas`를 덮어쓰지 않는다.

**HPA 직접 사용**

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata: {name: orders-memory, namespace: orders}
spec:
  scaleTargetRef: {apiVersion: rhiza.mrchypark.dev/v1alpha2, kind: RhizaCluster, name: orders}
  minReplicas: 3
  maxReplicas: 5
  metrics:
    - type: Resource
      resource:
        name: memory
        target: {type: AverageValue, averageValue: 256Mi}
```

**KEDA 사용** — KEDA가 HPA를 생성하므로 위 HPA는 배포하지 않는다.
KEDA 설치와 대상 CR의 `/scale` 접근 권한이 필요하다.

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: {name: orders-memory, namespace: orders}
spec:
  scaleTargetRef: {apiVersion: rhiza.mrchypark.dev/v1alpha2, kind: RhizaCluster, name: orders}
  minReplicaCount: 3
  maxReplicaCount: 5
  triggers:
    - type: memory
      metricType: AverageValue
      metadata: {value: "256Mi"}
```

## 고정 PVC HA 배포

### 1. 오퍼레이터와 대상 네임스페이스

예시는 제어 네임스페이스가 `rhiza`, 대상이 `rhiza-app-a`다.
[관리형 설치 구성](../deploy/operator-managed/kustomization.yaml)의 오퍼레이터 이미지를
후보 이미지로 바꾸고 `--watch-namespaces`에 대상 네임스페이스를 포함한다.
기존에 감시하던 대상은 유지한다. 같은 리비전의 두 CRD도 설치한다.
아래 명령은 저장소 루트에서 실행하며, `yq` v4를 사용한다.

```sh
kubectl apply -f deploy/operator-managed/watch-rbac.yaml
yq 'select(.kind == "Namespace" or (.kind == "RoleBinding" and .metadata.name == "rhiza-operator"))' \
  deploy/operator-managed/target-namespace.example.yaml | kubectl apply -f -
kubectl apply -f deploy/operator-managed/managed-pvc-rbac.example.yaml
```

첫 번째 RoleBinding은 대상 안에서만 `rhiza/rhiza-operator`에 관리형 권한을 부여한다.
[추가 Role과 RoleBinding](../deploy/operator-managed/managed-pvc-rbac.example.yaml)은
PVC 조회, StatefulSet 조회·생성, ConfigMap 생성을 허용한다. PVC 삭제 권한은 없다.
PVC 앱은 Kubernetes API 토큰을 자동 마운트하지 않으며 관리형 Host의 status 수정 권한도 필요 없다.
네임스페이스를 변경하면 두 바인딩의 대상과 주체를 함께 확인한다.

### 2. 클러스터 전용 Secret

`runtime.json`은 다음 **세 필드만** 갖는 JSON 파일이다. 이미지 주소는
`/usr/local/bin/rhiza-ha-init`을 포함하는 실제 후보 이미지로 교체한다.

```json
{
  "InitImage": "example.invalid/rhiza-operator:candidate",
  "PeerPort": 9090,
  "ProfileSecretName": "orders-runtime"
}
```

`RHIZA_PVC_PEER_TOKEN`은 클러스터별로 새로 생성한 32바이트 이상의 비밀값이다.
예를 들어 비공개 작업 디렉터리에서 한 번만 아래처럼 생성한다. 파일이나 Secret 내용을
Git·로그에 남기지 않고, 재시작 시 다시 생성하지 않는다.

```sh
umask 077
openssl rand -hex 32 | tr -d '\n' > peer-token
kubectl -n rhiza-app-a create secret generic orders-runtime \
  --from-file=runtime.json --from-file=RHIZA_PVC_PEER_TOKEN=peer-token \
  --dry-run=client -o json | jq '.immutable=true' | kubectl create -f -
```

**아카이브를 사용할 경우** 위 Secret을 처음 만들 때 `--from-env-file=archive.env`를
추가한다. 이 파일은 아래 형식이다. 전용 버킷 또는 중복되지 않는 prefix와 해당 범위의
실제 인증으로 교체한다. prefix만으로 접근 권한이 격리되지는 않는다.

```dotenv
RHIZA_OBJSTORE_PROVIDER=s3
RHIZA_OBJSTORE_ENDPOINT=s3.example.invalid:443
RHIZA_OBJSTORE_REGION=us-east-1
RHIZA_OBJSTORE_BUCKET=example-bucket
RHIZA_OBJSTORE_PREFIX=orders-prod
RHIZA_OBJSTORE_ACCESS_KEY=REPLACE_ME
RHIZA_OBJSTORE_SECRET_KEY=REPLACE_ME
RHIZA_OBJSTORE_DURABILITY=before-ack
```

고정 PVC에서는 `Storage`를 JSON에 추가하지 않는다. 두 번째 initContainer가 Secret의
환경 키를 읽는다. `RHIZA_LOCAL`, 일반 peer token, 멤버 목록, learner, 재구성 설정을
넣지 않는다. PVC에서는 디스크 단독 또는 원격 저장소만 지원하며 `filesystem`과
`RHIZA_OBJSTORE_DIR`는 거부한다. 원격 저장소를 설정하면 `await-pvc`의 기본값은
`before-ack`이다. 원격 게시까지 기다리지 않도록 `async`를 명시하면 쿼럼이 확인한 뒤 백그라운드로
게시하므로 원격 이력만 사용한 복원에서 미게시 쓰기가 빠질 수 있다.

### 3. RhizaCluster 생성

동적 프로비저닝과 `ReadWriteOnce`를 지원하는 기본 StorageClass가 필요하다.
기본값이 없다면 `persistentVolume.storageClassName`을 지정한다.
앱 이미지 주소는 같은 후보의 임베디드 앱으로 교체한다.

```yaml
apiVersion: rhiza.mrchypark.dev/v1alpha2
kind: RhizaCluster
metadata:
  name: orders
  namespace: rhiza-app-a
spec:
  logicalID: orders
  genesisIntent: Create
  replicas: 3
  automaticRecovery: "OFF"
  persistentVolume:
    size: 10Gi
  runtimeProfileRef:
    name: orders-runtime
    key: runtime.json
  workload:
    podTemplate:
      spec:
        containers:
          - name: sql
            image: example.invalid/managed-embedded-app:candidate
            ports:
              - {name: http, containerPort: 8080, protocol: TCP}
              - {name: peer-quic, containerPort: 9090, protocol: UDP}
            readinessProbe:
              httpGet: {path: /readyz, port: 8080}
```

`spec.applicationProtocol`을 생략한다. `spec.replicas`는 생성 이후 고정되며 앱 컨테이너는 한 개다.
볼륨·마운트와 `RHIZA_*` 환경은 오퍼레이터가 소유한다. Pod 간 DNS와 UDP 9090을 허용한다.
오퍼레이터가 만드는 headless Service는 준비 전에도 peer 주소를 게시한다.
클라이언트용으로 사용하지 않는다. 별도의 앱 Service가 필요하면 Pod 템플릿에 전용
라벨을 지정하고 그 라벨로 준비된 Pod에만 연결한다. 예제 HTTP API에는 인증이 없으므로 외부에 공개하지 않는다.

## 고정 PVC 최초 기동과 재시작 확인

1. 오퍼레이터는 기존 동명 PVC를 인수하지 않는다. 새 StatefulSet이 병렬로 Pod를 만들고
   각 순번에 `data-<StatefulSet 이름>-<순번>` PVC를 할당한다.
2. `prepare-pvc`가 `/data/rhiza`에 voter identity를 준비하거나 기존 WAL과 대조한다.
   오퍼레이터는 모든 PVC가 Bound이고 각 Pod가 고유 ID를 보고하면 순번별 ID와 PVC UID를
   `status.persistentRoster`, `status.persistentClaims`에 기록하고 불변 ConfigMap을 만든다.
3. `await-pvc`는 자기 순번과 디스크 ID가 일치해야만 voter별 설정을 생성한다.
   앱은 `RHIZA_APP_MODE=direct`, `RHIZA_PVC_CONFIG=/handoff/config.json`을 받는다.
   이 메모리 볼륨의 파일은 인증을 포함한다. 앱은 환경값과 병합하지 않고 전체 설정으로
   `rhiza.Open`을 호출한다. 파일이 없거나 잘못되면 다른 모드로 시작하지 않는다.
4. 예제 앱은 초기 동기화와 스키마 마이그레이션을 마친 뒤 HTTP를 연다.
   [예제 요청](../examples/managed-embedded-app/README.md)으로 쓰기 결과와 읽기를 확인한다.

```sh
kubectl -n rhiza-app-a get rhizacluster orders -o json |
  jq '.status | {persistentClaims, persistentRoster}'
kubectl -n rhiza-app-a get sts,pod,pvc
```

Pod 하나가 교체되면 **새 Pod UID, 같은 PVC UID, 같은 voter ID**가 정상이다.
나머지 두 voter가 쿼럼을 유지하는 동안 커밋한 쓰기도 복귀한 노드가 따라잡아야 한다.
[CI 검증](../scripts/test-pvc-ha.sh)은 격리 Kind에서 Pod 하나에 Chaos Mesh 장애를 주고
교체 전후의 identity와 ACK 데이터를 대조한다. 물리 노드나 디스크 상실 검증은 아니다.

## 원격 저장소 없는 PVC HA의 WAL 자동 회수

고정 voter 구성에서 **과반이 같은 지점의 체크포인트를 저장하고 합의하면 나머지 voter를
기다리지 않고 WAL을 회수할 수 있다.** 예를 들어 3개 중 1개가 멈춰도 나머지 2개가
쓰기를 처리하고 WAL을 회수한다. 1개만 남으면 새 체크포인트를 인증할 수 없다.
이 규칙은 단일 노드 Local이나 원격 아카이브를 사용하는 HA에는 적용하지 않는다.

1. 처리한 변경이 있으면 주기(기본 15분)가 지났거나 WAL 사용량이 기준에 도달했을 때
   체크포인트 생성을 시도한다. 사용량 기준은 `CheckpointTailBytes`(기본 512 MiB)와
   voter별 `MaxWALBytes`(기본 4 GiB)의 절반 중 작은 값이다. 이는 회수 완료 시점이 아니다.
2. 각 voter가 같은 슬롯과 합의 이력을 확인하고 자기 PVC에 복구 파일과 준비 기록을
   영속화한다. 파일의 물리적 배치는 달라도 된다. 과반의 저장을 확인해 체크포인트를
   합의한 뒤, 각 voter는 자기 복구 파일을 검증하고 해당 지점까지의 WAL을 회수한다.
   이후 슬롯은 남긴다.
3. 같은 PVC로 복귀한 voter의 마지막 슬롯이 다른 voter들이 이미 회수한 구간에 있으면
   동료에게서 체크포인트를 받아 검증하고 설치한 뒤 이후 합의 이력을 따라잡는다.
   동료의 voter 신원을 복제하거나 빈 PVC에 기존 투표권을 부여하는 기능이 아니다.
   로컬 WAL에 연결된 기존 체크포인트가 손상되거나 이력이 일치하지 않으면 시작을
   거부한다. WAL과 체크포인트를 따로 삭제하지 않는다.

**운영 시 주의:** 과반의 체크포인트 저장이 지연되거나 쓰기가 회수보다 빠르면 WAL이 찰 수 있다.
각 voter는 진행 중인 결정 기록을 위한 여유를 남기므로 새 제안과 통상적인 합의·복구 기록을
담을 수 없으면 한도에 닿기 전에도 슬롯 배정 전에 `qlog.ErrCapacity`를 반환할 수 있다.
이는 물리 디스크 선할당이 아니다. 이미 포화된 WAL의 자동 정상화나 반복 장애 중 무제한
재시작을 보장하지 않는다. WAL 사용량과 체크포인트·임시 복사본을 포함한 PVC 여유 공간을
함께 감시하고, 부족하면 새 쓰기를 줄이고 모든 voter의 상태와 디스크를 확인한다.

[3-voter 회귀 검사](../pkg/node/disk_checkpoint_integration_test.go)는 ID가 가장 작은 voter가
멈춘 동안 다른 두 voter의 WAL 파일 크기 감소, 복귀한 voter의 데이터와 영수증 복원,
세 voter가 함께 실행되는 프로세스 강제 종료 후 재시작과 동일 요청의 원래 슬롯 반환을 확인한다.
이는 PVC 자체가 사라진 경우의 복구 검증이 아니다.

## 복구 한계

- 디스크를 통째로 복제한 두 프로세스는 같은 신원을 가질 수 있다. 동일한 디스크나 복제본을 동시에 실행하지 않는다.

- 고정 PVC 모드는 생성 후 CR의 `spec` 전체가 불변이다. 이미지·스토리지·voter 수를 수정할 수 없다.
  HPA·KEDA나 수동 StatefulSet 스케일로 voter를 변경하지 않는다.
  등록된 StatefulSet을 삭제하면 오퍼레이터가 자동으로 다시 만들지 않는다.
- 디스크가 바뀌거나 WAL identity가 맞지 않으면 빈 디스크에 같은 voter의 권한을 부여하지 않는다.
  Pod 삭제 응답만으로 이전 프로세스가 종료되었다고 판단하지 않는다.
- 3개 중 1개만 남으면 새 쓰기와 선형화 읽기를 수행할 수 없다. 오브젝트 스토리지가 있어도
  잃어버린 쿼럼이나 voter identity를 자동 재구성하지 않는다. 원본 디스크와 Secret을 보존하고
  [복구 경계](recovery.md)를 확인한다. 원격 사본 없이 디스크까지 유실하면 복구가 불가능할 수 있다.
- StatefulSet 삭제·축소 시 PVC 보존 정책은 `Retain`이다. 이는 PVC 자체를 삭제했을 때의
  PV 회수 정책과 다르다. CR이나 PVC를 삭제하고 다시 만드는 것은 복구 절차가 아니다.
