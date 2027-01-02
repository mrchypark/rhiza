# 같은 임베디드 앱에서 Local·NoPVC·관리형 PVC 선택하기

[예제 앱](../examples/managed-embedded-app/main.go)은 Rhiza를 같은 Go 프로세스에서 연다.
한 번 빌드한 앱 이미지를 Local 또는 두 가지 관리형 HA 방식으로 실행한다. 데이터베이스 사이드카는 없다.
**앱·오퍼레이터·init 이미지·CRD는 호환성 표([compatibility.json](../deploy/operator/compatibility.json))에 맞춰 준비한다.**
임의의 임베디드 앱에 환경 변수만 추가하면 자동으로 관리형 HA가 동작하는 것은 아니며,
앱에 예제의 시작 경로(`managedruntime.OpenAppFromEnvironment`)가 있어야 한다.

| 구성 | 실행 경로 | 데이터가 남는 곳 |
| --- | --- | --- |
| Local | `direct` + `RHIZA_LOCAL=true` | 단일 프로세스의 데이터 디렉터리 |
| Local + 백업 | 위 설정 + 앱의 `RHIZA_OBJSTORE_*` | 로컬 디스크와 게시된 백업 |
| 관리형 NoPVC HA | 기본 `managed`, CR에 `persistentVolume` 없음 | Deployment의 임시 디스크와 필수 공유 오브젝트 스토리지 |
| 관리형 PVC HA | `managed`, CR에 `persistentVolume`·`replicas`·`applicationProtocol`·`genesisIntent: Create` 지정 | StatefulSet의 voter별 영구 디스크와 필수 공유 오브젝트 스토리지 |

모든 `RhizaCluster`에 `spec.replicas`(3–64)를 지정한다. 생성 시 이 값이 최초 voter 수다.
초기화가 끝난 관리형 클러스터에서는 `spec.replicas`(3–64), `spec.podDisruptionBudget`, `spec.partitionReaders`를 변경할 수 있다.
저장 방식(`persistentVolume` 유무)은 생성 후 변경할 수 없다.

> **참고:** 이전 버전의 `applicationProtocol` 없는 "고정 PVC HA" 오퍼레이터 모드(`prepare-pvc`/`await-pvc`, `status.persistentRoster`/`persistentClaims`)는 v1alpha2 CRD에서 제거되었다. v1alpha2에서 `spec.persistentVolume`을 사용하는 모든 `RhizaCluster`는 `applicationProtocol`, `genesisIntent: Create`, `runtimeProfileRef`를 지정하는 관리형 PVC HA 경로를 사용한다. (오퍼레이터 밖의 독립 실행 `RHIZA_APP_MODE=direct`에서 직접 구성 파일을 전달하는 `RHIZA_PVC_CONFIG`만 앱 런타임에 남아 있다.)

## Local과 관리형 NoPVC

Local은 오퍼레이터가 필요 없다. 다음은 앱 컨테이너 환경의 예다.

```yaml
env:
  - {name: RHIZA_APP_MODE, value: direct}
  - {name: RHIZA_LOCAL, value: "true"}
  - {name: RHIZA_DATA_DIR, value: /data/rhiza}
```

배포자가 단일 writer를 보장하고 peer·멤버·리스너 설정을 비워 둔다.
디스크를 유지하려면 직접 볼륨을 마운트한다. 백업을 원하면 S3/GCS/Azure 환경 키를 **앱에**
주입한다. 이전 writer가 종료된 뒤 같은 백업 설정과 비어 있는 새 데이터 경로로 시작하면
`rhiza.Open`이 복원한다. [Local 백업·복원](embedded-object-storage.md)을 참고한다.

관리형 NoPVC는 [직접 임베딩 CR](../deploy/operator-managed/embedded-application.example.yaml)과
[관리형 설치 안내](embedded-operator.md)를 따른다. 앱의 `RHIZA_APP_MODE`와
`RHIZA_PVC_CONFIG`를 설정하지 않는다. NoPVC 관리형 프로필은
[NoPVC 가드 프로필 예시](../deploy/operator-managed/profile.nopvc.example.json)를 기준으로
`@sha256:` 다이제스트 고정 `InitImage`/`WriterImage`, 독립 `Service`, `Policy`,
명시적 `Storage.objstore_durability`(`"before-ack"` 또는 `"async"`), 공유 저장소·인증·admin token을
`immutable: true` Secret으로 제공한다 (`EmbeddedRuntime` 필드는 허용되지 않는다).
앱은 `managedruntime.OpenAppFromEnvironment`(또는 `OpenFromEnvironment`)와
`managedruntime.WithGuardProbe`로 열며, 정상 쿼럼에서 새 디스크의 교체 후보를 처리하는 관리형 루프와
가드 복구/`LiveBlueGreen` 핸드오프를 지원한다.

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

- **프로필:** [관리형 프로필 예시](../deploy/operator-managed/profile.example.json)를 사용한다
  (`EmbeddedRuntime` 필드는 추가하지 않는다). `ProfileSecretName`은 `orders-runtime`,
  `ApplicationProtocol`은 CR과 동일하게, `PeerPort`는 앱의 UDP 포트와 맞춘다.
  `InitImage`를 교체하고 `Storage`에 전용 prefix·인증·admin token과
  `enable_reconfiguration: true`를 설정한다 (`objstore_durability` 생략 시 기본값은 `"before-ack"`이며 `"async"`도 허용된다).
- **권한:** [대상 네임스페이스 예제](../deploy/operator-managed/target-namespace.example.yaml)의
  Host Role 두 곳에서 `resourceNames: [database]`를 `[orders]`로 바꾼다.
  관리형 기본 권한에 [관리형 PVC RBAC](../deploy/operator-managed/managed-pvc-rbac.example.yaml)를
  추가하고 두 파일의 대상 네임스페이스와 ServiceAccount를 실제 배포와 맞춘다.
  `managed-pvc-rbac.example.yaml`은 오퍼레이터에 `statefulsets`(`get`, `create`), `statefulsets/scale`(`update`),
  `persistentvolumeclaims`/`services`(`get`) 권한을 부여하고, Host에 `statefulsets`/`persistentvolumeclaims`/`services`(`get`)
  권한을 부여한다 (PVC 삭제 권한은 부여하지 않는다). Host는 해당 CR의 status 갱신 권한도 필요하다.
- **확장·축소:** 초기 구성은 유지된다. 초기화 후에는 `spec.replicas`(3–64),
  `spec.podDisruptionBudget`, `spec.partitionReaders`를 변경할 수 있다. HPA 또는 KEDA의 대상은
  StatefulSet이 아니라 `rhiza.mrchypark.dev/v1alpha2`의 `RhizaCluster/orders`다. 목표를 3→5로 바꾸면
  오퍼레이터가 쿼럼 승인을 거쳐 한 번에 한 대씩 조정한다. 목표값만으로 편입 완료를
  판단하지 말고 실제 voter 구성과 앱 읽기·쓰기를 확인한다.
- **재시작:** 순번별 Service의 ClusterIP가 peer 주소다. 같은 PVC로 Pod가 교체되면
  현재 Pod UID로 소유 관계를 확인하고 기존 등록 신원과 WAL을 재사용한다.
  축소로 탈퇴가 확정된 순번을 다시 늘리면 이전 디렉터리를 남기고 새 신원을 쓴다.
  초기 등록이 중단됐거나 멤버 변경 결과가 확정되지 않은 경우, 마지막 변경이 중단된
  경우(`Aborted`)에는 자동 재합류가 막힐 수 있다. 등록 파일·WAL을 삭제해 우회하지 않는다.
  마운트 정책 변경 전에 이미 `0660`으로 바뀐 등록·신원 파일은 계속 거부한다.
  정책 변경은 기존 파일의 무결성이나 비밀성을 복원하지 않는다.
  관리형 PVC에서는 `automaticRecovery: "OFF"`만 허용된다.

### 관리형 PVC의 목표 수 제어

기본은 수동이다. **수동·HPA·KEDA 중 하나만** `RhizaCluster/scale`의 목표 수를 관리한다.
예제의 네임스페이스와 CR 이름은 모두 `orders`다.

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

## 원격 저장소 없는 독립 PVC HA의 WAL 자동 회수

오퍼레이터 밖에서 직접 실행(`RHIZA_APP_MODE=direct`)하는 원격 저장소 없는 고정 voter 구성에서
**과반이 같은 지점의 체크포인트를 저장하고 합의하면 나머지 voter를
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
- 디스크가 바뀌거나 WAL identity가 맞지 않으면 빈 디스크에 같은 voter의 권한을 부여하지 않는다.
  Pod 삭제 응답만으로 이전 프로세스가 종료되었다고 판단하지 않는다.
- 3개 중 1개만 남으면 새 쓰기와 선형화 읽기를 수행할 수 없다. 오브젝트 스토리지가 있어도
  PVC 워크로드에서 잃어버린 쿼럼이나 voter identity를 자동 재구성하지 않는다. 원본 디스크와 Secret을 보존하고
  [복구 경계](recovery.md)를 확인한다. 원격 사본 없이 디스크까지 유실하면 복구가 불가능할 수 있다.
- StatefulSet 삭제·축소 시 PVC 보존 정책은 `Retain`이다. 이는 PVC 자체를 삭제했을 때의
  PV 회수 정책과 다르다. CR이나 PVC를 삭제하고 다시 만드는 것은 복구 절차가 아니다.
