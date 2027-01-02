# 임베딩 애플리케이션과 Rhiza Operator

이 문서는 현재 v1alpha2 managed HA의 역할과 운영 경계를 설명한다.
설치 순서는 [한국어 운영 가이드](operator-guide-ko.md)와 [Helm 차트](../deploy/helm/rhiza-operator/)에서
확인할 수 있다. 배포 계약은 [Operator 안내](../deploy/operator/README.md)를, 장애별 대응은
[복구 경계](recovery.md)를 먼저 확인한다. 라이브러리 버전만 올리면 임의의
애플리케이션이 자동으로 managed HA에 연결되는 구조는 아니다.

## 각 구성 요소가 맡는 일

| 구성 요소 | 현재 역할 |
| --- | --- |
| `rhiza-operator` | 런타임 프로필과 Secret을 검증하고 최초 워크로드·genesis·bootstrap plan을 확정한다. 이후 Host가 승인한 replica 변경을 적용하며, 가드가 설정된 NoPVC 참조 호스트·임베디드 앱의 세대 전환(`BlueGreen`, `LiveBlueGreen`, DR)을 조정한다. |
| Kubernetes Deployment와 kubelet | 오퍼레이터가 적용한 replica 수를 유지하고 컨테이너를 재시작한다. Pod 손실은 인증된 leave가 아니며, 새 Pod의 생성만으로 투표 권한이 생기지도 않는다. |
| 임베디드·참조 managed runtime | 공통 background replacement loop에서 gate를 통과한 교체 후보를 관측하고, learner 하나씩 ADD-first repair로 승인한다. 살아 있는 Host는 인증된 private leave 요청도 처리한다. |
| Rhiza 엔진 | WAL identity, 현재 membership, 인증된 로그를 검증하고 learner catch-up과 결정의 인증·적용을 수행한다. |

실제 경로는 [operator 진입점](../operator/cmd/rhiza-operator/main.go),
[초기화 reconciler](../pkg/operator/initializer_v1alpha2.go),
[공통 managed runtime과 교체 loop](../pkg/managedruntime/runtime.go),
[교체 coordinator](../pkg/managedsql/replacement.go)에서 확인할 수 있다.
일반 요청마다 Kubernetes CR을 예약하고 완료하는 구조는 아니다.
초기화·profile·membership·repair authority와 정상 요청의 엔진 실행 경로는 구분한다.

## NoPVC Pod의 시작과 교체

managed Pod는 [고정 Pod/init 계약](../pkg/operator/bootstrap_members_v1alpha2.go)을 따른다.
두 init container와 main runtime은 같은 `emptyDir`를 사용한다.

1. `rhiza-prepare-identity`가 실제 Pod UID에 결합된 identity handoff를 준비한다.
2. `rhiza-await-bootstrap-plan`이 확정된 bootstrap plan 또는 repair 준비를 기다린다.
3. main runtime이 profile·identity·인증된 자료를 검증하고 startup/adoption과 catch-up을 수행한다.

현재 참조 profile은 main container에서 `rhiza-ha-init serve-managed-sql`을 실행한다.
운영자 이미지의 초기화용 링크는 이 명령을 지원하지 않는다.
[참조 서버 빌드 절차](../deploy/operator-managed/README.md#build-the-reference-workload)에 따라
`Dockerfile.operator --target managed-reference`로 빌드한 별도 이미지의 다이제스트를 CR에 지정한다.
이미지에는 필요한 실행 파일이 있어야 하고 private runtime profile, 일치하는 Secret,
ServiceAccount/RBAC, 공유 object store와 peer 네트워크가 준비되어야 한다.
profile을 설치하지 않은 기본 initializer의 inert candidate는 실행 가능한 managed DB가 아니다.
사용자 애플리케이션이 이 참조 host와 같은 통합을 구현했다고 자동으로 가정하지 않는다.

### Go 애플리케이션에 직접 내장하기

v0.37.0에서 도입한 `managedruntime.OpenAppFromEnvironment`를 사용하면 같은 앱에서
직접 실행과 관리형 실행을 선택할 수 있다. 애플리케이션과 Rhiza는 같은
프로세스에서 실행되며 사이드카나 HTTP 데이터베이스 서버는 추가하지 않는다.
[호환성 표](../deploy/operator/compatibility.json)에 따라 앱의 Rhiza 의존성과 운영자 버전을 선택하고,
프로필의 `InitImage`에는 운영자 이미지의 다이제스트를 지정한다.
자체 앱의 Kubernetes 복구 절차는 별도로 검증해야 한다. 독립 Go 모듈로 구성한
[예제 앱과 빌드 안내](../examples/managed-embedded-app/README.md)를 참고한다.

배포자는 각 `RhizaCluster`와 같은 namespace에 private runtime profile을 설치한다.
현재 프로필은 `EmbeddedRuntime` 필드를 받지 않는다. operator는 앱 이미지와 command를 유지하고
init container, `emptyDir`, identity 환경 변수와 profile mount를 준비한다.
예제는 [직접 임베딩 CR](../deploy/operator-managed/embedded-application.example.yaml)이다.
이미지와 Secret은 설치 환경에 맞게 준비해야 한다. 클러스터별로 별도의 버킷 또는
prefix와 인증을 사용하며, 같은 버킷을 쓸 경우에도 접근 권한은 스토리지 정책에서
제어해야 한다. profile의 `Storage.admin_token`은 HTTP 사이드카 인증용으로 새로
요구되는 값이 아니라 기존 managed peer/control 계약에서 여전히 필요하다.

앱은 operator가 주입한 값을 사용해 런타임을 열고, 종료 시 닫는다.

```go
runtime, err := managedruntime.OpenFromEnvironment(ctx)
if err != nil {
    return err
}
defer runtime.Close()

host := runtime.Host()
// schemaPlan은 버전 1부터 순서대로 정의한 []managedsql.Migration이다.
if err := host.Migrate(ctx, schemaPlan); err != nil {
    return err
}
// host.Execute, host.Query 또는 managed KV/Graph API를 애플리케이션에서 호출한다.
```

여기서 `ctx`는 앱 수명 동안 유지해야 한다. 앱의 HTTP readiness 엔드포인트는
자체 준비 상태뿐 아니라 `host.Ready(request.Context())`가 성공했을 때만 2xx를
반환해야 한다. CR의 `readinessProbe.httpGet`은 그 엔드포인트를 가리킨다.
런타임이 준비되기 전에 성공을 반환하면 Kubernetes의 Ready 표시가 실제 DB 준비를
나타내지 못한다. 요청별 타임아웃과 `commit_unknown` 처리도 앱이 담당한다.

SQL 스키마를 사용하는 앱은 migration 성공 뒤에만 요청과 readiness를 열어야 한다.
처음 시작할 때는 최초 성공 catch-up 완료도 기다린다. 이후 readiness 저하나
미확정 제출 결과를 이 시작 대기로 자동 재시도하지 않는다.
교체 learner는 peer/control 경로를 유지한 채 자기 repair 완료와 실제 voter 승격을
기다린다. 그 뒤에도 기존 전체 admission을 통과해야 스키마를 실행할 수 있다.
대기 중 repair 계획·handoff·권한이 달라지면 거부하며, 호출 context나 Host 종료로
중단된다. 이 정상 승격 대기는 일반 오류나 미확정 제출을 재시도하는 기능이 아니다.
같은 버전의 정의를 변경하지 않고 다음 버전을 추가한다. 여러 Pod의 동시 시작과
재시작에서는 동일 계획을 재실행하며, 각 버전의 DDL과 ledger는 함께 커밋된다.
전체 계획은 하나의 transaction이 아니므로 실패 이전 버전은 유지될 수 있다.
동시 시작 중 다른 Pod의 기록 이력이 인증된 이력보다 앞서거나 검사 도중 같은
identity의 인증·적용 이력이 전진하면 제출 전에 전체 admission을 다시 확인하며
기다린다. 호출 context나 Host 종료로 중단되며, 기한 없는 context에는
고정 대기 상한이 없다. 미확정 제출이나 권한 오류를 이 대기로 재시도하지 않는다.
미확정 결과는 실패 확정으로 간주하지 않는다. 구체적인 두 버전 계획과 종료 처리는
[예제 시작 코드](../examples/managed-embedded-app/main.go)를 참고한다.

### 같은 버전으로 Kubernetes restart 실행하기

오퍼레이터는 `maxSurge: 0`, `maxUnavailable: 1`로 한 Pod씩 교체한다.
기존 voter 하나가 내려간 뒤 살아 있는 quorum이 새 learner를 승인하고 복구한다.
새 Pod를 먼저 추가한 뒤 기존 Pod를 내리는 전략은 이 교체 경로와 맞지 않는다.

앱·operator·InitImage 버전을 바꾸지 않은 상태에서, CR의 정확한 UID를 소유한
Deployment 하나를 찾아 restart한다. 현재 선택한 Kubernetes context에서 실행한다.
아래 예시는 `jq`를 사용하며 소유 Deployment가 없거나 둘 이상이면 중단한다.

```sh
namespace=orders
cluster=orders
cluster_uid=$(kubectl -n "$namespace" get rhizacluster "$cluster" -o jsonpath='{.metadata.uid}')
test -n "$cluster_uid" || exit 1
deployment=$(kubectl -n "$namespace" get deployments -o json |
  jq -er --arg uid "$cluster_uid" '[.items[] | select(any(.metadata.ownerReferences[]?; .apiVersion=="rhiza.mrchypark.dev/v1alpha2" and .kind=="RhizaCluster" and .uid==$uid and .controller==true))] | select(length==1) | .[0].metadata.name') || exit 1
kubectl -n "$namespace" rollout restart "deployment/$deployment"
kubectl -n "$namespace" rollout status "deployment/$deployment" --timeout=300s
```

Pod가 교체되면 빈 `emptyDir`에서 learner 복구와 스키마 확인을 거쳐 준비된다.
rollout 완료 뒤 앱의 선형화 읽기로 기존 성공 쓰기를 확인한다. 이 절차는 정상
quorum을 유지한 같은 버전 restart이며, 버전 간 무중단 업그레이드나 전체 quorum
소실 복구를 보장하는 절차가 아니다.

정상 quorum의 Pod 교체는 인증된 learner 복구 경로를 사용한다. 전체 quorum이
소실된 경우의 자동 재해 복구 executor는 제공하지 않는다.

### CR로 새 배포를 시작하는 순서

CR에서 managed Deployment를 만드는 경로는 이미 구현되어 있다. 다만 기본
initializer만 설치하는 것과 managed profile을 설치하는 것은 다르다.

1. namespace, 공유 object-store namespace, 명시적 profile 9/10, peer 네트워크와
   private admin 인증을 배포 소유자가 결정하고 준비한다. CI emulator 자격 증명을
   실제 배포 설정으로 복사하지 않는다.
2. NoPVC 클러스터는 [NoPVC 가드 프로필 예시](../deploy/operator-managed/profile.nopvc.example.json)를 기준으로
   명시적 `objstore_durability`(`"before-ack"` 또는 `"async"`), reconfiguration, peer port,
   `@sha256:` 다이제스트 고정 `InitImage`/`WriterImage`, 독립 `Service`, `Policy`를 지정한
   private runtime profile을 준비하고 `immutable: true` Secret으로 설치한다. (관리형 PVC는
   `profile.example.json`을 사용하며 `objstore_durability` 생략 시 기본값은 `"before-ack"`이다.)
   Secret `runtime`의 key는 `runtime.json`이며 `ProfileSecretName`과 Secret 이름이 정확히 같아야 한다.
3. 공개 [managed overlay](../deploy/operator-managed/)를 namespace와 검토한 image로
   렌더링·검토한 뒤 strict validation으로 적용한다. profile Secret과 storage는
   overlay가 대신 만들지 않는다. 상세 절차는 [설치 안내](../deploy/operator/README.md#installing-the-managed-reference-host)를 따른다.
4. 일치하는 protocol과 참조 host image, `genesisIntent: Create`를 지정한
   [RhizaCluster](../deploy/operator/automatic-example.yaml)를 생성한다. status나
   DB Deployment를 미리 심지 않는다.
5. operator가 만든 Deployment의 owner UID, init 완료, 확정 bootstrap plan과
   해당 CR label의 실제 Pod Ready를 확인한 뒤 사용한다. CR 생성 성공만으로
   데이터베이스가 준비되었다고 판단하지 않는다.

이 절차는 임의 애플리케이션을 자동 변환하거나 Service·전체 quorum DR를 제공하는
절차가 아니다. `spec.replicas`로 최초 voter 수를 정한다. 초기화 이후에는 같은 필드로
목표 수를 제안한다. 수동으로 `kubectl scale rhizacluster/<이름> --replicas=5`를 실행하거나
HPA·KEDA 중 하나를 `RhizaCluster`에 연결한다. 오퍼레이터만 생성한 워크로드를 조정한다.
자세한 사용법과 HPA/KEDA 대상 예시는
[operator replica-control guide](../deploy/operator/README.md#replica-control)에 있다.

같은 Pod의 컨테이너 재시작은 `emptyDir`를 유지하지만, Pod 교체는 디렉터리를 잃는다.
quorum이 살아 있으면 참조 host가 gate를 통과한 새 ID와 새 WAL의 learner를 하나씩 추가하고,
인증된 prefix와 admission을 검증한 뒤 이전 voter를 제거한다. 유실한 WAL의 ID를 빈 WAL에
재사용하지 않는다.
같은 identity로 재가입하려면 원래 WAL과 현재 인증된 membership이 필요하다.

## 설정과 지원 경계

- replica 수는 3–64 범위다. 오퍼레이터를 실행해 두면 Host가 승인한 변경을
  한 번에 한 voter씩 적용한다(NoPVC 및 관리형 PVC 모두 지원).
  Pod 손실은 leave가 아니며 제거된 voter ID는 재가입할 수 없다. pending 결과는 현재 repair
  record가 유지되는 동안 같은 ID로만 재시도한다. 새 Pod는 Host가 실제 WAL과 admission을
  검증한 add-only QuePaxa 전환이 기록되기 전까지 identity gate에서 대기한다.
- 정상 managed HA는 명시적 append-only profile 9(SQL/KV) 또는 10(Graph)을 사용한다. 7/8 실행이나 자동 old-WAL migration은 지원하지 않는다.
- 관리형 프로필의 기본값은 `before-ack`이다. `async`도 지원하지만 성공 응답을 받은 쓰기가 아직 공유 아카이브에 반영되지 않았을 수 있다. HA에서는 데이터를 추가만 하며 온라인 삭제 GC를 제공하지 않는다.
- initializer는 Recreate 전략을 강제하거나 peer/client Service를 자동 관리하지 않는다. rollout, 접근 경로와 Service 구성은 배포에서 별도로 결정한다.
- 별도 상시 fencer Deployment나 외부 lease 서비스는 정상 quorum 교체의 필수 구성 요소가 아니다. Recreate나 Pod 삭제 응답은 partition 중 이전 프로세스의 종료 증거가 아니다.

설정의 범위와 불변 조건은 [cluster schema](../deploy/operator/cluster-crd.yaml)와
[Operator 안내](../deploy/operator/README.md)를 따른다. 요청 API와 UNKNOWN 처리 방법은
[managed request API](managed-internal-request-api.md), Graph의 추가 경계는
[managed Graph HA](managed-graph-ha.md)를 참고한다.

## quorum 상실과 DR

quorum을 잃으면 쓰기와 linearizable 읽기는 실패한다. 준비된 노드의 local 읽기는
계속 가능하지만, local Ready를 현재 quorum의 증거로 사용하면 안 된다.
우선 원래 노드·디스크·네트워크를 복원하며 pending state와 UNKNOWN의 원본을 보존한다.
UNKNOWN을 해결하려고 새 ID나 변경한 payload로 mutation을 다시 제출하지 않는다.

[가드를 사용하는 세대 복구](guarded-before-ack-recovery.md)는 PVC 없이 배포하는
참조 호스트와 `managedruntime.WithGuardProbe`로 HTTP 핸들러를 감싼 임베디드 앱 모두에서
지원한다(PVC 워크로드는 제외). 최상위 `WriterImage`·`Service`·`Policy`가 포함된 변경 불가능한
프로필 Secret, 추가 RBAC, 전용 Service가 필요하다 (`GuardOnly`나 `EmbeddedRuntime` 같은
구 필드는 허용되지 않는다). 오퍼레이터는 원본 아카이브를 영구 봉인하고 교체 클러스터를 검증한 뒤
Service가 가리키는 대상을 바꾼다.

자동 복구의 기본값은 `OFF`다. `A`나 `B`를 선택하면 기존 노드가 쿼럼을 유지해도
오퍼레이터가 네트워크에서 격리되어 쿼럼을 확인하지 못할 때 복구가 시작될 수 있다.
Async로 세대를 복구하려면 `Storage.objstore_durability: "async"`와 `Policy.allowDataLoss: true`를
함께 지정해야 하며(가드 버전 `async-v1`은 오퍼레이터가 durability에서 자동 도출한다),
수동 복구와 자동 복구 모두 봉인 시점까지 아카이브에 반영되지 않은 쓰기는
성공 응답을 받은 뒤에도 잃을 수 있다.

## Local과 검증 자료

Local은 peer quorum이 없는 별도 single-writer 모드다.
[Local init-container recovery](local-init-container-recovery.md)의 배포 책임과
미해결 maintenance token의 fail-closed 조건을 managed HA 절차와 혼동하지 않는다.
[Chaos qualification](ha-managed-cluster-chaos.md)은 격리된 실험의 범위와 증거를 설명하며,
production cloud parity·network partition·전체 quorum DR의 보편적 보증이 아니다.

## 과거 예제

기존 alpha1/StatefulSet·fencer·anchor YAML과 긴 통합 예제는
[v0.23.1 원본 문서](https://github.com/mrchypark/rhiza/blob/v0.23.1/docs/embedded-operator.md#지원하지-않는-legacy-운영-예제)에서 추적할 수 있다.
해당 예제는 현재 설치 절차가 아니다. alpha1 변환 경로는 없으며 `spec.membership`,
`spec.fence`, `spec.anchorID`와 `RHIZA_AUTOMATIC_RECOVERY=true`를 현행 운영에 적용하지 않는다.

### 6. Recovery Anchor 연동

기존 링크를 위한 역사 안내다. [v0.23.1의 anchor 연동 예제](https://github.com/mrchypark/rhiza/blob/v0.23.1/docs/embedded-operator.md#6-recovery-anchor-연동)는
지원하지 않는 과거 통합에 속하며, 현재 v1alpha2의 DR executor 설치 절차가 아니다.
