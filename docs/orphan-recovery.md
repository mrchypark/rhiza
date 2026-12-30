# 부모 RhizaCluster 삭제 후 GuardOnly 승계

### 언제 필요한가요?

NoPVC GuardOnly의 Service가 후속 클러스터를 선택했지만, 후속 CR의
`status.recoveryHistory`가 기록되기 전에 부모 CR이 사라진 경우입니다.
새 오퍼레이터는 Service 전환 전에 후속 CR 소유의 불변 ConfigMap에 승계 증거를
저장하고 다시 읽습니다. 부모 조회가 404이면 이 증거를 먼저 사용합니다.
정상 전환에서도 후속 CR의 이력 기록을 확인한 뒤 이전 CR을 정리하세요.

다음은 **부모와 승계 ConfigMap이 모두 404인 이전 전환**에만 해당합니다.
403, 통신 오류, 다른 UID로 재생성된 부모, 손상된 승계 증거는 우회하지 않습니다.
기존 Service의 `rhiza.mrchypark.dev/recovery-cutover` 값을 변경하거나
`adopt-cutover-uid`와 동시에 사용하지 마세요. 이 절차는 Service 선택자를
바꾸거나 이전 쓰기 권한을 복원하지 않습니다.

### 증거와 승인

신뢰할 수 있는 백업에서 최종 전환 예약이 포함된 부모의 전체
`RhizaCluster` JSON을 `parent.json`으로 준비합니다. Kubernetes 감사 로그의
`responseObject`도 최종 CR 전체가 남은 경우 가능합니다. 삭제 결과가
`Status`뿐이면 불가능합니다. 메타데이터의 `managedFields`와 민감한
부가 주석은 제거할 수 있지만 `apiVersion`, `kind`, 원래 이름·네임스페이스·UID·
`resourceVersion`, `spec`, `status`는 보존하세요. 삭제 시각이 있는 감사 사본은
그대로 제출할 수 있습니다. Secret 제한(1 MiB)을 넘으면 중단하세요.
출처를 증명할 수 없는 자료, 빈 이력이나 임의로 만든 예약은 사용하지 마세요.
원본이 없으면 해시만으로 복원할 수 없으며 관리 작업은 계속 차단됩니다.
전환 예약 후 Service를 삭제하고 같은 이름으로 다시 만든 경우에도 이 절차를
사용할 수 없습니다. 기존 봉인 후 Service 교체 승인과 달리, 부모가 없는
승계는 예약 당시의 Service UID와 현재 UID가 같아야 합니다.

Service 수정과 Secret 생성은 신뢰하는 관리자에게만 허용하세요. 해시는 서명이
아니므로 Service 전환 증거와 백업을 함께 조작할 수 있는 권한은 신뢰 경계입니다.
잘못된 클러스터에 적용하지 않도록 현재 kubectl 컨텍스트, 네임스페이스
(`ns`), 후속 CR 이름(`child`), 애플리케이션 Service 이름(`service`)을 확인합니다.
외부 컨트롤러의 Service 편집과 동시 배포를 중지하고 아래 각 단계가 성공한 경우에만
다음 단계로 진행합니다.

```sh
set -eu
: "${ns:?}" "${child:?}" "${service:?}"
uid=$(kubectl -n "$ns" get rhizacluster "$child" -o jsonpath='{.metadata.uid}')
test -n "$uid" || exit 1
kubectl -n "$ns" create secret generic "rhiza-orphan-$uid" \
  --from-file=parent.json=parent.json --dry-run=client -o json |
  kubectl patch --local -f - --type=merge -p '{"immutable":true}' -o json |
  kubectl -n "$ns" create -f -
kubectl -n "$ns" annotate service "$service" "rhiza.mrchypark.dev/adopt-orphan-uid=$uid"
```

오퍼레이터는 후속 Deployment 신원, 초기화·앵커, 부모 신원과 예약, Service UID,
요청 ID와 기존 이력을 검증하고 전환 해시를 재계산합니다. 일치하면 후속 CR의
상태만 조건부 갱신합니다. 이번 완료 시각은 검증 시점으로 기록되므로 기존 일일
한도와 대기 시간이 보수적으로 적용됩니다.

### 확인과 정리

```sh
kubectl -n "$ns" get rhizacluster "$child" -o jsonpath='{.metadata.uid}{"\n"}{.status.recoveryHistory[-1:]}{"\n"}'
kubectl -n "$ns" get service "$service" -o jsonpath='{.spec.selector}{"\n"}'
```

마지막 항목의 `sourceUID`가 삭제된 부모의 UID이고 `targetUID`가 현재 후속
UID이며, Service가 계속 같은 후속 세대를 선택하는지 확인하세요. 확인 후 직접
추가한 승인 주석과 Secret만 제거하고 백업 원본은 별도로 보관하세요.

```sh
kubectl -n "$ns" annotate service "$service" rhiza.mrchypark.dev/adopt-orphan-uid-
kubectl -n "$ns" delete secret "rhiza-orphan-$uid"
```

후속 CR을 다시 조회해 기록이 유지되는지, 앱의 정상 읽기와 오퍼레이터의
조정이 재개됐는지 확인한 뒤 사이드카 변경 등 다음 작업을 진행합니다.

---

### `parent.json`과 `recovery-cutover` 주석이 모두 없는 경우 (Break-glass 승격)

감사 로그가 꺼져 `parent.json` 백업을 복원할 수 없거나, 이전 전환 Service에
`rhiza.mrchypark.dev/recovery-cutover` 주석마저 없는 경우에는 **이중 승인
Break-glass 승격** 경로를 사용할 수 있습니다.

이 경로 역시 **부모 CR과 `rhiza-handoff-*` ConfigMap이 모두 404인 경우**에만
동작하며, 오퍼레이터가 다음 항목을 모두 교차 검증합니다.

1. 후속 CR의 `status.applicationInit.state == "Consumed"` 및 S3 `anchor.json`·증거 해시 일치
2. `Service` 셀렉터가 현재 후속 CR(`cluster-uid` + `generation: "0"`)을 단독 선택
3. `Service`에 `rhiza.mrchypark.dev/recovery-source`가 남아 있으면 후속 CR의 `parent-uid`와 일치
4. 후속 Deployment 신원(`UID`)·소유자 참조 일치 및 검증 중 `Service` 미변경
5. `Service`와 후속 `RhizaCluster` **양쪽 모두**에 `rhiza.mrchypark.dev/promote-orphan-uid=<child-uid>` 주석 존재 (`adopt-orphan-uid`·`adopt-cutover-uid`와 동시 사용 불가)

```sh
set -eu
: "${ns:?}" "${child:?}" "${service:?}"
uid=$(kubectl -n "$ns" get rhizacluster "$child" -o jsonpath='{.metadata.uid}')
test -n "$uid" || exit 1
kubectl -n "$ns" annotate rhizacluster "$child" "rhiza.mrchypark.dev/promote-orphan-uid=$uid"
kubectl -n "$ns" annotate service "$service" "rhiza.mrchypark.dev/promote-orphan-uid=$uid"
```

오퍼레이터가 `status.recoveryHistory`에 보수적 완료 항목(`planned: false`)을
기록한 것을 확인한 뒤, 양쪽의 Break-glass 주석을 즉시 제거하세요.

```sh
kubectl -n "$ns" get rhizacluster "$child" -o jsonpath='{.metadata.uid}{"\n"}{.status.recoveryHistory[-1:]}{"\n"}'
kubectl -n "$ns" annotate service "$service" rhiza.mrchypark.dev/promote-orphan-uid-
kubectl -n "$ns" annotate rhizacluster "$child" rhiza.mrchypark.dev/promote-orphan-uid-
```

---

### 기존 S3 체크포인트에서 새 `RhizaCluster` 직접 시드 (`genesisIntent: Seed`)

기존 클러스터를 살리지 않고 S3/GCS/Azure의 검증된 아카이브 prefix에서 **완전히 새로운 루트 `RhizaCluster`**를 포크·시드할 때는 `spec.genesisIntent: Seed`와 `spec.seedSource`를 사용합니다.

```yaml
apiVersion: rhiza.mrchypark.dev/v1alpha2
kind: RhizaCluster
metadata:
  name: my-app-seeded
  namespace: operable
spec:
  logicalID: my-app
  replicas: 3
  genesisIntent: Seed
  applicationProtocol: rhiza-managed-request-append-only/v1
  runtimeProfileRef:
    name: my-app-runtime-profile
  seedSource:
    sourcePrefix: "<objStorePrefix>/clusters/<hex(source-cluster-uid)>/generations/0/assignments/<hex(assignment-id)>/<cluster-id>"
    expectedAnchorHash: "<sha256-hex-of-source-recovery-anchor-json>"
    sourceBootstrapMembers:
      - id: "<source-node-id-1>"
        publicKey: "<base64-ed25519-pubkey-1>"
      - id: "<source-node-id-2>"
        publicKey: "<base64-ed25519-pubkey-2>"
      - id: "<source-node-id-3>"
        publicKey: "<base64-ed25519-pubkey-3>"
  workload:
    podTemplate:
      spec:
        containers:
          - name: app
            image: ghcr.io/example/my-app@sha256:...
```

**사전 조건 및 안전 계약:**
- `sourcePrefix`는 **이미 봉인(sealed)된 은퇴/오프라인 2세대 이상(DR·블루그린) 아카이브**여야 하며 `recovery/anchor.json`을 포함해야 합니다. 활성(미봉인) 클러스터의 prefix를 지정하면 오퍼레이터가 즉시 거부하며, `sourcePrefix`를 절대로 수정하거나 봉인하지 않습니다(읽기 전용 시드).
- `sourceBootstrapMembers`는 `sourcePrefix`의 원래 부트스트랩 voter 목록이어야 하며, 해시가 `recovery/anchor.json`의 멤버십 해시와 일치해야 합니다.
- 새 클러스터의 `applicationProtocol`, `durability`, `reconfiguration`, 아카이브 코덱(프로필 설정)이 소스와 정확히 일치해야 합니다.

오퍼레이터는 초기화 시점에 다음을 자동으로 검증·실행합니다.
1. 오퍼레이터 RBAC 및 `rhiza-anchor-*` ConfigMap 충돌 여부를 선행 검증하고, `sourcePrefix/recovery/anchor.json`의 라이브 해시·프로토콜·코덱·내구성·멤버십 해시와 소스 아카이브의 기봉인(sealed) 상태를 확인합니다.
2. 봉인된 소스 아카이브를 읽기 전용으로 리허설한 뒤 새 클러스터의 멤버 바운드 격리 prefix로 포크(`recovery.Fork` + `ReadOnlySealedSource`)하고 새 `recovery/anchor.json`을 검증합니다.
3. 부트스트랩 멤버와 Deployment 상태를 재확인한 뒤 새 클러스터 소유의 불변 `rhiza-anchor-*` ConfigMap을 설치하고 genesis authority를 커밋합니다. 새 클러스터는 일반 루트 `RhizaCluster`로 동작하므로 이후 1-Pod 복구·계획 블루-그린·자동 DR이 모두 정상 동작합니다.
