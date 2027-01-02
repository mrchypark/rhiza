# 앱 하나로 Local부터 관리형 HA까지

이 예제는 앱 프로세스 안에 Rhiza를 엽니다. [main.go](main.go)는 Kubernetes 클라이언트,
멤버 교체 루프, 별도 DB 서버를 구현하지 않습니다. **같은 바이너리**를 쓰고 실행 환경만 바꿉니다.
단독 실행은 `127.0.0.1:8080`에만 바인딩합니다. 관리형과 고정 PVC 예제는 Pod readiness probe를 위해
`:8080`을 사용합니다. 앱은 인증 없이 임의의 SQL과 Cypher를 받으므로 공개 Service나 Ingress에 연결하지 마세요.
외부에서 접근할 수 없는 격리된 개발 환경에서만 실행하세요. 실제 앱에는 업무 API와 인증·권한 검사를 두세요.

```go
func serve(ctx context.Context) (err error) {
    db, err := managedruntime.OpenAppFromEnvironment(ctx)
    if err != nil {
        return err
    }
    defer func() { err = errors.Join(err, db.Close()) }()
    return serveApplication(ctx, db) // 앱에서 마이그레이션하고 요청 처리 후 종료
}
```

`github.com/mrchypark/rhiza/pkg/managedruntime`의 [App](../../pkg/managedruntime/app.go)은
모든 모드에서 같은 메서드와 `rhiza` 요청·응답 타입을 제공합니다.
`serveApplication`은 설명용 이름입니다. 실제 HTTP 시작·종료 코드는 `run`을 참고하세요.

## 1. 단일 프로세스로 시작하기

이 디렉터리에서 실행합니다. 기존 데이터가 없는 전용 경로를 사용하세요.
이 예제의 `go.mod`는 `OpenAppFromEnvironment`를 포함한 Rhiza `v0.57.3`을 지정합니다.
저장소 안에서는 개발용 `replace`로 이 체크아웃을 참조합니다.
독립 모듈에서는 `v0.57.3` 태그를 가져올 수 있는지 확인한 뒤 `replace`를 제거하세요.

```sh
go test -mod=readonly ./...
go build -o ./managed-embedded-app .
unset RHIZA_PVC_CONFIG
export RHIZA_APP_MODE=direct RHIZA_LOCAL=true RHIZA_DATA_DIR=./demo-data
./managed-embedded-app
```

`RHIZA_LOCAL=true`는 피어 없는 단일 writer 모드입니다. 같은 디렉터리를 둘 이상의 프로세스에 열지 마세요.
단일 voter의 합의 경로를 시험하려면 **별도의 빈 디렉터리**에서 `RHIZA_LOCAL=false`와
`RHIZA_PEER_ADDR=127.0.0.1:0`을 사용하세요. 한 voter는 HA가 아닙니다.

## 2. SQL·KV·Graph 쓰기와 확인

두 번째 터미널에서 다음 명령을 순서대로 실행하세요. 아래 경로는 이 앱이 정한 경로입니다.
`/readyz`가 200이 되기 전에는 요청하지 마세요.

```sh
base=http://127.0.0.1:8080
curl -fsS "$base/readyz"
post() {
    curl -fsS -H 'Content-Type: application/json' -d "$2" "$base/$1"
}

# Execute / Query
post execute '{"request_id":"w1","sql":"INSERT INTO application_items (id,value,note) VALUES (?,?,?)","args":[1,"tea","note-v2"]}'
post query '{"sql":"SELECT id,value,note FROM application_items","consistency":"linearizable"}'

# KVPut / KVCAS / KVGet / KVDelete. JSON의 바이트 값은 Base64(red → blue).
post kv/put '{"request_id":"k1","key":"color","value":"cmVk"}'
post kv/cas '{"request_id":"k2","key":"color","expected_exists":true,"expected":"cmVk","value":"Ymx1ZQ=="}'
post kv/get '{"key":"color","consistency":"linearizable"}'
post kv/delete '{"request_id":"k3","key":"color"}'
post kv/get '{"key":"color","consistency":"linearizable"}'

# GraphExecute / GraphQuery. 노드와 사용자 이벤트를 한 명령으로 기록합니다.
post graph/execute '{"request_id":"g1","cypher":"CREATE (:Item {name: $name})","args":{"name":"tea"},"events":[{"stream":"items","kind":"added","payload":"tea"}]}'
post graph/query '{"cypher":"MATCH (n:Item) RETURN n.name","consistency":"linearizable"}'
post graph/changes '{"limit":10}'
post graph/stream/read '{"stream":"items","limit":10}'

# RequestStatus: 원본 쓰기와 같은 kind와 ID
post request/status '{"kind":"sql","request_id":"w1"}'
post request/status '{"kind":"kv","request_id":"k2"}'
post request/status '{"kind":"graph","request_id":"g1"}'
```

`GraphChanges`는 내장 변경 기록을, `GraphStreamRead`는 사용자가 지정한 스트림을 읽습니다.
처리가 끝난 이벤트의 실제 `sequence`를 소비자별로 기록할 때는 다음처럼 합니다.
`stream_trim`은 다른 소비자에게도 영향을 주므로 모든 소비자가 처리한 범위에만 사용하세요.

```sh
# 첫 이벤트의 sequence가 1인 경우
post graph/execute '{"request_id":"g2","stream_offset":{"stream":"items","consumer":"worker","sequence":1}}'
post graph/stream/offset '{"stream":"items","consumer":"worker"}'
# 이 예제 전용 스트림에서만 실행: 처리한 이벤트 삭제 후 빈 결과와 영수증 확인
post graph/execute '{"request_id":"g3","stream_trim":{"stream":"items","through_sequence":1}}'
post graph/stream/read '{"stream":"items","limit":10}'
post request/status '{"kind":"graph","request_id":"g3"}'
```

### GraphReachable: 직접 실행과 관리형 Graph의 차이

- **직접 실행(direct)**은 시작 속성에 대한 노드별 로컬 인덱스가 필요합니다. 위 단독 실행의
  `ConfigFromEnv`는 이 인덱스를 만들지 않습니다.
- **관리형 Graph**(`rhiza-managed-request-graph-append-only/v1`)는 이 인덱스를 요구하지 않습니다.
  [탐색 구현](../../pkg/materializer/graph_enabled.go)은 같은 읽기 스냅샷에서 시작 후보를 최대 두 개 조회해
  값과 타입, 유일성을 확인한 뒤 간선을 탐색합니다. 후보가 두 개면 실패하며, 일치하지 않는 노드도
  중간 조회 한도에 포함됩니다. SQL/KV 전용 관리형 프로필에서는 Graph를 사용할 수 없습니다.

HTTP 디코더는 SQL·Graph 인자와 `start_value`의 숫자를 `json.Number`로 전달합니다.
정수 키는 `9007199254740993`처럼 int64 범위의 정수 리터럴로 보내세요. 소수점이나 지수 표기는
부동소수점으로 해석될 수 있으며, 클라이언트에서 이미 반올림한 값은 복구할 수 없습니다.

다음은 **직접 실행** 예제입니다. 직접 준비한 고정 voter별 `rhiza.Config`에
`"LocalGraphNodePropertyIndexes":[{"label":"Item","property":"name"}]`을 포함하고
각 앱을 `RHIZA_APP_MODE=direct`, `RHIZA_PVC_CONFIG=<해당 voter의 전체 JSON 파일 경로>`로 엽니다.
오퍼레이터가 만든 설정 파일을 직접 고치지 마세요.

[고정 voter 테스트](persistent_voter_test.go)는 격리된 프로세스 세 개에서 실제 HTTP로 쓰고 한 개를 재시작한 뒤
모두에서 `cup`이 거리 1로 조회되는지 확인합니다. 이 디렉터리에서 다음 명령으로 재현하세요.

```sh
go test -mod=readonly -run '^TestPersistentVoters$' -count=1 .
```

해당 인덱스가 있는 **빈 테스트 클러스터**에서 직접 호출하려면 위 `base`를 격리된 앱 주소로 설정하고
아래 요청을 실행합니다. 앞에서 이미 `tea`를 만들었다면 첫 쓰기는 건너뛰세요.

```sh
curl -fsS "$base/readyz"
post graph/execute '{"request_id":"g0","cypher":"CREATE (:Item {name: $name})","args":{"name":"tea"}}'
post graph/execute '{"request_id":"g4","cypher":"CREATE (:Item {name: $name})","args":{"name":"cup"}}'
post graph/execute '{"request_id":"g5","cypher":"MATCH (a:Item {name: $from}), (b:Item {name: $to}) CREATE (a)-[:LINK]->(b)","args":{"from":"tea","to":"cup"}}'
post graph/reachable '{"start_label":"Item","start_property":"name","start_value":"tea","edge_type":"LINK","node_label":"Item","result_property":"name","max_depth":2,"max_results":10,"max_scanned_edges":10,"max_bytes":1024,"consistency":"linearizable"}'
post request/status '{"kind":"graph","request_id":"g5"}'
```

## 3. 영수증과 재시작

- HTTP 200만 보지 말고 쓰기 응답의 `status`, `slot`, `retry_through_slot`과 업무 결과를 확인하세요.
  예를 들어 CAS는 커밋돼도 조건이 다르면 `applied`가 거짓(또는 생략)입니다.
- 논리 쓰기별로 고유한 ID를 부여하고 원래 요청과 함께 저장하세요. 503이나 연결 종료는 롤백 증명이 아닙니다.
  `RequestStatus`의 `receipt`를 원본과 대조하세요. `unknown_or_expired`는 미실행 증명이 아닙니다.
  보존 기한을 넘긴 요청을 새 ID로 자동 재전송하지 마세요. 관리형의 원본 복구가 필요하면
  [Host.RecoverRequest](../../docs/managed-internal-request-api.md) 계약을 별도로 따르세요.
- 첫 터미널에서 Ctrl+C로 종료한 뒤 같은 디렉터리와 설정으로 다시 실행하고, 쓰기는 생략한 채
  조회와 상태 확인만 반복하세요. 위 순서대로라면 SQL 행과 Graph 노드는 남고 KV는 삭제된 상태입니다.
  Local 데이터 디렉터리를 HA 초기화용으로 재사용하지 마세요.

## 4. 시작·종료와 설정 선택

기본 모드(`RHIZA_APP_MODE=managed` 또는 미지정)는 오퍼레이터가 주입한 정보를 사용합니다.
`RHIZA_APP_MODE=direct`는 파일 또는 환경 설정으로 직접 엽니다. 관리형 식별자
(`RHIZA_CLUSTER_NAME`, `RHIZA_CLUSTER_UID`, `POD_NAME`, `POD_UID`, `POD_NAMESPACE`, `RHIZA_GENERATION_GUARD`)가
하나라도 있으면 빈 문자열이어도 direct로 시작하지 않습니다. 관리형에는 direct의
`RHIZA_LOCAL`, 노드·클러스터 ID, 멤버, 데이터 경로, 피어 주소, learner나 `RHIZA_PVC_CONFIG`를 넣지 마세요.
초기화에 실패하면 다른 모드로 전환하지 않습니다.

Local 백업은 동일 설정에 오브젝트 스토리지 설정을 추가한다. 단일 writer는 배포자가 보장한다.
직접 실행에서 `RHIZA_PVC_CONFIG`를 지정하면 환경값을 병합하지 않고 초기화 단계에서
생성한 전체 `rhiza.Config` JSON 파일로 고정 voter 구성을 읽는다. 해당 파일은 비밀값을
포함할 수 있어 앱만 읽을 수 있게 마운트한다. 파일이 없거나 잘못된 경우,
`Local: true`이거나 `NodeID`·`ClusterID`·`DataDir` 중 하나가 비었거나 멤버가
3개 미만인 경우에는 환경값으로 대체하지 않고 시작을 거부한다.
직접 실행은 관리형 Host의 자동 교체 루프를 실행하지 않는다.

앱은 HTTP listener를 열기 전에 `Migrate`로 두 스키마 변경을 적용한다.
첫 버전은 `application_items` 테이블을 만들고 두 번째 버전은 `note` 컬럼을
추가한다. 여러 Pod가 동시에 시작해도 같은 버전·이름·내용은 한 번만 적용되며,
재시작은 이미 적용된 계획을 다시 확인한다. 같은 버전의 정의를 바꾸지 말고 새
버전을 목록 끝에 추가한다. 각 버전의 DDL과 migration ledger는 원자적으로
커밋되지만 전체 계획은 하나의 transaction이 아니므로 실패 전에 적용한 버전은
유지된다. 결과 미확정 오류를 포함해 migration에 실패하면 앱은 요청을 받지 않는다.

직접 실행은 로컬 복구와 초기 동기화를 마친 뒤 마이그레이션을 시작한다.
이 과정에서는 아직 HTTP 포트가 열리지 않아 `/readyz` 연결 자체가 실패할 수 있다.
기동 후 `/readyz`는 매번 해당 엔진의 `Ready`를 확인한다. HA에서 이 응답이
200이어도 현재 쿼럼을 증명하지 않는다. 새 쓰기와 선형화 읽기는 요청 시점에
쿼럼이 필요하므로 실제 요청 결과를 별도로 확인한다. 시작 context는 앱의
수명 context이며, 짧은 startup timeout을 열려 있는 엔진의 수명에 연결하지 않는다.
SIGTERM 시 HTTP 요청을 정리한 다음 해당 모드의 런타임을 닫고 종료 오류도 반환한다.

저장소 루트에서 이미지를 빌드한다.

```sh
docker build -f examples/managed-embedded-app/Dockerfile -t managed-embedded-app:dev .
```

Docker 빌드 컨텍스트는 반드시 이 예제를 포함한 Rhiza 저장소 루트여야 한다.
로컬 테스트는 이 디렉터리에서 `go test -mod=readonly ./...`로 실행한다.

## 5. 오퍼레이터로 HA 배포하기

빈 디스크로 교체된 Pod가 자동으로 재합류해야 한다면 **NoPVC 관리형 임베딩**을 선택한다.
`RHIZA_APP_MODE`는 기본값(`managed`)으로 두고 `RHIZA_PVC_CONFIG`는 설정하지 않는다.

- 오퍼레이터는 CR과 프로필에 따라 워크로드와 초기 구성을 준비한다. 일반 NoPVC 배포는
  피어용·클라이언트용 Service를 자동으로 만들지 않는다. PVC 모드에서 생성하는 Service는
  피어 통신용이며 앱의 HTTP 요청을 보낼 대상이 아니다.
- 앱의 `OpenAppFromEnvironment`가 내부적으로 관리형 런타임과 교체 루프를 시작한다. 앱에서 루프를 추가로 시작하지 않는다.
- Rhiza의 [교체 루프](../../pkg/managedruntime/runtime.go)는 살아 있는 쿼럼을 통해 새 Pod를
  learner로 편입하고, 데이터를 따라잡은 뒤 voter로 승격한다.

앱은 빈 디스크에서 이전 voter ID를 재사용하거나 현재 Pod 목록으로 최초 멤버 구성을 다시 만들지 않는다.
이 경로는 쿼럼 상실 후 재해 복구와 다르다. 직접 고정 멤버 구성(`direct`)에는 이 루프가 없으며,
고정 voter의 PVC를 다시 연결할 때는 기존 디스크와 voter ID를 유지해야 한다.

두 관리형 구성 모두 포트 8080에 `/readyz` HTTP readiness probe를 설정한다.
인증 정보는 클러스터별 Secret으로 제공하고 앱 이미지에 넣지 않는다.

- **NoPVC · Deployment:** [관리형 설치 안내](../../docs/embedded-operator.md)와
  [임베디드 앱 CR](../../deploy/operator-managed/embedded-application.example.yaml)을 따른다.
  [NoPVC 가드 프로필 예시](../../deploy/operator-managed/profile.nopvc.example.json)를 기준으로
  `@sha256:` 다이제스트 고정 `InitImage`/`WriterImage`, `Service`, `Policy`, 명시적 `objstore_durability`(`"before-ack"` 또는 `"async"`)와
  공유 오브젝트 스토리지용 `Storage`를 `immutable: true` Secret으로 제공한다 (`EmbeddedRuntime` 필드는 더 이상 허용되지 않는다).
- **관리형 PVC · StatefulSet:** [관리형 PVC HA 배포 안내](../../docs/embedded-pvc-ha.md#관리형-pvc-ha-배포)에 따라
  [프로필 예시](../../deploy/operator-managed/profile.example.json)를 쓰고 Host와 오퍼레이터의 서비스 계정에 PVC 조회 등 추가 권한을 부여한다. CR에
  `persistentVolume`, `replicas: 3`, `applicationProtocol: rhiza-managed-request-append-only/v1`, `genesisIntent: Create`를
  함께 설정한다. 공유 오브젝트 스토리지가 필수다. HPA·KEDA는 `RhizaCluster`의
  `/scale`로 목표 수(3–64)만 변경한다. StatefulSet을 직접 조정하지 않는다.

관리형 SQL/KV는 `rhiza-managed-request-append-only/v1`, Graph까지 쓰려면
`rhiza-managed-request-graph-append-only/v1`을 처음부터 선택하세요.
CR과 프로필의 프로토콜·증거 형식·정책이 일치해야 합니다. 기존 WAL에 프로필 이름만 바꾸지 마세요.
[관리형 Graph 제약](../../docs/managed-graph-ha.md)을 확인하세요.
공통 API가 있다고 해서 해당 프로필에서 허용하지 않는 연산을 실행할 수 있는 것은 아닙니다.

### Kustomize로 NoPVC 예제를 준비하는 순서

아래는 승인된 격리 테스트 클러스터에서 **새** `orders` CR을 만드는 절차입니다.
[관리형 오버레이 설치 안내](../../deploy/operator-managed/README.md)와
[오퍼레이터 설치 순서](../../docs/embedded-operator.md#cr로-새-배포를-시작하는-순서)를 함께 확인하세요.
기본 오버레이는 `rhiza` 네임스페이스만 감시하므로 여기서는 CR도 `rhiza`에 둡니다.

1. 같은 소스 리비전에서 오퍼레이터 이미지와 위 앱 이미지를 각각 빌드해 클러스터가 읽을 수 있게 준비합니다.
   설치 안내의 사설 Kustomize 오버레이에서 오퍼레이터 이미지를 교체합니다.
   `kubectl kustomize /path/to/private-overlay`로 CRD·RBAC·네임스페이스·이미지를 검토한 뒤
   `kubectl apply --validate=strict -k /path/to/private-overlay`로 설치하고
   `kubectl -n rhiza rollout status deployment/rhiza-operator`를 확인합니다.
2. [NoPVC 가드 프로필 예시](../../deploy/operator-managed/profile.nopvc.example.json)를 저장소 밖에 복사합니다.
   `ProfileSecretName`을 `orders-runtime`, `InitImage`를 1번의 오퍼레이터 이미지 `@sha256:` 다이제스트,
   `WriterImage`를 1번의 앱 이미지 `@sha256:` 다이제스트로 설정하고 `Service`와 `Policy`를 지정합니다.
   SQL/KV 프로토콜과 증거 형식은 그대로 두고 `PeerPort: 9000`, 피어 간 UDP 9000 통신,
   명시적 `objstore_durability`(`"before-ack"` 또는 `"async"`; `"async"` 선택 시
   `automaticRecovery: "OFF"`여도 `Policy.allowDataLoss: true` 필수), 재구성 허용 여부를 확인합니다.
   모든 자리표시자를 전용 공유 저장소 설정과 비공개 인증 정보로 교체합니다. Kustomize는
   Secret 내부 이미지를 바꾸거나 저장소를 만들지 않습니다.
3. [guarded-recovery-rbac.yaml](../../deploy/operator/guarded-recovery-rbac.yaml)을
   네임스페이스(`rhiza`)와 프로필의 `Service` 이름(예: `rhiza-sql`)에 맞춰 적용합니다.
   운영자의 프로덕션 조정과 호스트의 스케일링·가드 검사가 해당 Service를 읽어야 하므로
   이 추가 RBAC와 아래 4번의 전용 내부 ClusterIP Service가 필수입니다.
4. [앱 CR](../../deploy/operator-managed/embedded-application.example.yaml)을 별도 파일로 복사하고
   `metadata.namespace`를 `orders`에서 `rhiza`로, `spec.workload.podTemplate.spec.containers[0].image`를
   1번의 **앱** 이미지 `@sha256:` 다이제스트로 바꿉니다. CR 이름은 `orders`, 프로필 참조는 `orders-runtime`과
   `runtime.json`을 유지합니다. 별도 Deployment나 참조 호스트용 CR은 생성하지 않습니다.

```sh
kubectl apply --validate=strict -f /path/to/private/guarded-recovery-rbac.yaml
kubectl -n rhiza create secret generic orders-runtime \
  --from-file=runtime.json=/path/to/private/runtime.json \
  --dry-run=client -o yaml | kubectl patch --local -f - --type=merge -p '{"immutable":true}' -o yaml | kubectl apply -f -
kubectl -n rhiza apply --validate=strict -f /path/to/private/orders.yaml
kubectl -n rhiza get rhizacluster orders
uid=$(kubectl -n rhiza get rhizacluster orders -o jsonpath='{.metadata.uid}')
test -n "$uid" || exit 1
cat <<EOF | kubectl -n rhiza apply --validate=strict -f -
apiVersion: v1
kind: Service
metadata:
  name: rhiza-sql # 프로필의 Service 필드와 정확히 일치
spec:
  type: ClusterIP
  ports:
    - name: http
      port: 8080
      targetPort: 8080
      protocol: TCP
  selector:
    rhiza.mrchypark.dev/cluster-uid: "${uid}"
    rhiza.mrchypark.dev/generation: "0"
EOF
kubectl -n rhiza get pods -l "rhiza.mrchypark.dev/cluster-uid=$uid" -o wide
```

CR 생성만으로 기동이 끝난 것은 아닙니다. 위 설치 안내에 따라 Deployment 소유 UID와
초기 멤버 구성을 확인하고 해당 Pod 세 개가 모두 Ready가 된 뒤, 위 목록에서 실제 Pod 하나를 선택하세요.
선택한 이름을 `READY_POD_NAME` 변수에 설정합니다. 위 내부 ClusterIP 가드 Service는
운영자 조정·스케일링에 필요하며, 로컬 상태 확인은 외부 공개 없이 `port-forward`로 수행합니다.

```sh
kubectl -n rhiza port-forward --address 127.0.0.1 "pod/${READY_POD_NAME:?set READY_POD_NAME first}" 18080:8080
```

다른 터미널에서
`curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18080/readyz`의 200을 확인하고
첫 터미널에서 Ctrl+C로 포워딩을 종료합니다. 이 CR은 SQL/KV용입니다. 위 Graph 예제를
그대로 실행하거나 이 인증 없는 예제에 공개 Service를 추가하지 마세요.
