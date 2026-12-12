# 직접 임베딩 테스트 앱

기본 모드(`RHIZA_APP_MODE=managed` 또는 미지정)는 프로세스 안에서 `managedruntime.OpenFromEnvironment`를 호출하고
`Host.Ready`, `Host.Execute`, `Host.Query`를 사용한다. 앱 Pod에는 별도 데이터베이스
사이드카를 추가하지 않는다. 이 예제는 개발 중인 API를 사용하며 해당 기능을 포함한
Rhiza 빌드가 필요하다.

같은 바이너리에서 `RHIZA_APP_MODE=direct`를 지정하면 `rhiza.Open`을 사용한다.
일반 설정은 `rhiza.ConfigFromEnv`로 읽는다. 예를 들어 단일 로컬 프로세스는
`RHIZA_LOCAL=true RHIZA_DATA_DIR=/data RHIZA_APP_MODE=direct`로 실행한다.
Local 백업은 동일 설정에 오브젝트 스토리지 설정을 추가한다. 단일 writer는 배포자가 보장한다.
직접 실행에서 `RHIZA_PVC_CONFIG`를 지정하면 환경값을 병합하지 않고 초기화 단계에서
생성한 전체 `rhiza.Config` JSON 파일로 고정 voter 구성을 읽는다. 해당 파일은 비밀값을
포함할 수 있어 앱만 읽을 수 있게 마운트한다. 파일이 없거나 잘못되면 환경값으로 대체하지 않는다.
직접 실행은 관리형 Host의 자동 교체 루프를 실행하지 않는다.

앱은 HTTP listener를 열기 전에 `Migrate`로 두 스키마 변경을 적용한다.
첫 버전은 `application_items` 테이블을 만들고 두 번째 버전은 `note` 컬럼을
추가한다. 여러 Pod가 동시에 시작해도 같은 버전·이름·내용은 한 번만 적용되며,
재시작은 이미 적용된 계획을 다시 확인한다. 같은 버전의 정의를 바꾸지 말고 새
버전을 목록 끝에 추가한다. 각 버전의 DDL과 migration ledger는 원자적으로
커밋되지만 전체 계획은 하나의 transaction이 아니므로 실패 전에 적용한 버전은
유지된다. 결과 미확정 오류를 포함해 migration에 실패하면 앱은 요청을 받지 않는다.

정상 시작 뒤 `/readyz`는 매번 해당 엔진의 `Ready`를 확인한다. 시작 context는 앱의
수명 context이며, 짧은 startup timeout을 열려 있는 엔진의 수명에 연결하지 않는다.
SIGTERM 시 HTTP 요청을 정리한 다음 관리형 runtime을 닫고 종료 오류도 반환한다.

이 디렉터리는 루트와 분리된 독립 Go 모듈이다. `go.mod`의 `require`는 기존
버전을 가리키지만 아직 출시되지 않은 `managedruntime`을 사용하기 때문에 개발용
`replace`가 실제 체크아웃 루트를 가리킨다. 기능이 릴리스되면 실제 릴리스 버전으로
올리고 `replace`를 삭제한다. 현재 `v0.30.4`만으로는 빌드되지 않는다.

저장소 루트에서 이미지를 빌드한다.

```sh
docker build -f examples/managed-embedded-app/Dockerfile -t managed-embedded-app:dev .
```

Docker 빌드 컨텍스트는 반드시 이 예제를 포함한 Rhiza 저장소 루트여야 한다.
로컬 테스트는 이 디렉터리에서 `go test -mod=mod ./...`로 실행한다.

오퍼레이터와 `EmbeddedRuntime` 프로필을 설치하고 해당 이미지의 포트 8080에
`/readyz` HTTP readiness probe를 설정한다. 클러스터별 스토리지와 인증 정보는
runtime profile Secret에서 제공하며 앱 이미지에 넣지 않는다. 구체적인 설치는
`docs/embedded-operator.md`와 `deploy/operator-managed/embedded-application.example.yaml`을 참고한다.

격리된 환경에서 readiness 후 다음 요청으로 확인할 수 있다.

```sh
curl -f http://localhost:8080/readyz
curl -f -X POST http://localhost:8080/execute -H 'Content-Type: application/json' \
  -d '{"request_id":"example-write-1","sql":"INSERT INTO application_items (id, value, note) VALUES (?, ?, ?)","args":[1,"hello","schema-v2"]}'
curl -f -X POST http://localhost:8080/query -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT id, value, note FROM application_items","consistency":"linearizable"}'
```

요청 ID는 논리 쓰기마다 고유해야 한다. 503은 실패 확정이 아닌 미확정 결과일 수
있다. 같은 요청을 재시도할 때는 원래 ID와 payload를 보존하고 실제 애플리케이션은
Rhiza의 요청 상태 및 미확정 복구 계약을 적용해야 한다.

같은 이미지의 전체 Pod를 다시 시작할 때는
[소유 Deployment 조회와 rollout restart 절차](../../docs/embedded-operator.md#같은-버전으로-kubernetes-restart-실행하기)를 따른다.
CR의 UID로 대상 Deployment를 확인한 뒤 `kubectl rollout restart`와
`kubectl rollout status`를 실행한다. 앱은 새 Pod에서 같은 migration 계획을
확인한 후 요청을 받는다. 버전 간 무중단 롤링 업그레이드는 이 예제의 검증 범위가 아니다.

**보안:** 이 예제는 인증 없이 임의 SQL을 받는다. 격리된 테스트에만 사용하고 외부에
공개하거나 운영용 애플리케이션으로 사용하지 않는다.
