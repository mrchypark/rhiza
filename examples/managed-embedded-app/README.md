# 직접 임베딩 테스트 앱

이 앱은 프로세스 안에서 `managedruntime.OpenFromEnvironment`를 호출하고
`Host.Ready`, `Host.Execute`, `Host.Query`를 사용한다. 앱 Pod에는 별도 데이터베이스
사이드카를 추가하지 않는다. 이 예제는 개발 중인 API를 사용하며 해당 기능을 포함한
Rhiza 빌드가 필요하다.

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
  -d '{"request_id":"example-schema-1","sql":"CREATE TABLE IF NOT EXISTS example (id INTEGER PRIMARY KEY, value TEXT)"}'
curl -f -X POST http://localhost:8080/execute -H 'Content-Type: application/json' \
  -d '{"request_id":"example-write-1","sql":"INSERT INTO example (id, value) VALUES (?, ?)","args":[1,"hello"]}'
curl -f -X POST http://localhost:8080/query -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT id, value FROM example","consistency":"linearizable"}'
```

요청 ID는 논리 쓰기마다 고유해야 한다. 503은 실패 확정이 아닌 미확정 결과일 수
있다. 같은 요청을 재시도할 때는 원래 ID와 payload를 보존하고 실제 애플리케이션은
Rhiza의 요청 상태 및 미확정 복구 계약을 적용해야 한다.

**보안:** 이 예제는 인증 없이 임의 SQL을 받는다. 격리된 테스트에만 사용하고 외부에
공개하거나 운영용 애플리케이션으로 사용하지 않는다.
