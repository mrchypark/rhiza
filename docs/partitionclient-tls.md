# Partition Feed: 공개키를 고정한 HTTPS

일반 HTTPS는 기존 `RemoteFeedSource`를 사용합니다. 별도 CA 없이 운영할 때는
서버별로 전용 Ed25519 키 쌍을 한 번 생성하고 서버에는 비밀키, 학습자에는
신뢰할 수 있는 설정 경로를 통해 **공개키 원본 32바이트**를 배포하세요.
토큰, voter 키와 공유하지 마세요. 키는 서버 주소에서 자동으로 가져오지 않습니다.

서버의 `resolver`는 요청의 토큰과 파티션 접근 권한을 계속 검사해야 합니다.
아래에서 `privateKey`는 `ed25519.PrivateKey`(64바이트)입니다.

```go
cfg, err := partitionclient.FeedServerTLS(privateKey)
if err != nil {
    return err
}
srv := &http.Server{
    Addr: ":8443",
    Handler: partitionclient.FeedHandler(resolver, store),
    TLSConfig: cfg,
    ReadHeaderTimeout: 5 * time.Second,
}
return srv.ListenAndServeTLS("", "")
```

클라이언트에서 `publicKey`는 키 쌍의 `ed25519.PublicKey`입니다.

```go
source, err := partitionclient.PinnedRemoteFeedSource(
    "https://feed:8443/partition?partition=A", token, 10*time.Second, publicKey,
)
if err != nil {
    return err
}
learner, err := partitionclient.NewLearner("A", "items", source)
if err != nil {
    return err
}
defer learner.Close()
return learner.Sync(ctx)
```

TLS 1.3에서 서버가 제시한 단일 인증서의 키와 유효 기간 등을 검사합니다.
CA나 DNS 이름 대신 지정한 공개키가 서버 신원입니다. TLS를 종료하는 프록시나
다른 키를 제시하는 백엔드는 연결되지 않습니다. 키 불일치, HTTP URL, 리다이렉트
시 평문 또는 다른 대상으로 재시도하지 않습니다. 기존 서명·ETag·증분 피드도
그대로 적용됩니다. 서버 인증서는 생성 후 1년간 유효합니다. 만료 전에 같은 키로
서버 설정을 다시 만들면 공개키 변경은 필요 없습니다. 키 자체를 교체할 때는
클라이언트도 새 공개키로 다시 생성합니다. 이 설정은 피드 전용이며 voter 간 통신,
일반 스냅샷 또는 Kubernetes API의 TLS 설정은 바꾸지 않습니다.

학습자만 필요한 앱은 SQL 조회에 `partitionclient.QueryRequest`와
`partitionclient.QueryResponse`를 사용하세요. `network`의 동명 타입과
같지만 `pkg/network`를 직접 가져오지 않아 QUIC 의존성이 추가되지 않습니다.
