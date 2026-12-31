# Applied only in Green's private builder. Keep the data and HTTP contract;
# use a disjoint QUIC protocol even when the plans and generations match.
COPY scripts/testdata/guard-bluegreen/incompatible_test.go ./pkg/network/bluegreen_test.go
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    sed -i 's/^const managedAppendOnlyPeerALPNPrefix = "rhiza-peer-managed-append-only-v1"$/const managedAppendOnlyPeerALPNPrefix = "rhiza-peer-managed-append-only-ci-green"/' pkg/network/transport.go && \
    CGO_ENABLED=0 go test -v -count=1 -run '^TestBlueGreenPeerIncompatibility$' ./pkg/network
