# Internal serialization audit

Baseline: ec33be72. This is a source-path inventory, not a CPU profile.
This candidate targets fresh clusters only. Do not mix peer versions, reuse an old WAL or mount a prior archive as a new one. Existing public single-query HTTP and FFI formats are unchanged.

| Boundary | Representation and implications |
| --- | --- |
| Consensus | pkg/network/peer_codec.go frames peer.fbs FlatBuffers on QUIC. pkg/quepaxa/types.go still uses JSON for reconfigurations, checkpoint seals and leader schedules. Proposal values are opaque bytes to the frame. |
| WAL | pkg/qlog/entry.go and manifest.go are binary with CRCs. pkg/quepaxa/wal_codec.go uses wal.fbs for recorder state. At baseline certificate.go used JSON for proposal references, numeric hash arrays and summaries, and the JSON decision record embedded the certificate and base64 value. `pkg/quepaxa/certificate_binary.go` implements the versioned binary replacement for new clusters only. JSON metadata carrying DecidedValue now encodes the opaque certificate bytes as base64. |
| Archive and checkpoints | pkg/recovery/archive_codec.go already length-frames raw decision values and certificates inside binary CRC-protected heads/extents. archive.go still uses JSON for locks and pins; pkg/checkpoint/checkpoint.go has JSON metadata. A binary container does not remove JSON inside values. |
| SQL and KV | Typed binary command batches encode blobs directly; managed KV execution uses binary metadata. Managed KV originals remain JSON. Encoded items participate in request identity. Managed SQL originals use base64 inside Kubernetes JSON. |
| Graph | Graph batches and managed originals are binary. JSON number validation is not JSON framing. pkg/network/managed_graph_wire.go uses the longest raw ID in bytes for both the peer frame and the binary certificate, without JSON escaping. |
| FFI | cmd/rhiza-ffi/main.go decodes JSON requests and marshals data/error envelopes. managed.go checks canonical base64 for byte fields; managed_graph.go decodes a JSON wrapper around a frame. A binary original can still pay an outer encoding cost. |

## Experimental SQL batch

At baseline client/managed_batch.go marshaled typed cells before dictionary
deduplication. client/managed_v1.go and cmd/rhiza-ha-init/serve_sql_v1.go
use base64 for bytes. The new binary-only batchwire path replaces that
batch envelope, not the ordinary public SQL endpoints. JSON passed to
SQLite json_each remains application text, not consensus serialization.

The new contract separates 2 MiB distinct string/blob input, 16 MiB expanded
input, 3 MiB binary requests and 17 MiB binary responses. The materializer
retains its independent 16 MiB working budget, row/cell caps and scalar
validation. It no longer builds a second JSON representation to count bytes.
The binary encoder owns the encoded cap. Keep cancellation, exact typed
identity and all-or-error validation when changing the dictionary. Do not
derive historical fingerprints from a new codec, reinterpret old WAL data
or treat structural decoding as quorum proof.

## Protocol Buffers

No tracked .proto or .pb.go files, direct Go protobuf imports, or first-party
proto.Marshal/Unmarshal calls were found. The schemas above are FlatBuffers.
Root go.mod currently lists `google.golang.org/protobuf v1.36.12` and
`github.com/planetscale/vtprotobuf v0.6.1-0.20240319094008-0393e58bdf10`
indirectly (`github.com/golang/protobuf` and
`github.com/matttproud/golang_protobuf_extensions` from baseline `ec33be72` are
no longer in root `go.mod`).
At baseline `ec33be72`, `go mod why -m` traced protobuf dependencies through
Cloud Storage protowire, objstore/Prometheus expfmt/pbutil, and Cloud
Storage/gRPC OpenTelemetry/Envoy helpers. These are example dependency paths,
not evidence that every runtime links every package.
Recheck with git ls-files '*.proto' '*.pb.go' '*.fbs' and go mod why -m
for each module before changing dependencies.
