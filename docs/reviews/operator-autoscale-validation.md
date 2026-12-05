# Operator autoscale validation

This is a sanitized evidence summary, not a transcript of the original logs.
Historical results belong to the exact revisions below; they are not executions
of the later main-integrated PR candidate.

## Scope and source identity

The change includes the unreleased multi-namespace operator and per-CR
`runtimeProfileRef` work, the checkpoint-membership fix, and the actual
HPA/KEDA qualification harness. The harness depends on that profile-reference
API; it is not a standalone test-only change. Published v0.28.0 images do not
provide these new options. See the [managed installation guide](../../deploy/operator-managed/README.md).

| Evidence | Exact source revision | Result |
| --- | --- | --- |
| Checkpoint fix and final focused ordinary/race regressions | `85f4da63a3895a1ba7d6300a8630a0ef189c9ea5` | Passed; Core and Node package checks also passed, with test-source timing distinctions below. |
| Actual SDK/adapter contracts | `99dd3d8ed967595e6663b70216a567e6ecbb26cb` | S3/GCS/Azure: 7 passes each, 21 total, 0 failures, 0 skips; driver exit 0. |
| Actual HPA/KEDA qualification | `c162d339b4b4f7e87da877ba35b084007a4b1cad` | Completed; original exit 0, diagnostic not run, cleanup failure 0, final exit 0. |
| Main integration | `982f62e5ab3a0ad89ac33447b83ef80494af245a` | Merged `4509a801542c2c4c318080480d27abf6be3f665a` without conflict; fresh integrated CI results remain separate. |

The only change from 99dd3d8e to c162d339 is one parenthesized jq timestamp
binding in the harness self-test. Product Go, SDK/provider code and module
inputs are identical, so SDK evidence is reused explicitly, not rerun or
relabeled. Main integration adds #422's materializer health-probe lock-budget
fix and regression test (two files); c162d339 local results do not cover it.

## Checkpoint-membership defect and safety boundary

Normal `recordQuorum` execution can collect `[a,b]` or `[a,c]` for the same
slot/hash/value decision. Both proofs validate independently, but strict
membership bytes previously caused root/Node rejection. The regression
reproduced this through normal recorder response sets, not only reordered
summaries. The pre-fix regression exited 1.

`ValidateManagedCheckpointMembership` independently validates both histories
against the trusted bootstrap, cut and common anchor before comparing ordered
decision identity, configuration and retired/abort state. Snapshot checks
still reject concurrent mutation. Anchor authentication and callbacks remain
outside the Core lock.

Generic `sameMembershipTransition`/record comparisons, anchor digests, QCKP
value/hash/decoded seal and outer certificate identity, pre-anchor abort
certificate bytes and Node missing/error membership rejection are unchanged.
Different anchor digests still fail; this is not general proof normalization
or a change to voter/promotion authority.

Final focused ordinary and race commands both exited 0:

```sh
GOPROXY=off GOTOOLCHAIN=local go test -v -p 1 ./pkg/quepaxa ./pkg/node -run '^(TestManagedCheckpointRootWithAlternateValidTerminalProof|TestManagedAppendOnlyArchiveMembershipAfterTransitions|TestManagedCheckpointMembershipRejectsInvalidHistory|TestManagedCheckpointMembershipAnchoredBoundary|TestManagedCheckpointMembershipErrorsFailClosedAtRetainedCut)$' -count=1
# Repeat the same command with -race.
```

Negative cases cover bootstrap/config/cut/order/leader order, invalid
Freeze/Terminal certificates/hash/value/slot, local proof, missing/changed
anchor evidence and identity, abort evidence, cancellation and snapshot
mutation. The zero-transition alternate-Terminal subtest intentionally skips;
one- and two-transition cases actually exercise alternate proofs.

`go test ./pkg/quepaxa ./pkg/node -count=1` passed (Core 222.014s, Node
490.196s), using final product code before the final test-only context split.
`go test ./pkg/node -count=1` then passed with final test sources (305.602s).
An earlier race run exited 1 because fixture preparation consumed its shared
10s context before archive verification. A blanket 60s workaround was rejected;
the final fixture gives each preparation/verification phase its own original
10s budget. Product timeouts were not increased.

## SDK coverage

Each provider passed `TestEmbeddedObjectStorage` selectors `ProviderContract`,
`ExistingBucket`, `ManagedKVNode`, `ManagedNamespace`,
`ManagedPreparedCheckpointAdoption`, `NodePreparedRestore`, and `HAReadOnlyView`.
These use actual SDKs/adapters and isolated emulator endpoints, never live
cloud fallback. Prepared-adoption authority uses an HTTP fixture, not Kubernetes.

Pinned inputs in `scripts/test-embedded-object-providers.sh`:

- S3: `floci/floci:2.3.0@sha256:e0b292df4dc9559b7b1bf4f51bdda4bb8e269276236438cd03cae661260ea8a9`.
- GCS: `floci/floci-gcp:0.11.0@sha256:eae9683d806ceb643bcb36aee97cdb8cad13c3e2959cd053bf40e481994fde12`.
- Azure: `floci/floci-az:0.15.0@sha256:530635d603223e120adbf9221a97560cffc6991d65fa0c72d0f79d1097974c89`.

Reproduction: run `sh scripts/test-embedded-object-providers.sh` with
`RHIZA_EMBEDDED_TEST_PATTERN='^TestEmbeddedObjectStorage(ProviderContract|ExistingBucket|ManagedKVNode|ManagedNamespace|ManagedPreparedCheckpointAdoption|NodePreparedRestore|HAReadOnlyView)$'`.
FFI, retention and full GC are separate qualifications, not part of these 21 passes.

## Actual controller qualification

The isolated single-node Kind run finished at 2026-12-05T17:37:12Z. It used
Kubernetes v1.35.8 (Kind node digest pinned in the driver), metrics-server
v0.9.1, KEDA v2.21.1 and pinned VersityGW v1.8.0. Manifest SHA-256 values were:

- metrics-server: `0d955e966cec8f86d66c8b365bc8f4de646ec1c8fb2983421ba26ec74a37bf76`.
- KEDA: `a44f2fd15555384cb5f303a8c4fccf99cfbfacc023b3fdba953fd96f49de94f3`.

Native HPA and KEDA-generated HPA each completed certified membership and
Deployment transitions `3→4→5→4→3`; configuration advanced from 1 through 9.
Observed voter memory was real. Only thresholds were changed; this is a
functional controller-path check, not a realistic load benchmark.

Audit verification matched the native autoscaler CR `/scale` actor and the
operator Deployment `/scale` actor, resourceVersion history, target UID,
distinct controller lifetimes, KEDA ownership and SuccessfulRescale events.
All eight Terminal stages matched operation/configuration IDs, exact certified
rosters, Pod-UID-derived node IDs, Ready Pods and Endpoint UIDs. A CR proposal
from 5 directly to 3 is not counted as two simultaneous member removals.

All 11 phase writes were committed with positive slots and immediate successful
readback (HTTP 200, exit 0). The final linearizable
`SELECT id,value FROM autoscale ORDER BY id` returned exactly the 11 expected
rows, with no missing/extra/duplicate/changed values; applied slot and consensus
tip were both 153. This includes bootstrap and both controllers' intermediate
and final rows.

For reproduction, first run `sh scripts/test-operator-autoscale.sh --self-test`.
Then follow the [explicitly approved isolated execution instructions](../../deploy/operator-managed/README.md#isolated-autoscaler-functional-check)
and run `sh scripts/test-operator-autoscale.sh --local /absolute/new/evidence-directory`
with reviewed, hashed manifests. Do not use a shared cluster. The Kind-only
metrics-server manifest uses kubelet insecure TLS; this does not validate
production TLS.

## Cleanup, retained failures and limits

Recorded cleanup verified absence of owned Kind, containers, candidate images,
registered processes and private files. The SDK run also removed its owned
networks and three anonymous volumes. The actual controller run's before/after
volume-ID sets were identical (52 each, zero additions/removals). Live Kind
Mounts were not saved before deletion, so direct node-to-volume provenance is
missing; volume-set comparison independently established no new residue.
Shared networks and unrelated resources were preserved. This document review
read stored evidence and did not rerun cluster checks.

The initial f5f1353c run failed at KEDA up-5 (original/final exit 1, cleanup 0).
Its membership proof bodies were not captured, so direct attribution of that
incident to this reproduced defect remains unproven. Three earlier 0161cf4e
diagnostic successes are not counted as final-fix qualification. The 99dd3d8e
extra self-test exited 5; an image build started before that gate was checked
was stopped with exit 143 and cleanup 0, before Kind creation. Those records
remain failures/interruption, not passes.

Full GitHub Actions, performance, Chaos Mesh/recovery, prolonged reliability
and production-cloud parity were not established by these local runs. Fresh
CI checks of the main-integrated candidate must be reported separately.
An actual HPA/KEDA CI job and both self-test entry points are being integrated;
no result from that new CI path is available in this evidence summary.
Successful execution also does not qualify failure-time diagnostic capture
under a real fault. No merge or release is authorized by this evidence summary.
