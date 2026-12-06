# Quorum-controlled membership (experimental)

v0.23.1 includes quorum-controlled membership across QuePaxa and Go/Rust
management. The experimental API label remains: release availability does not
make this automatic disaster recovery or infrastructure fencing. The current
managed profiles are explicit append-only 9/10, generation 0, with `before-ack`
durability by default. Only the **unreleased feature candidate** also accepts
explicit Async; published v0.29.0 images/native SDK retain the BeforeAck-only
guard. No next release version is assigned. Async does not weaken quorum,
durable learner admission, terminal publication or ACK preservation during
membership changes. Its unpublished-tail loss boundary applies to object-store-only
recovery after authoritative WAL loss, not normal scale. Historical local results
below are not current release qualification.

## Protocol boundary

Normal operation keeps the 16-slot pipeline. In reconfiguration mode a recorder
also refuses a slot more than 16 positions ahead of its contiguous certified
tip. This is bounded lookahead, not sequential consensus. Lagging recorders
may exert backpressure; throughput still needs qualification.

A membership change proceeds under the existing configuration:

1. Commit a freeze at slot `F`. The first freeze in the contiguous prefix wins.
2. Reject ordinary proposals while resolving the old configuration's remaining
   slots through `F+15`. Recovery requests name the exact freeze operation.
3. Commit the terminal transition at the deterministic slot `F+16`, binding the
   target configuration and the resolved prefix.
4. Use the new configuration from `F+17` onward. Its members and leader order
   apply only to its own slots; historical certificates retain their original
   configuration.

Freeze dissemination waits for the recorders named by its certificate.
Terminal dissemination waits for both the old and new quorums, plus an explicit
durable acknowledgement from each added voter. Retrying `FinishReconfiguration`
retries terminal dissemination if the decision already exists.

The terminal disk barrier also persists the preceding decision prefix. A member
cannot vote in the new generation while that barrier is pending. Leader timing
collection and adaptive schedules restart for the new configuration.

A recorder that has not learned `F` has a tip at most `F-1`, so it cannot vote
at `F+16`. One that has learned `F` must apply the freeze before voting again.
This prevents the old pipeline from crossing the transition boundary. Freeze
quorums must explicitly acknowledge support for the bounded protocol; an old
binary's ordinary receipt is insufficient.

The bounded-lookahead rationale is related to the `WINDOW` rule in
[Paxos Made Moderately Complex](https://paxos.systems/how/). This implementation
adds a drain and terminal boundary; that source is not a verification of this
QuePaxa implementation.

The bounded promise must survive restarts: a WAL that has acknowledged this
protocol must not reopen as an unbounded voter. Terminal consensus must also
exclude responses whose old terminal-slot state has not been proven safe;
filtering only the final certificate is too late for QuePaxa candidate selection.
Sparse freezes are buffered until they enter the contiguous prefix. A later
freeze in the drain keeps its original bytes and prefix contribution, but does
not start a second transition.

## Normal managed membership boundary

Genesis and bootstrap are the operator-owned setup path. After that authority is
committed, consensus certification itself does not require a running operator.
Manual mode can keep it off. External replica control requires the operator loop
to remain running because it is the sole generated-Deployment `/scale` writer.
In manual mode (`spec.replicas` omitted), deployment tooling sets `voterCount`
and explicitly scales the Deployment. In external mode, HPA, KEDA, or an
operator changes only the `RhizaCluster` scale subresource; see the
[operator replica-control guide](../deploy/operator/README.md#replica-control).
Neither path makes replica count alone membership evidence. The reference Rhiza
Host observes gated candidates and admits one learner at a time, waiting for the
certified terminal before planning the next candidate.

Pod loss is not a certified leave. A missing Pod can make a current voter a
replacement candidate, but consensus membership changes only through the
authenticated ADD-first transition under a surviving quorum. Readiness, replica
count, Pod deletion and elapsed time do not prove that an old incarnation is
stopped or that its storage work is complete.

Manual-mode managed leave is explicit and staged: with the operator off after
genesis, lower the desired `voterCount` by one (minimum 3), then scale the
Deployment down one. Verify the actual removed Pod's ID; never predict the
Deployment victim. From a surviving Host/service, call the
authenticated private `POST /leave-voter` with `{"node_id":"<actual-id>"}`, then
wait for the certified exact target configuration and a live write/readback.
In external mode, never scale the generated Deployment: change only
`RhizaCluster.spec.replicas` and let the operator apply the Host-approved step.

Pod disappearance does not invoke leave, and managed leave uses no fence. A
removed voter may not re-enroll. It does not claim storage completion or DR. If
the response is pending or unknown, retry the same node ID only while the current
repair record exists; there is no indefinite historical replay claim. Existing
direct embedded `DB.ChangeMembership` behavior is unchanged.

## Lost voter example

Kubernetes replaces Pods under the managed Deployment. The operator creates the
initial Deployment and commits its bootstrap plan; afterward the reference Host's
background loop discovers candidates and invokes healthy-quorum replacement.
The engine enforces the membership transition and learner proof. This is distinct
from separately authorized generation recovery after quorum loss.

With voters A/B/C and C's WAL permanently lost, the normal managed repair path
uses ADD-first replacement under the surviving quorum. A replacement uses a new
voter ID and token, starts with `quepaxa.NewLearner`, and receives certified
history without voting. The quorum authorizes its addition only after an
admission callback verifies its durable prefix at the transition boundary;
the failed identity is removed after certified admission. No separate fencer
or external lease service is required for this consensus membership path.
The target member must include that learner's `Core.WALIdentity()`. Reopening
the same WAL preserves this identity; an empty replacement WAL receives a new
identity and cannot reuse the previous incarnation's promotion.

`network.Transport.VerifyLearner` checks the WAL identity and prefix through the candidate's
token-pinned QUIC endpoint. Readiness, Pod identity, or a reported log index
alone is not admission evidence. Removed voter IDs must not be reused.
Same-identity rejoin requires the intact original WAL and current certified
membership; replay into an empty WAL is not a rejoin certificate.

A managed voter increase is enrollment-only: each extra Pod waits at the
identity gate, a current voter captures a certified source and proves the old
configuration quorum, and QuePaxa must verify the learner's WAL/prefix admission
before recording the old-to-new terminal. The next candidate waits for that
terminal. Deployment readiness and `kubectl scale` are not admission evidence.
A managed voter decrease is removed only through the explicit staged leave
contract above, one voter at a time; no voter or Pod is removed automatically.

The core APIs are `BeginReconfiguration`, `BeginReconfigurationAt`,
`FinishReconfigurationAt`, `AbortReconfigurationAt`, `CurrentCluster`, and
`ClusterForSlot`. Enable it through `quepaxa.Config.EnableReconfiguration`.
Go exposes `ChangeMembership`, `MembershipStatus`, and `AbortMembership`.
The Rust methods `change_membership`, `membership_status`, and
`abort_membership` are on `rhizadb::Db`, not `rhizadb::ManagedDb`.
HTTP management requires the admin bearer token. Bind a network transport to its core
with `BindCore` before starting traffic. A plain `NewObserver` remains a
nonvoting verifier; it must never acquire voting authority by replaying a
membership record.

The QUIC transport pulls certified decision pages when a recorder reaches its
lookahead limit. Ordinary pages can be installed as hints; pages containing a
membership control require durable installation. A custom `quepaxa.Transport`
must provide equivalent prefix catch-up to keep certified-only writes moving.
Gap recovery has its own single-operation gate, so it can run while all sixteen
frontend pipeline positions are occupied.

Terminal Record requests fetch the complete certified drain through `T-1`,
even inside the 16-slot window. Per-slot dissemination quorums can differ,
leaving a freeze voter with a gap. QUIC and the in-process transport share the
core prefix requirement; ordinary Record requests keep their 16-slot window.
A deterministic lagged-recorder regression covers full and hash-only proposals.

## Current limits and deployment gate

Checkpoint seals now bind complete configuration history and retirement state;
compaction, restart, and cold restore validate it. Archive publication,
before-ack durability and immutable registration retain one archive
generation identity across membership transitions. A checkpoint proof is still
bounded by the 128 KiB replicated-value limit and fails closed when too large.
HA object data is append-only; online delete GC is not part of this contract.

Quorum loss makes writes and linearizable reads unavailable; ready nodes may
still serve local reads. Restore the original quorum or use a separately
verified manual DR procedure. Membership cannot manufacture quorum, and the
current operator does not automatically start a new generation. Pod deletion
does not prove isolated-process termination or outstanding storage completion.
The approved, not-yet-implemented DR design defaults automatic attempts to OFF.
Explicit policy may begin preparation after sustained actual ReadIndex/quorum
failures. Activation still needs all old runtimes/voters/sidecars terminated,
recreation blocked, in-flight storage completed, every successful ACK covered
by the verified source, live activation authority and a new ready quorum.
Unknown evidence or partition remains Blocked for manual action; no new lease,
epoch or live permissions are added. This is a design boundary, not a claim
that the current operator implements or qualifies automatic DR.

### Unsupported legacy Operator workflow

The following alpha1 fields and fence-based workflow are retained as legacy
reference only, not current alpha2 deployment instructions. The current API
does not serve `RhizaRecovery.spec.membership`; enabling the old automatic
recovery environment flag is rejected. Historical test results below do not
qualify the current managed runtime or manual DR.

The Operator requires an explicit external fence for a removed voter and only
coordinates existing workloads. It does not kill the old process, revoke object
store credentials, provision learners, or discover Pods. On
`RhizaRecovery.spec.membership`, `voterPods` must name each reachable voter
(`nodeID`, `pod`); `removedPod` may name the fenced workload
and otherwise defaults to `remove`. The replacement Secret must be immutable and
contain a strict `data.member` JSON `quepaxa.Member`; status retains its UID,
resource version, and request hash, never the token.

Set `abortAddition: true` to submit the journaled add's
`operationID`, `clusterID`, `expectedConfigID`, and `expectedAbortSlot` to the
surviving quorum. Once it records a newer abort revision, set it false and use a
fresh replacement Pod/Secret to resume. A stale revision or changed Secret blocks
the operation.

Real S3 gateway/QUIC E2E passes cover replacement and restart for `async` and
`before-ack`, plus externally fenced, sealed, anchored generation materialization
that preserves SQL data and request-ID deduplication. Loss of the existing quorum
still requires this separate generation-recovery procedure; membership cannot
manufacture a quorum. Passive fixed read replicas are outside reconfiguration.

The feature remains disabled for production pending final CI
qualification. Passing focused and E2E tests do not claim production-ready,
automatic no-PVC recovery.

## Local performance qualification

On Apple M3 / Go 1.27, the same candidate's parallel three-peer `Propose`
benchmark (1,000 operations, three runs) produced these medians:

| Mode | Time per operation | Allocations per operation |
| --- | ---: | ---: |
| Fixed membership | 13.49 ms | 296 |
| Reconfiguration enabled | 14.32 ms | 315 |

The pipeline remains 16 slots; this measurement shows approximately 6.2%
overhead, not identical throughput. It uses the in-process test transport and
local WALs, not a Kubernetes deployment or an end-to-end SQL workload. The
certified-only API also requires recorder catch-up and has a separate benchmark.
Production throughput and tail latency still require qualification.

A subsequent allocation optimization keeps internal configuration snapshots
read-only instead of copying the member slice on each lookup, while public
accessors still return copies. Voter checks scan the member slice directly.
With reconfiguration enabled, consecutive before/after batches on the same
machine (1,000 operations, three runs each) measured:

| Candidate | Median time/op | Median bytes/op | Median allocations/op |
| --- | ---: | ---: | ---: |
| Before snapshot optimization | 14.98 ms | 59,055 | 316 |
| After snapshot optimization | 14.27 ms | 54,689 | 300 |

This reduced allocated bytes by 7.4% and allocations by 5.1%. Timing varied
(before: 20.30 / 14.14 / 14.98 ms; after: 14.41 / 14.23 / 14.27 ms), so the
4.7% median time reduction is provisional, not a production throughput claim.
The earlier fixed-membership comparison above is a separate measurement.
Quorum validation, durable membership barriers, and pipeline width are unchanged.

Reproduce with:

```sh
go test ./pkg/quepaxa -run '^$' -bench '^BenchmarkCoreProposeThreePeersParallel' -benchtime=1000x -count=3
```

### WAL metadata reuse

WAL decision appends now use the already validated `DecidedValue` slot/hash,
removing four certificate decodes used only to reconstruct that metadata.
External certificate validation and WAL encoding remain unchanged.

A subsequent before/after batch (same benchmark, 1,000 operations, three runs)
measured median allocations of 299 -> 240 per operation and allocated bytes
of 54,663 -> 42,971 (21.4% less). Median time was 14.18 -> 14.55 ms;
this run does not establish a latency improvement.
Before times: 12.99 / 14.18 / 14.40 ms. After: 13.94 / 14.59 / 14.55 ms.

Remaining performance work is tracked in [the optimization plan](performance-optimization-plan.md).

### Network optimizations 2–4

Bound transports now resolve `Core.ConfigIDForSlot` / `Core.ConfigID` before
consulting their cache. A hit copies no members; a miss obtains a public
snapshot and caches under its actual ID, even if the configuration advanced
between lookups. Each configuration still owns its credentials, connection
pools, and TLS session cache. Public cluster accessors continue returning copies.

Peer authentication directly scans the historical and current member slices
for the sender, preserving last-entry lookup semantics. Both membership checks,
constant-time token comparisons, removed-voter fencing, and the restricted
learner administrator exception remain intact. Actual QUIC membership tests
exercise historical sync by a surviving voter and rejection of a removed voter.

Catch-up serializes callers per source before taking either of the two global
fetch slots. Waiters recheck their own target and keep their own cancellation
context. Another source can use the second slot. Durable completion calls
`EnsureDurableThrough`: existing hints are appended and covered by one shared
sync before being marked durable. A raised in-memory Tip is insufficient.
Membership control pages still force durable installation, including the
terminal prefix barrier; the control-page test reopens the WAL in configuration 2.

The helper reuses checkpoint prefix appends, checks concurrent recovery-base
advancement under the slot and Core locks, and never recreates compacted state.
WAL rollover syncs the old segment, and compaction preserves post-fence tails.
Group commit detaches a batch before starting its sync, so new appends cannot
join a completed earlier barrier. Failure/retry, one-sync hint promotion,
cancellation, and a real recovery-base installation racing with sync are tested.
Cancellation does not undo prior appends or stop an already running shared fsync.

At that historical revision, durability scanned the retained prefix. v0.23.1
tracks a contiguous verified durable frontier only after successful sync and
resets it on recovery-base installation; pending appends alone do not advance
it. Different sources can still fetch overlapping pages; the limit remains two, and the normal
pipeline remains sixteen. These changes do not complete any deployment gate above.

Measurement for steps 2–4 used the Performance CI on `ubuntu-24.04`, Go 1.27.0,
`CGO_ENABLED=0`, and `GOMAXPROCS=2`, with ten alternating one-second samples per
revision. Each comparison used identical benchmark fixtures on both revisions.
The baseline includes the existing uncommitted membership prototype and WAL
metadata optimization; commits `e63b66e` → `b989d0c` → `d6b0eec` → `72a35ff`
add transport, authentication, and catch-up changes in order.

| Workload | Median time/op before → after | Median bytes/op before → after | Median allocations/op before → after |
| --- | ---: | ---: | ---: |
| Bound transport, real QUIC ReadTip | 113.0 → 112.8 µs | 7,946.5 → 7,370 | 92 → 90 |
| Peer authentication, 3 members | 444.2 → 313.4 ns | 720 → 720 | 3 → 3 |
| Peer authentication, 16 members | 3,347 → 885.7 ns | 12,000 → 3,728 | 9 → 3 |
| Same-source catch-up, real QUIC | 5.835 → 5.680 ms | 212,005.5 → 108,199 | 793 → 430 |

Transport reduced allocated bytes by 7.25%, without a significant time change
(p=0.971). Authentication time fell 29.45% / 73.54% for 3 / 16 members; only
the 16-member case reduced heap allocation (68.93% fewer bytes). The authentication
benchmark includes configuration lookup and an empty Sync response, not QUIC I/O.

Catch-up uses a fresh follower eight slots behind, two concurrent hint requests
from one source, a warmed connection, and an intentional 5ms delay per reply.
Follower/WAL creation and teardown are outside the timer. Fetches fell 2→1 and
received decision candidates 16→8, while the installed prefix remained eight
unique slots. Allocated bytes fell 48.96%; time fell 2.65% in this controlled
workload. Authentication and catch-up time differences have benchstat p<0.001.
Durable/hint mixing and terminal persistence are separately covered by correctness
tests; this hint-only benchmark does not measure durable catch-up latency.

Transport and catch-up ran on EPYC 9V74 runners; authentication ran on EPYC 7763.
Each before/after pair shares its runner, but cross-workload percentages must not
be combined into an end-to-end throughput claim. No tail latency, SQL deployment,
or Kubernetes performance claim follows. An overlapping local sample was discarded.

All three performance runs passed:
[transport](https://github.com/mrchypark/rhiza/actions/runs/34375805234),
[authentication](https://github.com/mrchypark/rhiza/actions/runs/34376322012),
[catch-up](https://github.com/mrchypark/rhiza/actions/runs/34376555468).
[Raw outputs, benchstat and runner metadata](../benchmarks/results/2026-09-10-network-optimization/)
are retained in the repository. The full local Go tests, race detector, vet,
CLI/Operator build, and CI configuration lint passed. The first
[full CI run](https://github.com/mrchypark/rhiza/actions/runs/34376849217) exposed
a UDP reservation close/rebind race in the QUIC membership test (address already
in use, not a race-detector memory warning). Commit `809d59e` keeps the bound
QUIC transport alive across listener restarts and adds a deterministic port
ownership/restart check. Authentication still shares the existing validation path.
The focused race tests and [corrected full CI](https://github.com/mrchypark/rhiza/actions/runs/34378032446)
passed at `809d59e`: Go tests/race/vet/build, real-server E2E, vulnerability scan,
Linux/macOS Rust SDK tests and packaging, and both container builds. The
[CI metadata](../benchmarks/results/2026-09-10-network-optimization/validation.json) is retained. This startup/test correction does not change the measured cache,
authentication handler, or catch-up paths; performance results refer to the exact
comparison revisions above.
