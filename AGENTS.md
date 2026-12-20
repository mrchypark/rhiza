# Repository work

Preserve unrelated changes. Never reset, clean, move, delete, or restore another
worker's files to make a check pass. Report the conflicting path and evidence.

## Parallel implementation

- Set the assigned checkout explicitly as each command's working directory; do
  not rely on the inherited session directory. Return tool output explicitly and
  verify the path before concluding that a required file is missing.
- Give each worker an isolated checkout, an explicit allowed write set, and
  observable acceptance checks. Workers do not commit, push, delegate further,
  or write shared memory unless explicitly authorized.
- Correct MiMo worker mistakes through instructions to that worker. Explain the
  failure, evidence, allowed paths, and required result. Do not silently rewrite
  the worker's implementation. Stop harmful activity before issuing repair work.
- The integrating agent reviews the returned changes and owns final verification.
- A dependency owned by another worker is not permission to invent a local
  replacement or stub package. Use the agreed API and report validation as
  pending until the real dependency is available.
- Write Go source with `apply_patch` or a quoted heredoc. Do not embed Go raw
  strings in JavaScript template literals or double-quoted shell commands.
  Check the file on disk before claiming that an edit succeeded.

## Recovery verification

Never equate a Kubernetes Pod deletion response with termination of an isolated
process. Recovery requires evidence for the complete requested identity scope,
recreation prevention, and outstanding storage work. Missing evidence must block
recovery. Run performance measurements in CI. Run actual chaos qualification in
CI by default; local actual chaos requires explicit user authorization for an
isolated cluster, target scope, fault type and duration, required permissions,
and verified cleanup. Never silently fall back from CI to local execution.
Local functional tests are appropriate. Do not use Google Cloud Build.

## External recovery anchor contract

- A missing external anchor is an error, never a bootstrap signal. Recovery
  must preserve the application's evidence and pending-write state.
- `RequestHash` hashes the entire request, including `FenceHash`. The fence
  digest describes independent fencing evidence; it is not the request hash.
- Recovery reserves `Transition`, not `PendingWrite`. The latter belongs to
  the application's ordinary write protocol.
- Receipt verification checks the exact request and live binding/generation.
  A stored receipt alone cannot authorize activation or cached future writes.

## Release PRs and CI

- Prepare synchronized releases on a `feature/prepare-v<version>` or
  `chore/prepare-v<version>` branch (or with a `Prepare synchronized ...` PR
  title) and touch only release-sync files (`README.md`, `CHANGELOG.md`,
  `docs/`, `deploy/`, `examples/*/{README.md,go.mod}`, `sdk/rust/`). Doing so
  triggers the lightweight path in `.github/workflows/ci.yml` (`scope` job),
  keeping `go-fast`, `rust-sdk`, `containers`, and the required `go` check
  while skipping heavy Go/emulator test suites.
- Before pushing an annotated `v<version>` tag, stage and publish `rhizadb`
  with `sdk/rust/scripts/stage-crate.sh` and verify
  `scripts/check-release-sync.sh v<version>`.

## Operator status & CRD contract

- When changing any `status.*` field or serialized Go struct, update both
  `deploy/operator/cluster-crd.yaml` and
  `deploy/helm/rhiza-operator/crds/cluster-crd.yaml` together and run
  `go test ./pkg/operator -run 'TestOperatorCRDsMatchExactly|TestCRDStatusRequiredFieldsMatchGoStructs'`.
- When changing roster/membership write paths (`FinishV1Alpha2Repair`,
  `completeReplicaStep`), verify both unscaled (`appliedVoterIDs == nil`) and
  scaled (`appliedVoterIDs != nil`) states. Do not close a review finding by
  reverting a read-path workaround without tracing the write path first.
- When wrapping Kubernetes API errors into domain sentinels (e.g.,
  `ErrV1Alpha2StatusOutcomeUnknown`), preserve the underlying error / HTTP
  status code so 4xx rejections (such as 422 schema errors) are never masked.
