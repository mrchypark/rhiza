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

Core (`v<major>.<minor>.<patch>`) and Operator + Helm Chart
(`operator/v<major>.<minor>.<patch>`, Go submodule tag starting independently at
`0.1.0`) have independent semantic versions, and compatibility between Operator
minor versions and Core minor versions is tracked in a matrix:

- **Compatibility matrix (`deploy/operator/compatibility.json`)**:
  - Maps each `operatorMinor` (e.g. `"0.1"`) to its `supportedCoreMinors`
    (e.g. `["0.55"]`).
  - Operator image version and Helm Chart version (`deploy/helm/rhiza-operator/Chart.yaml`)
    always match (`version: X.Y.Z`, `appVersion: "vX.Y.Z"`, git tag `operator/vX.Y.Z`).
  - When Core bumps a minor version (e.g. `v0.56.0`) and remains compatible with
    Operator `0.1.x`, keep Operator at `0.1.x` and add `"0.56"` to `0.1`'s
    `supportedCoreMinors` in `deploy/operator/compatibility.json` (and update
    the compatibility tables in `deploy/operator/README.md` /
    `deploy/helm/rhiza-operator/README.md`).
  - Bug fixes bump `<patch>` independently on whichever side changed (Core
    `v0.55.x` vs Operator `operator/v0.1.x`).
  - Both `scripts/check-release-sync.sh` and
    `scripts/check-operator-release-sync.sh` enforce the compatibility matrix,
    and `scripts/check-operator-release-sync.sh` additionally checks
    `operator/go.mod`'s `github.com/mrchypark/rhiza` core requirement.

- **Core / SDK release (`v<version>`)**:
  - Prepare on a `chore/prepare-v<version>` or `feature/prepare-v<version>`
    branch (or with a `Prepare synchronized ...` PR title) touching only core
    release-sync files (`README.md`, `docs/`, `examples/*/{README.md,go.mod}`,
    `sdk/rust/`, plus `deploy/operator/compatibility.json`,
    `deploy/operator/README.md`, and `deploy/helm/rhiza-operator/README.md` on
    a Core minor bump).
  - Before pushing an annotated `v<version>` tag, stage and publish `rhizadb`
    with `sdk/rust/scripts/publish-verified-crate.sh` (which wraps
    `ci-package-artifact.sh` and `stage-crate.sh`) and verify
    `scripts/check-release-sync.sh v<version>`.
  - Pushing `v<version>` triggers `release-sync.yml` (core + crates.io) and
    publishing the GitHub Release triggers `native-archives.yml`; it does **not**
    publish operator images or Helm charts.
- **Operator release (`operator/v<version>`)**:
  - Prepare on a `chore/prepare-operator-v<version>` or
    `feature/prepare-operator-v<version>` branch (or with a `Prepare operator ...`
    PR title) touching only operator release files
    (`deploy/helm/rhiza-operator/{Chart.yaml,README.md}`,
    `deploy/operator/*`, `deploy/operator-managed/*`, `operator/go.mod`, `docs/`).
  - Before pushing an annotated `operator/v<version>` tag, verify
    `scripts/check-operator-release-sync.sh operator/v<version>` (or
    `--allow-untagged` prior to tagging) and `sh scripts/check-operator-chart.sh`.
  - Pushing `operator/v<version>` triggers `operator-release.yml` (multi-arch
    `ghcr.io/mrchypark/rhiza-operator:v<version>` + `latest` and Helm chart
    `oci://ghcr.io/mrchypark/charts/rhiza-operator` at `<version>`) and
    `release-sync.yml`, without publishing `rhizadb` or native FFI archives.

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
