# Opt-in BeforeAck service diagnostics

Preparation only: publication and execution need separate approval. No production
profiling API is added. The identical `.go.in` fixture is copied into two detached
worktrees; original engine SHAs and the intentionally dirty test overlay are
recorded. Both revisions must lack TestMain. The resulting test executable itself
is copied by the existing harness to `run/rhiza`: no shell wrapper or external
executable path changes ownership verification. Config, auth, storage and graceful
signal handling still enter `runCommand(ctx, false)`.

Local preparation checks (no real server/performance run):

```sh
sh -n benchmarks/run-service-diagnostics.sh benchmarks/run-service-diagnostics_test.sh
shellcheck benchmarks/run-service-diagnostics.sh benchmarks/run-service-diagnostics_test.sh
sh benchmarks/run-service-diagnostics_test.sh
actionlint .github/workflows/performance.yml
```

The fake fixture check compiles only a tiny stub whose runCommand waits for a
signal, then checks profile flush, CPU/trace isolation and failure propagation.

After approval, publish this workflow revision on an auxiliary branch and use the
existing Performance workflow ID (no main merge/new workflow registration):

```sh
gh workflow run performance.yml --ref APPROVED_AUX_BRANCH \
  -f service_diagnostics=true -f base_ref=FULL_BASE_SHA \
  -f candidate_ref=FULL_CANDIDATE_SHA
```

Only full lowercase 40-character commit SHAs are accepted. The workflow ref owns
the common client, template and clean committed harness; baseline/candidate own the engine. CPU
then trace each run baseline and candidate once, healthy SQL BeforeAck c16/n10000,
GOMAXPROCS=2. These are diagnostic observations, **not strict performance samples**
or a new regression gate. Resource-mode sampling, receipt checks, linearizable
readback, archive-tip check and owned-process/container/scratch cleanup are reused.
Archive-tip is voter-reported, not independent object readback. RSS output is
incidental and does not replace the separately owned RSS audit.

The opt-in job is manual-only, other performance jobs are suppressed for that
input, and its run-specific concurrency group cannot cancel a strict paired run.
Default push/PR inputs and benchmark behavior are unchanged. Four service runs
plus compilation/verification may take tens of minutes; the job limit is 60m.

Profiles cover startup, workload, verification/drain and shutdown. CPU sampling
does not measure off-CPU time; trace-derived syscall/sched/net/sync profiles help
classify waits, not prove causality or request-level p99 attribution. Native waits
may be incompletely attributed. strace/ptrace, fsync counts/durations and kernel
changes are **not measured/in scope**. CPU and trace never run together. Keep
diagnostic timing separate from strict paired samples, and retain older warnings.

Artifact contents: original driver/node logs, result/client/cleanup exits,
owned-node PID/executable identities, profile flush exits, nonempty profiles, symbolized
summaries, test binaries and source/fixture/client SHA provenance. No environment,
configuration or credentials are dumped. Synthetic local S3 auth remains internal
to the existing harness. A missing profile, failed child, failed verification or
incomplete cleanup fails the job. Always-upload preserves partial failure evidence.
