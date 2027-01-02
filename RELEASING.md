# Releasing Rhiza

Rhiza ships **Core / Rust SDK** (`vX.Y.Z`) and **Operator / Helm Chart**
(`operator/vA.B.C`) on independent semantic versions. Compatibility between
Operator minor versions and Core minor versions is tracked in
`deploy/operator/compatibility.json`.

## Core / SDK Release (`vX.Y.Z`)

A Core release is identified by one version number across three places at once.
`vX.Y.Z` is a release only while all three agree:

| Place | Value | Role |
| --- | --- | --- |
| `sdk/rust/Cargo.toml` | `version = "X.Y.Z"` | source of truth |
| Git tag | `vX.Y.Z`, annotated | derived |
| crates.io | `rhizadb X.Y.Z`, not yanked | derived |

`scripts/check-release-sync.sh` verifies all three and validates that
`deploy/helm/rhiza-operator/Chart.yaml` satisfies `deploy/operator/compatibility.json`.
`.github/workflows/release-sync.yml` runs it on every `v*` tag, so a tag that
is not backed by a published crate fails CI.

### Core Rules

1. `sdk/rust/Cargo.toml` is the only place a Core release number is set. The tag
   and the crate version always equal it. Never advance one without the others.
2. Publish before tagging. A tag with no crates.io release is not a release and
   is not announced as one.
3. Tags are annotated: `git tag -a vX.Y.Z -m "Rhiza vX.Y.Z"`. The GitHub release
   UI creates lightweight tags, so create the tag locally and push it; a
   lightweight tag fails `check-release-sync.sh`.
4. Never move or reuse a published tag or version. crates.io versions are
   immutable, so a moved tag misrepresents the artifact it points at.
5. Tag the merge commit on `main` that CI passed, never a branch tip.
6. `sdk/rust/native` is generated from the Go sources and ignored by Git, so it is
   never committed. `sdk/rust/scripts/publish-verified-crate.sh` (which wraps
   `ci-package-artifact.sh` and `stage-crate.sh`) regenerates it inside a
   throwaway worktree of the release commit, so packaging never reads the
   caller's working tree. `prepare-native.sh` also vendors the Go module closure
   into that tree, which is what makes the published crate self-contained. The
   packaged crate must stay under the crates.io 10 MB limit; `stage-crate.sh`
   prints the size and fails when it exceeds the limit.

### Core Procedure

1. On a `chore/prepare-vX.Y.Z` or `feature/prepare-vX.Y.Z` branch, set
   `version = "X.Y.Z"` in `sdk/rust/Cargo.toml`, refresh `sdk/rust/Cargo.lock`
   (CI runs cargo with `--locked`), update the dependency
   snippets and `fetch-native.sh` tag URL in `README.md`, `sdk/rust/README.md`,
   and `examples/*/{README.md,go.mod}`, and (on a Core minor bump) add the new
   Core minor to `deploy/operator/compatibility.json` and the compatibility
   tables in `deploy/operator/README.md` / `deploy/helm/rhiza-operator/README.md`.
   Leave historical versions in the Known issues section alone. Open a pull
   request and merge it once CI passes.
2. Fetch the merged `main`, verify required CI passed for that exact commit,
   then publish from a clean worktree using the verified publisher (do not run
   `cargo publish` directly):

   ```sh
   git fetch origin main
   release_commit=$(git rev-parse --verify 'origin/main^{commit}')
   unset DOCS_RS RHIZA_NATIVE_LIB_DIR
   sh sdk/rust/scripts/publish-verified-crate.sh "$release_commit" /tmp/rhizadb-vX.Y.Z-evidence
   ```

   The stage is built from one commit in a detached worktree, so the package can
   only contain that commit's sources plus the `sdk/rust/native` tree generated
   from them. Cargo sees no repository inside the stage, so there is no
   `--allow-dirty` escape hatch and no way to publish working-tree state.
   Vendoring the Go closure needs the module cache or network access; the
   published crate does not.
3. Confirm the registry serves it, then tag and push:

   ```sh
   curl -fsS -H 'User-Agent: rhiza' https://crates.io/api/v1/crates/rhizadb/X.Y.Z
   git tag -a vX.Y.Z "$release_commit" -m "Rhiza vX.Y.Z"
   git push origin vX.Y.Z
   ```
4. Create the GitHub release for the tag that now exists.
   `.github/workflows/native-archives.yml` builds and attaches the stripped
   `librhiza_ffi.a` archives for the supported targets from the same tag. (Core
   `v*` tags and GitHub releases do **not** publish operator images or Helm
   charts.) To attach archives to a release that already exists, run that
   workflow with `gh workflow run native-archives.yml -f tag=vX.Y.Z`.
5. Watch the `Release sync` workflow run for the tag.

## Operator / Helm Chart Release (`operator/vA.B.C`)

Operator images (`ghcr.io/mrchypark/rhiza-operator:vA.B.C` + `latest`) and the
Helm chart (`oci://ghcr.io/mrchypark/charts/rhiza-operator` version `A.B.C`)
always share the same `A.B.C` version under annotated git tag `operator/vA.B.C`.

1. On a `chore/prepare-operator-vA.B.C` or `feature/prepare-operator-vA.B.C`
   branch, update `A.B.C` / `vA.B.C` across:
   - `deploy/helm/rhiza-operator/Chart.yaml` (`version` and `appVersion`)
   - `deploy/helm/rhiza-operator/README.md`
   - `deploy/operator-managed/kustomization.yaml`
   - `deploy/operator-managed/profile.example.json`
   - `deploy/operator/mode-controller.example.yaml`
   Verify before opening the PR:

   ```sh
   sh scripts/check-operator-release-sync.sh --allow-untagged operator/vA.B.C
   sh scripts/check-operator-chart.sh
   ```

   Open a pull request (`Prepare operator vA.B.C release`) and merge once CI passes.
2. Fetch `main`, create and push the annotated `operator/vA.B.C` tag, verify
   release sync, and create a GitHub release (`--latest=false` so the Core
   release remains the repository's default latest release):

   ```sh
   git fetch origin main
   release_commit=$(git rev-parse --verify 'origin/main^{commit}')
   git tag -a operator/vA.B.C "$release_commit" -m "Release operator/vA.B.C"
   git push origin operator/vA.B.C
   sh scripts/check-operator-release-sync.sh operator/vA.B.C
   ```

   Pushing `operator/vA.B.C` triggers `.github/workflows/operator-release.yml`
   (multi-arch GHCR operator image + Helm chart publication) and
   `.github/workflows/release-sync.yml` (dispatched to
   `scripts/check-operator-release-sync.sh`), without publishing `rhizadb` or
   native FFI archives.

## Verification

```sh
scripts/check-release-sync.sh                        # Core tag pointing at HEAD
scripts/check-release-sync.sh vX.Y.Z                 # explicit Core tag
scripts/check-operator-release-sync.sh operator/vA.B.C
sh scripts/check-operator-chart.sh
gh run list --workflow=release-sync.yml
gh run list --workflow=operator-release.yml
gh release view vX.Y.Z --json assets                 # attached native archives
```

## Backlog

`v0.15.0` is tagged on a commit with no crates.io release and is not backfilled.
The `v0.15.1` and `v0.15.2` releases that predated 0.15.1 were deleted, because
both were lightweight tags pointing at the `v0.14.1` commit with no crate behind
them; 0.15.1 was then cut from `main` as the first release under these rules.
