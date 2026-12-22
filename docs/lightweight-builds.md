# Lightweight builds and dependency trimming

Rhiza keeps cloud object-storage SDKs **opt-in** via positive Go build tags (`s3`, `gcs`, `azure`) and provides a dedicated lightweight partition learner package (`pkg/partitionclient`). All sizes below are `CGO_ENABLED=0`, `-ldflags="-s -w"`.

## Measured impact

| Target | Mode / package | Stripped static binary | Transitive packages | Reduction vs full |
| --- | --- | ---: | ---: | ---: |
| Partition learner | `pkg/partition` (combined) | 42 MB | 1,079 | baseline |
| Partition learner | `pkg/partitionclient` | **4.4 MB** | **275** | **-37.6 MB (-89.5%)** |
| Managed host / replica | `pkg/managedsql` with `-tags s3,gcs,azure` | 66 MB | 1,078 | baseline |
| Managed host / replica | `pkg/managedsql` with `-tags s3` | **35 MB** | **514** | **-31 MB (-47.0%)** |
| Managed host / replica | `pkg/managedsql` *(no tags — default)* | **17 MB** | **360** | **-49 MB (-74.2%)** |

## 1. Partition learner clients: `pkg/partitionclient`

Use `github.com/mrchypark/rhiza/pkg/partitionclient` for non-voting partition learner binaries that read snapshots over HTTP and never open object storage or `managedsql.Host`.

- Zero transitive dependency on `pkg/managedsql`, `pkg/operator`, `pkg/node`, or `internal/objstore`.
- No build tags required.
- Existing `pkg/partition` stays 100% backwards-compatible for voter-side producers (`ManagedSource`, `ManagedKVSource`) and existing callers.

### Guarded Service binding without `pkg/operator`

```go
package main

import (
	"log"

	"github.com/mrchypark/rhiza/pkg/partitionclient"
)

func main() {
	svcClient, ns, err := partitionclient.NewInClusterServiceClient("")
	if err != nil {
		log.Fatal(err)
	}
	learner, err := partitionclient.NewGuardedLearner("tenant-a", "read_items", partitionclient.GuardConfig{
		Kubernetes: svcClient,
		Namespace:  ns,
		Endpoint:   "http://rhiza-sql:8080/partition",
		Token:      "<partition-token>",
		ServiceUID: "<service-uid>",
		SourceUID:  "<source-cluster-uid>",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer learner.Close()
}
```

### Ephemeral file-backed view DB (`SetDataDir`)

`pkg/partitionclient` supports optional file-backed SQLite view databases via `(*Learner).SetDataDir(dir)`:

- Passing a directory materializes each view into an ephemeral `partition-view-*.db` file inside `dir` (with `PRAGMA temp_store=MEMORY; PRAGMA synchronous=OFF; PRAGMA journal_mode=MEMORY`) and removes the file (plus `-wal`, `-shm`, and `-journal`) when superseded, reset by `SetIndexes`/`SetDataDir`, or closed.
- Passing `""` reverts subsequent view materializations to `:memory:` and resets any open SQLite handle.
- `SetDataDir` fails fast on whitespace-only paths, non-writable directories, or calls after `Close()`.
- **Scope and memory note:** `SetDataDir` is scoped to `pkg/partitionclient` (not `pkg/partition`). It moves only the SQLite view DB file to disk; snapshot rows (`view.Rows`, `view.kv`) and SQLite `temp_store=MEMORY` remain in process memory. Because multiple learners may share a directory, `SetDataDir` does not sweep pre-existing files—use a dedicated directory per learner and clean it at startup if crash-orphan cleanup is required.

## 2. Opt-in cloud object-storage build tags

For any binary that imports `pkg/managedsql`, `pkg/node`, or `pkg/operator` (including the main application binary and full read-only replicas/learners), cloud SDKs are excluded unless explicitly opted in:

| Build flag | Enabled providers | Typical use case |
| --- | --- | --- |
| *(none — default)* | `filesystem` only | Peer-only learners or local filesystem builds |
| `-tags s3` | `s3`, `filesystem` | AWS S3, VersityGW, MinIO, R2 |
| `-tags gcs` | `gcs`, `filesystem` | Google Cloud Storage |
| `-tags azure` | `azure`, `filesystem` | Azure Blob Storage |
| `-tags s3,gcs,azure` | `s3`, `gcs`, `azure`, `filesystem` | Multi-cloud operator / server builds |

Example (S3-only production binary):

```sh
CGO_ENABLED=0 go build -tags s3 -ldflags="-s -w" -o ./app ./cmd/app
```

For `OpenLearner` without any object storage bucket or cloud SDKs, omit `EnableObjectStore` and all `ObjStore*` fields in `rhiza.ReplicaConfig`, and build with no cloud tags:

```go
learner, err := rhiza.OpenLearner(ctx, rhiza.ReplicaConfig{
	ClusterID:  clusterID,
	ReplicaID:  replicaID,
	DataDir:    dataDir,
	AdminToken: adminToken,
	Members:    members,
})
```

> **Note:** Selecting a provider that was not enabled at build time fails immediately with an explicit error (for example, `s3 provider is disabled in this build (rebuild with -tags s3)`). To opt `OpenLearner` into object-storage checkpoint/archive sync, set `EnableObjectStore: true` (or supply `ObjStore*` fields for backwards compatibility) and compile with the matching provider tag. `OpenReadReplica` and managed replica mode always require object storage.
