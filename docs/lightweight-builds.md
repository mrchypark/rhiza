# Lightweight builds and dependency trimming

Rhiza provides two opt-in ways to reduce Go binary sizes without changing default builds (`CGO_ENABLED=0`, `-ldflags="-s -w"`).

## Measured impact

| Target | Mode / package | Stripped static binary | Transitive packages | Reduction vs baseline |
| --- | --- | ---: | ---: | ---: |
| Partition learner | `pkg/partition` (legacy combined) | 42 MB | 1,079 | baseline |
| Partition learner | `pkg/partitionclient` | **4.4 MB** | **275** | **-37.6 MB (-89.5%)** |
| Managed host / replica | `pkg/managedsql` (default: `s3 + gcs + azure`) | 66 MB | 1,078 | baseline |
| Managed host / replica | `pkg/managedsql` with `-tags no_gcs,no_azure` | **35 MB** | **514** | **-31 MB (-47.0%)** |
| Managed host / replica | `pkg/managedsql` with `-tags no_s3,no_gcs,no_azure` | **17 MB** | **360** | **-49 MB (-74.2%)** |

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

## 2. Optional cloud object-storage build tags

For any binary that imports `pkg/managedsql`, `pkg/node`, or `pkg/operator` (including the main application binary and full read-only replicas/learners), you can exclude unused cloud SDKs at compile time:

| Build flag | Enabled providers | Typical use case |
| --- | --- | --- |
| *(none — default)* | `s3`, `gcs`, `azure`, `filesystem` | Multi-cloud or standard builds |
| `-tags no_gcs,no_azure` | `s3`, `filesystem` | AWS S3, VersityGW, MinIO, R2 |
| `-tags no_s3,no_azure` | `gcs`, `filesystem` | Google Cloud Storage |
| `-tags no_s3,no_gcs` | `azure`, `filesystem` | Azure Blob Storage |
| `-tags no_s3,no_gcs,no_azure` | `filesystem` only | Peer-only learners (default when no `ObjStore*` fields are set) or local filesystem builds |

Example:

```sh
CGO_ENABLED=0 go build -tags no_gcs,no_azure -ldflags="-s -w" -o ./app ./cmd/app
```

For `OpenLearner` without any object storage bucket or cloud SDKs, simply omit `EnableObjectStore` and all `ObjStore*` fields in `rhiza.ReplicaConfig`, and build with `-tags no_s3,no_gcs,no_azure`:

```go
learner, err := rhiza.OpenLearner(ctx, rhiza.ReplicaConfig{
	ClusterID:  clusterID,
	ReplicaID:  replicaID,
	DataDir:    dataDir,
	AdminToken: adminToken,
	Members:    members,
})
```

> **Note:** Selecting a provider that was disabled at build time fails immediately with an explicit error (for example, `gcs provider is disabled in this build (no_gcs)`). To opt `OpenLearner` into object-storage checkpoint/archive sync, set `EnableObjectStore: true` (or supply `ObjStore*` fields for backwards compatibility) and keep that single provider enabled. `OpenReadReplica` and managed replica mode always require object storage.
