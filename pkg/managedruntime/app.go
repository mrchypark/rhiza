package managedruntime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/operator"
	"github.com/mrchypark/rhiza/pkg/managedsql"
)

// App is the shared in-process API. Availability depends on the configured
// application protocol; opening an App never enables an unsupported protocol.
type App interface {
	Close() error
	Ready(context.Context) error
	Migrate(context.Context, []rhiza.Migration) error
	Execute(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error)
	KVGet(context.Context, rhiza.KVGetRequest) (rhiza.KVGetResponse, error)
	KVPut(context.Context, rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error)
	KVCAS(context.Context, rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error)
	KVDelete(context.Context, rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error)
	GraphExecute(context.Context, rhiza.GraphCommand) (rhiza.GraphExecuteResponse, error)
	GraphQuery(context.Context, rhiza.GraphQueryRequest) (rhiza.GraphResult, error)
	GraphReachable(context.Context, rhiza.GraphReachableRequest) (rhiza.GraphReachableResult, error)
	GraphChanges(context.Context, rhiza.GraphStreamReadRequest) (rhiza.GraphStreamReadResponse, error)
	GraphStreamRead(context.Context, rhiza.GraphStreamReadRequest) (rhiza.GraphStreamReadResponse, error)
	GraphStreamOffset(context.Context, rhiza.GraphStreamOffsetRequest) (rhiza.GraphStreamOffsetResponse, error)
	RequestStatus(context.Context, rhiza.RequestStatusRequest) (rhiza.RequestStatusResponse, error)
}

type managedApp struct {
	*managedsql.Host
	runtime *Runtime
}

func (a managedApp) Close() error { return a.runtime.Close() }

func (a managedApp) KVPut(ctx context.Context, req rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error) {
	return a.KVMutate(ctx, "put", req)
}

func (a managedApp) KVCAS(ctx context.Context, req rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error) {
	return a.KVMutate(ctx, "cas", req)
}

func (a managedApp) KVDelete(ctx context.Context, req rhiza.KVMutationRequest) (rhiza.KVMutationResponse, error) {
	return a.KVMutate(ctx, "delete", req)
}

type directDB struct{ *rhiza.DB }

func (db directDB) Ready(ctx context.Context) error {
	if !db.DB.Ready() {
		return errors.New("initial catch-up incomplete")
	}
	return ctx.Err()
}

func directConfig(path string) (rhiza.Config, error) {
	if path == "" {
		return rhiza.ConfigFromEnv()
	}
	file, err := os.Open(path)
	if err != nil {
		return rhiza.Config{}, err
	}
	defer file.Close()
	var cfg rhiza.Config
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if decoder.Decode(&cfg) != nil || decoder.Decode(new(any)) != io.EOF ||
		cfg.Local || cfg.Learner != nil || cfg.EnableReconfiguration ||
		cfg.NodeID == "" || cfg.ClusterID == "" || cfg.DataDir == "" || len(cfg.Members) < 3 {
		return rhiza.Config{}, errors.New("invalid PVC voter configuration")
	}
	return cfg, nil
}

// AppConfigFromEnvironment selects the app startup path without opening it.
// A nil config and nil error select the managed identity. Direct mode returns
// either the complete fixed-voter PVC file or the ordinary environment config.
func AppConfigFromEnvironment() (*rhiza.Config, error) {
	path, configured := os.LookupEnv("RHIZA_PVC_CONFIG")
	switch os.Getenv("RHIZA_APP_MODE") {
	case "", "managed":
		if configured {
			return nil, errors.New("RHIZA_PVC_CONFIG requires direct mode")
		}
		for _, key := range []string{"RHIZA_LOCAL", "RHIZA_CLUSTER_ID", "RHIZA_NODE_ID", "RHIZA_CLUSTER_MEMBERS", "RHIZA_DATA_DIR", "RHIZA_PEER_ADDR", "RHIZA_LEARNER"} {
			if _, set := os.LookupEnv(key); set {
				return nil, errors.New("direct configuration conflicts with managed mode")
			}
		}
		return nil, nil
	case "direct":
		// Even a partial or empty managed identity must never start a direct writer.
		for _, key := range []string{operator.GenerationGuardEnv, "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID", "POD_NAMESPACE"} {
			if _, set := os.LookupEnv(key); set {
				return nil, errors.New("managed identity conflicts with direct mode")
			}
		}
		if configured && path == "" {
			return nil, errors.New("empty RHIZA_PVC_CONFIG")
		}
	default:
		return nil, errors.New("invalid RHIZA_APP_MODE")
	}
	cfg, err := directConfig(path)
	if err != nil {
		return nil, err
	}
	return &cfg, nil
}

// OpenAppFromEnvironment uses the operator's managed identity by default.
// RHIZA_APP_MODE=direct selects rhiza.ConfigFromEnv or, if RHIZA_PVC_CONFIG
// is set, a complete fixed-voter JSON configuration instead. No fallback is
// attempted. Use a process-lifetime context and call Close after draining work.
func OpenAppFromEnvironment(ctx context.Context) (App, error) {
	cfg, err := AppConfigFromEnvironment()
	if err != nil {
		return nil, err
	}
	if cfg == nil {
		rt, err := OpenFromEnvironment(ctx)
		if err != nil {
			return nil, err
		}
		return managedApp{rt.Host(), rt}, nil
	}
	db, err := rhiza.Open(ctx, *cfg)
	if err != nil {
		return nil, err
	}
	// Keep peers reachable while waiting; never retry an uncertain migration.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for !db.Ready() {
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), db.Close())
		case <-ticker.C:
		}
	}
	return directDB{db}, nil
}
