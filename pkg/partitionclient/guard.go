package partitionclient

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
)

// ServiceGetter is the narrow Kubernetes Service GET client required by a
// guarded partition learner without pulling the operator or objstore stack.
type ServiceGetter interface {
	Get(ctx context.Context, path string, out any) error
}

// GuardConfig pins a stable, independent Kubernetes Service and its original
// RhizaCluster. The client needs only get on this one Service. Protect Service
// edits and the snapshot transport: neither the selectors nor SourceID are
// signatures. Use HTTPS outside isolated test networks.
type GuardConfig struct {
	Kubernetes            ServiceGetter
	Namespace             string
	Endpoint, Token       string
	ServiceUID, SourceUID string
	Durability            string
	AllowAsyncLossConsent bool
}

type selection struct{ uid, rv string }

type serviceGuard struct {
	get                                   func(context.Context, string, any) error
	namespace, name, serviceUID, original string
	port                                  int
	// Only one GuardOnly cutover is supported. resolve runs under refreshing;
	// local readers use this atomic marker to reject a known retired view.
	replacement atomic.Pointer[string]
}

var serviceLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// NewGuardedLearner follows one GuardOnly cutover, never an arbitrary source
// change. Endpoint must use the Service's short DNS name and /partition.
// Supply both UIDs from trusted provisioning, not from a snapshot response.
func NewGuardedLearner(partition, table string, cfg GuardConfig) (*Learner, error) {
	if strings.EqualFold(cfg.Durability, "async") && !cfg.AllowAsyncLossConsent {
		return nil, errors.New("async partition learner requires explicit loss consent")
	}
	source, err := remoteSource(cfg.Endpoint, cfg.Token, true)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(cfg.Endpoint)
	k := cfg.Kubernetes
	ns := cfg.Namespace
	if err != nil || k == nil || !serviceLabel.MatchString(ns) || !serviceLabel.MatchString(u.Hostname()) ||
		cfg.ServiceUID == "" || cfg.SourceUID == "" || strings.Contains(cfg.SourceUID, ":") {
		return nil, errors.New("invalid partition Service binding")
	}
	port := 80
	if u.Scheme == "https" {
		port = 443
	}
	if u.Port() != "" {
		port, err = strconv.Atoi(u.Port())
		if err != nil || port < 1 || port > 65535 {
			return nil, errors.New("invalid partition Service port")
		}
	}
	l, err := NewLearner(partition, table, source)
	if err != nil {
		return nil, err
	}
	l.guard = &serviceGuard{get: k.Get, namespace: ns, name: u.Hostname(), serviceUID: cfg.ServiceUID, original: cfg.SourceUID, port: port}
	return l, nil
}

func guardedID(id, uid string) bool {
	id = strings.TrimPrefix(id, "native-kv-v1:")
	digest, ok := strings.CutPrefix(id, "guard-v1:"+uid+":0:")
	if !ok || len(digest) != 64 {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}

func (l *Learner) readableView() *view {
	v := l.current.Load()
	if l.guard != nil && v != nil {
		if target := l.guard.replacement.Load(); target != nil && !guardedID(v.SourceID, *target) {
			return nil
		}
	}
	return v
}

func (g *serviceGuard) resolve(ctx context.Context) (selection, error) {
	var svc struct {
		APIVersion, Kind string
		Metadata         struct {
			Namespace, Name, UID, ResourceVersion string
			DeletionTimestamp                     *string
			OwnerReferences                       []json.RawMessage
			Annotations                           map[string]string
		}
		Spec struct {
			Type                     string
			PublishNotReadyAddresses bool
			Selector                 map[string]string
			Ports                    []struct {
				Port     int
				Protocol string
			}
		}
	}
	if err := g.get(ctx, "/api/v1/namespaces/"+g.namespace+"/services/"+g.name, &svc); err != nil {
		return selection{}, err
	}
	m, s := svc.Metadata, svc.Spec
	uid := s.Selector["rhiza.mrchypark.dev/cluster-uid"]
	if svc.Kind != "Service" || svc.APIVersion != "v1" || m.UID != g.serviceUID || m.Namespace != g.namespace || m.Name != g.name ||
		m.ResourceVersion == "" || m.DeletionTimestamp != nil || len(m.OwnerReferences) != 0 ||
		s.Type != "ClusterIP" || s.PublishNotReadyAddresses || len(s.Ports) != 1 || s.Ports[0].Port != g.port || s.Ports[0].Protocol != "TCP" ||
		len(s.Selector) != 2 || uid == "" || strings.Contains(uid, ":") || s.Selector["rhiza.mrchypark.dev/generation"] != "0" {
		return selection{}, errors.New("invalid guarded partition Service")
	}
	retired := m.Annotations["rhiza.mrchypark.dev/recovery-source"]
	target := g.replacement.Load()
	if uid == g.original {
		if retired != "" || target != nil {
			return selection{}, errors.New("guarded partition Service returned to retired source")
		}
	} else {
		if retired != g.original || target != nil && uid != *target {
			return selection{}, errors.New("unrecognized guarded partition replacement")
		}
		if target == nil {
			g.replacement.Store(&uid)
		}
	}
	return selection{uid, m.ResourceVersion}, nil
}
