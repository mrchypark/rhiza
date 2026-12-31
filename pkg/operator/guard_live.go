package operator

import (
	"context"
	"fmt"
	"time"
)

const guardLiveBlueGreen = "LiveBlueGreen"

// The gateway acknowledges a *traffic* drain, never a storage fence. The
// existing transition CAS and authenticated archive seal remain mandatory.
// Pin the one mutable ConfigMap across the exchange. A restart can resume
// the same operation but must never overwrite another handoff.
func drainLiveGateway(ctx context.Context, k *Kubernetes, service, serviceUID, source, target, operation string) error {
	if !validNamespace(service) || serviceUID == "" || source == "" || target == "" || source == target || !validInitDigest(operation) {
		return fmt.Errorf("invalid live handoff identity")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	name := service + "-handoff"
	path := "/api/v1/namespaces/" + k.Namespace + "/configmaps/" + name
	var uid string
	for {
		var cm object
		if err := k.Get(ctx, path, &cm); err != nil {
			return fmt.Errorf("get live handoff: %w", err)
		}
		meta, data := asObject(cm["metadata"]), asObject(cm["data"])
		if cm["kind"] != "ConfigMap" || cm["apiVersion"] != "v1" || cm["immutable"] == true ||
			meta["namespace"] != k.Namespace || meta["name"] != name || meta["deletionTimestamp"] != nil ||
			str(meta["uid"]) == "" || uid != "" && meta["uid"] != uid || str(meta["resourceVersion"]) == "" ||
			data["serviceUID"] != serviceUID || data["sourceUID"] != source {
			return fmt.Errorf("live handoff binding mismatch")
		}
		first := uid == ""
		uid = str(meta["uid"])
		switch {
		case first && len(data) == 2:
			data["operation"], data["targetUID"], data["phase"] = operation, target, "drain"
			delete(meta, "managedFields")
			if err := k.Put(ctx, path, cm, nil); err != nil {
				return fmt.Errorf("request live drain: %w", err)
			}
			continue
		case data["operation"] != operation || data["targetUID"] != target || data["phase"] != "drain":
			return fmt.Errorf("another or invalid live handoff")
		case data["ack"] == operation && len(data) == 6:
			return nil
		case len(data) != 5:
			return fmt.Errorf("unexpected live handoff acknowledgement")
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for live drain: %w", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}
