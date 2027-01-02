package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

const (
	clusterLabel    = "rhiza.mrchypark.dev/cluster-uid"
	generationLabel = "rhiza.mrchypark.dev/generation"
	cutoverMarker   = "rhiza.mrchypark.dev/recovery-cutover"
	sourceMarker    = "rhiza.mrchypark.dev/recovery-source"
	armedMarker     = "rhiza.mrchypark.dev/embedded-guard-armed"
)

var (
	handoffName   = regexp.MustCompile("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
	handoffDigest = regexp.MustCompile("^[0-9a-f]{64}$")
)

func validHandoffName(s string) bool { return handoffName.MatchString(s) }

type handoffAPI interface {
	Get(context.Context, string, any) error
	Put(context.Context, string, any, any) error
}

// One goroutine owns this state. A gateway serves a single handoff only;
// reverting the control record cannot reopen its previous route.
type handoffController struct {
	gateway                               *handoffGateway
	api                                   handoffAPI
	ns, service, serviceUID, source       string
	recordUID, operation, target, cutover string
	initialCutover, initialArmed          string
	blueHosts                             []string
	observedBlue, acknowledged            bool
}

type handoffMeta struct {
	Name, Namespace, UID, ResourceVersion string
	DeletionTimestamp                     *string
	Labels, Annotations                   map[string]string
}

type handoffService struct {
	Metadata handoffMeta
	Spec     struct {
		Selector map[string]string
		Ports    []struct {
			Port       int
			TargetPort any
			Protocol   string
		}
		PublishNotReadyAddresses bool
		Type                     string
	}
}

func (c *handoffController) sync(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			// On control/verification error, close write admission immediately.
			// Keep Blue readHosts only if cutover has not happened yet, never
			// regress an already-acknowledged "drained" or "green" phase, and
			// never emit "draining" before an actual drain operation starts.
			phase := "blue"
			if c.cutover != "" {
				phase = "green"
			} else if c.acknowledged {
				phase = "drained"
			} else if c.operation != "" {
				phase = "draining"
			}
			var readHosts []string
			if c.cutover == "" {
				readHosts = c.blueHosts
			}
			c.gateway.updateRoutes(phase, nil, readHosts)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	base := "/api/v1/namespaces/" + c.ns
	path := base + "/configmaps/" + c.service + "-handoff"
	var cm map[string]json.RawMessage
	if err := c.api.Get(ctx, path, &cm); err != nil {
		return fmt.Errorf("read control: %w", err)
	}
	var meta handoffMeta
	var data map[string]string
	if json.Unmarshal(cm["metadata"], &meta) != nil || json.Unmarshal(cm["data"], &data) != nil ||
		meta.Name != c.service+"-handoff" || meta.Namespace != c.ns || meta.UID == "" || meta.ResourceVersion == "" || meta.DeletionTimestamp != nil ||
		(c.recordUID != "" && c.recordUID != meta.UID) || data["serviceUID"] != c.serviceUID || data["sourceUID"] != c.source {
		return errors.New("invalid handoff binding")
	}
	c.recordUID = meta.UID
	op, target, ack := data["operation"], data["targetUID"], data["ack"]
	switch data["phase"] {
	case "":
		if op != "" || ack != "" || target != "" || c.operation != "" {
			return errors.New("handoff cannot revert")
		}
	case "drain":
		if !handoffDigest.MatchString(op) || !validHandoffName(target) || target == c.source ||
			(c.operation != "" && (op != c.operation || target != c.target)) || (ack != "" && ack != op) || (c.acknowledged && ack != op) {
			return errors.New("invalid handoff intent")
		}
		c.operation, c.target = op, target
		drainPhase := "draining"
		if c.acknowledged {
			drainPhase = "drained"
		}
		if c.cutover == "" && !c.gateway.updateRoutes(drainPhase, nil, c.blueHosts) {
			return nil
		}
	default:
		return errors.New("unknown handoff phase")
	}
	var svc handoffService
	if err := c.api.Get(ctx, base+"/services/"+c.service, &svc); err != nil {
		return fmt.Errorf("read Service: %w", err)
	}
	m, s := svc.Metadata, svc.Spec
	if m.UID != c.serviceUID || m.Name != c.service || m.Namespace != c.ns || m.DeletionTimestamp != nil ||
		s.Type == "ExternalName" || s.PublishNotReadyAddresses || len(s.Selector) != 2 || s.Selector[generationLabel] != "0" ||
		len(s.Ports) != 1 || s.Ports[0].Port < 1 || s.Ports[0].Port > 65535 || (s.Ports[0].Protocol != "" && s.Ports[0].Protocol != "TCP") {
		return errors.New("invalid handoff Service")
	}
	targetPort := s.Ports[0].Port
	switch tp := s.Ports[0].TargetPort.(type) {
	case nil:
	case string:
		if tp != "http" {
			return errors.New("invalid reference SQL target port")
		}
		targetPort = 0
	case float64:
		if tp < 1 || tp > 65535 || float64(int(tp)) != tp {
			return errors.New("invalid reference SQL target port")
		}
		targetPort = int(tp)
	default:
		return errors.New("invalid reference SQL target port")
	}
	uid := s.Selector[clusterLabel]
	phase := "blue"
	if op == "" {
		if uid != c.source {
			return errors.New("initial Service selector changed")
		}
		c.initialCutover = m.Annotations[cutoverMarker]
		c.initialArmed = m.Annotations[armedMarker]
		c.observedBlue = true
	} else {
		if ack == "" {
			// A newly started process cannot attest that an earlier process
			// drained. Only the live instance that served Blue can ACK.
			if !c.observedBlue || uid != c.source {
				return errors.New("no live source admission history")
			}
			data["ack"] = op
			cm["data"], _ = json.Marshal(data)
			if err := c.api.Put(ctx, path, cm, nil); err != nil {
				return fmt.Errorf("acknowledge drain: %w", err)
			}
		}
		c.acknowledged = true
		if uid == c.source && c.cutover == "" {
			c.gateway.updateRoutes("drained", nil, c.blueHosts)
			return nil
		}
		digest := m.Annotations[cutoverMarker]
		armed := m.Annotations[armedMarker]
		src, hasSrc := m.Annotations[sourceMarker]
		if uid != target || !handoffDigest.MatchString(digest) {
			return errors.New("missing or changed cutover evidence")
		}
		if c.cutover == "" {
			if digest == c.initialCutover {
				return errors.New("missing or changed cutover evidence")
			}
			// armEmbeddedGuard removes recovery-source once the successor
			// records recoveryHistory and arms. Accept either the immediate
			// cutover annotation (recovery-source == Blue) or an already-armed
			// successor with a fresh cutover digest and fresh armed stamp.
			if hasSrc {
				if src != c.source {
					return errors.New("missing or changed cutover evidence")
				}
			} else if !handoffDigest.MatchString(armed) || armed == c.initialArmed {
				return errors.New("missing or changed cutover evidence")
			}
		} else {
			if c.cutover != digest {
				return errors.New("missing or changed cutover evidence")
			}
			if hasSrc && src != c.source && src != target {
				return errors.New("missing or changed cutover evidence")
			}
		}
		c.cutover = digest
		phase = "green"
	}
	hosts, err := c.backends(ctx, base, uid, targetPort)
	if err != nil {
		return err
	}
	if phase == "blue" {
		c.blueHosts = hosts
	}
	c.gateway.update(phase, hosts)
	return nil
}

// Use the verified selector's Ready Pod addresses, never a recycled Blue
// connection or a Service IP whose forwarding tables might still select Blue.
func (c *handoffController) backends(ctx context.Context, base, uid string, targetPort int) ([]string, error) {
	var pods struct {
		Items []struct {
			Metadata handoffMeta
			Spec     struct {
				Containers []struct {
					Ports []struct {
						Name          string
						ContainerPort int
						Protocol      string
					}
				}
			}
			Status struct {
				PodIP, Phase string
				Conditions   []struct{ Type, Status string }
			}
		}
	}
	selector := url.QueryEscape(clusterLabel + "=" + uid + "," + generationLabel + "=0")
	if err := c.api.Get(ctx, base+"/pods?labelSelector="+selector, &pods); err != nil {
		return nil, fmt.Errorf("read Pods: %w", err)
	}
	var hosts []string
	for _, p := range pods.Items {
		m := p.Metadata
		if m.Namespace != c.ns || m.UID == "" || m.Labels[clusterLabel] != uid || m.Labels[generationLabel] != "0" {
			return nil, errors.New("mismatched Pod identity")
		}
		ip := net.ParseIP(p.Status.PodIP)
		if m.DeletionTimestamp != nil || p.Status.Phase != "Running" || ip == nil || !ip.IsGlobalUnicast() || len(p.Spec.Containers) == 0 {
			continue
		}
		ready := false
		for _, cond := range p.Status.Conditions {
			if cond.Type == "Ready" {
				ready = cond.Status == "True"
			}
		}
		for _, port := range p.Spec.Containers[0].Ports {
			if ready && port.Name == "http" && (port.Protocol == "" || port.Protocol == "TCP") && port.ContainerPort >= 1 && port.ContainerPort <= 65535 && (targetPort == 0 || port.ContainerPort == targetPort) {
				hosts = append(hosts, net.JoinHostPort(ip.String(), strconv.Itoa(port.ContainerPort)))
				break
			}
		}
	}
	if len(hosts) == 0 {
		return nil, errors.New("no ready reference SQL backend")
	}
	return hosts, nil
}
