package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/operator"
)

const transitionTestPlan = `{"operation":"move","clusterID":"demo","local":false,"sources":[{"pod":"source-0","podUID":"uid-0","nodeID":"voter-0"},{"pod":"source-1","podUID":"uid-1","nodeID":"voter-1"}]}`

func TestTransitionJobChecksWholeRosterBeforeFinalization(t *testing.T) {
	const pod = `{"metadata":{"name":"source-0","namespace":"test","uid":"uid-0"},"spec":{"restartPolicy":"Never","containers":[{"name":"app"}]},"status":{"phase":"Succeeded","containerStatuses":[{"name":"app","restartCount":0,"lastState":{},"state":{"terminated":{"exitCode":0,"reason":"Completed"}}}]}}`
	for _, missing := range []bool{true, false} {
		var gets atomic.Int32
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" {
				t.Errorf("unexpected %s", r.Method)
			}
			gets.Add(1)
			switch r.URL.Path {
			case "/api/v1/namespaces/test/pods/source-0":
				io.WriteString(w, pod)
			case "/api/v1/namespaces/test/pods/source-1":
				if missing {
					http.NotFound(w, r)
					return
				}
				io.WriteString(w, strings.ReplaceAll(pod, "-0", "-1"))
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
			}
		}))
		defer server.Close()
		token := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
			t.Fatal(err)
		}
		kube := &operator.Kubernetes{BaseURL: server.URL, Namespace: "test", Client: server.Client(), TokenFile: token}
		called := 0
		failure := errors.New("cut incomplete")
		err := finalizeTransitionJob(t.Context(), strings.NewReader(transitionTestPlan), kube, func(ctx context.Context, p rhiza.TransitionPlan) error {
			called++
			if gets.Load() != 2 || p.Operation != "move" || p.ClusterID != "demo" || p.Local || len(p.Sources) != 2 || p.Sources[1].NodeID != "voter-1" {
				t.Fatal("wrong plan or early finalization")
			}
			return failure
		})
		if gets.Load() != 2 || err == nil || missing && called != 0 || !missing && (called != 1 || !errors.Is(err, failure)) {
			t.Fatalf("missing=%v calls=%d err=%v", missing, called, err)
		}
	}
}

func TestTransitionJobRejectsAmbiguousPlans(t *testing.T) {
	for _, bad := range []string{
		transitionTestPlan + "{}",
		strings.Repeat(" ", 1<<20) + transitionTestPlan,
		strings.Replace(transitionTestPlan, "false", "true", 1),
		strings.Replace(transitionTestPlan, "false", "null", 1),
		strings.Replace(transitionTestPlan, "false", `false,"local":false`, 1),
		strings.Replace(transitionTestPlan, "local", "mode", 1),
		strings.Replace(transitionTestPlan, "source-0", "source-1", 1),
		strings.Replace(transitionTestPlan, "uid-0", "uid-1", 1),
		strings.Replace(transitionTestPlan, "voter-0", "voter-1", 1),
	} {
		err := finalizeTransitionJob(t.Context(), strings.NewReader(bad), nil, nil)
		if err == nil || !strings.HasPrefix(err.Error(), "invalid ") {
			t.Fatalf("unexpected plan result: %v", err)
		}
	}
	t.Setenv("POD_NAMESPACE", "")
	if runTransition(t.Context(), nil) == nil || runTransition(t.Context(), []string{"--namespace=other"}) == nil {
		t.Fatal("accepted missing namespace or extra argument")
	}
}
