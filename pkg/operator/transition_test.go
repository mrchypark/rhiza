package operator

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestVerifyTransitionPod(t *testing.T) {
	const good = `{"metadata":{"name":"source-0","namespace":"test","uid":"uid-0"},"spec":{"restartPolicy":"Never","containers":[{"name":"app"}]},"status":{"phase":"Succeeded","containerStatuses":[{"name":"app","restartCount":0,"lastState":{},"state":{"terminated":{"exitCode":0,"reason":"Completed"}}}]}}`
	for _, tc := range []struct{ name, from, to string }{
		{"complete", "", ""},
		{"deleted", `"uid":`, `"deletionTimestamp":"2026-12-13T00:00:00Z","uid":`},
		{"owned", `"uid":`, `"ownerReferences":[{}],"uid":`},
		{"wrong-pod", "source-0", "source-1"},
		{"wrong-namespace", "test", "other"},
		{"replacement", "uid-0", "uid-1"},
		{"policy", "Never", "OnFailure"},
		{"restart-override", `"containers":[{`, `"containers":[{"restartPolicy":"Always",`},
		{"init", `"containers":`, `"initContainers":[{}],"containers":`},
		{"ephemeral", `"containers":`, `"ephemeralContainers":[{}],"containers":`},
		{"sidecar", `"containers":[`, `"containers":[{},`},
		{"extra-status", `"containerStatuses":[`, `"containerStatuses":[{},`},
		{"wrong-container", "app", "other"},
		{"restarted", `restartCount":0`, `restartCount":1`},
		{"missing-count", "restartCount", "noCount"},
		{"last-state", `lastState":{}`, `lastState":{"terminated":{}}`},
		{"running", "Succeeded", "Running"},
		{"conflict", `"terminated":`, `"running":{},"terminated":`},
		{"missing-termination", "terminated", "waiting"},
		{"signal", `"exitCode":`, `"signal":9,"exitCode":`},
		{"failure", `exitCode":0`, `exitCode":1`},
		{"missing-code", "exitCode", "noCode"},
		{"reason", "Completed", "Error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube, _, closeServer := testKubernetes(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/api/v1/namespaces/test/pods/source-0" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				io.WriteString(w, strings.Replace(good, tc.from, tc.to, 1))
			}))
			defer closeServer()
			err := VerifyTransitionPod(t.Context(), kube, "source-0", "uid-0")
			if (err == nil) != (tc.name == "complete") {
				t.Fatalf("verify: %v", err)
			}
		})
	}
}

func TestVerifyTransitionPodRequiresRetainedPod(t *testing.T) {
	kube, _, done := testKubernetes(t, http.HandlerFunc(http.NotFound))
	defer done()
	if err := VerifyTransitionPod(t.Context(), kube, "source-0", "uid-0"); err == nil {
		t.Fatal("accepted missing Pod")
	}
	for _, name := range []string{"", "..", "source/../other", "pod?watch=1"} {
		if err := VerifyTransitionPod(t.Context(), &Kubernetes{Namespace: "test"}, name, "uid-0"); err == nil || !strings.Contains(err.Error(), "invalid transition Pod name") {
			t.Errorf("name %q: %v", name, err)
		}
	}
}
