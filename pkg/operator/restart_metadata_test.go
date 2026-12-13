package operator

import "testing"

func TestManagedMetadataIgnoresOnlyKubectlRestartMarker(t *testing.T) {
	want := &V1Alpha2PodMetadata{Annotations: map[string]string{"app.example/config": "one"}}
	live := &V1Alpha2PodMetadata{Annotations: map[string]string{
		"app.example/config": "one", kubectlRestartedAtAnnotation: "2026-12-12T01:00:00Z",
	}}
	if !podMetadataEqual(live, want) {
		t.Fatal("kubectl rollout restart must not cause operator rollout")
	}
	live.Annotations["app.example/config"] = "two"
	if podMetadataEqual(live, want) {
		t.Fatal("application annotation changes must still be reconciled")
	}
}

func TestManagedMetadataPreservesRestartAcrossUpdates(t *testing.T) {
	for _, existing := range []any{
		map[string]string{kubectlRestartedAtAnnotation: "now", "unmanaged": "remove"},
		map[string]any{kubectlRestartedAtAnnotation: "now", "unmanaged": "remove"},
	} {
		meta := map[string]any{"annotations": existing}
		tpl := V1Alpha2PodTemplate{Metadata: &V1Alpha2PodMetadata{Annotations: map[string]string{"app.example/config": "new"}}}
		if err := ApplyV1Alpha2PodTemplateMetadata(meta, tpl); err != nil {
			t.Fatal(err)
		}
		ann := meta["annotations"].(map[string]string)
		if ann[kubectlRestartedAtAnnotation] != "now" || ann["app.example/config"] != "new" || len(ann) != 2 {
			t.Fatalf("unexpected annotations: %#v", ann)
		}
		if !podMetadataEqual(&V1Alpha2PodMetadata{Annotations: ann}, tpl.Metadata) {
			t.Fatal("applied metadata must converge without additional rollout")
		}
		if err := ApplyV1Alpha2PodTemplateMetadata(meta, V1Alpha2PodTemplate{}); err != nil {
			t.Fatal(err)
		}
		ann = meta["annotations"].(map[string]string)
		if ann[kubectlRestartedAtAnnotation] != "now" || len(ann) != 1 {
			t.Fatalf("restart must survive absent requested annotations: %#v", ann)
		}
	}
}
