package operator

import (
	"reflect"
	"strings"
	"testing"
	"testing/quick"
)

func TestNormalizePVCDefaultsIdempotentProperty(t *testing.T) {
	cfg := &quick.Config{MaxCount: 200}
	err := quick.Check(func(hasPV bool, appProtocol, storageClass, size string) bool {
		spec := V1Alpha2ClusterSpec{
			ApplicationProtocol: appProtocol,
		}
		if hasPV {
			spec.PersistentVolume = &V1Alpha2PersistentVolume{
				StorageClassName: storageClass,
				Size:             size,
			}
		}
		once := normalizePVCDefaults(spec)
		twice := normalizePVCDefaults(once)
		return reflect.DeepEqual(once, twice)
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func FuzzValidRuntimeProfileKey(f *testing.F) {
	f.Add("runtime.json")
	f.Add("")
	f.Add(".")
	f.Add("..")
	f.Add("../secret.json")
	f.Add("a/b.json")
	f.Fuzz(func(t *testing.T, key string) {
		ok := validRuntimeProfileKey(key)
		if ok && (key == "" || key == "." || strings.Contains(key, "/") || strings.Contains(key, "..")) {
			t.Fatalf("accepted unsafe runtime profile key %q", key)
		}
	})
}
