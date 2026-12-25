package types

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/mrchypark/rhiza/internal/sqlpolicy"
)

func TestManagedGraphIndexBinding(t *testing.T) {
	type binding struct{ source, member string }
	c := ExecutionConfig{ClusterID: "cluster", NodeID: "n1", ObjStoreBucket: "bucket"}
	bind := func(indexes ...GraphNodePropertyIndex) binding {
		t.Helper()
		c.LocalGraphNodePropertyIndexes = indexes
		source, err := ManagedStorageBinding(c)
		if err != nil {
			t.Fatal(err)
		}
		member, err := ManagedMemberConfigDigest(c, sqlpolicy.ManagedGraphRequestAppendOnlyApplicationProtocol)
		if err != nil {
			t.Fatal(err)
		}
		return binding{source, member}
	}
	base := bind()
	if bind([]GraphNodePropertyIndex{}...) != base {
		t.Fatal("empty list changed unindexed identity")
	}
	a, b := GraphNodePropertyIndex{Label: "Item", Property: "id"}, GraphNodePropertyIndex{Label: "Item", Property: "name"}
	indexed := bind(a, b)
	for _, other := range []binding{base, bind(a), bind(b, a), bind(a, b, a)} {
		if indexed.source == other.source || indexed.member == other.member {
			t.Fatal("index declaration drift not bound")
		}
	}
	c.NodeID = "n2"
	if peer := bind(a, b); peer.source != indexed.source || peer.member == indexed.member {
		t.Fatal("expected common source and distinct member identity")
	}
}

func TestManagedStorageBindingPreservesPreparedDigest(t *testing.T) {
	c := ExecutionConfig{ClusterID: "cluster", ObjStoreBucket: "bucket", ObjStoreEndpoint: "example:9000", ObjStorePrefix: "root/./data", ObjStoreRegion: "region", ObjStoreInsecure: true}
	want := fmt.Sprintf("%x", sha256.Sum256([]byte(`{"Provider":"s3","Endpoint":"example:9000","Bucket":"bucket","Prefix":"root/data","Account":"","FilesystemDir":"","Cluster":"cluster","Region":"region","Insecure":true}`)))
	got, err := ManagedStorageBinding(c)
	if err != nil || got != want {
		t.Fatalf("legacy digest changed: got=%s want=%s error=%v", got, want, err)
	}
	c.ObjStoreProvider = "s3"
	c.ObjStoreAccessKey = "private"
	c.ObjStoreSecretKey = "private"
	c.ObjStoreSessionToken = "private"
	got, err = ManagedStorageBinding(c)
	if err != nil || got != want {
		t.Fatal("credentials or default S3 spelling changed binding")
	}
	c.ObjStorePrefix = "other"
	got, err = ManagedStorageBinding(c)
	if err != nil || got == want {
		t.Fatal("physical prefix not bound")
	}
}

func TestManagedStorageBindingAzureDescriptorBoundary(t *testing.T) {
	c := ExecutionConfig{ObjStoreProvider: "azure", ObjStoreBucket: "container", ObjStoreAzureStorageAccount: "account", ObjStoreAzureConnectionString: "AccountName=account;AccountKey=secret;BlobEndpoint=https://account.example;"}
	got, err := ManagedStorageBinding(c)
	if err != nil {
		t.Fatal(err)
	}
	c.ObjStoreAzureConnectionString = "AccountName=account;AccountKey=changed;BlobEndpoint=https://account.example;"
	other, err := ManagedStorageBinding(c)
	if err != nil || other != got {
		t.Fatal("private account key included in physical binding")
	}
	c.ObjStoreAzureConnectionString = "AccountName=other;BlobEndpoint=https://account.example;"
	if _, err := ManagedStorageBinding(c); err == nil {
		t.Fatal("mismatched physical account accepted")
	}
}
