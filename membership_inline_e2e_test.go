package rhiza_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestS3MembershipInlineArchiveLearnerPromotion(t *testing.T) {
	_, _ = requireS3E2E(t)
	for _, durability := range []rhiza.ObjectStoreDurability{
		rhiza.ObjectStoreDurabilityBeforeAck,
		rhiza.ObjectStoreDurabilityAsync,
	} {
		t.Run(string(durability), func(t *testing.T) {
			testS3MembershipInlineArchiveLearnerPromotion(t, durability)
		})
	}
}

func testS3MembershipInlineArchiveLearnerPromotion(t *testing.T, durability rhiza.ObjectStoreDurability) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	clusterID := fmt.Sprintf("membership-inline-%d", time.Now().UnixNano())
	inline := func(config *rhiza.Config) {
		config.ObjStoreArchiveCompression = true
		config.ObjStoreArchiveInline = true
	}
	voters, members := e2eVotersWithConfig(t, ctx, clusterID, 3, inline, durability)
	defer closeAll(t, voters...)
	if _, err := voters[0].Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "inline-schema", SQL: "CREATE TABLE inline_membership (id INTEGER PRIMARY KEY, name TEXT)",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := voters[0].Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "inline-before", SQL: "INSERT INTO inline_membership VALUES (1, 'before')",
	}); err != nil {
		t.Fatal(err)
	}
	lost, err := voters[2].MembershipStatus()
	if err != nil || lost.WALIdentity == "" {
		t.Fatalf("removed voter identity: %+v err=%v", lost, err)
	}
	if err := voters[2].Close(); err != nil {
		t.Fatal(err)
	}
	remove := rhiza.MembershipChange{
		OperationID: "inline-remove", ClusterID: clusterID, ExpectedConfigID: 1, Remove: members[2].ID,
		Fence: &rhiza.MembershipFence{
			NodeID: members[2].ID, WALIdentity: lost.WALIdentity, WorkloadUID: "inline-test-stopped-voter",
			Confirmed: true, Evidence: "test closed the original inline voter process",
		},
	}
	if err := voters[0].ChangeMembership(ctx, remove); err != nil {
		t.Fatalf("remove inline voter: %v", err)
	}
	config := learnerS3Config(t, clusterID, freeUDPAddr(t), members, "inline-learner-token")
	config.ObjStoreDurability = durability
	inline(&config)
	learner, err := rhiza.Open(ctx, config)
	if err != nil {
		t.Fatalf("open inline learner: %v", err)
	}
	defer func() { _ = learner.Close() }()
	status, err := learner.MembershipStatus()
	if err != nil || status.Voting || status.WALIdentity == "" {
		t.Fatalf("learner before promotion: %+v err=%v", status, err)
	}
	candidate := *config.Learner
	candidate.PeerURL, candidate.WALIdentity = "quic://"+config.PeerAddr, status.WALIdentity
	add := rhiza.MembershipChange{OperationID: "inline-add", ClusterID: clusterID, ExpectedConfigID: 2, Add: &candidate}
	if err := voters[0].ChangeMembership(ctx, add); err != nil {
		t.Fatalf("promote inline learner: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		promoted, err := learner.MembershipStatus()
		if err == nil && promoted.Voting && promoted.ConfigID == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("inline learner was not promoted: %+v err=%v", promoted, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := learner.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: "inline-after", SQL: "INSERT INTO inline_membership VALUES (2, 'after')",
	}); err != nil {
		t.Fatalf("write through promoted inline learner: %v", err)
	}
	if err := learner.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := rhiza.Open(ctx, config)
	if err != nil {
		t.Fatalf("restart promoted inline learner: %v", err)
	}
	defer func() { _ = restarted.Close() }()
	after, err := restarted.MembershipStatus()
	if err != nil || !after.Voting || after.WALIdentity != status.WALIdentity || after.ConfigID != 3 {
		t.Fatalf("restarted inline voter status: %+v err=%v", after, err)
	}
	rows, err := restarted.Query(ctx, rhiza.QueryRequest{
		SQL: "SELECT name FROM inline_membership ORDER BY id", Consistency: rhiza.ConsistencyLocal,
	})
	if err != nil || len(rows.Rows) != 2 || rows.Rows[0][0] != "before" || rows.Rows[1][0] != "after" {
		t.Fatalf("restarted inline learner rows=%#v err=%v", rows.Rows, err)
	}
}
