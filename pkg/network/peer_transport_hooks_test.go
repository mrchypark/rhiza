//go:build rhiza_local_testhooks

package network

import (
	"context"
	"testing"
	"time"

	"github.com/mrchypark/rhiza/internal/localtesthooks"
	"github.com/mrchypark/rhiza/pkg/quepaxa"
)

func TestReadTipClosedBeforeStreamOpen(t *testing.T) {
	member := testMember("cluster", "n1", "secret")
	core := mustCore(t, member.ID, []quepaxa.Member{member}, nil, nil)
	server := NewServer(core, nil, "cluster", true, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	peer, err := StartPeerServer(ctx, "127.0.0.1:0", server, []quepaxa.Member{member}, "secret", "admin-secret")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	member.PeerURL = "quic://" + peer.Addr()
	for _, mode := range []string{"reuse", "fresh", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			tr := NewTransport("cluster", member.ID, &quepaxa.Cluster{Members: []quepaxa.Member{member}}, "secret")
			defer tr.Close()
			if mode != "fresh" {
				if _, err := tr.ReadTip(ctx, member.ID); err != nil {
					t.Fatal(err)
				}
			}
			callCtx, stop := context.WithCancel(ctx)
			defer stop()
			attempts := 0
			restore := localtesthooks.Set(func(event string) {
				if event != "network:read-tip:peer=n1:before-open" {
					return
				}
				attempts++
				if attempts == 1 {
					conn := tr.peers[member.ID].conn
					if err := conn.CloseWithError(0, "test stale connection"); err != nil {
						t.Fatal(err)
					}
					<-conn.Context().Done()
					if mode == "cancel" {
						stop()
					}
				}
			})
			defer restore()
			_, err := tr.ReadTip(callCtx, member.ID)
			if mode == "reuse" {
				if err != nil || attempts != 2 {
					t.Fatalf("attempts=%d err=%v", attempts, err)
				}
			} else if err == nil || attempts != 1 {
				t.Fatalf("unexpected retry or success: attempts=%d err=%v", attempts, err)
			}
			if n := tr.connectionRequests.Load(); n != 0 {
				t.Fatalf("unreleased requests: %d", n)
			}
		})
	}
}
