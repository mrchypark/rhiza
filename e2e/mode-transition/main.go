// Command fixture runs only in the disposable mode-transition namespace.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	ossignal "os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/node"
)

type voter struct {
	ID rhiza.NodeID
	IP string
}
type ack struct{ SQL, KV, Graph rhiza.MutationReceipt }
type roster struct {
	Voters   []voter
	Original ack
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	err := run(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func emit(label string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = fmt.Println(label, string(data))
	return err
}

// Deliver each controller message atomically via kubectl exec. Never depend
// on a shell, writable image layer or a Kubernetes API token inside a voter.
func signal(name string) error {
	switch name {
	case "roster", "open", "write", "verify", "stop":
	default:
		return errors.New("unknown barrier")
	}
	data, err := io.ReadAll(io.LimitReader(os.Stdin, 65536))
	if err != nil {
		return err
	}
	if !json.Valid(data) {
		return errors.New("invalid barrier payload")
	}
	path := "/work/" + name
	if err := os.WriteFile(path+".tmp", data, 0600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func wait(ctx context.Context, name string, out any) error {
	for {
		data, err := os.ReadFile("/work/" + name)
		if err == nil {
			return json.Unmarshal(data, out)
		}
		if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s: %w", name, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func buckets(ctx context.Context) error {
	endpoint := os.Getenv("RHIZA_TRANSITION_ENDPOINT")
	if endpoint != "http://store:9000" {
		return errors.New("expected isolated in-namespace gateway")
	}
	s, err := minio.New("store:9000", &minio.Options{Creds: credentials.NewStaticV4(os.Getenv("RHIZA_TRANSITION_ACCESS_KEY"), os.Getenv("RHIZA_TRANSITION_SECRET_KEY"), ""), Region: "us-east-1", BucketLookup: minio.BucketLookupPath})
	if err != nil {
		return err
	}
	names := []string{os.Getenv("RHIZA_TRANSITION_BUCKET"), os.Getenv("RETURN_BUCKET")}
	for _, name := range slices.Compact(names) {
		if err := s.MakeBucket(ctx, name, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
			return err
		}
	}
	return nil
}

func run(ctx context.Context) error {
	if len(os.Args) == 3 && os.Args[1] == "signal" {
		return signal(os.Args[2])
	}
	if len(os.Args) != 2 {
		return errors.New("expected phase")
	}
	phase := os.Args[1]
	if phase == "ready" {
		_, err := os.Stat("/work/ready")
		return err
	}
	managed := os.Getenv("FIXTURE_MANAGED") == "true"
	c := rhiza.Config{Local: true, DataDir: "/work/data", NodeID: "local", ClusterID: "local-origin"}
	var r roster
	switch phase {
	case "origin":
		if err := buckets(ctx); err != nil {
			return err
		}
	case "ha":
		id, err := node.PreparePersistentVoter(c.DataDir)
		if err != nil {
			return err
		}
		fmt.Println("PREPARED", id)
		if err := wait(ctx, "roster", &r); err != nil {
			return err
		}
		if len(r.Voters) != 3 {
			return errors.New("expected three voters")
		}
		var ids []rhiza.NodeID
		for _, v := range r.Voters {
			ids = append(ids, v.ID)
		}
		cluster, err := node.PersistentClusterID(ids)
		if err != nil {
			return err
		}
		c.Local = false
		c.ClusterID, c.NodeID, c.PeerAddr = cluster, string(id), "0.0.0.0:9090"
		token := os.Getenv("PEER_SEED")
		c.PeerToken = token + c.NodeID
		for _, v := range r.Voters {
			if net.ParseIP(v.IP) == nil {
				return errors.New("invalid voter IP")
			}
			c.Members = append(c.Members, rhiza.Member{ID: v.ID, WALIdentity: string(v.ID), PeerURL: "quic://" + net.JoinHostPort(v.IP, "9090"), PublicKey: rhiza.PeerPublicKey(cluster, string(v.ID), token+string(v.ID))})
		}
		fmt.Println("CLUSTER", cluster)
		if err := rhiza.FetchTransition(ctx, os.Getenv("OUTBOUND"), c); err != nil {
			return fmt.Errorf("fetch HA: %w", err)
		}
		fmt.Println("INSTALLED", c.NodeID)
		var installed bool
		if err := wait(ctx, "open", &installed); err != nil {
			return err
		}
	case "returned":
		c.ClusterID = "local-returned"
		if err := rhiza.FetchTransition(ctx, os.Getenv("INBOUND"), c); err != nil {
			return fmt.Errorf("fetch Local: %w", err)
		}
	default:
		return errors.New("unknown phase")
	}
	db, err := rhiza.Open(ctx, c)
	if err != nil {
		return err
	}
	defer db.Close()
	for !db.Ready() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	switch phase {
	case "origin":
		if _, err := db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "schema", SQL: "CREATE TABLE items (name TEXT PRIMARY KEY)"}); err != nil {
			return err
		}
		first, err := write(ctx, db, "original")
		if err != nil {
			return err
		}
		if err := check(ctx, db, "original", first); err != nil {
			return err
		}
		if err := emit("ORIGINAL", first); err != nil {
			return err
		}
		if managed {
			if err := readyUntilStop(ctx); err != nil {
				return err
			}
		}
		return rhiza.PublishTransition(ctx, db, os.Getenv("OUTBOUND"), os.Getenv("POD_UID"))
	case "ha":
		if err := check(ctx, db, "original", r.Original); err != nil {
			return err
		}
		fmt.Println("READY", c.NodeID)
		if r.Voters[0].ID == rhiza.NodeID(c.NodeID) {
			var start bool
			if err := wait(ctx, "write", &start); err != nil {
				return err
			}
			if err := retry(ctx, db, "original", r.Original); err != nil {
				return err
			}
			second, err := write(ctx, db, "ha")
			if err != nil {
				return err
			}
			if second.SQL.Slot <= r.Original.Graph.Slot {
				return errors.New("HA reused an original slot")
			}
			if err := emit("HA_ACK", second); err != nil {
				return err
			}
		}
		var second ack
		if err := wait(ctx, "verify", &second); err != nil {
			return err
		}
		if err := check(ctx, db, "ha", second); err != nil {
			return err
		}
		if err := check(ctx, db, "original", r.Original); err != nil {
			return err
		}
		fmt.Println("VERIFIED", c.NodeID)
		if managed {
			if err := readyUntilStop(ctx); err != nil {
				return err
			}
		} else {
			var stop bool
			if err := wait(ctx, "stop", &stop); err != nil {
				return err
			}
		}
		if err := os.Setenv("RHIZA_TRANSITION_BUCKET", os.Getenv("RETURN_BUCKET")); err != nil {
			return err
		}
		return rhiza.PublishTransition(ctx, db, os.Getenv("INBOUND"), os.Getenv("POD_UID"))
	default:
		var receipts map[string]ack
		if err := json.Unmarshal([]byte(os.Getenv("ACKS")), &receipts); err != nil {
			return err
		}
		for _, name := range []string{"original", "ha"} {
			if err := check(ctx, db, name, receipts[name]); err != nil {
				return err
			}
			if err := retry(ctx, db, name, receipts[name]); err != nil {
				return err
			}
		}
		third, err := write(ctx, db, "returned")
		if err != nil {
			return err
		}
		if third.SQL.Slot <= receipts["ha"].Graph.Slot {
			return errors.New("Local reused an HA slot")
		}
		if err := db.Close(); err != nil {
			return err
		}
		reopened, err := rhiza.Open(ctx, c)
		if err != nil {
			return err
		}
		defer reopened.Close()
		receipts["returned"] = third
		for name, want := range receipts {
			if err := check(ctx, reopened, name, want); err != nil {
				return err
			}
		}
		fmt.Println("PASS SQL KV Graph receipts retries and Local restart")
		if managed {
			if err := readyUntilStop(ctx); err != nil {
				return err
			}
		}
		return reopened.Close()
	}
}

// Only become eligible for planned scale-down after all assertions pass.
// SIGTERM initiates the drained export; keep the export context live.
func readyUntilStop(ctx context.Context) error {
	stopping, cancel := ossignal.NotifyContext(ctx, syscall.SIGTERM)
	defer cancel()
	if err := os.WriteFile("/work/ready", nil, 0600); err != nil {
		return err
	}
	<-stopping.Done()
	return ctx.Err()
}

func write(ctx context.Context, db *rhiza.DB, name string) (ack, error) {
	sql, err := db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "sql-" + name, SQL: "INSERT INTO items VALUES (?)", Args: []any{name}})
	if err != nil {
		return ack{}, fmt.Errorf("insert %s: %w", name, err)
	}
	kv, err := db.KVPut(ctx, rhiza.KVMutationRequest{RequestID: "kv-" + name, Key: name, Value: []byte(name)})
	if err != nil {
		return ack{}, fmt.Errorf("put %s: %w", name, err)
	}
	graph, err := db.GraphExecute(ctx, rhiza.GraphCommand{RequestID: "graph-" + name, Cypher: "CREATE (:Item {name: $name})", Args: map[string]any{"name": name}})
	if err != nil {
		return ack{}, fmt.Errorf("create %s: %w", name, err)
	}
	return ack{sql.MutationReceipt, kv.MutationReceipt, graph.MutationReceipt}, nil
}

func retry(ctx context.Context, db *rhiza.DB, name string, want ack) error {
	got, err := write(ctx, db, name)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("retry changed %s receipts: %+v vs %+v", name, got, want)
	}
	return nil
}

func check(ctx context.Context, db *rhiza.DB, name string, want ack) error {
	// A follower may be between graph mutation and SQLite publication.
	for {
		s, err := db.RequestStatus(ctx, rhiza.RequestStatusRequest{Kind: "sql", RequestID: "sql-" + name})
		if err != nil {
			return err
		}
		if s.Tip >= want.Graph.Slot {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	for kind, receipt := range map[string]rhiza.MutationReceipt{"sql": want.SQL, "kv": want.KV, "graph": want.Graph} {
		got, err := db.RequestStatus(ctx, rhiza.RequestStatusRequest{Kind: kind, RequestID: kind + "-" + name})
		if err != nil || got.State != "committed" || got.Receipt == nil || *got.Receipt != receipt || receipt.Slot == 0 {
			return fmt.Errorf("%s %s receipt mismatch: %+v want %+v err=%v", kind, name, got.Receipt, receipt, err)
		}
	}
	rows, err := db.Query(ctx, rhiza.QueryRequest{SQL: "SELECT name FROM items WHERE name = ?", Args: []any{name}, Consistency: rhiza.ConsistencyLocal})
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0][0] != name {
		return fmt.Errorf("SQL %s: %+v %v", name, rows, err)
	}
	kv, err := db.KVGet(ctx, rhiza.KVGetRequest{Key: name, Consistency: rhiza.ConsistencyLocal})
	if err != nil || !kv.Found || string(kv.Value) != name {
		return fmt.Errorf("KV %s: %+v %v", name, kv, err)
	}
	graph, err := db.GraphQuery(ctx, rhiza.GraphQueryRequest{Cypher: "MATCH (n:Item) WHERE n.name = $name RETURN n.name", Args: map[string]any{"name": name}, Consistency: rhiza.ConsistencyLocal})
	if err != nil || len(graph.Rows) != 1 || graph.Rows[0][0] != name {
		return fmt.Errorf("Graph %s: %+v %v", name, graph, err)
	}
	return nil
}
