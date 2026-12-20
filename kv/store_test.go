package kv

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/b17w1z4rd/raftkv/raft"
)

func newKVCluster(t *testing.T, size int) ([]*raft.Node, []*Store) {
	net := raft.NewNetwork()
	var nodes []*raft.Node
	var stores []*Store
	for i := 0; i < size; i++ {
		var peers []string
		for j := 0; j < size; j++ {
			if j != i {
				peers = append(peers, fmt.Sprintf("n%d", j))
			}
		}
		id := fmt.Sprintf("n%d", i)
		n, err := raft.NewNode(raft.Config{ID: id, Peers: peers}, net.Transport(id))
		if err != nil {
			t.Fatal(err)
		}
		net.Register(n)
		nodes = append(nodes, n)
		stores = append(stores, New(n))
		n.Start()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Stop()
		}
	})
	return nodes, stores
}

func do(t *testing.T, nodes []*raft.Node, stores []*Store, op Op) Result {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for i, n := range nodes {
			if _, st, _ := n.Status(); st != raft.Leader {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			r, err := stores[i].Do(ctx, op)
			cancel()
			if err == nil {
				return r
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("op %+v never succeeded", op)
	return Result{}
}

func TestPutGetDelete(t *testing.T) {
	nodes, stores := newKVCluster(t, 3)
	do(t, nodes, stores, Op{Kind: "put", Key: "a", Value: "1"})
	if r := do(t, nodes, stores, Op{Kind: "get", Key: "a"}); !r.Found || r.Value != "1" {
		t.Fatalf("get a = %+v", r)
	}
	do(t, nodes, stores, Op{Kind: "delete", Key: "a"})
	if r := do(t, nodes, stores, Op{Kind: "get", Key: "a"}); r.Found {
		t.Fatalf("a still present: %+v", r)
	}
}

func TestCompareAndSwap(t *testing.T) {
	nodes, stores := newKVCluster(t, 3)
	if r := do(t, nodes, stores, Op{Kind: "cas", Key: "lock", Value: "owner1"}); !r.OK {
		t.Fatal("cas on absent key should succeed")
	}
	if r := do(t, nodes, stores, Op{Kind: "cas", Key: "lock", Expected: "nobody", Value: "owner2"}); r.OK {
		t.Fatal("cas with wrong expectation should fail")
	}
	if r := do(t, nodes, stores, Op{Kind: "get", Key: "lock"}); r.Value != "owner1" {
		t.Fatalf("lock = %q", r.Value)
	}
}

func TestDuplicateRequestsAreIdempotent(t *testing.T) {
	nodes, stores := newKVCluster(t, 3)
	do(t, nodes, stores, Op{Kind: "put", Key: "x", Value: "v1", ClientID: "c", Seq: 1})
	do(t, nodes, stores, Op{Kind: "put", Key: "x", Value: "v2", ClientID: "c", Seq: 2})
	// A delayed retry of seq 1 must not roll the value back.
	do(t, nodes, stores, Op{Kind: "put", Key: "x", Value: "v1", ClientID: "c", Seq: 1})
	if r := do(t, nodes, stores, Op{Kind: "get", Key: "x"}); r.Value != "v2" {
		t.Fatalf("x = %q, want v2", r.Value)
	}
}

func TestReplicasConverge(t *testing.T) {
	nodes, stores := newKVCluster(t, 5)
	for i := 0; i < 20; i++ {
		do(t, nodes, stores, Op{Kind: "put", Key: fmt.Sprintf("k%d", i%5), Value: fmt.Sprint(i)})
	}
	time.Sleep(300 * time.Millisecond)
	ref := stores[0].Snapshot()
	for i, s := range stores[1:] {
		got := s.Snapshot()
		if fmt.Sprint(got) != fmt.Sprint(ref) {
			t.Fatalf("replica %d diverged: %v vs %v", i+1, got, ref)
		}
	}
}
