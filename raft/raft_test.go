package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type cluster struct {
	t        *testing.T
	net      *Network
	nodes    []*Node
	storages []Storage
	mu       sync.Mutex
	applied  [][]ApplyMsg
}

func ids(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("n%d", i)
	}
	return out
}

func newCluster(t *testing.T, size int) *cluster {
	c := &cluster{t: t, net: NewNetwork(), nodes: make([]*Node, size), storages: make([]Storage, size), applied: make([][]ApplyMsg, size)}
	for i := range c.storages {
		c.storages[i] = NewMemoryStorage()
	}
	for i := 0; i < size; i++ {
		c.startNode(i)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n != nil {
				n.Stop()
			}
		}
	})
	return c
}

func (c *cluster) startNode(i int) {
	all := ids(len(c.nodes))
	var peers []string
	for j, id := range all {
		if j != i {
			peers = append(peers, id)
		}
	}
	n, err := NewNode(Config{ID: all[i], Peers: peers, Storage: c.storages[i]}, c.net.Transport(all[i]))
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[i] = n
	c.net.Register(n)
	c.mu.Lock()
	c.applied[i] = nil
	c.mu.Unlock()
	go func() {
		for m := range n.ApplyCh() {
			c.mu.Lock()
			c.applied[i] = append(c.applied[i], m)
			c.mu.Unlock()
		}
	}()
	n.Start()
}

// leader waits for exactly one leader among connected nodes in the highest term.
func (c *cluster) leader(exclude ...int) int {
	skip := map[int]bool{}
	for _, e := range exclude {
		skip[e] = true
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		byTerm := map[uint64][]int{}
		var maxTerm uint64
		for i, n := range c.nodes {
			if skip[i] {
				continue
			}
			term, st, _ := n.Status()
			if st == Leader {
				byTerm[term] = append(byTerm[term], i)
				if term > maxTerm {
					maxTerm = term
				}
			}
		}
		for term, ls := range byTerm {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders", term, len(ls))
			}
		}
		if ls := byTerm[maxTerm]; len(ls) == 1 {
			return ls[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return -1
}

func (c *cluster) commands(i int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, m := range c.applied[i] {
		if m.Command != nil {
			out = append(out, string(m.Command))
		}
	}
	return out
}

func (c *cluster) waitApplied(i, want int) []string {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := c.commands(i); len(got) >= want {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("node %d applied %d commands, want %d", i, len(c.commands(i)), want)
	return nil
}

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	term1, _, _ := c.nodes[l].Status()
	time.Sleep(500 * time.Millisecond) // with no failures the term must stay stable
	term2, _, _ := c.nodes[l].Status()
	if term1 != term2 {
		t.Fatalf("term changed without failures: %d -> %d", term1, term2)
	}
}

func TestReElectionAfterLeaderFailure(t *testing.T) {
	c := newCluster(t, 5)
	old := c.leader()
	oldTerm, _, _ := c.nodes[old].Status()
	c.net.Disconnect(c.nodes[old].ID())
	nl := c.leader(old)
	newTerm, _, _ := c.nodes[nl].Status()
	if nl == old || newTerm <= oldTerm {
		t.Fatalf("expected new leader in higher term, got node %d term %d (old %d term %d)", nl, newTerm, old, oldTerm)
	}
	c.net.Connect(c.nodes[old].ID())
	time.Sleep(400 * time.Millisecond)
	if _, st, _ := c.nodes[old].Status(); st == Leader {
		if term, _, _ := c.nodes[old].Status(); term <= newTerm {
			t.Fatal("stale leader did not step down after rejoining")
		}
	}
}

func TestLogReplication(t *testing.T) {
	c := newCluster(t, 5)
	l := c.leader()
	for i := 0; i < 50; i++ {
		if _, _, err := c.nodes[l].Propose([]byte(fmt.Sprintf("cmd-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	want := c.waitApplied(l, 50)
	for i := range c.nodes {
		got := c.waitApplied(i, 50)
		for j := range want {
			if got[j] != want[j] {
				t.Fatalf("node %d entry %d = %q, want %q", i, j, got[j], want[j])
			}
		}
	}
}

func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 5)
	l := c.leader()
	// Cut off three followers: leader + one follower is a minority.
	cut := 0
	for i := range c.nodes {
		if i != l && cut < 3 {
			c.net.Disconnect(c.nodes[i].ID())
			cut++
		}
	}
	before := c.nodes[l].CommitIndex()
	c.nodes[l].Propose([]byte("should-not-commit"))
	time.Sleep(400 * time.Millisecond)
	if c.nodes[l].CommitIndex() != before {
		t.Fatal("minority leader advanced commit index")
	}
}

func TestDivergentLogsAreRepaired(t *testing.T) {
	c := newCluster(t, 5)
	l := c.leader()
	c.nodes[l].Propose([]byte("base"))
	for i := range c.nodes {
		c.waitApplied(i, 1)
	}
	// Isolate the leader and let it accumulate uncommitted entries.
	c.net.Disconnect(c.nodes[l].ID())
	for i := 0; i < 5; i++ {
		c.nodes[l].Propose([]byte(fmt.Sprintf("orphan-%d", i)))
	}
	nl := c.leader(l)
	for i := 0; i < 5; i++ {
		if _, _, err := c.nodes[nl].Propose([]byte(fmt.Sprintf("winner-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	c.waitApplied(nl, 6)
	c.net.Connect(c.nodes[l].ID())
	got := c.waitApplied(l, 6)
	for _, cmd := range got {
		if len(cmd) >= 6 && cmd[:6] == "orphan" {
			t.Fatalf("uncommitted entry %q from deposed leader was applied", cmd)
		}
	}
}

func TestPersistenceAcrossRestart(t *testing.T) {
	c := newCluster(t, 3)
	l := c.leader()
	for i := 0; i < 10; i++ {
		c.nodes[l].Propose([]byte(fmt.Sprintf("p-%d", i)))
	}
	for i := range c.nodes {
		c.waitApplied(i, 10)
	}
	// Restart every node from its storage; the log must be recovered and
	// re-applied once a new leader commits in its own term.
	for i := range c.nodes {
		c.nodes[i].Stop()
	}
	for i := range c.nodes {
		c.startNode(i)
	}
	l = c.leader()
	c.nodes[l].Propose([]byte("after-restart"))
	for i := range c.nodes {
		got := c.waitApplied(i, 11)
		if got[0] != "p-0" || got[10] != "after-restart" {
			t.Fatalf("node %d recovered log %v", i, got)
		}
	}
}

func TestUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetDropRate(0.2)
	committed := 0
	for i := 0; i < 30; i++ {
		l := c.leader()
		if _, _, err := c.nodes[l].Propose([]byte(fmt.Sprintf("u-%d", i))); err == nil {
			committed++
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.net.SetDropRate(0)
	time.Sleep(time.Second)
	// All nodes must agree on a common prefix (State Machine Safety).
	ref := c.commands(0)
	for i := 1; i < len(c.nodes); i++ {
		got := c.commands(i)
		n := min(len(ref), len(got))
		for j := 0; j < n; j++ {
			if ref[j] != got[j] {
				t.Fatalf("safety violation at %d: node0=%q node%d=%q", j, ref[j], i, got[j])
			}
		}
	}
	if len(ref) == 0 {
		t.Fatal("nothing committed under 20% loss")
	}
}
