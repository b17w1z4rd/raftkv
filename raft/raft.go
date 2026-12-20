package raft

import (
	"context"
	"errors"
	"log"
	"math/rand"
	"sync"
	"time"
)

var ErrNotLeader = errors.New("raft: not the leader")

// Node is a single Raft peer. All mutable state is guarded by mu; RPCs to
// peers are always issued without holding the lock.
type Node struct {
	mu  sync.Mutex
	cfg Config
	tr  Transport

	// persistent state
	currentTerm uint64
	votedFor    string
	log         []Entry // log[0] is a sentinel {Term:0, Index:0}

	// volatile state
	state       State
	leaderID    string
	commitIndex uint64
	lastApplied uint64
	nextIndex   map[string]uint64
	matchIndex  map[string]uint64

	electionDeadline time.Time
	lastHeartbeat    time.Time
	rng              *rand.Rand

	applyCh   chan ApplyMsg
	applyCond *sync.Cond
	stopped   bool
	stopCh    chan struct{}
	wg        sync.WaitGroup
}

// NewNode creates a node and restores any persisted state. Call Start to
// begin participating in the cluster.
func NewNode(cfg Config, tr Transport) (*Node, error) {
	c := cfg.withDefaults()
	n := &Node{
		cfg:     c,
		tr:      tr,
		log:     []Entry{{Term: 0, Index: 0}},
		state:   Follower,
		applyCh: make(chan ApplyMsg, 256),
		stopCh:  make(chan struct{}),
		rng:     rand.New(rand.NewSource(time.Now().UnixNano() + int64(len(c.ID))*7919)),
	}
	n.applyCond = sync.NewCond(&n.mu)
	hs, ok, err := c.Storage.Load()
	if err != nil {
		return nil, err
	}
	if ok {
		n.currentTerm, n.votedFor = hs.Term, hs.VotedFor
		if len(hs.Log) > 0 {
			n.log = hs.Log
		}
	}
	return n, nil
}

func (n *Node) Start() {
	n.mu.Lock()
	n.resetElectionTimerLocked()
	n.mu.Unlock()
	n.wg.Add(2)
	go n.ticker()
	go n.applier()
}

// Stop halts background goroutines. The apply channel is closed afterwards.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
	close(n.applyCh)
}

func (n *Node) ApplyCh() <-chan ApplyMsg { return n.applyCh }
func (n *Node) ID() string               { return n.cfg.ID }

// Status returns (term, state, leaderID).
func (n *Node) Status() (uint64, State, string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.state, n.leaderID
}

func (n *Node) CommitIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commitIndex
}

// Propose appends a command to the leader's log. It returns the index and
// term the entry will occupy if it commits; callers must watch the apply
// channel to learn whether it actually did (it may be overwritten if this
// leader is deposed before replicating it).
func (n *Node) Propose(cmd []byte) (index, term uint64, err error) {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return 0, 0, ErrNotLeader
	}
	index = n.lastIndexLocked() + 1
	term = n.currentTerm
	n.log = append(n.log, Entry{Term: term, Index: index, Command: cmd})
	n.persistLocked()
	n.matchIndex[n.cfg.ID] = index
	n.mu.Unlock()
	n.broadcastAppend()
	return index, term, nil
}

// ---- helpers (caller holds mu) ----

func (n *Node) lastIndexLocked() uint64 { return n.log[len(n.log)-1].Index }
func (n *Node) lastTermLocked() uint64  { return n.log[len(n.log)-1].Term }

func (n *Node) persistLocked() {
	if err := n.cfg.Storage.Save(HardState{Term: n.currentTerm, VotedFor: n.votedFor, Log: n.log}); err != nil {
		log.Printf("raft[%s]: persist failed: %v", n.cfg.ID, err)
	}
}

func (n *Node) resetElectionTimerLocked() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	jitter := time.Duration(0)
	if span > 0 {
		jitter = time.Duration(n.rng.Int63n(int64(span)))
	}
	n.electionDeadline = time.Now().Add(n.cfg.ElectionTimeoutMin + jitter)
}

func (n *Node) becomeFollowerLocked(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
	}
	n.state = Follower
	n.persistLocked()
}

func (n *Node) clusterSize() int { return len(n.cfg.Peers) + 1 }

// ---- background loops ----

func (n *Node) ticker() {
	defer n.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-t.C:
		}
		n.mu.Lock()
		now := time.Now()
		switch {
		case n.state == Leader && now.Sub(n.lastHeartbeat) >= n.cfg.HeartbeatInterval:
			n.mu.Unlock()
			n.broadcastAppend()
		case n.state != Leader && now.After(n.electionDeadline):
			n.mu.Unlock()
			n.startElection()
		default:
			n.mu.Unlock()
		}
	}
}

func (n *Node) applier() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for n.lastApplied >= n.commitIndex && !n.stopped {
			n.applyCond.Wait()
		}
		if n.stopped {
			n.mu.Unlock()
			return
		}
		var batch []ApplyMsg
		for i := n.lastApplied + 1; i <= n.commitIndex; i++ {
			e := n.log[i]
			batch = append(batch, ApplyMsg{Index: e.Index, Term: e.Term, Command: e.Command})
		}
		n.lastApplied = n.commitIndex
		n.mu.Unlock()
		for _, m := range batch {
			select {
			case n.applyCh <- m:
			case <-n.stopCh:
				return
			}
		}
	}
}

// ---- leader election (§5.2) ----

func (n *Node) startElection() {
	n.mu.Lock()
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.cfg.ID
	n.leaderID = ""
	n.persistLocked()
	n.resetElectionTimerLocked()
	args := &RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.lastIndexLocked(),
		LastLogTerm:  n.lastTermLocked(),
	}
	if n.clusterSize() == 1 {
		n.becomeLeaderLocked()
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()

	votes := 1
	for _, p := range n.cfg.Peers {
		go func(peer string) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
			defer cancel()
			reply, err := n.tr.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.currentTerm {
				n.becomeFollowerLocked(reply.Term)
				return
			}
			if n.state != Candidate || n.currentTerm != args.Term || !reply.VoteGranted {
				return
			}
			votes++
			if votes*2 > n.clusterSize() {
				n.becomeLeaderLocked()
				go n.broadcastAppend()
			}
		}(p)
	}
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leaderID = n.cfg.ID
	n.nextIndex = make(map[string]uint64)
	n.matchIndex = make(map[string]uint64)
	// No-op entry so entries from previous terms can be committed (§5.4.2, §8).
	idx := n.lastIndexLocked() + 1
	n.log = append(n.log, Entry{Term: n.currentTerm, Index: idx})
	n.persistLocked()
	for _, p := range n.cfg.Peers {
		n.nextIndex[p] = idx
		n.matchIndex[p] = 0
	}
	n.matchIndex[n.cfg.ID] = idx
	n.lastHeartbeat = time.Time{}
	if n.clusterSize() == 1 {
		n.advanceCommitLocked()
	}
}

// HandleRequestVote is the RequestVote RPC receiver implementation.
func (n *Node) HandleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if args.Term < n.currentTerm {
		return &RequestVoteReply{Term: n.currentTerm}
	}
	if args.Term > n.currentTerm {
		n.becomeFollowerLocked(args.Term)
	}
	upToDate := args.LastLogTerm > n.lastTermLocked() ||
		(args.LastLogTerm == n.lastTermLocked() && args.LastLogIndex >= n.lastIndexLocked())
	granted := false
	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.persistLocked()
		n.resetElectionTimerLocked()
		granted = true
	}
	return &RequestVoteReply{Term: n.currentTerm, VoteGranted: granted}
}

// ---- log replication (§5.3) ----

func (n *Node) broadcastAppend() {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return
	}
	n.lastHeartbeat = time.Now()
	term := n.currentTerm
	n.mu.Unlock()
	for _, p := range n.cfg.Peers {
		go n.replicateTo(p, term)
	}
}

func (n *Node) replicateTo(peer string, term uint64) {
	n.mu.Lock()
	if n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}
	next := n.nextIndex[peer]
	if next < 1 {
		next = 1
	}
	prev := n.log[next-1]
	entries := append([]Entry(nil), n.log[next:]...)
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prev.Index,
		PrevLogTerm:  prev.Term,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
	defer cancel()
	reply, err := n.tr.AppendEntries(ctx, peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if reply.Term > n.currentTerm {
		n.becomeFollowerLocked(reply.Term)
		n.resetElectionTimerLocked()
		return
	}
	if n.state != Leader || n.currentTerm != args.Term {
		return
	}
	if reply.Success {
		match := args.PrevLogIndex + uint64(len(args.Entries))
		if match > n.matchIndex[peer] {
			n.matchIndex[peer] = match
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitLocked()
		return
	}
	ci := reply.ConflictIndex
	if ci < 1 {
		ci = 1
	}
	n.nextIndex[peer] = ci
}

// advanceCommitLocked commits the highest index N replicated on a majority
// whose entry is from the current term (the §5.4.2 restriction).
func (n *Node) advanceCommitLocked() {
	for N := n.lastIndexLocked(); N > n.commitIndex; N-- {
		if n.log[N].Term != n.currentTerm {
			break
		}
		count := 0
		for _, m := range n.matchIndex {
			if m >= N {
				count++
			}
		}
		if count*2 > n.clusterSize() {
			n.commitIndex = N
			n.applyCond.Broadcast()
			return
		}
	}
}

// HandleAppendEntries is the AppendEntries RPC receiver implementation.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply := &AppendEntriesReply{Term: n.currentTerm}
	if args.Term < n.currentTerm {
		return reply
	}
	if args.Term > n.currentTerm || n.state != Follower {
		n.becomeFollowerLocked(args.Term)
	}
	reply.Term = n.currentTerm
	n.leaderID = args.LeaderID
	n.resetElectionTimerLocked()

	last := n.lastIndexLocked()
	if args.PrevLogIndex > last {
		reply.ConflictIndex = last + 1
		return reply
	}
	if t := n.log[args.PrevLogIndex].Term; t != args.PrevLogTerm {
		i := args.PrevLogIndex
		for i > 1 && n.log[i-1].Term == t {
			i--
		}
		reply.ConflictIndex = i
		return reply
	}

	changed := false
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + uint64(i)
		if idx <= n.lastIndexLocked() {
			if n.log[idx].Term == e.Term {
				continue // already have it; never truncate on stale/duplicate RPCs
			}
			n.log = n.log[:idx]
		}
		n.log = append(n.log, args.Entries[i:]...)
		changed = true
		break
	}
	if changed {
		n.persistLocked()
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + uint64(len(args.Entries))
		if c := min(args.LeaderCommit, lastNew); c > n.commitIndex {
			n.commitIndex = c
			n.applyCond.Broadcast()
		}
	}
	reply.Success = true
	return reply
}
