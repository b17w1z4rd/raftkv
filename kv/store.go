// Package kv is a linearizable key-value state machine replicated with Raft.
// Every operation, reads included, goes through the log, and per-client
// sequence numbers make retried writes idempotent (exactly-once semantics).
package kv

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/b17w1z4rd/raftkv/raft"
)

var ErrLostLeadership = errors.New("kv: leadership lost before command committed")

type Op struct {
	Kind     string `json:"kind"` // get | put | delete | cas
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	Expected string `json:"expected,omitempty"`
	ClientID string `json:"client_id,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

type Result struct {
	Value string `json:"value"`
	Found bool   `json:"found"`
	OK    bool   `json:"ok"`
}

type applied struct {
	term uint64
	res  Result
}

type Store struct {
	node *raft.Node

	mu        sync.Mutex
	data      map[string]string
	lastSeq   map[string]uint64 // dedup table: client -> highest applied seq
	lastRes   map[string]Result
	waiters   map[uint64]chan applied
	appliedIx uint64
}

func New(node *raft.Node) *Store {
	s := &Store{
		node:    node,
		data:    map[string]string{},
		lastSeq: map[string]uint64{},
		lastRes: map[string]Result{},
		waiters: map[uint64]chan applied{},
	}
	go s.run()
	return s
}

func (s *Store) run() {
	for msg := range s.node.ApplyCh() {
		var res Result
		if msg.Command != nil {
			var op Op
			if err := json.Unmarshal(msg.Command, &op); err == nil {
				res = s.apply(op)
			}
		}
		s.mu.Lock()
		s.appliedIx = msg.Index
		if ch, ok := s.waiters[msg.Index]; ok {
			ch <- applied{term: msg.Term, res: res}
			delete(s.waiters, msg.Index)
		}
		s.mu.Unlock()
	}
}

func (s *Store) apply(op Op) Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	if op.ClientID != "" && op.Kind != "get" {
		if op.Seq <= s.lastSeq[op.ClientID] {
			return s.lastRes[op.ClientID]
		}
	}
	var r Result
	switch op.Kind {
	case "get":
		r.Value, r.Found = s.data[op.Key]
		r.OK = true
	case "put":
		s.data[op.Key] = op.Value
		r.OK = true
	case "delete":
		_, r.Found = s.data[op.Key]
		delete(s.data, op.Key)
		r.OK = true
	case "cas":
		cur, ok := s.data[op.Key]
		if (op.Expected == "" && !ok) || (ok && cur == op.Expected) {
			s.data[op.Key] = op.Value
			r.OK = true
		}
		r.Value, r.Found = cur, ok
	}
	if op.ClientID != "" && op.Kind != "get" {
		s.lastSeq[op.ClientID] = op.Seq
		s.lastRes[op.ClientID] = r
	}
	return r
}

// Do submits op through Raft and blocks until it is applied.
func (s *Store) Do(ctx context.Context, op Op) (Result, error) {
	cmd, _ := json.Marshal(op)
	ch := make(chan applied, 1)
	idx, term, err := s.node.Propose(cmd)
	if err != nil {
		return Result{}, err
	}
	s.mu.Lock()
	if s.appliedIx >= idx { // applied before we registered: can't tell result
		s.mu.Unlock()
		return Result{}, ErrLostLeadership
	}
	s.waiters[idx] = ch
	s.mu.Unlock()
	select {
	case a := <-ch:
		if a.term != term {
			return Result{}, ErrLostLeadership
		}
		return a.res, nil
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.waiters, idx)
		s.mu.Unlock()
		return Result{}, ctx.Err()
	}
}

// Snapshot returns a copy of the current state (for tests/debugging).
func (s *Store) Snapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}
