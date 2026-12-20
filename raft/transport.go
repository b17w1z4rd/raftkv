package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

var ErrUnreachable = errors.New("raft: peer unreachable")

// Network is an in-memory network for tests. It can partition nodes and
// drop a configurable fraction of messages to exercise failure handling.
type Network struct {
	mu       sync.RWMutex
	nodes    map[string]*Node
	down     map[string]bool
	dropRate float64
	rng      *rand.Rand
}

func NewNetwork() *Network {
	return &Network{nodes: map[string]*Node{}, down: map[string]bool{}, rng: rand.New(rand.NewSource(1))}
}

func (nw *Network) Register(n *Node)                { nw.mu.Lock(); nw.nodes[n.ID()] = n; nw.mu.Unlock() }
func (nw *Network) Disconnect(id string)            { nw.mu.Lock(); nw.down[id] = true; nw.mu.Unlock() }
func (nw *Network) Connect(id string)               { nw.mu.Lock(); delete(nw.down, id); nw.mu.Unlock() }
func (nw *Network) SetDropRate(r float64)           { nw.mu.Lock(); nw.dropRate = r; nw.mu.Unlock() }
func (nw *Network) Transport(from string) Transport { return &memTransport{nw: nw, from: from} }

func (nw *Network) route(from, to string) (*Node, error) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	if nw.down[from] || nw.down[to] {
		return nil, ErrUnreachable
	}
	if nw.dropRate > 0 && nw.rng.Float64() < nw.dropRate {
		return nil, ErrUnreachable
	}
	n, ok := nw.nodes[to]
	if !ok {
		return nil, ErrUnreachable
	}
	return n, nil
}

type memTransport struct {
	nw   *Network
	from string
}

func (t *memTransport) RequestVote(ctx context.Context, peer string, a *RequestVoteArgs) (*RequestVoteReply, error) {
	n, err := t.nw.route(t.from, peer)
	if err != nil {
		return nil, err
	}
	r := n.HandleRequestVote(a)
	if _, err := t.nw.route(peer, t.from); err != nil { // reply path can be cut too
		return nil, err
	}
	return r, nil
}

func (t *memTransport) AppendEntries(ctx context.Context, peer string, a *AppendEntriesArgs) (*AppendEntriesReply, error) {
	n, err := t.nw.route(t.from, peer)
	if err != nil {
		return nil, err
	}
	r := n.HandleAppendEntries(a)
	if _, err := t.nw.route(peer, t.from); err != nil {
		return nil, err
	}
	return r, nil
}

// HTTPTransport sends RPCs as JSON over HTTP. Peer IDs are host:port.
type HTTPTransport struct {
	Client *http.Client
}

func NewHTTPTransport() *HTTPTransport {
	return &HTTPTransport{Client: &http.Client{Timeout: 500 * time.Millisecond}}
}

func (h *HTTPTransport) call(ctx context.Context, peer, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+peer+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("raft: %s%s: %s", peer, path, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (h *HTTPTransport) RequestVote(ctx context.Context, peer string, a *RequestVoteArgs) (*RequestVoteReply, error) {
	var r RequestVoteReply
	return &r, h.call(ctx, peer, "/raft/vote", a, &r)
}

func (h *HTTPTransport) AppendEntries(ctx context.Context, peer string, a *AppendEntriesArgs) (*AppendEntriesReply, error) {
	var r AppendEntriesReply
	return &r, h.call(ctx, peer, "/raft/append", a, &r)
}

// RegisterHTTP mounts the RPC receiver endpoints for n on mux.
func RegisterHTTP(mux *http.ServeMux, n *Node) {
	mux.HandleFunc("POST /raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var a RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(n.HandleRequestVote(&a))
	})
	mux.HandleFunc("POST /raft/append", func(w http.ResponseWriter, r *http.Request) {
		var a AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(n.HandleAppendEntries(&a))
	})
}
