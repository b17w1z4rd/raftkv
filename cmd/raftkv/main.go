// Command raftkv runs one member of a replicated key-value cluster.
//
//	raftkv -id 127.0.0.1:7001 -peers 127.0.0.1:7002,127.0.0.1:7003 -data ./n1
//
// HTTP API (served on the same address as Raft RPCs):
//
//	GET    /kv/{key}         linearizable read
//	PUT    /kv/{key}         body = value
//	DELETE /kv/{key}
//	GET    /status           term, role, leader
//
// Requests sent to a follower are redirected (307) to the current leader.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/b17w1z4rd/raftkv/kv"
	"github.com/b17w1z4rd/raftkv/raft"
)

func main() {
	id := flag.String("id", "127.0.0.1:7001", "this node's host:port (also its listen address)")
	peers := flag.String("peers", "", "comma-separated host:port of the other members")
	dataDir := flag.String("data", "", "directory for persistent state (empty = in-memory)")
	flag.Parse()

	var peerList []string
	for _, p := range strings.Split(*peers, ",") {
		if p = strings.TrimSpace(p); p != "" {
			peerList = append(peerList, p)
		}
	}
	cfg := raft.Config{ID: *id, Peers: peerList}
	if *dataDir != "" {
		st, err := raft.NewFileStorage(*dataDir)
		if err != nil {
			log.Fatal(err)
		}
		cfg.Storage = st
	}
	node, err := raft.NewNode(cfg, raft.NewHTTPTransport())
	if err != nil {
		log.Fatal(err)
	}
	store := kv.New(node)

	mux := http.NewServeMux()
	raft.RegisterHTTP(mux, node)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		term, st, leader := node.Status()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": *id, "term": term, "state": st.String(), "leader": leader, "commit_index": node.CommitIndex(),
		})
	})
	mux.HandleFunc("/kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		op := kv.Op{Key: key, ClientID: r.Header.Get("X-Client-ID")}
		if s := r.Header.Get("X-Seq"); s != "" {
			_ = json.Unmarshal([]byte(s), &op.Seq)
		}
		switch r.Method {
		case http.MethodGet:
			op.Kind = "get"
		case http.MethodPut:
			b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			op.Kind, op.Value = "put", string(b)
		case http.MethodDelete:
			op.Kind = "delete"
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		res, err := store.Do(ctx, op)
		if errors.Is(err, raft.ErrNotLeader) {
			if _, _, leader := node.Status(); leader != "" {
				http.Redirect(w, r, "http://"+leader+r.URL.Path, http.StatusTemporaryRedirect)
				return
			}
			http.Error(w, "no leader elected", http.StatusServiceUnavailable)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if op.Kind == "get" && !res.Found {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, res.Value)
	})

	node.Start()
	log.Printf("raftkv %s listening (peers=%v)", *id, peerList)
	log.Fatal(http.ListenAndServe(*id, mux))
}
