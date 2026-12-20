package raft

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// HardState is the state Raft requires to be on stable storage before
// responding to any RPC (Figure 2: currentTerm, votedFor, log[]).
type HardState struct {
	Term     uint64  `json:"term"`
	VotedFor string  `json:"voted_for"`
	Log      []Entry `json:"log"`
}

type Storage interface {
	Save(HardState) error
	Load() (HardState, bool, error)
}

// MemoryStorage keeps state in memory; it survives a node "restart" in tests
// as long as the same Storage value is handed to the new node.
type MemoryStorage struct {
	mu    sync.Mutex
	state HardState
	ok    bool
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (m *MemoryStorage) Save(s HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = HardState{Term: s.Term, VotedFor: s.VotedFor, Log: append([]Entry(nil), s.Log...)}
	m.ok = true
	return nil
}

func (m *MemoryStorage) Load() (HardState, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return HardState{Term: m.state.Term, VotedFor: m.state.VotedFor, Log: append([]Entry(nil), m.state.Log...)}, m.ok, nil
}

// FileStorage persists state as JSON, written to a temp file, fsynced and
// atomically renamed so a crash never leaves a torn state file.
type FileStorage struct {
	path string
}

func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &FileStorage{path: filepath.Join(dir, "raft-state.json")}, nil
}

func (f *FileStorage) Save(s HardState) error {
	tmp := f.path + ".tmp"
	fh, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(fh).Encode(s); err != nil {
		fh.Close()
		return err
	}
	if err := fh.Sync(); err != nil {
		fh.Close()
		return err
	}
	if err := fh.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, f.path)
}

func (f *FileStorage) Load() (HardState, bool, error) {
	var s HardState
	data, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return s, false, nil
	}
	if err != nil {
		return s, false, err
	}
	if err := json.Unmarshal(data, &s); err != nil {
		return s, false, err
	}
	return s, true, nil
}
