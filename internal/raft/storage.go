package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type entry struct {
	Term    uint64 `json:"term"`
	Command string `json:"command"`
}

type diskState struct {
	Term        uint64  `json:"currentTerm"`
	VotedFor    string  `json:"votedFor"`
	Log         []entry `json:"log"`
	CommitIndex uint64  `json:"commitIndex"`
}

type storage struct {
	dir string
}

func (s storage) load() (diskState, error) {
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return diskState{}, err
	}
	data, err := os.ReadFile(filepath.Join(s.dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return diskState{}, nil
	}
	if err != nil {
		return diskState{}, err
	}

	var state diskState
	if err := json.Unmarshal(data, &state); err != nil {
		return diskState{}, fmt.Errorf("decode state: %w", err)
	}
	if state.CommitIndex > uint64(len(state.Log)) {
		return diskState{}, errors.New("commit index exceeds log length")
	}
	var previousTerm uint64
	for _, item := range state.Log {
		if item.Term == 0 || item.Term < previousTerm || item.Term > state.Term {
			return diskState{}, fmt.Errorf("invalid log term %d", item.Term)
		}
		previousTerm = item.Term
	}
	return state, nil
}

func (s storage) save(state diskState) error {
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()

	file, err := os.CreateTemp(s.dir, "state-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())

	if err := json.NewEncoder(file).Encode(state); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(s.dir, "state.json")); err != nil {
		return err
	}
	return dir.Sync()
}
