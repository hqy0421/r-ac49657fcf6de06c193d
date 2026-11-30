package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/glebziz/fs_db"
	"github.com/glebziz/fs_db/internal/db/badger"
	"github.com/glebziz/fs_db/internal/model"
)

const (
	stateVersion = 1
)

var stateKey = []byte("migration/state/v1")

// migrationState is the durable cursor. It is written in the same Badger
// transaction as the batch it describes, so the watermark never runs ahead of
// the data it accounts for.
type migrationState struct {
	Version       int    `json:"version"`
	Source        string `json:"source"`
	Policy        string `json:"policy"`
	FilesDone     int64  `json:"filesDone"`
	FilesTotal    int64  `json:"filesTotal"`
	ContentsDone  int64  `json:"contentsDone"`
	ContentsTotal int64  `json:"contentsTotal"`
	MaxSeq        uint64 `json:"maxSeq"`
	Completed     bool   `json:"completed"`
}

func loadState(ctx context.Context, p badger.Provider) (migrationState, bool, error) {
	data, err := p.DB(ctx).Get(stateKey)
	if errors.Is(err, fs_db.ErrNotFound) {
		return migrationState{}, false, nil
	} else if err != nil {
		return migrationState{}, false, fmt.Errorf("get migration state: %w", err)
	}

	var state migrationState
	err = json.Unmarshal(data, &state)
	if err != nil {
		return migrationState{}, false, fmt.Errorf("unmarshal migration state: %w", err)
	}

	if state.Version != stateVersion {
		return migrationState{}, false, fmt.Errorf(
			"%w %d", errUnsupportedStateVersion, state.Version)
	}

	return state, true, nil
}

func saveState(ctx context.Context, p badger.Provider, state migrationState) error {
	state.Version = stateVersion

	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal migration state: %w", err)
	}

	err = p.DB(ctx).Set(stateKey, data)
	if err != nil {
		return fmt.Errorf("set migration state: %w", err)
	}

	return nil
}

// targetSnapshot is the set of records already present in the Badger target.
type targetSnapshot struct {
	files   map[string]model.File
	content map[string]string
	maxSeq  uint64
}

func loadTargetSnapshot(ctx context.Context, t *target) (targetSnapshot, error) {
	files, err := t.fRepo.GetAll(ctx)
	if err != nil {
		return targetSnapshot{}, fmt.Errorf("load target files: %w", err)
	}

	contentFiles, err := t.cfRepo.GetAll(ctx)
	if err != nil {
		return targetSnapshot{}, fmt.Errorf("load target content files: %w", err)
	}

	snap := targetSnapshot{
		files:   make(map[string]model.File, len(files)),
		content: make(map[string]string, len(contentFiles)),
	}

	for _, f := range files {
		snap.files[f.Key] = f
		if uint64(f.Seq) > snap.maxSeq {
			snap.maxSeq = uint64(f.Seq)
		}
	}

	for _, cf := range contentFiles {
		snap.content[cf.Id] = cf.Parent
	}

	return snap, nil
}
