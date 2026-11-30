package queue

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

var voters = []uint64{1, 2, 3}

// diskImage is an atomic image of the Raft log, hard state and last applied snapshot.
type diskImage struct {
	Format    int
	ClusterID string
	NodeID    uint64
	Hard      raftpb.HardState
	Snapshot  raftpb.Snapshot
	Entries   []raftpb.Entry
}

func initialImage(clusterID string, id uint64) (diskImage, error) {
	data, err := json.Marshal(newMachine())
	return diskImage{
		Format:    1,
		ClusterID: clusterID,
		NodeID:    id,
		Hard:      raftpb.HardState{Term: 1, Commit: 1},
		Snapshot: raftpb.Snapshot{
			Data: data,
			Metadata: raftpb.SnapshotMetadata{
				Index: 1, Term: 1, ConfState: raftpb.ConfState{Voters: voters},
			},
		},
	}, err
}

func readImage(path string, id uint64) (diskImage, error) {
	var image diskImage
	data, err := os.ReadFile(path)
	if err != nil {
		return image, err
	}
	if err := json.Unmarshal(data, &image); err != nil {
		return image, fmt.Errorf("decode %s: %w", path, err)
	}
	meta := image.Snapshot.Metadata
	last := meta.Index + uint64(len(image.Entries))
	if image.Format != 1 || len(image.ClusterID) != 32 || image.NodeID != id || meta.Index == 0 || meta.Term == 0 ||
		!slices.Equal(meta.ConfState.Voters, voters) || image.Hard.Commit < meta.Index ||
		image.Hard.Commit > last || image.Hard.Term < meta.Term {
		return image, fmt.Errorf("invalid Raft checkpoint in %s", path)
	}
	for idx, entry := range image.Entries {
		if entry.Index != meta.Index+uint64(idx)+1 || entry.Term == 0 {
			return image, fmt.Errorf("invalid Raft log in %s", path)
		}
	}
	return image, nil
}

func appendEntries(image diskImage, entries []raftpb.Entry) (diskImage, error) {
	for len(entries) != 0 && entries[0].Index <= image.Snapshot.Metadata.Index {
		entries = entries[1:]
	}
	if len(entries) == 0 {
		return image, nil
	}
	offset := entries[0].Index - image.Snapshot.Metadata.Index - 1
	if offset > uint64(len(image.Entries)) {
		return image, errors.New("gap in durable Raft log")
	}
	for index, entry := range entries {
		if entry.Index != entries[0].Index+uint64(index) {
			return image, errors.New("non-contiguous durable Raft entries")
		}
	}
	image.Entries = append(slices.Clone(image.Entries[:offset]), entries...)
	return image, nil
}

func writeImage(path string, image diskImage) error {
	directory := filepath.Dir(path)
	temp, err := os.CreateTemp(directory, ".raft-")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	writeErr := json.NewEncoder(temp).Encode(image)
	if writeErr == nil {
		writeErr = temp.Sync()
	}
	if err := errors.Join(writeErr, temp.Close()); err != nil {
		return err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return err
	}
	return syncDirectory(directory)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (image diskImage) memoryStorage() (*raft.MemoryStorage, error) {
	memory := raft.NewMemoryStorage()
	if err := memory.ApplySnapshot(image.Snapshot); err != nil {
		return nil, err
	}
	if err := memory.SetHardState(image.Hard); err != nil {
		return nil, err
	}
	return memory, memory.Append(image.Entries)
}
