package queue

import (
	"encoding/json"
	"fmt"
	"io"
	"log"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

type envelope struct {
	Nonce   string
	Command Command
}

type node struct {
	id                uint64
	path              string
	disk              diskImage
	memory            *raft.MemoryStorage
	raft              *raft.RawNode
	state             machine
	applied           uint64
	snapshotRate      uint64
	installedSnapshot uint64
	waitingFor        string
	reply             *Result
}

func openNode(id uint64, path string, snapshotRate uint64) (*node, error) {
	disk, err := readImage(path, id)
	if err != nil {
		return nil, err
	}
	state, err := readSnapshot(disk.Snapshot)
	if err != nil {
		return nil, err
	}
	memory, err := disk.memoryStorage()
	if err != nil {
		return nil, err
	}

	raw, err := raft.NewRawNode(&raft.Config{
		ID: id, Storage: memory, Applied: disk.Snapshot.Metadata.Index,
		ElectionTick: 10, HeartbeatTick: 1, PreVote: true, CheckQuorum: true,
		MaxSizePerMsg: 64 << 10, MaxInflightMsgs: 16, MaxUncommittedEntriesSize: 1 << 20,
		Logger: &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	})
	if err != nil {
		return nil, err
	}
	return &node{
		id: id, path: path, disk: disk, memory: memory, raft: raw,
		state: state, applied: disk.Snapshot.Metadata.Index, snapshotRate: snapshotRate,
	}, nil
}

func readSnapshot(snapshot raftpb.Snapshot) (machine, error) {
	var state machine
	if err := json.Unmarshal(snapshot.Data, &state); err != nil {
		return state, fmt.Errorf("decode queue snapshot: %w", err)
	}
	if state.Jobs == nil || state.Receipts == nil {
		return state, fmt.Errorf("invalid queue snapshot at index %d", snapshot.Metadata.Index)
	}
	return state, nil
}

func (n *node) ready() ([]raftpb.Message, error) {
	batch := n.raft.Ready()
	image := n.disk
	haveSnapshot := !raft.IsEmptySnap(batch.Snapshot)
	haveHardState := !raft.IsEmptyHardState(batch.HardState)
	var snapshotState machine
	var err error

	if haveSnapshot {
		snapshotState, err = readSnapshot(batch.Snapshot)
		if err != nil {
			return nil, err
		}
		image.Snapshot = batch.Snapshot
		image.Entries = nil
	}
	if haveHardState {
		image.Hard = batch.HardState
	}
	image, err = appendEntries(image, batch.Entries)
	if err != nil {
		return nil, err
	}
	if haveSnapshot || haveHardState || len(batch.Entries) != 0 {
		if err := writeImage(n.path, image); err != nil {
			return nil, err
		}
		n.disk = image
	}
	if haveSnapshot {
		if err := n.memory.ApplySnapshot(batch.Snapshot); err != nil {
			return nil, err
		}
		n.state = snapshotState
		n.applied = batch.Snapshot.Metadata.Index
		n.installedSnapshot = n.applied
	}
	if haveHardState {
		if err := n.memory.SetHardState(batch.HardState); err != nil {
			return nil, err
		}
	}
	if err := n.memory.Append(batch.Entries); err != nil {
		return nil, err
	}
	for _, entry := range batch.CommittedEntries {
		if err := n.apply(entry); err != nil {
			return nil, err
		}
	}
	n.raft.Advance(batch)
	if n.applied-n.disk.Snapshot.Metadata.Index >= n.snapshotRate {
		if err := n.checkpoint(); err != nil {
			return nil, err
		}
	}
	return batch.Messages, nil
}

func (n *node) apply(entry raftpb.Entry) error {
	if entry.Index != n.applied+1 || entry.Type != raftpb.EntryNormal {
		return fmt.Errorf("unexpected committed entry at index %d", entry.Index)
	}
	if len(entry.Data) > 0 {
		var request envelope
		if err := json.Unmarshal(entry.Data, &request); err != nil {
			return fmt.Errorf("decode committed command: %w", err)
		}
		result := n.state.apply(request.Command)
		if request.Nonce == n.waitingFor {
			n.reply = &result
		}
	}
	n.applied = entry.Index
	return nil
}

func (n *node) checkpoint() error {
	data, err := json.Marshal(n.state)
	if err != nil {
		return err
	}
	term, err := n.memory.Term(n.applied)
	if err != nil {
		return err
	}
	image := n.disk
	trim := n.applied - image.Snapshot.Metadata.Index
	image.Snapshot = raftpb.Snapshot{
		Data: data,
		Metadata: raftpb.SnapshotMetadata{
			Index: n.applied, Term: term, ConfState: raftpb.ConfState{Voters: voters},
		},
	}
	image.Entries = image.Entries[trim:]
	if err := writeImage(n.path, image); err != nil {
		return err
	}
	n.disk = image
	if _, err := n.memory.CreateSnapshot(n.applied, &image.Snapshot.Metadata.ConfState, data); err != nil {
		return err
	}
	return n.memory.Compact(n.applied)
}
