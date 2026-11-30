package queue

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

var (
	ErrNotLeader   = errors.New("node is not the leader")
	ErrUnavailable = errors.New("no committed reply; retry the same command ID")
)

// Lab drives three independent Raft replicas through a bounded in-process transport.
// A lab and its directory have one owner. Calls are serial.
type Lab struct {
	dir          string
	clusterID    string
	snapshotRate uint64
	nodes        map[uint64]*node
	isolated     map[uint64]bool
	packets      []raftpb.Message
	failed       error
}

func OpenLab(dir string, snapshotRate uint64) (*Lab, error) {
	if snapshotRate < 2 {
		return nil, errors.New("snapshot interval must be at least two committed entries")
	}
	l := &Lab{
		dir: dir, snapshotRate: snapshotRate,
		nodes: make(map[uint64]*node), isolated: make(map[uint64]bool),
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		if err := l.initialize(); err != nil {
			return nil, err
		}
	}
	for _, id := range voters {
		n, err := openNode(id, l.nodePath(id), snapshotRate)
		if err != nil {
			return nil, fmt.Errorf("open node %d: %w", id, err)
		}
		if l.clusterID == "" {
			l.clusterID = n.disk.ClusterID
		}
		if n.disk.ClusterID != l.clusterID {
			return nil, fmt.Errorf("node %d belongs to another lab", id)
		}
		l.nodes[id] = n
	}
	return l, l.drain()
}

func (l *Lab) initialize() error {
	clusterID, err := newIdentifier()
	if err != nil {
		return err
	}
	l.clusterID = clusterID
	for _, id := range voters {
		path := l.nodePath(id)
		if err := os.Mkdir(filepath.Dir(path), 0700); err != nil {
			return err
		}
		image, err := initialImage(l.clusterID, id)
		if err != nil {
			return err
		}
		if err := writeImage(path, image); err != nil {
			return err
		}
	}
	return syncDirectory(l.dir)
}

func (l *Lab) nodePath(id uint64) string {
	return filepath.Join(l.dir, fmt.Sprintf("node-%d", id), "raft.json")
}

func (l *Lab) Stop(id uint64) {
	delete(l.nodes, id)
}

func (l *Lab) Restart(id uint64) error {
	if id < 1 || id > 3 {
		return fmt.Errorf("unknown node %d", id)
	}
	if _, live := l.nodes[id]; live {
		return fmt.Errorf("node %d is already running", id)
	}
	n, err := openNode(id, l.nodePath(id), l.snapshotRate)
	if err != nil {
		return err
	}
	if n.disk.ClusterID != l.clusterID {
		return fmt.Errorf("node %d belongs to another lab", id)
	}
	l.nodes[id] = n
	return l.drain()
}

// Isolate drops packets in both directions for a node.
func (l *Lab) Isolate(id uint64, isolated bool) {
	l.isolated[id] = isolated
}

func (l *Lab) Elect() (uint64, error) {
	for range 100 {
		for _, id := range voters {
			if n := l.nodes[id]; n != nil && !l.isolated[id] && n.raft.BasicStatus().RaftState == raft.StateLeader {
				return id, nil
			}
		}
		if err := l.transportTick(); err != nil {
			return 0, err
		}
	}
	return 0, ErrUnavailable
}

func (l *Lab) transportTick() error {
	for _, id := range voters {
		if n := l.nodes[id]; n != nil {
			n.raft.Tick()
		}
	}
	return l.drain()
}

// Request submits a command to a specific replica and waits for its own commit.
// A missing reply leaves the outcome unknown; a caller should retry the same ID.
func (l *Lab) Request(id uint64, command Command) (Result, error) {
	if l.failed != nil {
		return Result{}, l.failed
	}
	n := l.nodes[id]
	if n == nil || n.raft.BasicStatus().RaftState != raft.StateLeader {
		return Result{}, ErrNotLeader
	}
	nonce, err := newIdentifier()
	if err != nil {
		return Result{}, err
	}
	n.waitingFor = nonce
	defer func() { n.waitingFor, n.reply = "", nil }()
	data, err := json.Marshal(envelope{Nonce: n.waitingFor, Command: command})
	if err != nil {
		return Result{}, err
	}
	if len(data) > 10<<10 {
		return Result{}, errors.New("command exceeds transport limit")
	}
	if err := n.raft.Propose(data); err != nil {
		return Result{}, err
	}
	if err := l.drain(); err != nil {
		return Result{}, err
	}
	if n.reply == nil {
		return Result{}, ErrUnavailable
	}
	return *n.reply, nil
}

func (l *Lab) drain() (err error) {
	if l.failed != nil {
		return l.failed
	}
	defer func() {
		if err != nil {
			l.failed = err
		}
	}()
	for range 10000 {
		progress := false
		for _, id := range voters {
			if n := l.nodes[id]; n != nil && n.raft.HasReady() {
				if err := l.collect(n); err != nil {
					return err
				}
				progress = true
			}
		}
		if len(l.packets) > 0 {
			msg := l.packets[0]
			l.packets = l.packets[1:]
			if err := l.deliver(msg); err != nil {
				return err
			}
			progress = true
		}
		if !progress {
			l.packets = nil
			return nil
		}
	}
	return errors.New("Raft transport exceeded its work budget")
}

func (l *Lab) collect(n *node) error {
	messages, err := n.ready()
	if err != nil {
		return fmt.Errorf("node %d cannot process Raft effects: %w", n.id, err)
	}
	if len(l.packets)+len(messages) > 4096 {
		return errors.New("Raft transport queue overflow")
	}
	l.packets = append(l.packets, messages...)
	return nil
}

func (l *Lab) deliver(msg raftpb.Message) error {
	src, dst := l.nodes[msg.From], l.nodes[msg.To]
	if src == nil {
		return nil
	}
	if dst == nil || l.isolated[msg.From] || l.isolated[msg.To] {
		if msg.Type == raftpb.MsgSnap {
			src.raft.ReportSnapshot(msg.To, raft.SnapshotFailure)
		}
		src.raft.ReportUnreachable(msg.To)
		return nil
	}
	if err := dst.raft.Step(msg); err != nil {
		return fmt.Errorf("deliver Raft packet from %d to %d: %w", msg.From, msg.To, err)
	}
	if msg.Type == raftpb.MsgSnap {
		if dst.raft.HasReady() {
			if err := l.collect(dst); err != nil {
				return err
			}
		}
		src.raft.ReportSnapshot(msg.To, raft.SnapshotFinish)
	}
	return nil
}

func newIdentifier() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes[:]), nil
}
