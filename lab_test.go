package queue

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestFailoverFenceSnapshotAndTotalRestart(t *testing.T) {
	dir := t.TempDir()
	if err := RunDemo(dir, io.Discard); err != nil {
		t.Fatal(err)
	}
	lab, err := OpenLab(dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	leader, err := lab.Elect()
	if err != nil {
		t.Fatal(err)
	}
	r, err := lab.Request(leader, Command{ID: "after-full-restart", Op: Inspect, Job: "render-1"})
	if err != nil {
		t.Fatal(err)
	}
	if r.Code != OK || r.Job.Fence != 2 || !r.Job.Done || r.Job.Result != "rendered" {
		t.Fatalf("wrong job after reopening three nodes: %+v", r)
	}
}

func TestMinorityCannotAcceptACommand(t *testing.T) {
	lab, err := OpenLab(t.TempDir(), 4)
	if err != nil {
		t.Fatal(err)
	}
	leader, err := lab.Elect()
	if err != nil {
		t.Fatal(err)
	}
	lab.Isolate(leader, true)
	_, err = lab.Request(leader, Command{ID: "unconfirmed", Op: Submit, Job: "unconfirmed"})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("minority request: %v", err)
	}
	lab.Stop(leader)
	next, err := lab.Elect()
	if err != nil {
		t.Fatal(err)
	}
	r, err := lab.Request(next, Command{ID: "confirm-missing", Op: Inspect, Job: "unconfirmed"})
	if err != nil || r.Code != Missing {
		t.Fatalf("uncommitted command appeared in the new quorum: %+v, %v", r, err)
	}
	lab.Isolate(leader, false)
	if err := lab.Restart(leader); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		if err := lab.transportTick(); err != nil {
			t.Fatal(err)
		}
	}
	replica := lab.nodes[leader]
	if replica.applied < lab.nodes[next].applied {
		t.Fatal("isolated member did not catch up after rejoining")
	}
	if _, exists := replica.state.Jobs["unconfirmed"]; exists {
		t.Fatal("discarded minority command reappeared after reconnecting")
	}
}

func TestCommittedStateReplaysWithoutCompaction(t *testing.T) {
	dir := t.TempDir()
	lab, err := OpenLab(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	leader, err := lab.Elect()
	if err != nil {
		t.Fatal(err)
	}
	cmd := Command{ID: "append-only", Op: Submit, Job: "queued", Payload: "draft"}
	saved, err := lab.Request(leader, cmd)
	if err != nil || saved.Code != OK {
		t.Fatalf("submit: %+v, %v", saved, err)
	}
	if lab.nodes[leader].disk.Snapshot.Metadata.Index != 1 {
		t.Fatal("test requires an uncompacted committed log")
	}
	lab, err = OpenLab(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	leader, err = lab.Elect()
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := lab.Request(leader, cmd)
	if err != nil || replayed != saved {
		t.Fatalf("receipt after log replay: %+v, %v", replayed, err)
	}
}

func TestCorruptImageFailsClosed(t *testing.T) {
	dir := t.TempDir()
	if _, err := OpenLab(dir, 4); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "node-2", "raft.json")
	if err := os.WriteFile(path, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenLab(dir, 4); err == nil {
		t.Fatal("corrupt storage was accepted")
	}
}

func TestRejectsReplicaFromDifferentLab(t *testing.T) {
	dir, anotherDir := t.TempDir(), t.TempDir()
	for _, path := range []string{dir, anotherDir} {
		if _, err := OpenLab(path, 4); err != nil {
			t.Fatal(err)
		}
	}
	foreign, err := os.ReadFile(filepath.Join(anotherDir, "node-2", "raft.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "node-2", "raft.json"), foreign, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenLab(dir, 4); err == nil {
		t.Fatal("accepted a replica checkpoint from another lab")
	}
}

func TestFailedDiskWriteDoesNotAcceptOrReplicate(t *testing.T) {
	dir := t.TempDir()
	lab, err := OpenLab(dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	leader, err := lab.Elect()
	if err != nil {
		t.Fatal(err)
	}
	nodeDir := filepath.Dir(lab.nodePath(leader))
	if err := os.Rename(nodeDir, nodeDir+"-withheld"); err != nil {
		t.Fatal(err)
	}
	if _, err := lab.Request(leader, Command{ID: "fail-write", Op: Submit, Job: "inaccessible"}); err == nil {
		t.Fatal("leader accepted a proposal without writable durable storage")
	}
	for id, n := range lab.nodes {
		if _, present := n.state.Jobs["inaccessible"]; present {
			t.Fatalf("node %d applied a command whose durable write failed", id)
		}
	}
	if err := os.Rename(nodeDir+"-withheld", nodeDir); err != nil {
		t.Fatal(err)
	}
	lab, err = OpenLab(dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	leader, err = lab.Elect()
	if err != nil {
		t.Fatal(err)
	}
	r, err := lab.Request(leader, Command{ID: "inspect-write", Op: Inspect, Job: "inaccessible"})
	if err != nil || r.Code != Missing {
		t.Fatalf("failed command survived reopening the durable log: %+v, %v", r, err)
	}
}
