package queue

import "testing"

func TestLeaseFencingAndRequestReplay(t *testing.T) {
	m := newMachine()
	submit := Command{ID: "submit", Op: Submit, Job: "job-1", Payload: "render frame"}
	if r := m.apply(submit); r.Code != OK {
		t.Fatalf("submit: %+v", r)
	}
	claim := Command{ID: "claim-1", Op: Claim, Worker: "first", TTL: 2}
	first := m.apply(claim)
	if first.Code != OK || first.Job.Fence != 1 || first.Job.LeaseUntil != 2 {
		t.Fatalf("first claim: %+v", first)
	}
	if r := m.apply(claim); r != first {
		t.Fatalf("replayed claim changed its receipt: %+v", r)
	}
	for _, id := range []string{"tick-1", "tick-2"} {
		if r := m.apply(Command{ID: id, Op: Advance}); r.Code != OK {
			t.Fatalf("advance: %+v", r)
		}
	}
	stale := Command{ID: "ack-1", Op: Ack, Job: "job-1", Worker: "first", Fence: 1}
	if r := m.apply(stale); r.Code != StaleLease {
		t.Fatalf("expired worker acknowledged a job: %+v", r)
	}
	second := m.apply(Command{ID: "claim-2", Op: Claim, Worker: "next", TTL: 3})
	if second.Code != OK || second.Job.Fence != 2 || second.Job.LeaseUntil != 5 {
		t.Fatalf("replacement claim: %+v", second)
	}
	if r := m.apply(Command{ID: "bad-ack", Op: Ack, Job: "job-1", Worker: "first", Fence: 2}); r.Code != StaleLease {
		t.Fatalf("fence without ownership was accepted: %+v", r)
	}
	ack := Command{ID: "ack-2", Op: Ack, Job: "job-1", Worker: "next", Fence: 2, Payload: "rendered"}
	done := m.apply(ack)
	if done.Code != OK || !done.Job.Done || done.Job.Result != "rendered" {
		t.Fatalf("ack: %+v", done)
	}
	if r := m.apply(ack); r != done {
		t.Fatalf("replayed ack changed receipt: %+v", r)
	}
	if r := m.apply(Command{ID: "ack-2", Op: Advance}); r.Code != Conflict {
		t.Fatalf("same ID accepted for a different command: %+v", r)
	}
	if r := m.apply(Command{ID: "claim-3", Op: Claim, Worker: "next", TTL: 1}); r.Code != Empty {
		t.Fatalf("a completed job was claimable: %+v", r)
	}
}

func TestFIFOSkipsLeasedJobs(t *testing.T) {
	m := newMachine()
	m.apply(Command{ID: "a", Op: Submit, Job: "first"})
	m.apply(Command{ID: "b", Op: Submit, Job: "second"})
	if r := m.apply(Command{ID: "c", Op: Claim, Worker: "one", TTL: 1}); r.Job.ID != "first" {
		t.Fatalf("first lease: %+v", r)
	}
	if r := m.apply(Command{ID: "d", Op: Claim, Worker: "two", TTL: 1}); r.Job.ID != "second" {
		t.Fatalf("second lease: %+v", r)
	}
	if r := m.apply(Command{ID: "e", Op: Claim, Worker: "two", TTL: 1}); r.Code != Empty {
		t.Fatalf("expected an empty queue, got %+v", r)
	}
}
