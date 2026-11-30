package queue

import (
	"errors"
	"fmt"
	"io"
	"os"
)

// RunDemo verifies the entire local failure scenario in a fresh directory.
func RunDemo(dir string, out io.Writer) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	if len(entries) != 0 {
		return errors.New("demo requires an empty directory")
	}
	lab, err := OpenLab(dir, 4)
	if err != nil {
		return err
	}
	first, err := lab.Elect()
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "leader elected: node %d, three replicas\n", first)

	leader := first
	request := func(command Command, expected Code) (Result, error) {
		result, err := lab.Request(leader, command)
		if err != nil {
			return result, fmt.Errorf("%s on node %d: %w", command.ID, leader, err)
		}
		if result.Code != expected {
			return result, fmt.Errorf("%s: expected %q, got %q", command.ID, expected, result.Code)
		}
		return result, nil
	}
	if _, err := request(Command{ID: "submit-1", Op: Submit, Job: "render-1", Payload: "render demo"}, OK); err != nil {
		return err
	}
	firstClaim, err := request(Command{ID: "claim-1", Op: Claim, Worker: "worker-a", TTL: 2}, OK)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "committed render-1; worker-a holds fence %d until logical tick %d\n",
		firstClaim.Job.Fence, firstClaim.Job.LeaseUntil)

	oldSnapshot := lab.nodes[first].disk.Snapshot.Metadata.Index
	lab.Stop(first)
	leader, err = lab.Elect()
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "stopped node %d; surviving quorum elected node %d\n", first, leader)

	for _, id := range []string{"tick-1", "tick-2"} {
		if _, err := request(Command{ID: id, Op: Advance}, OK); err != nil {
			return err
		}
	}
	second, err := request(Command{ID: "claim-2", Op: Claim, Worker: "worker-b", TTL: 3}, OK)
	if err != nil {
		return err
	}
	if second.Job.ID != firstClaim.Job.ID || second.Job.Fence <= firstClaim.Job.Fence {
		return errors.New("replacement claim did not fence the earlier worker")
	}
	fmt.Fprintf(out, "lease expired at tick %d; worker-b reclaimed render-1 with fence %d\n", second.Clock, second.Job.Fence)

	stale := Command{ID: "ack-old", Op: Ack, Job: "render-1", Worker: "worker-a", Fence: firstClaim.Job.Fence}
	if _, err := request(stale, StaleLease); err != nil {
		return err
	}
	fmt.Fprintln(out, "old acknowledgment rejected: stale_lease")
	ack := Command{ID: "ack-new", Op: Ack, Job: "render-1", Worker: "worker-b", Fence: second.Job.Fence, Payload: "rendered"}
	result, err := request(ack, OK)
	if err != nil {
		return err
	}
	if reply, err := request(ack, OK); err != nil || reply != result {
		return fmt.Errorf("receipt changed on replay: got %+v, error %v", reply, err)
	}
	applied := lab.nodes[leader].applied
	fmt.Fprintf(out, "committed result %q and replayed the original receipt\n", result.Job.Result)

	for i := 1; i <= 4 && lab.nodes[leader].disk.Snapshot.Metadata.Index < applied; i++ {
		if _, err := request(Command{ID: fmt.Sprintf("checkpoint-%d", i), Op: Inspect, Job: "render-1"}, OK); err != nil {
			return err
		}
	}
	wanted := lab.nodes[leader].disk.Snapshot.Metadata.Index
	if wanted < applied {
		return errors.New("majority did not checkpoint the result")
	}
	if err := lab.Restart(first); err != nil {
		return err
	}
	for range 30 {
		if err := lab.transportTick(); err != nil {
			return err
		}
		n := lab.nodes[first]
		index := n.installedSnapshot
		if index >= wanted && n.state.Jobs["render-1"] == result.Job {
			fmt.Fprintf(out, "node %d restored: durable snapshot advanced from index %d to %d\n", first, oldSnapshot, index)
			return nil
		}
	}
	return errors.New("restored replica did not catch up from a snapshot")
}
