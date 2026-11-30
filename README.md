# Durable Queue

A three replica Go job queue that uses [etcd/raft](https://github.com/etcd-io/raft/tree/v3.6.0) to commit jobs, leases and results. The demo stops the leader after it accepts a job. A new leader continues on quorum, rejects an expired worker and sends the restored replica a snapshot.

## Run the demo

Use Go 1.23 or later and a writable local filesystem. Run from this directory.

```sh
go run ./cmd/durableq demo
```

A successful run reports an accepted job and fence 1, a new leader, a reclaimed lease with fence 2, a rejected stale acknowledgment, the committed result and the original leader's restored snapshot index. Node IDs may vary with Raft elections. The state transitions are checked before the command exits successfully.

The default run removes its temporary files. To retain the three node directories for inspection, pass an existing empty directory.

```sh
dir="$(mktemp -d)"
go run ./cmd/durableq demo -dir "$dir"
ls "$dir"/node-*/raft.json
```

## How it works

The demo and tests drive the same Go client surface. Open a lab with `OpenLab`, find a leader with `Elect`, and pass a node ID and a `Command` to `Request`.

- **Submit.** The client names a node and sends a command with a stable request ID. That node returns a receipt after its entry commits and applies. If the client gets no committed reply, it can retry the same command ID. The state machine replays the original receipt and detects a change in the payload for that ID.
- **Claim.** The state machine selects the first eligible job and assigns a lease with a new, increasing fence for that job. The demo advances lease time with committed logical ticks. If the cluster loses quorum, logical lease time pauses.
- **Acknowledge.** A worker's result commits only while the matching worker and fence hold a live lease. An expired worker might still be doing work. External side effects need their own idempotency or fence enforcement.
- **Persist and restore.** Each node starts from the same fixed voter configuration and keeps its own Raft hard state, log suffix and state machine snapshot. The node writes a new file, syncs it, renames it and syncs the directory before delivering its Raft messages. Snapshots include lease fences and receipts. On restart, the node loads its own file and reapplies the committed tail. A mismatched cluster ID or unreadable checkpoint stops startup.
- **Transport.** The demo uses a bounded, in-process transport. Each replica is addressed by ID, and the harness controls packet loss and node lifetimes. It exercises actual Raft voting, commitment and snapshot transfer without opening network listeners.

The lab assumes a local filesystem with atomic rename and working file and directory sync, and one process owning a cluster directory. It rewrites each node's retained log image on durable updates and keeps job and receipt history. Its limits suit a small demonstration. A production service would need a network transport, operational controls, retention and a crash-tested storage engine.

## Tests

```sh
go test ./...
go test -race ./...
go vet ./...
```

The tests cover leased job ordering, expiry and fencing, request replay, majority failover, minority refusal, snapshot catch-up, restart with and without compaction, storage errors, and mixed replica directories.

The project is licensed under Apache 2.0. See [third-party notices](THIRD_PARTY.md) for dependency attribution.
