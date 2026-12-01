# Rust Kafka MVP: Three-Node Raft Cluster

## Summary

Build three Rust broker processes with one cluster-wide leader, replicated topics, one publisher, and one shared consumer position per topic.

Implement fixed-membership Raft ourselves. Use Axum and Serde for HTTP + JSON, Reqwest for clients and peer requests, and Tokio for networking and timers. Include clustering in the first implementation.

## Raft implementation

Follow the election and replication rules in the [Raft paper](https://raft.github.io/raft.pdf), with these implementation choices:

- Implement follower, candidate, and leader states; persistent terms and votes; and one vote per term.
- Use randomized election timeouts of 600–1,200 ms and leader heartbeats every 150 ms. Make timing configurable.
- Require two of three votes to win an election. Grant votes only when the candidate’s log satisfies Raft’s freshness check.
- Implement `RequestVote` and `AppendEntries`, including previous-entry matching, conflict repair, and per-follower replication progress.
- Persist term, vote, and log changes before sending responses that depend on them.
- Advance the leader’s commit index using majority replication of a current-term entry; apply committed entries in order.
- Append a no-op on becoming leader. Step down on observing a higher term.
- Rejoining followers catch up from the leader. Never overwrite committed entries.

Use one Raft log for the whole cluster. Entries represent topic creation, publishing, consumer-offset commits, reads, and leader no-ops.

For the initial implementation, submit reads as replicated commands and capture their results when applied. This provides consistent reads without implementing leases or a separate read-index protocol. Reads require a quorum and grow the log.

## Storage and broker behavior

- Keep consensus logic separate from HTTP and persistence. Use a deterministic Raft core with injectable time and message delivery for testing.
- Serialize durable storage operations through a dedicated worker; keep blocking disk work off async networking tasks.
- Use a checksummed, length-prefixed persistence journal recording term/vote changes, log appends, suffix truncations, and commit-index advances. Sync required changes before acknowledging them.
- Make the Raft log authoritative. Replace the previous independent topic and consumer-offset journals with state derived from committed commands.
- Persist commit-index advances before applying them. On restart, restore Raft state and replay the committed prefix to reconstruct topics, event indexes, and consumer positions.
- Index event payload locations on disk rather than retaining all payloads in memory. Topic offsets are consecutive from zero and separate from Raft indexes.
- Assign topic offsets and validate topic existence and commit progression during deterministic command application. Invalid commands return errors without changing application state.
- Recover incomplete trailing journal records; fail startup on checksum failures or inconsistent persisted state. Stop serving on storage failure.
- Hold an exclusive lock on each node’s data directory. Persist its node ID and cluster identity and reject mismatched restarts.
- Require three fixed node identities with independent directories. Restart failed processes manually with their original identities and storage; brokers do not spawn replacements.

## HTTP API and client routing

Keep these public endpoints:

| Endpoint | Behavior |
|---|---|
| `POST /topics` | Create a topic from `{"name":"orders"}`; return `201`. |
| `POST /topics/{topic}/events` | Publish a base64 `payload`; return `201` with its committed topic offset. |
| `GET /topics/{topic}/events?offset=0&limit=100` | Return committed events and `next_offset`; never advance consumer progress. |
| `GET /topics/{topic}/committed-offset` | Return the saved next offset, initially zero. |
| `PUT /topics/{topic}/committed-offset` | Commit `{"next_offset":1}`; return after quorum commitment and application. |

- All operations go through the leader. A follower rejects before submission with `409`, code `not_leader`, and its known `leader_url`; return `503` if no leader is known.
- Lost leadership or timeout after submission produces an uncertain outcome, never a safe-to-retry `not_leader` rejection.
- Clients cache leader hints and try configured bootstrap addresses when discovery fails. Bound discovery and request handling to a 30-second operation deadline.
- Automatically retry explicit pre-submission rejections and reads. Do not automatically retry writes after ambiguous transport failures or post-submission timeouts.
- Unknown topics return `404`; duplicate topic creation returns `409`. Errors use `{"error":{"code":"...","message":"..."}}`.
- Accept topic names of 1–64 lowercase letters, digits, underscores, or hyphens.
- Limit decoded events to 1 MiB and request bodies to 2 MiB. Fetch limits default to 100, accept 1–100, and cap decoded response payloads at 4 MiB.
- Fetching at the end returns an empty batch; beyond-end offsets are invalid. Commits must be monotonic and no greater than the topic’s committed end; equal commits succeed.
- Return `400` for invalid inputs, `413` for size violations, and `415` for unsupported content types.
- Carry peer RPCs over internal HTTP + JSON endpoints on the same listener. Include cluster identity and sender ID; reject mismatches. Send at most one log entry per replication request initially, with heartbeats carrying none.

## CLI and configuration

```text
broker --node-id <ID> --cluster-config <PATH> --data-dir <PATH>
publisher [--brokers <URLS>] create-topic <TOPIC>
publisher [--brokers <URLS>] publish <TOPIC> (--text <TEXT> | --file <PATH>)
consumer [--brokers <URLS>] <TOPIC>
```

- Shared TOML configuration contains a cluster ID, exactly three unique node IDs and HTTP addresses, and optional timing overrides. Each node listens at its configured address.
- Provide a local example using ports 8080, 8081, and 8082 with separate data directories.
- Replace the previous `--broker` flag with comma-separated `--brokers`, defaulting to all three local addresses.
- Require exactly one publishing input: UTF-8 text or raw file bytes.
- Print topic-creation and publish results as JSON. Consumer output is one JSON event per line containing offset and base64 payload.
- Consumer resumes from committed progress, prints and flushes each batch, then commits. Poll every 250 ms when caught up; stop on `Ctrl+C`. Never commit output that failed to flush.
- Use stdout for results, stderr for diagnostics, nonzero failure exit codes, and `--help` for executables and subcommands.

## Validation and limits

- Test elections, split votes, stale candidates, persistent votes, higher terms, reordered replies, divergent-log repair, and current-term commitment rules.
- Simulate network partitions: a connected majority progresses; an isolated former leader cannot complete fresh writes or reads.
- Kill the leader before and after commitment; verify acknowledged events survive failover and consumer commits do not regress.
- Test follower restart, full-cluster restart, journal recovery, corruption handling, and storage failures.
- Test HTTP limits, routing, stale leader hints, bounded retries, uncertain writes, binary round trips, and CLI behavior.
- Run a three-process publish/consume/failover/restart demonstration. Run formatting checks, Clippy, and the test suite; document PowerShell commands.
- Defer membership changes, snapshots, compaction, partitions, deduplication, authentication, and TLS configuration. Logs grow indefinitely, including read entries.
- Preserve at-least-once consumption and possible duplicate publishes after manual retries of uncertain writes.
- Assume trusted peers and crash/network failures. Local processes demonstrate process resilience; machine resilience requires separate hosts and disks.
