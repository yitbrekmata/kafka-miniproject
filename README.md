# Rust Kafka MVP

Three Rust processes form one fixed-membership Raft cluster. One leader orders topic creation, binary publishing, shared consumer-offset commits, and reads. A successful operation has been synced on a majority and applied. This is an educational broker, not Kafka wire-protocol compatible.

Requires Rust 1.89 or later. On Windows, install the Visual Studio C++ build tools **and Windows SDK**, then use Developer PowerShell. Dependencies are pinned in `Cargo.lock`.

From ordinary PowerShell, `. .\scripts\windows-dev.ps1` configures installed MSVC and SDK libraries. This workspace's machine has MSVC but no SDK libraries; validation used `. .\scripts\windows-dev.ps1 -UseSystemDllImports`. That optional local x64 fallback generates import libraries from installed Windows DLLs under `target/win-sdk/` and changes only the current shell's build environment. Prefer the installed SDK for normal development.

```powershell
cargo build --bins
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

Run these in three terminals from the repository directory:

```powershell
.\target\debug\broker.exe --node-id one --cluster-config cluster.toml --data-dir data\one
.\target\debug\broker.exe --node-id two --cluster-config cluster.toml --data-dir data\two
.\target\debug\broker.exe --node-id three --cluster-config cluster.toml --data-dir data\three
```

Wait about two seconds for election. In another terminal:

```powershell
.\target\debug\publisher.exe create-topic orders
.\target\debug\publisher.exe publish orders --text 'hello'
.\target\debug\publisher.exe publish orders --file .\Cargo.lock
.\target\debug\consumer.exe orders
```

Each executable and publisher subcommand supports `--help`. `--brokers http://127.0.0.1:8080,http://127.0.0.1:8081,http://127.0.0.1:8082` overrides the default bootstrap addresses. Publisher results are JSON; consumer output is one JSON event per line with `offset` and base64 `payload`. Diagnostics go to stderr. Stop with Ctrl+C.

The consumer resumes the topic's shared saved next offset, prints and flushes a batch, then commits its next offset. Failed output never advances progress. Run one consumer per topic for this MVP. Consumption is at least once: a crash after printing and before commitment can print duplicates on restart.

Run the automated three-process demonstration (fresh data directories; ports 8080–8082 must be free):

```powershell
.\scripts\demo.ps1
# If already built:
.\scripts\demo.ps1 -NoBuild
```

It publishes, kills the leader, publishes through its replacement, rejoins the original node, consumes and commits, then restarts all nodes and verifies events and progress. It stops its processes and preserves data and logs under `demo-data/`. Restart nodes manually using their original IDs, cluster config, and directories. Brokers never spawn replacements.

## API

| Request | JSON input / result |
|---|---|
| `POST /topics` | `{"name":"orders"}` → 201 `{"name":"orders"}` |
| `POST /topics/orders/events` | `{"payload":"aGVsbG8="}` → 201 `{"offset":0}` |
| `GET /topics/orders/events?offset=0&limit=100` | `{"events":[{"offset":0,"payload":"aGVsbG8="}],"next_offset":1}` |
| `GET /topics/orders/committed-offset` | `{"next_offset":0}` |
| `PUT /topics/orders/committed-offset` | `{"next_offset":1}` → `{"next_offset":1}` |

All five operations require the leader and a quorum, including reads. Reads enter the Raft log and capture their result at application time; fetching never changes consumer progress. A fetch at the end returns an empty batch. Beyond-end offsets and regressing or beyond-end commits return 400; equal commits succeed.

Topic names use 1–64 lowercase ASCII letters, digits, `_`, or `-`. Decoded events are limited to 1 MiB, request bodies to 2 MiB, fetch limits to 1–100 (default 100), and batches to 4 MiB of decoded payloads. JSON inputs require an appropriate JSON content type. Invalid inputs return 400, size violations 413, unsupported content types 415, unknown topics 404, and duplicate topics 409. Errors have an `error` object containing `code` and `message`.

A follower rejects before submission with 409 `not_leader` and `error.leader_url`, or 503 `unavailable` when it has no leader hint. Once submitted, timeout or leadership loss produces 503 `uncertain`. CLI clients cache hints, discover using bootstrap `/status` endpoints, and use one 30-second deadline for discovery and handling. They retry explicit pre-submission rejections and reads. They never automatically retry a write following an ambiguous transport failure, response, or post-submission timeout. A manual retry of an uncertain publish may duplicate the event.

`GET /status` is a local diagnostic endpoint (not a consistent application read): node, role, term, leader hint, commit index, and last log index. `/internal/vote` and `/internal/append` accept Raft RPC envelopes with `cluster_id`, `sender`, and `body`. Unknown identities are rejected. Membership is exactly three distinct IDs and numeric-IP HTTP addresses; `cluster.toml` configures membership and timing. Each AppendEntries carries at most one entry. Heartbeats carry none.

## Durability and implementation

`src/raft.rs` is the deterministic consensus core: injectable milliseconds, explicit messages, persistent effects, freshness checks, suffix repair, follower progress, and current-term majority commitment. The host flushes effects before responding, sending messages, or applying the committed prefix. Elections default to a random 600–1,200 ms and heartbeats to 150 ms. Leaders append a no-op to commit preceding entries safely.

Slow disks and concurrent debug-mode 1 MiB JSON operations can cause election churn; increase the configured election timings for that workload. The size-limit integration test uses 2–4 second elections; failover tests and the demo use the default timings.

`src/storage.rs` owns storage on a dedicated worker thread. Each journal record has a 12-byte header (little-endian 32-bit length, payload CRC-32, and header CRC-32), followed by JSON for identity, term/vote, append, truncate, or commit. The header checksum distinguishes a damaged length from an incomplete trailing payload. Required transitions use `sync_all`; incomplete trailing records are removed during recovery. Complete records with invalid checksums or inconsistent Raft state fail startup. Storage failure terminates the broker's serving loop. The data directory has an OS-held exclusive lock and a journal identity binding it to its node ID, cluster ID, and fixed membership.

On restart, the committed prefix reconstructs topic event indexes and shared offsets. Event indexes hold references to journal records; payloads and full Raft entries are read from disk as needed. The consensus core keeps entry terms, not payloads. Application validation and topic offset assignment happen in log order. Failed commands do not mutate application state.

Tests cover elections, split votes, stale candidates and replies, higher terms, current-term commitment, divergent suffixes, majority/minority partitions, locking, persistent votes, truncated records, corruption, storage-worker failure, retry ambiguity, API limits, binary payloads, CLI input rules, actual consumer output, leader loss, follower rejoin, and full-cluster restart.

Membership changes, snapshots, compaction, topic partitions, deduplication, authentication, and TLS are deferred. Every read grows the log; metadata and disk use grow indefinitely. Peers are trusted; the model covers crashes and network failures. Three processes on one machine demonstrate process resilience. Machine resilience requires separate hosts and disks. Raft follows the [extended Raft paper](https://raft.github.io/raft.pdf).
