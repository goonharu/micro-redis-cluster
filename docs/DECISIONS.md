# Design Decisions: Micro-Redis Cluster (Mini 3)

Source of truth for the builder. Only Goon (via the architect chat) edits this file.

## Progress
- Decisions: 12 / 13 decided
- Phase: M0 (4fbbedb), M1 (e998c2c), M2 (a4119ac), M3 (3295655) merged; M4 in progress (branch `m4-paused-router`); D13 needed by M5
- M3 gate (2026-12-03): mrc-check default schedule, 1 router: PASS, 119,759 ops, 0 failed, no violations (run f010bd98).
- Last updated: 2026-12-03

Legend: ⚪ not started · 🟡 in discussion · ✅ decided · 🔁 revised

### Decision tracker
| ID  | Topic                                                  | Round           | Status | Needed by |
|-----|--------------------------------------------------------|-----------------|--------|-----------|
| D1  | Starting code base (own Mini 2 / reference / hybrid)   | 1 Foundations   | ✅     | M0        |
| D2  | Repo layout (one crate vs workspace)                   | 1 Foundations   | ✅     | M0        |
| D3  | Internal protocol (RESP commands / tarpc / custom)     | 1 Foundations   | ✅     | M1        |
| D4  | Virtual node placement on the ring                     | 2 Static cluster| ✅     | M1        |
| D5  | Ports, startup scripts, pid files                      | 2 Static cluster| ✅     | M1        |
| D6  | Logging + `cluster-ctl status` output                  | 2 Static cluster| ✅     | M1        |
| D7  | Testing strategy                                       | 2 Static cluster| ✅     | M1        |
| D8  | How ring/epoch updates reach routers and nodes         | 3 The heart     | ✅     | M3        |
| D9  | Ownership check + refusal reply on storage nodes       | 3 The heart     | ✅     | M3        |
| D10 | Migration strategy                                     | 3 The heart     | 🔁     | M3        |
| D11 | Router retry + catch-up rules                          | 3 The heart     | 🔁     | M3        |
| D12 | Coordinator state machine + cluster-ctl semantics      | 3 The heart     | 🔁     | M3        |
| D13 | Experiments + benchmark tooling                        | 4 Proof         | ⚪     | M5        |

Rounds 1-2 unblock building M0-M1. Round 3 is designed while M0-M1 are built.

### Milestones
| M  | Goal                                                                      | Spec pace | Needs    | Status |
|----|---------------------------------------------------------------------------|-----------|----------|--------|
| M0 | Scaffold: layout, strip Mini 2 extras, add LRANGE/LLEN/EXISTS, node tests | -         | D1-D3    | ✅     |
| M1 | Static cluster: fixed ring, routers route, cluster-ctl status, start script | Day 2   | D4-D7    | ✅     |
| M2 | Migration plan written: messages, order, single-key sequence, proof sketch | Day 3    | D8-D12   | ✅     |
| M3 | Live add-node / remove-node with epochs + refusals; checker, 1 router     | Day 6     | M2       | ✅     |
| M4 | Several routers, one paused; checker passes (+ two changes in one pause, R13) | Day 7 | M3       | 🟡     |
| M5 | Experiments: balance, movement, migration latency, router overhead        | Day 8     | D13, M4  | ⚪     |
| M6 | Hardening, tester-agent audit, README, tag 1.0.0                          | Day 9     | M5       | ⚪     |

### Open questions (for Goon)
- Q1: Demo date / deadline?
- Q2: ✅ resolved 2026-12-02: https://github.com/cs-muic/goms-2026-t1-tools, cloned at `../goms-2026-t1-tools` (READ-ONLY).
- Q3: Demo-day helper?
- Q4 (✅ resolved by D12b) (-> D12): If cluster-ctl rejects a membership change because one is already running, what exit code and message?
- Q5: ✅ resolved: `docs/MIGRATION.md` (written by the builder in M2), summarized and linked from the README.
- Q6: ✅ resolved by D5d (`run/<role>-<port>.pid`).
- Q7 (✅ resolved by D11) (-> D11, input from builder sanity check): replies are never lost (SPEC failure model) but can be late, and a router
  can be paused mid-request. So RPUSH/LPUSH may be retried only after an explicit refusal from the node, never after a
  timeout or reconnect, and pushes can't have a client-facing timeout. Decide the exact rule in D11.
- Q8 (✅ resolved by D8a) (-> D8/D9, from M1-G9): a node's ID for ownership checks must equal the exact string given to `add-node` (D4). D8 should have the coordinator tell each node its ID; the node warns if it differs from `--advertise`.
- Q9 (✅ resolved by D11) (-> D11, from M1 step 15): if CONNECTING to a node fails, the command was certainly never sent, so retrying is safe even for pushes. Builder's option A chosen: decide the exact rule in D11; until then M1 behaves as G11 (error, no retry).
- Q10 (✅ resolved by D8b) (-> D8/D11, from the M1 review): the router holds a fixed `Arc<Router>` {epoch, ring, pools}. In M3 the ring changes while requests are in flight: the router must swap {epoch, ring, pools} as ONE unit, let in-flight requests finish on the view they started with, and retire the pools of removed nodes.
- Q11 (✅ format resolved by D9b, handling by D11) (from M1 step 13): in M1 the router passes node replies through unchanged (except EXISTS checks). From M3, a node's ownership/epoch REFUSAL must be caught by the router and never passed through to a client.
- Q12 (✅ resolved by D11) (-> D11, from D10): after `remove-node`, a router may still reach the removed node and get connection refused or a dropped connection. A node that is no longer a member of the latest ring cannot have applied anything (it refused or parked everything after its final install, and parked requests were answered before it was stopped), so any failure from a non-member is a SAFE retry.

## Spec facts (from SPEC.md, not up for decision)
- S1: Only database 0. SELECT 0 succeeds; any other index is an error.
- S2: PING is answered by the router itself.
- S3: Clients are plain redis-cli; no MOVED/ASK-style replies may reach them.
- S4: No linearizability required, but no lost acknowledged writes and no key served by two nodes at once.
- S5: Key position = xxh3 64-bit, seed 0, raw key bytes. Virtual node placement is ours to choose.
- S6: Consistent hashing ring with configurable virtual nodes; no fixed hash slots.
- S7: EXISTS with several keys may be split per owner and summed; duplicates count each time.
- S8: cluster-ctl add-node / remove-node block until finished and exit 0; status shows epoch, nodes + key counts, progress.
- S9: start-node script prints host:port as its last line and exits; gets MRC_NODE_SEQ.
- S10: One membership change at a time; others may be queued or rejected.
- S11: Failure model: no crashes, slow network, routers may be paused (SIGSTOP).
- S12: Out of scope: replication, persistence, crash recovery, BLPOP/BRPOP, multiple DBs, pipelining.
- S13 (✅ confirmed 2026-12-02 against Redis 8.10.2 in cluster mode): SELECT is checked in this order, byte for byte:
  1. wrong arity -> the standard arity error;
  2. not an integer, or beyond the 64-bit range (e.g. `abc`, `9223372036854775808`) -> `ERR value is not an integer or out of range`;
  3. an integer outside the 32-bit range (e.g. `5000000000`, `2147483648`, `-2147483649`) -> `ERR value is out of range, value must between -2147483648 and 2147483647` (Redis's own wording, including the missing "be");
  4. `0` -> `+OK`; any other 32-bit integer (e.g. `1`, `2147483647`, `-1`) -> `ERR SELECT is not allowed in cluster mode`.
  Tests cover the boundaries `2147483647`, `2147483648`, `-2147483648`, `-2147483649` and the 64-bit extremes. The M0 tests that asserted the cluster-mode error for 64-bit extremes are wrong and must be fixed (separate fix commit before M1 step 8).

### Checker facts (from ../goms-2026-t1-tools/mrc-check/README.md)
- S14: Workload uses only PING, SET, GET, RPUSH, `LRANGE key 0 -1`, LLEN. Default 16 clients, one TCP connection each, spread round-robin across routers; 2000 req/s total; 100 string keys + 50 list keys.
- S15: Every written value is unique (`c<client>-<seq>`). A push applied twice is a REQUIRED failure ("duplicate list item"), so a push must never be applied twice.
- S16: `--op-timeout` default 30s: a request with no reply by then is a failure. `--max-failed-ops` default 0: a single error reply or timeout fails the run. Every stall must stay well under 30s.
- S17: Default schedule (with node commands + router pid): `sleep:5,stop,add,sleep:2,cont,sleep:5,remove,sleep:5`. The node is added WHILE a router is paused; add-node blocks until migration is done, so the paused router resumes after the migration with an old ring and requests in hand.
- S18: A bare `remove` removes the oldest member (initial `--node`s first), never the last one. Optional `--stop-node CMD` runs after a successful remove with `MRC_NODE_ADDR` set.
- S19: `--ctl CMD add-node|remove-node <addr>` must exit 0 once the change has finished; non-zero or no exit within `--ctl-timeout` (300s) fails the run. Exit codes of mrc-check: 0 PASS, 1 FAIL, 2 setup error.
- S20: After the workload, every router reads every key once more (final reads); lost writes are judged on those. Demo day runs with `--schedule ""` while Goon runs cluster-ctl by hand.
- S21: History is written to `mrc-history-<run id>.jsonl` in the current folder (gitignore it); `mrc-check check FILE` re-analyzes a saved history.

## Decisions

## D1: Starting code base
- **Status:** decided (2026-12-01)
- **Options considered:** A) own Mini 2 · B) reference micro-redis from the tools repo · C) hybrid: own Mini 2 as the storage engine + the reference client for process-to-process calls
- **Chosen:** C (hybrid)
- **Why:** Goon owns and can defend the storage engine (Mini 2, audited, tagged 1.0.0). The spec explicitly allows borrowing parts of the reference, and its client saves writing one.
  With only DB 0 left, Mini 2's one-actor-per-database model becomes one actor per node, so every command on a node runs strictly one at a time.
- **No-lost-write / ownership impact:** the single actor per node makes "check ownership, then apply" atomic on the node without locks. D9/D10 will rely on this.
- **Builder notes:**
  - Source: Goon's Mini 2 repo at `../micro-redis` (sibling folder). READ-ONLY: copy what's needed into this repo; never edit Mini 2 and never depend on it by path.
  - Strip: BLPOP/BRPOP, waiter queues, `DelayQueue`, blocking-pop timeouts, multi-database support. Keep one actor per node owning all data.
  - Add: LRANGE, LLEN, multi-key EXISTS (a repeated key counts each time). Behavior and error strings per the official Redis command reference.
  - Keep Mini 2's RESP size limits and no-panic guarantees.
  - Reference client: use it only after its API is confirmed (blocked on Q2, tools repo access). If access isn't available by the start of M1, fall back to a small client of our own in `crates/common` (option A) and record it here as a revision.

### D1.1: Internal client (revision of D1, decided 2026-12-02)
- **Status:** decided. Revises D1's "reference client" part; the rest of D1 stands.
- **Finding:** the reference `micro_redis::Client` is ~40 lines (`connect(addr)`, `command([...]) -> io::Result<Frame>`, one request at a time), but it depends on the reference's own `resp.rs`/`connection.rs`, a second RESP implementation. Our Mini 2 codec decodes requests only.
- **Options considered:** a) copy the reference client + its resp/connection · b) add reply decoding to our own codec and write a small client with the reference's API shape · c) the `redis` crate
- **Chosen:** b
- **Why:** one RESP implementation in the repo (one set of size limits and no-panic guarantees, all owned by Goon); the reference client is small enough that copying its design gets almost everything; no big new dependency.
- **Builder notes:**
  - Extend `crates/common/src/resp/` with reply decoding (simple string, error, integer, bulk incl. null, array incl. nested), with the same size limits and no-panic rules as request decoding, plus unit tests.
  - Add `crates/common/src/client.rs`: `Client::connect(addr)` and `Client::command(args) -> io::Result<Frame>`, one request at a time, `TCP_NODELAY` on. An error reply is `Ok(Frame::Error(..))`; `Err` means the connection failed.
  - Do not copy code from the reference; borrowing its API shape is fine. This lands in M1.

## D2: Repo layout
- **Status:** decided (2026-12-01)
- **Options considered:** A) one crate with several binaries · B) Cargo workspace
- **Chosen:** B (Cargo workspace)
- **Why:** one crate per process role gives hard boundaries, lets the ring be tested in isolation, and lets milestones and reviews target one crate at a time.
- **No-lost-write / ownership impact:** none directly.
- **Builder notes:**
  - Layout: `crates/common` (RESP, ring, internal protocol messages, client, config), `crates/node`, `crates/router`, `crates/coordinator`, `crates/cluster-ctl`, `crates/bench` (experiments, M5).
  - The CLI binary must be named `cluster-ctl` so `./target/release/cluster-ctl` exists (mrc-check uses that path). Proposed names for the others: `mrc-node`, `mrc-router`, `mrc-coordinator`; flag it if you see a problem.
  - Shared dependency versions in `[workspace.dependencies]`. Commit `Cargo.lock`. Use the same Rust edition as Mini 2.

### D2.1-D2.5: M0 clarifications (decided 2026-12-01, from the builder's M0 plan)
- **D2.1 Command parsing lives in `common`.** The command table, arity checks, error strings and PING/SELECT handling go in `crates/common`, so the router (M1) and the node share one parser and can never disagree. Extends D2's `common` list.
- **D2.2 Crates are added per milestone.** M0 has only `common` and `node`; router, coordinator, cluster-ctl and bench are created in the milestone that needs them. No empty stub binaries.
- **D2.3 Node `--port` is required** (no default) until D5 decides ports. Mini 2's 6379 would clash with the router port in the spec's example.
- **D2.4 SELECT semantics (clarifies S1):** `SELECT 0` returns `+OK` at any point in a session (Redis Cluster behavior); Mini 2's "SELECT only as the first command" window is removed. Any other index is an error; the exact checks and texts are in S13 (confirmed 2026-12-02).
- **D2.5 Package names:** `mrc-common` and `mrc-node` (folders `crates/common`, `crates/node`), version 0.1.0.
- **Builder note (actor):** the node actor's mailbox message is an enum from day one (e.g. `Request::Client(Command, reply)`), so M3 can add internal requests (ownership checks, epoch updates, migration) as new variants without rewriting the actor.

## D3: Internal protocol
- **Status:** decided (2026-12-01)
- **Options considered:** A) extra RESP commands · B) tarpc · C) custom length-prefixed bincode framing
- **Chosen:** A (extra RESP2 commands)
- **Why:** reuses the RESP parser and client, keeps one port per node, and makes every process debuggable with plain redis-cli (e.g. `redis-cli -p 7001 MRC.INFO`), which matters for timing bugs and the live demo.
- **No-lost-write / ownership impact:** none by itself. How data commands carry the router's epoch is decided in D9.
- **Builder notes:**
  - Internal commands use the `MRC.` prefix and speak RESP2 on the same port as data commands. The coordinator also speaks RESP2; `cluster-ctl` talks RESP2 to it.
  - Routers must never forward `MRC.*` commands from clients. A client sending one gets the standard Redis unknown-command error, with ONE exception (D6d): a router answers `MRC.INFO` itself, about itself.
  - The exact command set is defined in D8-D12. The ring/membership encoding is defined in D4/D8.
  - Validate every internal reply strictly; a malformed internal message is a bug to log, never a panic.

## D4: Virtual node placement on the ring
- **Status:** decided (2026-12-02)
- **Options considered:** A) hash-derived tokens `xxh3("<addr>#<i>")` · B) random tokens chosen and stored by the coordinator · C) balanced partitions (Dynamo "strategy 3")
- **Chosen:** A (hash-derived, deterministic)
- **Why:** anyone who knows `{members, V}` rebuilds the identical ring, so only `{epoch, members, V}` has to be distributed (D8) and routers/nodes can't disagree about token positions. Classic consistent hashing, so the balance-vs-V experiment (D13) is meaningful.
- **No-lost-write / ownership impact:** ownership checks (D9) compare rings by epoch; that is only sound if every process builds the ring from the same inputs with the SAME function. The ring builder lives in exactly one place (`crates/common`) and is pinned by golden tests.
- **Builder notes:**
  - `crates/common/src/ring.rs`. A node's ID is its address string exactly as given to `cluster-ctl add-node` (e.g. `127.0.0.1:7004`); no normalization.
  - Token for virtual node `i` (0-based) of node `id`: `xxh3_64` with seed 0 over the UTF-8 bytes of `"{id}#{i}"` (`i` in decimal, no padding). Key position: `xxh3_64` seed 0 over the raw key bytes (S5). Crate: `xxhash-rust` with the `xxh3` feature (new dependency, approved for M1).
  - V (`vnodes`) is cluster-wide: coordinator flag `--vnodes`, default 100, must be >= 1. It is part of the ring description every process receives (D8).
  - Representation: a `Vec<(u64 token, NodeId)>` sorted by `(token, id)`. Owner of position `p` = the first entry with `token >= p` (binary search, e.g. `partition_point`), wrapping to entry 0 when `p` is past the last token. Each token owns `(previous token, token]`.
  - Tie-break: two equal tokens sort by node ID (byte order), so the smaller ID owns that position. Astronomically rare, but deterministic.
  - Member order must not matter: the ring is built from the member SET. An empty ring has no owner (`None`).
  - Also provide (needed by D10 migration and D13 movement experiment): the list of `(lo, hi]` ranges each node owns, and a diff between two rings giving every range whose owner changes, as `(range, from, to)`.
  - Tests: golden owners for a few fixed keys and members (pins the hash/format), wraparound at the top of the ring, tie-break, shuffled member order gives the same ring, and the consistency properties: adding a node only moves keys TO it; removing a node only moves keys that WERE on it.

## D5: Ports, startup scripts, pid files
- **Status:** decided (2026-12-02)
- **Why:** mrc-check has hard contracts here (S17-S19); these choices make the spec's example command work as-is and avoid two traps (a node that isn't listening yet, and a pid that isn't the real process).
- **D5a Default ports (local cluster):** coordinator `7070` (REVISED by M1-G2: macOS AirPlay Receiver holds `*:7000`), nodes `7001`-`7003`, routers `6379` and `6380`. mrc-check only sees the coordinator through our `--ctl` flag, so this is invisible to it. The README explains why it isn't 7000. (Any local Redis on 6379 must be stopped first.)
- **D5b `start-node.sh` port:** start at `7100 + MRC_NODE_SEQ`; if that port is busy, try the next one, up to 50 tries, then fail with a clear message. TRAP: the script must wait until the node actually answers `PING` (retry for up to ~5s) BEFORE printing `host:port` as its last stdout line and exiting.
- **D5c Bind vs advertised address:** scripts read `MRC_BIND` (default `127.0.0.1`; `0.0.0.0` for multi-machine) and `MRC_HOST` (advertised host, default `127.0.0.1`), and the node's ID/printed address is `$MRC_HOST:$PORT`. Binaries keep `--bind`.
- **D5d Pid files and logs:** `run/<role>-<port>.pid` and `run/<role>-<port>.log` (e.g. `run/router-6380.pid`, matching mrc-check's `--router-pid @run/router-6380.pid`). The script writes `$!` after starting the process in the background. TRAP: scripts start the BUILT release binary directly (`target/release/mrc-router` etc.), never via `cargo run`, otherwise `$!` is cargo's pid and SIGSTOP pauses cargo instead of the router. Node output goes to its log file, not the script's stdout.
- **D5e Scripts we ship (`scripts/`):**
  - `start-cluster.sh`: `cargo build --release`, then the coordinator, 3 nodes and 2 routers, with pid files and logs; prints what's running and how to connect.
  - `start-node.sh`: the `--start-node` contract (D5b, D5c).
  - `stop-node.sh`: for `--stop-node`; kills the node named by `MRC_NODE_ADDR` via its pid file.
  - `stop-cluster.sh`: kills everything in `run/*.pid` and removes the pid files.
  - `check.sh`: runs mrc-check (built from `../goms-2026-t1-tools`) with our exact flags; extra arguments are passed through (e.g. `--schedule ""`, `--duration`).
- **D5f Initial members (static cluster, M1):** the coordinator accepts repeated `--node <addr>` flags as the initial members at epoch 1 (same idea as `mrc-check --node`). `add-node` / `remove-node` arrive in M3.
- **Builder notes:** scripts are POSIX `sh`/bash that run on macOS (BSD userland: no GNU-only flags), fail fast (`set -eu`), and print clear errors. Add `mrc-history-*.jsonl` to `.gitignore` (S21).

## D6: Logging and `cluster-ctl status` output
- **Status:** decided (2026-12-02)
- **Why:** this is what Goon reads while debugging timing bugs and what graders see on demo day: calm by default, the full story on demand, and every process able to say which epoch it's on.
- **D6a Log format:** human-readable `tracing` text with structured fields (not JSON). Every process tags its lines with its role and address (e.g. a span `router{addr=127.0.0.1:6380}`), and every line has a UTC timestamp with millisecond precision, so logs from different processes can be lined up.
- **D6b Levels:**
  - `info` (default): startup and listening address; a new epoch/ring installed; each membership change starting and finishing; each migration phase change.
  - `debug` (`RUST_LOG=debug`): each refusal a node sends; each router retry and catch-up; per-range copy progress; per-connection detail.
  - `warn`: a retry loop running long, any stall over ~1s, a node not answering.
  - Never log full values; keys may be logged at debug.
- **D6c `cluster-ctl status`:** a human-readable table by default, plus `--json` with the same data. Shows the current epoch, every member node with its key count, and the progress of any change underway. Key counts are fetched live from each node at `status` time; a node that doesn't answer within ~1s shows `?` instead of failing the whole command. The progress line's exact content depends on D12; leave a clearly marked placeholder until then.
- **D6d `MRC.INFO` on every process:** node, router and coordinator each answer `MRC.INFO` with Redis-INFO-style `key:value` lines (bulk string): at least `role`, `addr`, `epoch`, and for nodes `keys`. A router answers `MRC.INFO` itself, about itself; every other `MRC.*` sent by a client to a router is still an unknown command (D3).
- **Builder notes:** `crates/common/src/session.rs` currently treats every `MRC.*` as unknown (correct for M0). From M1 it must know which role it runs in: routers answer `MRC.INFO` locally and reject all other `MRC.*`; nodes and the coordinator accept their internal `MRC.*` commands. Update the M0 test that expects `MRC.INFO` to be unknown accordingly, and add a test that a router rejects every other `MRC.*`.

## D7: Testing strategy
- **Status:** decided (2026-12-02)
- **Why:** mrc-check says THAT something broke; our tests must say WHY. Layers from fast and precise to slow and realistic.
- **D7a Unit tests on pure logic:** ring, reply decoding, per-role session rules, and later the ownership check and migration-state logic, written as pure functions (Mini 2's core/shell split). "Many keys" coverage uses fixed, deterministic key sets (e.g. `k0`..`k9999`); no `proptest`.
- **D7b In-process cluster:** integration tests run the coordinator, N nodes and routers as tokio tasks in one test process on OS-assigned ports, driven through a router with our client (D1.1). Every binary is a thin `main` over a library crate.
- **D7c Reproducing races:** a test-only delaying TCP proxy placed between router and node (and anywhere else needed) that can hold or delay traffic on command. This models both a slow network and a paused router without touching production code. Production-code hooks behind a feature flag are allowed ONLY if a specific race can't be reached through the proxy, and each one must be recorded here first.
- **D7d mrc-check:** `cargo test` stays self-contained (no dependency on the tools repo). mrc-check runs via `scripts/check.sh` as a milestone gate: M3 = default schedule, 1 router; M4 = 2 routers, one paused; before demo day = a long `--repeat` soak run plus a `--strict` run for information. In-process tests do their own lighter checks: every acknowledged write present, no push applied twice.
- **D7e Flakiness rules:** no sleep-based timing for correctness (wait on real readiness signals); generous timeouts; every new concurrency test runs 5 times in a row before its milestone merges.
- **D7f CI:** a GitHub Actions workflow runs `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace` on every push and pull request.

## D8: How ring and epoch updates reach nodes and routers
- **Status:** decided (2026-12-03)
- **Key principle:** a stale ROUTER is never a correctness problem (nodes refuse, the router catches up); a stale NODE would be, because nodes are the safety check. So what nodes believe, and WHEN they start believing it, is controlled exactly by the coordinator; routers learn lazily.
- **D8a Nodes: the coordinator pushes, and waits for an ack.** Rejected: nodes polling (nobody controls when a node switches, so no safe cutover can be sequenced).
- **D8b Routers: lazy, they learn on refusal.** A node's refusal (format in D9) carries the node's epoch; if it is newer than the router's, the router fetches `MRC.RING` from the coordinator and retries (retry rules in D11). Rejected: coordinator push to routers (needs a router registry, and a paused router can't receive it) and polling (a paused router is stale regardless, so refusals are needed anyway; one more moving part).
- **No-lost-write / ownership impact:** D8 only moves information. WHAT a node refuses is D9; the ORDER of pushes during a migration is D10/D12; how a router retries is D11.
- **Builder notes (nodes):**
  - New internal command on nodes: `MRC.SETRING <your-id> <epoch> <vnodes> <member>...` (members sorted, same validation as `MRC.RING`). Reply: an integer, the node's epoch after handling it.
  - A node installs the ring only if `epoch` is greater than its current epoch; an equal or older epoch is ignored (no change) and still answered with the node's current epoch. So pushes are idempotent and safe to resend.
  - Installing happens INSIDE the node's actor, as a new `Request` variant. Every command handled after the install sees the new ring, every command before it saw the old one; nothing in between. D9 relies on this.
  - `<your-id>` (Q8): the first `MRC.SETRING` fixes the node's ID. If it differs from `--advertise`, log a warning (keep the given ID: D4 says the add-node string is the ID). A later `MRC.SETRING` with a different ID is refused with an error and changes nothing.
  - A node starts at epoch 0 with no ring until its first `MRC.SETRING`. `MRC.INFO` shows its real epoch from then on (replaces M1-G10).
  - Coordinator startup (replaces M1's "routers can fetch at once"): the coordinator pushes epoch 1 to every initial `--node` and retries until each has acked; until all have, `MRC.RING` answers an error such as `ERR not ready`, which routers already retry within their 10s startup window. `start-cluster.sh` starts in the order nodes -> coordinator -> routers.
- **Builder notes (routers):**
  - Keep the current view as ONE immutable unit `View { epoch, ring, pools }` behind a lock that is held only to clone or replace an `Arc<View>` (std `RwLock<Arc<View>>`; no new dependency). Each request takes the `Arc` once at its start and uses that view to the end, so a swap never changes a request half-way.
  - Swapping keeps the existing pools of members that stay (no reconnect storm), creates pools for new members, and drops a removed member's pool when the last request using the old view finishes.
  - Single-flight fetch: if many requests learn of a newer epoch at once, exactly one `MRC.RING` fetch runs and the others wait for its result. A fetched ring whose epoch is not newer than the current view is ignored.
  - No background polling and no coordinator push to routers.

## D9: Ownership check and refusal on storage nodes
- **Status:** decided (2026-12-03)
- **Invariant:** at every instant, at most one node is the ACTIVE OWNER of a key, and only the active owner applies commands for it. With D10 handing ownership over only after the data has moved, every acknowledged write lives on the current owner, so none is lost.
- **D9a What a node checks:** "do I own this key RIGHT NOW, by my own current ring?", checked inside the node's actor immediately before applying the command, in the same synchronous step. The router's epoch is NOT checked and is not sent with data commands (they stay plain Redis on the wire). Rejected: strict epoch fencing (router epoch must equal node epoch): it refuses even keys that aren't moving after every change, and adds no safety, because the router's epoch describes the router's belief, not who actually owns the key.
- **D9b Refusal format:** `-MRCMOVED <node-epoch>` (a RESP error whose prefix no real Redis error uses). The epoch tells the router whether to fetch a newer ring (D8b). Rejected: including the new owner's address (a second source of ring truth; the router must update its whole view anyway).
- **D9c The refusal promise:** a refusal means NOTHING was applied. Because the check and the apply happen in one synchronous actor step, a refused command (including RPUSH/LPUSH) definitely did not take effect, so retrying it is safe (Q7, S15). Any reply that is not a refusal may have been applied.
- **D9d Multi-key commands:** if a node does not own EVERY key of a multi-key command (EXISTS), it refuses the whole command; nothing is half-applied (EXISTS is read-only anyway). The router re-splits after catching up.
- **Left for D10:** a key in a range that is moving RIGHT NOW may need a second answer ("busy, hold on" instead of "not mine"): either the node holds the request until the move finishes, or refuses it with a distinct try-again reply. D10 decides.
- **Builder notes:**
  - The check applies to every data command reaching a node from anyone (router or a direct redis-cli), never to PING, MRC.* or SELECT.
  - A node with no ring yet (epoch 0) owns nothing and refuses every data command with `-MRCMOVED 0`.
  - Pure function in common, e.g. `owns(ring, self_id, key) -> bool`, unit-tested over the fixed key sets (D7a), plus actor-level tests that a refused push changes nothing.
  - Log each refusal at debug (D6b) with the key's position, never the value.

## D10: Migration strategy
- **Status:** decided (2026-12-03)
- **Constraint from D4:** the ring is `{members, V}`, so there is no ring meaning "half-way through a move". All ranges that move in one membership change flip owner together, at one new epoch.
- **D10a Strategy: A, freeze -> copy -> flip, built "B-ready".** Rejected for now: B (live copy, catch-up, brief freeze: kept as a possible later phase, added ONLY if the D13 latency experiment shows stalls that aren't brief; its final step is exactly A on a smaller set) and C (per-key moves with ASK redirects: per-key states on both nodes, ASK handling in routers, mid-key races; the most error-prone). Simplification we rely on: data never shrinks (no DEL), so a copy never has to delete anything at the target.
- **The protocol for one change (old ring E -> new ring E+1), driven by the coordinator (states in D12):**
  1. `PREPARE` (carries the new ring E+1) to every SOURCE (a node that owns, under E, keys it won't own under E+1). The source freezes and acks. From the ack on, every data command on a key with `owns(E,key) && !owns(E+1,key)` is PARKED (D10b), including keys created after the PREPARE (REVISED R1: the freeze is a per-command test on the key's position, not a list of existing keys). Only the export cursor walks a snapshot of the keys present at PREPARE; it is complete because no new key can appear in a frozen range.
  2. `EXPORT` from each source, in chunks: full current values of its frozen keys.
  3. `IMPORT` each chunk into the key's TARGET (its owner under E+1). Imported keys are stored without the ownership check, but the target keeps refusing them until step 4.
  4. `SETRING E+1` to every target; acked. Targets now serve the moved keys.
  5. Publish E+1: from now on `MRC.RING` answers E+1.
  6. `SETRING E+1` to every source; acked. The source unfreezes, answers every parked request with `-MRCMOVED <E+1>`, drops the moved keys, and only THEN acks (REVISED R2: the drop is still done in short actor steps, but the step-6 ack waits until it is complete).
  7. `SETRING E+1` to every unaffected node; acked. The change is finished and `cluster-ctl` returns.
- **Why no acknowledged write is lost (README argument):**
  - Never more than one active owner (D9 invariant): from step 1 to step 6 the source is frozen for moving keys, and a target doesn't own them until step 4. Between 1 and 4 nobody serves them; from 4 on, only the target does.
  - Every acknowledged write is copied: a write to a moving key was acknowledged before the freeze (so it is in the step-2 export) or it was never applied (parked).
  - Parked requests are never applied: they are answered `MRCMOVED` at step 6, which per D9c means nothing was applied, so the router retries them at the target, safely even for pushes.
- **D10b A request for a frozen key is PARKED on the source** and answered `-MRCMOVED <E+1>` at step 6, exactly when a retry can succeed. Rejected: an immediate try-again reply plus router backoff (guessing delays, busy-polling).
- **D10c The coordinator carries the data** (EXPORT from the source, IMPORT into the target). Nodes stay passive, and all ordering lives in one place (D12). Rejected: node-to-node transfer.
- **D10d One freeze and one flip per change** (forced by D4). Rejected: per-range flips (would need override tables on every node).
- **D10e Ordering rule:** publish E+1 for routers (step 5) only AFTER every target has installed it (step 4), and BEFORE releasing any source (step 6). So a router refused at step 6 always finds E+1 at the coordinator, and is never refused on its way to the target.
- **Builder notes:**
  - New node commands (internal, coordinator-only callers): `MRC.PREPARE <ring E+1>` (same fields as `MRC.SETRING`), `MRC.EXPORT <epoch> <cursor> <count>` (chunk of `[key, type, value]` from the frozen set, plus the next cursor), `MRC.IMPORT <epoch> <key> <type> <value>...` (batched; overwrites whole values). Exact wire formats are proposed in the M3 plan and validated as strictly as `MRC.RING`.
  - Chunks of ~256 keys (tunable), each handled in one short actor step, so the single actor never stalls for long (unaffected keys on the same node keep flowing).
  - PREPARE is idempotent for the same E+1; a PREPARE for a different epoch while frozen is an error (one change at a time, S10).
  - A frozen key's parked requests live in the actor's state (a queue per node is enough); they are never applied, only answered at step 6.
  - Lists are copied as whole values (the full element list), strings as whole values.
  - Each node is, in one change, either a source, a target, or unaffected, never both a source and a target (consistent hashing: add-node only moves keys TO the new node; remove-node only FROM the removed one).

## D11: Router retry and catch-up rules
- **Status:** decided (2026-12-03)
- **Goal:** a client never sees an internal hiccup, and a push is never applied twice (S15).
- **D11a What an outcome means (follows from D9c, D10, Q9, Q12):**
  | Router saw | Applied? | Retry allowed? |
  |---|---|---|
  | `-MRCMOVED <epoch>` (refused or parked) | No (D9c) | Yes, every command |
  | Connect failed | No, never sent (Q9) | Yes, every command |
  | Any failure from a node that is NOT a member of the latest ring | No (Q12) | Yes, every command |
  | Connection broke after sending, to a node that is still a member | Unknown | Reads only (GET, LRANGE, LLEN, EXISTS). SET and pushes: no (REVISED R5) |
  | Any other reply (including WRONGTYPE and other errors) | Yes | No: pass it to the client |
  A refusal is NEVER passed to the client (Q11).
- **D11b Catch-up after a refusal:**
  - Node's epoch NEWER than the router's: fetch the ring (single-flight, D8b), then retry on the new owner.
  - Node's epoch EQUAL to or OLDER than the router's: the node hasn't caught up yet (rare; D10e's ordering prevents it in normal flows). Retry the same view after a backoff. Equal epoch and still refused means a bug: log it at error level, keep retrying within the budget.
  - On ANY connection failure: fetch the ring first, to learn whether the node is still a member (Q12), then apply D11a.
  - Backoff only when nothing changed: 5ms, doubling, capped at 100ms. When the epoch moved, retry at once.
- **D11c Retry budget:** a total deadline of 20s per client command, measured from its FIRST refusal or failure (REVISED R7: not from when the command arrived, so a router pause doesn't eat the budget), then the G11 error. Always ends before mrc-check's 30s op timeout (S16), and a refused push can safely give up (nothing was applied). A PARKED request (D10b) is a single request still waiting, not a retry; it has no timeout (Q7). Rejected: retrying forever (a bug becomes an indeterminate timeout) and a fixed number of tries (a slow but healthy migration could run out).
- **D11d EXISTS refused part-way:** redo the WHOLE EXISTS under the new view (read-only, so harmless). Rejected: re-asking only the refused groups (mixes answers from two views in one sum).
- **D11e A push whose outcome is unknown:** do not retry; the client gets the G11 error. Never duplicates (S15). Under the failure model (nothing crashes, the network delivers) this case should not occur: the clean cases are covered by Q9 and Q12. Rejected: retrying anyway (risks the duplicate S15 fails on) and request IDs with node-side deduplication (heavy machinery for a case the failure model rules out).
- **Builder notes:**
  - The pool (M1 Q2) must report WHICH kind of failure happened: connect failed (never sent) vs failed after sending. Keep this distinction in the error type.
  - Requests never time out on the node side (Q7); the 1s slow-reply warning stays.
  - Log each retry and catch-up at debug (D6b); warn when a single command has been retrying for over 1s.
  - Tests (D7c proxy): a refusal followed by a successful retry is applied exactly once; a push that hits a frozen key is retried at the target exactly once; a paused router resumed after a full migration catches up with no client-visible error; a stopped removed node's pooled connection leads to a safe retry.

## D12: Coordinator state machine and cluster-ctl semantics
- **Status:** decided (2026-12-03)
- **D12a States** (follow D10's steps): `Idle -> Validating -> Preparing (1) -> Copying (2-3) -> InstallingTargets (4) -> Publishing (5) -> ReleasingSources (6) -> InstallingOthers (7) -> Idle`. The new epoch E+1 is chosen when a change starts, but routers only see it at Publishing (D10e). All state is in memory (the coordinator doesn't crash, S11). The change runs as its own task; `MRC.RING`, `MRC.STATUS` and `MRC.INFO` keep being answered throughout (`MRC.RING` returns E until step 5).
- **D12b A second change while one runs is rejected at once** with `ERR change in progress: <op> <addr>`; cluster-ctl prints it and exits 1. Exit codes: 0 finished, 1 rejected or failed, 2 usage error. Rejected: queueing (more to manage and show, no checker benefit). Resolves Q4.
- **D12c Blocking:** `MRC.ADDNODE <addr>` / `MRC.REMOVENODE <addr>` on the coordinator reply only when the change has finished (`+OK`) or was refused (an error). cluster-ctl has no timeout (mrc-check's `--ctl-timeout` is the outer bound). If cluster-ctl's connection drops, the coordinator still finishes the change. Rejected: start-then-poll.
- **D12d Validating (nothing is touched yet; any failure = clear error, exit 1, no change):**
  - add-node: a valid `host:port`, not already a member; the node answers PING and reports 0 keys (`MRC.INFO`), i.e. "running and empty" as the spec requires; AND (REVISED R4) the node's `MRC.INFO` shows epoch 0, or its ID equals the given address (re-adding a removed node).
  - remove-node: the node is a member and not the last one (its data would have nowhere to go); every member answers PING.
  - Both (REVISED R9): every member's `MRC.INFO` reports the coordinator's current epoch E and its own address as its ID.
- **D12e Once step 1 has run, the change is always FINISHED, never rolled back.** Every step is idempotent (PREPARE for the same epoch, EXPORT, IMPORT overwrites, SETRING with a newer epoch), so a failed step is retried with backoff (e.g. 50ms doubling to 1s) until it succeeds, logging a warning and showing the stuck step in `status`. Rejected: abort and roll back (a second, riskier protocol). README sentence: "Before step 1 a change can be refused; after step 1 it can only be finished."
- **D12f Progress in `status`** (fills D6c's placeholder): operation and node, current phase, sources and targets, keys copied / keys frozen, elapsed time; e.g. `add-node 127.0.0.1:7101 · Copying · 37/41 keys · 0.12s`. `--json` carries the same fields. Also show the last change's result (finished / refused + reason).
- **D12g Empty ring:** unchanged from G14: the coordinator refuses to start without a `--node`, and D12d refuses to remove the last node, so the ring is never empty.
- **Builder notes:**
  - The coordinator talks to nodes through the D1.1 client; one connection per node per change is enough (requests within a change are sequential per node).
  - The removed node gets its step-6 `SETRING E+1` (it is a source) and is then forgotten; mrc-check's `--stop-node` stops it afterwards.
  - Tests: every phase transition; a second change rejected while one runs; each validation failure leaves the ring and every node untouched; a step that fails transiently (proxy hold) is retried and the change completes; cluster-ctl disconnecting mid-change does not stop it.

## Round 3 revisions (decided 2026-12-03, from the builder's M2 review of D8-D12)
The builder's M2 review found holes in the architect chat's D8-D12. Ruled by Goon; the affected lines above are marked REVISED.
- **R1 (H1, critical) Freeze by position, not by key list.** A key is frozen on the source iff `owns(E,key) && !owns(E+1,key)`, tested on every data command, so a key CREATED after PREPARE in a moving range is parked, not applied. Only the export cursor works over a snapshot (complete, because no new key can appear in a frozen range). The old wording ("the set of keys is fixed") would have applied such a write on the source and never exported it: a lost write.
- **R2 (H2, critical) Drop before acking step 6.** The source drops moved keys in short actor steps, and acks step 6 only when the drop is complete. Otherwise a leftover drop could delete a key that the NEXT change moved back and imported. Rejected: an IMPORT cancelling a pending drop; refusing PREPARE/IMPORT while a drop is pending.
- **R3 (H3, critical) Epoch guard on IMPORT and PREPARE; no timeouts on migration calls.** A node accepts `IMPORT e` and `PREPARE e` only while its own epoch is below `e`; otherwise it replies with an error and changes nothing. The coordinator's migration calls have no timeouts (like routers, Q7) and are retried only after a connection error. Otherwise an abandoned IMPORT arriving after the flip would overwrite newer client writes, and a late PREPARE would leave a stuck freeze marker.
- **R4 (H4) add-node identity check (lenient).** Validation also requires the node's `MRC.INFO` to show epoch 0, or an ID equal to the given address (allows re-adding a removed node by hand). Otherwise e.g. `add-node localhost:7001` for member `127.0.0.1:7001` passes validation, and step 4's SETRING is refused forever. Plus (H4 Q2): an error REPLY (not a connection error) during steps 1-7 is logged at error level and shown in status as `stuck: <reason>`; the step is still retried, never rolled back (D12e).
- **R5 (H5) Unknown outcome: retry reads only.** A request whose outcome is unknown is never retried, except GET, LRANGE, LLEN and EXISTS. SET joins the pushes. A delayed duplicate SET can be applied after a later SET and overwrite it, which mrc-check reports as a lost write.
- **R6 (H6) Check order on a node, per data command:** 1) if any key isn't owned under the node's current ring, refuse the whole command `-MRCMOVED <epoch>`; 2) else if any key is frozen, park the whole command; 3) else apply.
- **R7 (H7) The D11c budget starts at the first refusal or failure,** not when the command arrived (a SIGSTOP pause counts on tokio's monotonic clock).
- **R8 (H8) [SUPERSEDED by R13] Single-flight needs a minimum epoch.** A request refused with `MRCMOVED N` that joins a fetch returning an epoch below N fetches again (still single-flight).
- **R9 (added by the architect chat) Validation checks epochs and IDs.** Before step 1, every member must report the coordinator's current epoch E and its own address as its ID, which catches e.g. a node restarted by hand (back at epoch 0, empty).
- **R10 (N1, critical) A SETRING reply always means the node is FULLY at that epoch, drop included.** While a source's drop is pending, a SETRING for its current epoch (e.g. the coordinator retrying step 6 after a connection error) is PARKED and answered only when the drop has finished. Without this, D8's "equal epoch is acked at once" lets a retried step-6 SETRING be acked mid-drop, reopening H2. Every node reply in the protocol now means "the work is done"; no polling. (Builder's M2 second pass; a hole that R2 + D8 created together.)
- **R11 (N2) A connection-failure catch-up uses only a ring fetch that STARTED AFTER the failure.** The router may join a single-flight fetch only if it began after the failure, otherwise it starts a new one. Mirror of R8 (refusals need a minimum epoch; failures need a minimum start time). Without this, a fetch begun before a remove-node finished can still list the removed node, making a safe push retry look "unknown" (R5) and surfacing a G11 error.
- **R12 (N3) No timeouts on validation calls either.** D12d/R4/R9 refuse a change only on a DEFINITE answer: connection refused, wrong epoch or ID, keys > 0, not a member, or the last node. Slowness is never treated as failure anywhere in the protocol; mrc-check's `--ctl-timeout` (300s) bounds a process that never answers.
- **R13 (N4, replaces R8) A newer ring is always installed and TRIED.** After a refusal, a router installs any fetched ring that is newer than its current view and retries on it at once, even if that ring is older than the epoch N in the refusal (retrying on any view is safe: the node always checks, D9). Only if it is refused again and the fetched ring is NOT newer than its view does it back off (D11b: 5ms doubling, capped at 100ms) and fetch again. Failures still require a fetch started after the failure (R11). Why R8 was wrong: a target installs E+1 at step 4, before E+1 is published at step 5, so a router two changes behind could be refused with E+1 while the coordinator still publishes E; R8 made it re-fetch in a tight loop, stalling a key that wasn't even moving (breaks I4), although ring E already routed it to its correct owner. The D10e claim "a refused router always finds E+1" holds only for routers one change behind. (Builder's M2 writing pass.)
- **Assumptions recorded:** Q12's "a failure from a non-member is a safe retry" relies on ONE request per connection (a stopped node closes with FIN; a reply already sent still reaches a paused router). Pipelining to nodes would break it. EXPORT/IMPORT chunks are limited by bytes as well as by key count, so a chunk never exceeds the RESP size limits (wire details in the M3 plan).

## M4 clarifications (decided 2026-12-03, from the builder's M4 plan)
- **Plan:** approved as proposed: branch `m4-paused-router` from `main` (9810a94, already pushed, no pull needed). Part A tests (steps 1-5), Part B fixes only if Part A finds something (each fix first reported with a concrete failing message order), Part C gate (steps 7-8). No production changes are expected: router catch-up is per request and doesn't depend on the number of routers.
- **Test style:** new tests assert invariants and counts (every acknowledged write present, no duplicate pushes, a bounded number of ring fetches), never tight timings; any latency bound is generous. Lesson from the M3 flaky-test round (AI-10, AI-11).
- **M4-G1 (gate 2 vs R13):** mrc-check runs schedule steps one after another and `remove` blocks, so `stop,add,sleep:2,remove,cont` wakes the paused router two changes behind with both epochs already published; it never puts a router inside steps 4-5 where a refusal carries an unpublished epoch. Accepted: gate 2 is the black-box "two changes behind" run, and the in-process Router + proxy test (plan step 5) is the proof for R13's window. The limit is written in MIGRATION.md section 12. Rejected: short `--repeat` stop/cont cycles hoping to land in the window (timing luck; a pass proves little).
- **M4-G2 (holding step 4 in-process):** extend the testkit proxy to hold the reply to a NAMED command anywhere on a connection (parse RESP frames on the request side, reusing `common`'s RESP parser), so the coordinator's step-4 `MRC.SETRING` to one target can be held while router traffic through the same proxy flows. Test-only (D7c, extends M3-G12). Rejected: the fake coordinator (skips the real coordinator's step order) and a feature-flagged coordinator pause hook (a production hook).
- **M4-G3 (modelling a paused router):** in-process tests use proxies only: a client-side proxy in front of each router (plan step 1) plus the existing node-side holds. The real SIGSTOP/SIGCONT is the mrc-check gate's job. Rejected: spawning the router binary and sending `kill -STOP` from tests (Unix-only, leaves the D7b in-process model, duplicates the gate).
- **M4-G4 (gate runs):** gate 1 (default schedule, 2 routers, one paused) and gate 2 (`--schedule "sleep:5,stop,add,sleep:2,remove,cont,sleep:5"`) each run 3 times, each on a fresh cluster; all 6 must pass. Report per run: PASS/FAIL, ops, failed ops, violations, max latency, run id, history file. Before gate 2, confirm `scripts/check.sh` passes `--schedule` through to mrc-check.
- **check.sh header comment** noting the R13 schedule (plan step 7): allowed; ask before editing as usual.
- **M4-G5 (step 4 dependency):** `tokio-util.workspace = true` added to `crates/testkit` so the proxy can call `common`'s `RespCodec`/`ReplyCodec` through the `Decoder` trait. It is already in the workspace and `Cargo.lock` at the same version: nothing new is downloaded, no production change. Rejected: re-exporting `Decoder` from `common` (changes a production API for a test) and a hand-written parser in testkit (a second parser to keep correct; contradicts M4-G2).
- **M4-G6 (M3 flake in `routed_change`, found in step 4):** under load (load average ~7), `routed_change` fails about 1 run in 5 on `main` too, so it predates M4. One failure is a client-visible G11 (`ERR internal error: storage node unavailable`) on a push. Hypothesis (not yet proven): the test proxy accepts the router's connection, then fails its own connect to the node and closes the caller; the router therefore sees "broke after sending" (unknown outcome, so G11 for a push under R5) instead of "connect failed, never sent" (safe retry under Q9), which is what it would see when connecting to a node directly. Handled as Part B on `m4-paused-router`, before step 5, one commit each:
  1. The proxy logs its own target-connect failures; confirm the hypothesis from a failing run. If the evidence points at the router or a node instead, STOP and report the failing message order (no fix without it).
  2. If confirmed: the proxy keeps retrying its connect to the target (with a short backoff) instead of dropping the caller, so a transient failure looks like a slow network, which is the spec's failure model. Rejected: "refuse before accepting" (the OS completes the TCP handshake before `accept`, so the caller's connect succeeds anyway).
  3. Rewrite the sleep-based check at `routed_change.rs:102` (`done > 0 && done < 60` after 300ms) as a count/state check (test style rule above).
  4. Done when `routed_change` passes 15 runs under the same kind of load with 0 failures.
- **M4-G7 (revises M4-G6's plan after item 1's evidence, decided 2026-12-03):** in 30 runs of `cargo test --workspace` plus 10 back-to-back `routed_change` runs, the proxy's own connect to its target never failed, but the G11 did not recur either, so the proxy hypothesis is neither confirmed nor ruled out: the cause of the G11 is UNKNOWN. Other failures seen: the line-102 sleep check (5 of 6) and a test client's connect to a router proxy timing out (`Os code 60`) under load (load ~3-4, ~3,100 sockets in TIME_WAIT, `somaxconn` 128). Possible real-world path to keep in mind (not proven): if a node's accept queue overflows, a router's connect may look successful and then be reset after a push is sent ("broke after sending", so G11 even in production). New plan, replacing M4-G6 items 2-4:
  1. Commit the proxy's connect-failure counter and `warn!` (item 1 as built).
  2. Item 3 now: rewrite the `routed_change.rs:102` sleep check as a count/state check.
  3. OS check, no code: the tight `routed_change` loop with and without 35s gaps between runs (> 2x MSL, so TIME_WAIT clears), comparing failure rates; Goon checks whether `routed_change` ever failed in CI on Linux.
  4. Add `tracing-subscriber` (already in the workspace) to `crates/testkit` NOW: a test-only subscriber using the test writer, so router, node and proxy debug logs print in a failing test's output (`cargo test` hides output of passing tests). A G11 is rare, so the logs must be in place before it recurs.
  5. The retrying proxy (M4-G6 item 2) stays on hold unless the logs show the proxy caused a G11.
  6. If a G11 recurs: STOP and report the failing message order from the logs before any fix.
  7. Gate rule: any client-visible error (G11 or other) in an mrc-check gate run fails the gate and is investigated from the logs.
  8. Done when `routed_change` passes 15 back-to-back runs and 5 runs of `cargo test --workspace` pass, all with 0 failures, or when a recurring failure has been explained and fixed.
- **M4-G8 (cause found, decided 2026-12-03, from M4-G7's loop 2 run 15):** loopback TCP connects across the whole machine stalled for ~7.8s and then all timed out at once (`os error 60`) in three unrelated tests; TIME_WAIT was low (333), so the TIME_WAIT idea is dropped. Each test proxy whose own connect failed dropped the caller it had already accepted, so the caller (here the coordinator) saw a RESET. This is the proxy mechanism from M4-G6, now observed: with a router as the caller, a push gets exactly the G11 seen in step 4. The router and node logic are cleared. Decisions:
  1. **Retrying proxy** (activates M4-G7 item 5): when its connect to the target fails, the proxy keeps the accepted caller and retries the connect with a short backoff, logging a `warn!` and counting each failure, until it succeeds. A stall then looks like a slow network (the spec's failure model) instead of a reset the failure model rules out.
  2. **Coordinator validation (revises M3-G7 narrowly, extends R12):** a connect that TIMES OUT is slowness, not a definite answer: the coordinator retries it with a short backoff and no deadline, and `status` shows `stuck: connecting to <addr>: timed out, retrying`. A connect that is REFUSED stays a definite refusal (bad address, e.g. no node started there). A RESET during validation is still refused as in M3-G7 (nothing was touched). After step 1 everything is retried anyway (D12e).
  3. **Router:** a connect that times out is "never sent" (Q9), so it is retried within the 20s budget, pushes included. The builder confirms a test covers this and adds one if missing.
  4. **testkit's default `within` goes from 10s to 30s**, matching mrc-check's per-command limit (S16): a test then fails only where mrc-check would.
  5. **Root cause on the Mac:** a read-only `log show` of the system log for 22:43:49-22:43:59 local time (2026-12-03) is approved. Suspects: a VPN or firewall network extension, or another network-stack event.
  6. After 1-4, rerun M4-G7's loops: 15 back-to-back `routed_change` at debug, 15 at `RUST_LOG=warn`, and 5 runs of `cargo test --workspace --no-fail-fast`. M4-G7's done condition and stop rule are unchanged.
  7. **Gate hygiene:** VPN off and no heavy apps running during mrc-check gate runs and the stability loops; record the machine's load average with each gate run.
- **M4-G9 (revises M4-G8's root-cause note, decided 2026-12-03):** the "333 sockets in TIME_WAIT" behind M4-G8 was measured BEFORE the loop; by its run 15 there were thousands (5,019 after a 15-run loop). Both observed stalls hit run 15 of a back-to-back loop; none hit 10 runs at a loop's start or 10 runs spaced 35s apart; a whole-suite failure started with 2,737 in TIME_WAIT. So loopback TIME_WAIT build-up is again the prime suspect (a known macOS issue: a connect reusing a port pair still in TIME_WAIT can stall). Not proven; the root-cause hunt is closed (time-box): `systemextensionsctl` shows no VPN, filter or firewall extension, and `netstat -s` counters don't count loopback. The stall also hits DIRECT loopback connects (router unit tests with no proxy), so it is the machine, not the proxy. Every production budget is longer than the ~7.8s stall (router 20s, mrc-check 30s per command, coordinator no deadline after M4-G8 item 2); only tests with short deadlines fail. Decisions:
  1. **Test deadlines:** every test deadline that a stall could hit is at least 10s (e.g. the R7 test's 2s budget and `startup::tests::giving_up_reports_why`'s short deadline), in the spirit of M4-G8 item 4. Where a raised deadline is waited out on EVERY run (a give-up test), the builder reports the added time first; a few seconds is acceptable.
  2. **TIME_WAIT hygiene for mrc-check gate runs:** before each gate run, wait until fewer than 1,000 sockets are in TIME_WAIT (`netstat -an -p tcp | grep -c TIME_WAIT`) and record the count with the run (with the load average, M4-G8 item 7).
  3. **The 15 back-to-back `routed_change` runs stay REQUIRED, with no cooldown** (M4-G7's done condition). After M4-G8 items 2-4 and item 1 above, every budget exceeds a stall, so the cluster must ride out stalls: a clean back-to-back loop is the proof. Cooldowns are only for gate runs, to get a clean latency baseline.
- **M4-G6 lesson (revises how D7e is run):** the "5 runs in a row" check for a new concurrency test runs the WHOLE workspace suite (`cargo test --workspace`) 5 times, not the test alone, because parallel load is what exposed this flake. Applies from step 5 onward and to the M4 merge.

## M3 clarifications (decided 2026-12-03, from the builder's M3 plan)
- **Plan:** the 26 steps as proposed, in four parts: A common (1-5), B node (6-12), C testkit/coordinator/cluster-ctl (13-19), D router (20-24), E end to end (25-26). One branch `m3-live-membership` with review checkpoints after steps 5, 12, 19 and 24 (M3-G13; rejected: m3a/b/c, because merging the coordinator before the router would leave `main` with routers leaking `MRCMOVED` to clients). Every step leaves `cargo test` passing; every new concurrency test passes 5 runs in a row before the milestone merges (D7e).
- **Wire formats:** approved as proposed in the plan (all arguments bulk strings, strict integers, case-insensitive names; ring body `<epoch> <vnodes> <member>...` sorted and unique; members and IDs pass the `--advertise` check):
  - `MRC.SETRING <id> <epoch> <vnodes> <member>...` -> `:<node epoch afterwards>`.
  - `MRC.PREPARE <id> <E+1> <vnodes> <member>...` -> `:<snapshot keys>` (a repeat returns the same number); R3 guard.
  - `MRC.EXPORT <E+1> <cursor> <count>` -> `*2 :<next> *<n>[entry...]`, entry `*3 $key $"string" $value` or `*3 $key $"list" *<m>[$item...]` with m >= 1; `next` is 0 when done; count 1..=1024 (coordinator sends 256).
  - `MRC.IMPORT <E+1> <entry>...` flat (`<key> string <value>` or `<key> list <m> <item>xm`) -> `:<keys stored>`; R3 guard; a key repeated within one IMPORT is an error.
  - `MRC.ADDNODE <addr>` / `MRC.REMOVENODE <addr>` -> `+OK` only when finished, or one of the validation errors listed in the plan.
  - `MRC.INFO` (node) gains `id:` (empty before the first SETRING). `MRC.STATUS` -> `[epoch, [[member, keys|null]...], change|null, last|null]` with `change = [op, addr, phase, stuck|null, [sources], [targets], copied, frozen, elapsed_ms]` and `last = [op, addr, "finished"|"refused", reason|null, elapsed_ms]`.
  - Chunk limits (shared constants): a chunk stops before the entry that would exceed 256 keys, 1 MiB of payload, or 65,536 values; an entry too big on its own goes alone, so the copy always progresses.
- **M3-G1 Exit gate:** M3's gate is mrc-check with 1 router and NO `--router-pid`, so its default schedule is `sleep:5,add,sleep:5,remove,sleep:5`. Pausing is M4's gate (D7d). `check.sh` gains a switch (e.g. `MRC_CHECK_ROUTERS=1`).
- **M3-G2:** if an initial node answers the coordinator's startup push with an epoch other than 1 or an ID error, the coordinator exits 1 with the reason (a definite misconfiguration).
- **M3-G3:** while a node is dropping, any SETRING, PREPARE or IMPORT it receives is parked until the drop finishes (extends R10; an IMPORT applied during a drop could otherwise be deleted by it, which is H2 again).
- **M3-G4:** a SETRING to a frozen node whose epoch is newer than the node's but not the frozen epoch is an error reply with no change (shows as stuck).
- **M3-G5:** the PREPARE snapshot may scan all keys in one actor step; measured in D13.
- **M3-G6:** a list too big for RESP's array limits (about 1,048,570 items) cannot migrate: documented as a limit (like G8), with a clear `stuck:` reason. Rejected: refusing at PREPARE (a rollback after step 1, breaks D12e) and an append-mode IMPORT.
- **M3-G7:** a connection reset during validation refuses the change (nothing was touched).
- **M3-G8 (confirmed):** "not a member" is judged on the newest ring known after a fetch that started after the failure, never the request's own older view (a removed node can be re-added). The 20s budget is checked only between attempts: it can cut a ring fetch or a backoff short, but never a request to a node, so a parked retry may run past 20s.
- **M3-G9:** the copy runs sources one after another, one connection per node.
- **M3-G10:** during a change, `status` lists the published ring's members plus the node being changed.
- **M3-G11 (revises M1-G19):** a node's `ERR max number of clients reached` is RETRIED within the 20s budget: the node rejects the connection without reading, so nothing was applied (same logic as a failed connect, Q9).
- **M3-G12:** test-only tools in `crates/testkit`: per-connection holds chosen by the first command on the connection, `cut()` (close the caller's side, deliver held bytes later as a late copy), and a scripted fake coordinator. No production hooks (D7c).
- **M3-G13 (Part A/B notes from the build):** a malformed `MRCMOVED` is never retried: the router gives the client the G11 error and logs at error level (a node bug might have applied the command first). "The same ring" for PREPARE repeats and the frozen SETRING compares the WHOLE ring (epoch, vnodes, members), not just the epoch.
- **M3-G14:** a node frozen for a change refuses `MRC.IMPORT` with an error reply (shows as stuck). A source is never a target in the same change (`Split`), so this can only be a coordinator bug; refusing beats silently storing keys the node doesn't own.

## M1 clarifications (decided 2026-12-02, from the builder's M1 plan)
- **Plan:** the 20 steps as proposed (rustfmt, CI, reply decoding, client, ring, ranges/diff, MRC.RING, per-role session, shared accept loop, node MRC.INFO, coordinator, router connections, routing + EXISTS split, router binary, in-process cluster + proxy, cluster-ctl status, scripts, README). Exit check: test, clippy and fmt pass; each new concurrency test passes 5 times in a row (D7e); plus a `check.sh --schedule ""` smoke run.
- **Q1 How a router learns the ring (M1 only; live updates are D8):** `MRC.RING` (no arguments) on the coordinator replies with a RESP array `[epoch (integer), vnodes (integer), [members (bulk strings, sorted)]]`. Strictly validated: exactly 3 elements, epoch >= 1, vnodes within bounds (G6), members unique and non-empty UTF-8; anything else is logged and refused. A router fetches the ring BEFORE binding its port, retrying for 10s, then exits 1.
- **Q2 Router-to-node connections:** a pool per node. One request per connection at a time; a connection returns to the pool only after a complete reply; on any error or cancellation it is dropped, never reused (otherwise a late reply would go to the next request). The pool lock covers only the push/pop, never an `.await`. No request timeouts (Q7) and no retries (D11). Rejected: one shared pipelined connection per node (a stalled moving key would block unrelated keys behind it on the same connection).
- **G1:** one `cargo fmt` commit first; CI enforces it from then on.
- **G2:** coordinator default port is `7070` (see D5a).
- **G3 Ring ranges:** make the ambiguity impossible in the type: `Range::Full` (a single owner owns the whole ring) vs `Range::Span { lo, hi }` meaning `(lo, hi]` with `lo != hi`. Zero-width ranges from equal (tied) tokens are dropped. Ring diff uses `Option` owners so empty rings are representable.
- **G4:** the D7b/D7c harness lives in `crates/testkit` (dev-dependency only, never in a binary).
- **G5:** the accept loop moves into `common` and is shared by node, router and coordinator, with per-role logging.
- **G6:** `--vnodes` must be in `1..=65536`.
- **G7:** reply decoding limits: nesting depth 8; simple-string/error/integer lines up to 64 KiB.
- **G8:** keep D1.1's size limits; an LRANGE reply over 1,048,576 items fails through a router (documented in the README; mrc-check caps lists at 300).
- **G9:** nodes (and routers) take `--advertise host:port`, defaulting to `bind:port`, and required when binding a wildcard address; used for `MRC.INFO` and logs. See Q8 for the M3 rule about a node's ID.
- **G10:** in M1 a node reports `epoch:0` (no ring yet); the coordinator starts telling nodes about the ring in D8.
- **G11:** if a router can't reach a node: reply `ERR internal error: storage node unavailable`, no retry, and keep the client connection OPEN.
- **G12 Key counts for status:** the coordinator aggregates. New `MRC.STATUS` on the coordinator returns epoch, members with key counts (fetched live from each node via `MRC.INFO`, ~1s timeout per node, `?` when silent) and change progress; `cluster-ctl status` makes this one call and needs only the coordinator's address.
- **G13:** `serde_json` in `cluster-ctl` only, for `--json` (new dependency, approved).
- **G14:** the coordinator refuses to start without at least one `--node`; duplicate members are refused. Starting from an empty ring is revisited in D12.
- **G15:** the coordinator answers `PING` and its `MRC.*` commands; everything else is an unknown command.
- **G16:** `MRC.INFO` includes `pid`; `start-node.sh` checks that the process answering `PING` on the port has the pid it started (`$!`) before printing the address.
- **G17:** stop scripts check the process name for a pid (e.g. `ps -p <pid> -o comm=`) before killing it; a stale pid file naming another program is reported and skipped.
- **G18:** `--port` stays required on every binary; the scripts pass the D5a ports.
- **Builder defaults accepted:** multi-key EXISTS asks owners one after another; accepted sockets get `TCP_NODELAY`; log timestamps at the formatter's microseconds (finer than D6a); a reply taking over 1s logs a warning without being cancelled; `cluster-ctl --coordinator` defaults to `127.0.0.1:7070`.
- **S13 check approved:** the builder may briefly run the local Redis 8.10.2 in cluster mode on a free port with a temp config file, test `SELECT 1`, `SELECT 5000000000` and `SELECT abc`, then shut it down, and report the exact replies so S13 can be confirmed.
- **Added during the build (2026-12-03):**
  - **G5b:** the per-connection loop (read, session rules, reply, protocol errors) also lives in `common`; each process supplies only its answers to data and internal commands, so protocol-error handling exists once.
  - **G9 placement:** `--advertise` lands for the node in step 10 and for the router in step 14. The coordinator has no `--advertise` (G9 covers nodes and routers only).
  - **G19 [REVISED by M3-G11: now retried] Node at its connection cap:** a router treats a node's exact `ERR max number of clients reached` reply as "node unavailable": the client gets the G11 reply and that pool connection is dropped. The text is one shared constant (`OVER_CAP`). Rejected: passing it through (leaks internal state) and removing the cap.
  - **MRC.STATUS:** recognized since step 8; its reply is built in step 16 together with `cluster-ctl status` (it had no step because G12 was added after the plan).
  - **D7e note:** "5 runs in a row" missed a ~1-in-15 port race (steps 9-10). Tests must never find a free port, release it, and reuse it; bind port 0 and read the real port instead.

<!-- Template:
## D#: [title]
- **Status:** decided / open / revised
- **Options considered:** A) ... B) ... C) ...
- **Chosen:**
- **Why:**
- **No-lost-write / ownership impact:**
- **Builder notes:** (anything concrete the agent must follow)
-->
