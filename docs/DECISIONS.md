# Design Decisions: Micro-Redis Cluster (Mini 3)

Source of truth for the builder. Only Goon (via the architect chat) edits this file.

## Progress
- Decisions: 3 / 13 decided
- Phase: 1 (design), Round 1 done, Round 2 next
- Last updated: 2026-12-01

Legend: ⚪ not started · 🟡 in discussion · ✅ decided · 🔁 revised

### Decision tracker
| ID  | Topic                                                  | Round           | Status | Needed by |
|-----|--------------------------------------------------------|-----------------|--------|-----------|
| D1  | Starting code base (own Mini 2 / reference / hybrid)   | 1 Foundations   | ✅     | M0        |
| D2  | Repo layout (one crate vs workspace)                   | 1 Foundations   | ✅     | M0        |
| D3  | Internal protocol (RESP commands / tarpc / custom)     | 1 Foundations   | ✅     | M1        |
| D4  | Virtual node placement on the ring                     | 2 Static cluster| ⚪     | M1        |
| D5  | Ports, startup scripts, pid files                      | 2 Static cluster| ⚪     | M1        |
| D6  | Logging + `cluster-ctl status` output                  | 2 Static cluster| ⚪     | M1        |
| D7  | Testing strategy                                       | 2 Static cluster| ⚪     | M1        |
| D8  | How ring/epoch updates reach routers and nodes         | 3 The heart     | ⚪     | M3        |
| D9  | Ownership check + refusal reply on storage nodes       | 3 The heart     | ⚪     | M3        |
| D10 | Migration strategy                                     | 3 The heart     | ⚪     | M3        |
| D11 | Router retry + catch-up rules                          | 3 The heart     | ⚪     | M3        |
| D12 | Coordinator state machine + cluster-ctl semantics      | 3 The heart     | ⚪     | M3        |
| D13 | Experiments + benchmark tooling                        | 4 Proof         | ⚪     | M5        |

Rounds 1-2 unblock building M0-M1. Round 3 is designed while M0-M1 are built.

### Milestones
| M  | Goal                                                                      | Spec pace | Needs    | Status |
|----|---------------------------------------------------------------------------|-----------|----------|--------|
| M0 | Scaffold: layout, strip Mini 2 extras, add LRANGE/LLEN/EXISTS, node tests | -         | D1-D3    | ⚪     |
| M1 | Static cluster: fixed ring, routers route, cluster-ctl status, start script | Day 2   | D4-D7    | ⚪     |
| M2 | Migration plan written: messages, order, single-key sequence, proof sketch | Day 3    | D8-D12   | ⚪     |
| M3 | Live add-node / remove-node with epochs + refusals; checker, 1 router     | Day 6     | M2       | ⚪     |
| M4 | Several routers, one paused; checker passes                               | Day 7     | M3       | ⚪     |
| M5 | Experiments: balance, movement, migration latency, router overhead        | Day 8     | D13, M4  | ⚪     |
| M6 | Hardening, tester-agent audit, README, tag 1.0.0                          | Day 9     | M5       | ⚪     |

### Open questions (for Goon)
- Q1: Demo date / deadline?
- Q2: Tools repo URL + access (reference micro-redis client, mrc-check)?
- Q3: Demo-day helper?
- Q4 (-> D12): If cluster-ctl rejects a membership change because one is already running, what exit code and message?
- Q5 (-> M2): Where does the written migration plan live? Proposal: docs/MIGRATION.md (builder writes it), README summarizes and links.
- Q6 (-> D5): Pid files must match mrc-check's `--router-pid @run/router-<port>.pid` form.
- Q7 (-> D11, input from builder sanity check): replies are never lost (SPEC failure model) but can be late, and a router
  can be paused mid-request. So RPUSH/LPUSH may be retried only after an explicit refusal from the node, never after a
  timeout or reconnect, and pushes can't have a client-facing timeout. Decide the exact rule in D11.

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
- S13 (🟡 to verify): SELECT with any index other than 0 returns the Redis Cluster reply. Candidate text:
  `ERR SELECT is not allowed in cluster mode` (confirm the exact string against real Redis in cluster mode before M0).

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
- **D2.4 SELECT semantics (clarifies S1):** `SELECT 0` returns `+OK` at any point in a session (Redis Cluster behavior); Mini 2's "SELECT only as the first command" window is removed. Any other index is an error whose exact text stays `TODO(S13)` until S13 is confirmed.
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
  - Routers must never forward `MRC.*` commands from clients. A client sending one gets the standard Redis unknown-command error.
  - The exact command set is defined in D8-D12. The ring/membership encoding is defined in D4/D8.
  - Validate every internal reply strictly; a malformed internal message is a bug to log, never a panic.

<!-- Template:
## D#: [title]
- **Status:** decided / open / revised
- **Options considered:** A) ... B) ... C) ...
- **Chosen:**
- **Why:**
- **No-lost-write / ownership impact:**
- **Builder notes:** (anything concrete the agent must follow)
-->
