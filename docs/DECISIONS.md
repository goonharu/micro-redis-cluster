# Design Decisions: Micro-Redis Cluster (Mini 3)

Source of truth for the builder. Only Goon (via the architect chat) edits this file.

## Progress
- Decisions: 0 / 13 decided
- Phase: 1 (design), Round 1 in discussion
- Last updated: 2026-12-01

Legend: ⚪ not started · 🟡 in discussion · ✅ decided · 🔁 revised

### Decision tracker
| ID  | Topic                                                  | Round           | Status | Needed by |
|-----|--------------------------------------------------------|-----------------|--------|-----------|
| D1  | Starting code base (own Mini 2 / reference / hybrid)   | 1 Foundations   | 🟡     | M0        |
| D2  | Repo layout (one crate vs workspace)                   | 1 Foundations   | 🟡     | M0        |
| D3  | Internal protocol (RESP commands / tarpc / custom)     | 1 Foundations   | 🟡     | M1        |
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
_No decisions yet._

<!-- Template:
## D#: [title]
- **Status:** decided / open / revised
- **Options considered:** A) ... B) ... C) ...
- **Chosen:**
- **Why:**
- **No-lost-write / ownership impact:**
- **Builder notes:** (anything concrete the agent must follow)
-->
