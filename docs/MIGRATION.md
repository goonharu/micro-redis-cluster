# Migration plan: how keys move without losing a write

This is the written plan for live membership changes (milestone M2). It describes
which messages are sent, in what order, and why no acknowledged write is lost.
It is derived from `docs/DECISIONS.md` (D8-D12 and the Round 3 revisions R1-R12),
which wins on any conflict. Nothing here is built yet: M3 builds it with one
router, M4 with several routers and one paused.

## 1. Scope and goals
The cluster must keep these promises while a node is added or removed, in this
order of priority:

1. **No acknowledged write is lost.** Once a client got a reply to a write, every
   later read (once the cluster is quiet) sees that write or a later one.
2. **No key is served by two nodes at once.**
3. **Clients never see an internal error, refusal or timeout.**
4. **Only keys that are moving stall, and only briefly.**
5. Performance.

Linearizability is not required: a read in the middle of a migration may return
a slightly old value. Out of scope: crashes, replication, persistence, and more
than one membership change at a time (a second one is rejected).

The failure model (SPEC): nothing crashes, the network delivers every message
but may be slow, and a router may be paused (SIGSTOP) and resumed later. So the
protocol never treats slowness as failure, and never uses a timeout to decide
anything.

| Decision | Topic | Section |
|---|---|---|
| D8, R10 | How nodes and routers learn a new ring | 2, 3 |
| D9, R6 | Ownership check and refusal on nodes | 4 |
| D10, R1-R3 | Freeze, copy, flip | 4, 5 |
| D11, R5, R7, R8, R11 | Router retry and catch-up | 6 |
| D12, R4, R9, R12 | Coordinator state machine, cluster-ctl | 5, 10 |

## 2. Who knows what, and when
A ring is fully described by `{epoch, vnodes, members}`: every process builds the
same ring from those with the same function (D4). The epoch goes up by one with
every membership change. A change from ring E to ring E+1 is the unit of
everything below.

| Party | What it holds | When it changes | Role |
|---|---|---|---|
| Coordinator | The authoritative ring, and the change in progress | Picks E+1 when a change starts; **publishes** E+1 (answers it to `MRC.RING`) only at step 5 | Drives every step, carries the data |
| Storage node | Its own ID, its current ring, and during a change the frozen predicate and the parked requests | Only when the coordinator pushes `MRC.SETRING` (or `MRC.PREPARE`), and only to a newer epoch | **The safety check:** applies a command only if it owns every key right now |
| Router | A `View {epoch, ring, pools}` | Lazily: only after a node refuses it or a connection fails, by fetching `MRC.RING` | Routes; may be stale for as long as it likes |

**Key principle (D8).** A stale router is never a correctness problem: the node
refuses, and the router catches up. A stale node would be, so what a node
believes, and exactly when, is controlled by the coordinator, which waits for
every node's acknowledgement before the next step.

**Who a node is (D4, D8, R4, R9).** A node's ID is the address string given to
`cluster-ctl add-node`, exactly as typed. The first `MRC.SETRING` a node receives
fixes its ID; a later one with a different ID is refused. A node that has never
received a ring is at epoch 0 and owns nothing.

**The three kinds of node in a change.** Comparing ring E with ring E+1 gives the
ranges that change owner (D4). In one change each node is exactly one of:

- **source:** owns, under E, keys it won't own under E+1;
- **target:** owns, under E+1, keys it didn't own under E;
- **unaffected:** owns the same keys under both.

No node is ever both a source and a target: with consistent hashing, add-node
only moves keys TO the new node, and remove-node only moves keys FROM the
removed one. So add-node has one target and usually several sources;
remove-node has one source and usually several targets.

## 3. Messages
All of them are RESP2 commands on the receiver's normal port (D3). Exact wire
formats are fixed in the M3 plan; the fields below are what each must carry.
Every internal reply is validated strictly; a malformed one is logged and
treated as an error reply, never a panic.

**Every reply means the work is done (R10).** No message is acknowledged
before its effect is complete, and a repeated message is acknowledged only once
the original's effect is complete. So the coordinator never polls, and an ack
can always be trusted.

### Coordinator to node
| Message | Sent at | Effect on the node | Guard | Reply |
|---|---|---|---|---|
| `MRC.SETRING <id> <E> <vnodes> <members...>` | startup (epoch 1); steps 4, 6, 7 | Installs the ring inside the actor, between two commands. As a source (step 6): unfreezes, answers every parked request `-MRCMOVED <E>`, drops the moved keys, then replies | Installs only if `E` is newer than its epoch. Equal or older: no change. While a drop is pending, a SETRING for the current epoch is **parked** until the drop finishes (R10). A different `<id>` than the one fixed: error | `:<epoch>`, the node's epoch afterwards |
| `MRC.PREPARE <id> <E+1> <vnodes> <members...>` | step 1, sources only | Freezes every key with `owns(E,key) && !owns(E+1,key)`, and snapshots the existing frozen keys for export (R1) | Only while its own epoch is below E+1 (R3). Same E+1 again while frozen: no change (idempotent). A different epoch while frozen: error | Ack; proposed to carry the snapshot size, for `status` (D12f) |
| `MRC.EXPORT <E+1> <cursor> <count>` | step 2 | None (read-only): the next chunk of the snapshot, as `[key, type, value]` with whole values, plus the next cursor | Only while frozen for E+1 | The chunk |
| `MRC.IMPORT <E+1> <key> <type> <value>...` | step 3, targets only | Stores each key, overwriting any whole value, without the ownership check. The node still refuses these keys until it installs E+1 | Only while its own epoch is below E+1 (R3) | Ack |
| `MRC.INFO` | validation (and `status`) | None | | `role`, `addr`, `id`, `epoch`, `keys`, `pid` |

Chunks are limited by key count (about 256) and by bytes, so that no chunk
exceeds the RESP size limits. The cursor indexes the snapshot taken at PREPARE,
which cannot change while frozen, so a repeated EXPORT with the same cursor
returns the same chunk.

### Router to coordinator, router to node
| Message | Effect | Reply |
|---|---|---|
| `MRC.RING` (to the coordinator) | None | `[epoch, vnodes, [members]]`, the last **published** ring |
| Data commands (GET, SET, RPUSH, LPUSH, LRANGE, LLEN, EXISTS), plain Redis on the wire, with no epoch (D9a) | Applied, parked, or refused (section 4) | The normal Redis reply, or `-MRCMOVED <node-epoch>` |

`-MRCMOVED <node-epoch>` is the only refusal (D9b). It always means that nothing
was applied (D9c), and it is never passed to a client.

### cluster-ctl to coordinator
| Message | Reply |
|---|---|
| `MRC.ADDNODE <addr>` / `MRC.REMOVENODE <addr>` | Only once the change has finished (`+OK`), or at once if it is refused (an error). See section 10 |
| `MRC.STATUS` | Epoch, members and key counts, progress of any change |

## 4. What a node does with a data command
_TODO_

## 5. One membership change, step by step
_TODO_

## 6. The router: retry and catch-up
_TODO_

## 7. Single-key traces
_TODO_

## 8. Why no acknowledged write is lost
_TODO_

## 9. Slowness, pauses and stuck steps
_TODO_

## 10. cluster-ctl
_TODO_

## 11. Limits and later work
_TODO_

## 12. How the tests prove it
_TODO_
