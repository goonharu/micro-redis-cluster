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
Each node has one actor task that owns all of its data and handles one message
at a time (D1). Every data command, from a router or from anyone else, goes
through this decision inside the actor, **in the same synchronous step as
applying it** (D9a, R6):

1. If any key of the command is not owned by this node under its **current**
   ring: refuse the whole command with `-MRCMOVED <current epoch>`. A node with
   no ring yet (epoch 0) owns nothing, so it refuses everything with
   `-MRCMOVED 0`.
2. Otherwise, if the node is frozen and any key is frozen
   (`owns(E,key) && !owns(E+1,key)`): **park** the whole command. It is not
   applied; it waits in the actor's state.
3. Otherwise: apply it and reply.

PING, SELECT and `MRC.*` commands are never checked. The router's epoch is not
sent and not checked: what matters is who owns the key right now, not what the
router believes.

Because the check and the apply are one actor step, nothing can happen between
them: a command is either refused or parked (and then nothing was applied), or
applied against the ring that allowed it. This is what makes a refused push safe
to retry (D9c).

A multi-key command (EXISTS) is never half-handled: it is refused as a whole,
parked as a whole, or applied as a whole (D9d, R6). The frozen test is
per key position, so a key that doesn't exist yet is frozen too if its position
is in a moving range (R1).

### The states of a node during one change
```
            source:  PREPARE E+1          SETRING E+1            drop done
  Serving(E) ──────────────────▶ Frozen ─────────────────▶ Dropping ─────────▶ Serving(E+1)
      │
      │     target / unaffected: SETRING E+1
      └──────────────────────────────────────────────────────────────────────▶ Serving(E+1)
```

| State | Keys moving away | Other keys | Coordinator messages |
|---|---|---|---|
| Serving(E) | (none yet) | Check, then apply | PREPARE E+1 freezes (sources). IMPORT E+1 stores (targets, also at epoch 0). SETRING E+1 installs |
| Frozen (source, steps 1-6) | **Parked** | Applied as usual | EXPORT answers chunks; PREPARE E+1 again: no change; SETRING E+1 installs and moves to Dropping |
| Dropping (source, inside step 6) | Refused `MRCMOVED E+1` (not owned under E+1) | Applied as usual | SETRING E+1 again is **parked** until the drop finishes (R10) |
| Serving(E+1) | Refused (not owned) | Check, then apply | Late PREPARE E+1 or IMPORT E+1: error, no change (R3) |

When SETRING E+1 reaches a frozen source, in one actor step it installs E+1,
leaves the frozen state, and answers every parked request `-MRCMOVED <E+1>`.
Then it drops the moved keys in short steps (other commands run in between) and
replies to the coordinator only when the last one is gone (R2), together with
any repeated SETRING E+1 that was parked meanwhile (R10). The parked clients are
released before the drop, so the drop adds nothing to their stall.

Steps are short: EXPORT, IMPORT and the drop each work on one chunk (about 256
keys) per actor step, so a node keeps serving its keys that aren't moving
throughout a change.

## 5. One membership change, step by step
The coordinator runs the change as one task, step after step, and moves to the
next step only after **every** node involved in the current one has acknowledged
it. `MRC.RING`, `MRC.STATUS` and `MRC.INFO` keep being answered throughout.

| Step | Coordinator state (D12a) | Messages | Afterwards |
|---|---|---|---|
| 0 | Validating | `PING`, `MRC.INFO` to the new node (add) and to every member | Nothing touched. Any definite problem: refused (section 10) |
| 1 | Preparing | `MRC.PREPARE E+1` to every source | Moving keys are frozen: nobody applies them |
| 2-3 | Copying | `MRC.EXPORT` from each source, `MRC.IMPORT` of each chunk into each key's target (its owner under E+1) | Every target holds a copy of its incoming keys, and still refuses them |
| 4 | InstallingTargets | `MRC.SETRING E+1` to every target | Targets own and **serve** the moved keys |
| 5 | Publishing | (none: the coordinator's own state) | `MRC.RING` answers E+1 |
| 6 | ReleasingSources | `MRC.SETRING E+1` to every source | Parked requests answered `MRCMOVED E+1`; moved keys dropped; then acked |
| 7 | InstallingOthers | `MRC.SETRING E+1` to every unaffected node | Every member is at E+1. `+OK` to cluster-ctl, back to Idle |

In remove-node, the removed node is the only source: it gets step 6 like any
source, then it is forgotten, and it can be stopped safely.

### The two ordering rules
- **Copy before flip.** Targets install E+1 (step 4) only after every key they
  will own has been imported (step 3), and sources are frozen from step 1, so the
  imported values are final.
- **Publish between targets and sources (D10e).** E+1 is published (step 5) only
  after every target has installed it, and before any source is released. So a
  router that is refused by a source at step 6 always finds E+1 at the
  coordinator, and a router at E+1 is never refused by a target that hasn't
  installed it yet.

Unaffected nodes can install E+1 last (step 7), or not at all for a while: they
own the same keys under both rings, so whether they are at E or E+1 changes
nothing they apply (only the epoch number in a refusal, which a router only gets
if its view is older than E, and then the coordinator has something newer).

### Retries and stuck steps (D12e, R3, R4, R12)
Before step 1 a change can be refused; after step 1 it can only be finished.

- No message to a node has a timeout. A slow node is waited for.
- After a **connection error**, the message is sent again on a new connection,
  with backoff (50ms doubling to 1s). Every message is idempotent before its
  epoch is installed, and the epoch guards (R3) make a late copy of an old message
  harmless after it.
- After an **error reply**, the step is also retried, never rolled back, but
  logged at error level and shown in `status` as `stuck: <reason>` (R4). An error
  reply means a bug, so it should never happen.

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
