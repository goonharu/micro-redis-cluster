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
| D11, R5, R7, R11, R13 | Router retry and catch-up | 6 |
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
A router never learns about a change by being told. It learns when a node
refuses it, or when a connection fails, and then it fetches the published ring
from the coordinator (D8b). In between, any view, however old, is safe to use:
the node checks every command.

### The view
The router keeps its view as one immutable unit, `View {epoch, ring, pools}`. A
request takes the view once at its start and uses it until it finishes, so a
swap never changes a request half-way. A swap keeps the pools of members that
stay, creates pools for new members, and drops a removed member's pool when the
last request using the old view finishes (D8b).

Fetches are single-flight: when many requests need a newer ring at once, one
`MRC.RING` runs and the others wait for it. A fetched ring that is not newer than
the current view is ignored; any ring that is newer is installed (R13).

- After a refusal, a waiter may use any fetch.
- After a connection failure, the fetch must have **started after** the
  failure; otherwise the waiter starts a new one (R11). An older fetch could
  still list a node that has since been removed.

### What an outcome means (D11a, R5)
| The router saw | Was it applied? | Retry? |
|---|---|---|
| `-MRCMOVED <epoch>` (refused, or parked and released) | No (D9c) | Yes, any command |
| Connecting failed | No: never sent | Yes, any command |
| A failure from a node that is not a member of a ring fetched after the failure | No (see below) | Yes, any command |
| The connection broke after sending, and the node is still a member | Unknown | Reads only (GET, LRANGE, LLEN, EXISTS). SET and pushes: no, the client gets the G11 error |
| Any other reply, including WRONGTYPE and other errors | Yes | No: it goes to the client |

**Why a failure from a non-member is safe (Q12).** A node that is no longer a
member was removed. As the only source of its remove-node, it froze all of its
keys at step 1, so after that it applied nothing. Everything it applied before
was answered at once, long before the change finished and long before anyone
could stop it. Each connection carries one request at a time, so when the node
is stopped it has no unread bytes and its socket closes normally (FIN): a reply
it already sent still reaches the router, even a paused one, before the
connection ends. So a failure without a reply means the request was never
applied. This relies on one request per connection: pipelining to nodes would
break it.

**Why "unknown" doesn't happen in practice (D11e).** Under the failure model a
member never closes a connection on its own, so the fourth row is a bug, not a
normal case. Reads are retried because a repeated read changes nothing. A
repeated SET or push could be applied after a later write, or twice (R5), so
the client gets an error instead.

### Catching up (D11b, R13)
- Refused with `MRCMOVED N`, N **newer** than the view: fetch. If the fetched
  ring is newer than the view, install it and retry at once, **even if it is
  still older than N**: retrying on any view is safe, because the node checks.
  If it is not newer, back off (5ms, doubling, capped at 100ms) and fetch again.
- Refused by a node whose epoch is **equal or older**: that node hasn't caught
  up. The ordering rules (section 5) prevent this in a normal change, so it is
  rare; at an equal epoch it is a bug, logged at error level. Retry on the same
  view after the same backoff.

Why a ring older than N is still worth trying: a target installs E+1 at step 4,
before E+1 is published at step 5. A router two changes behind (at E-1) can be
refused by such a target with `MRCMOVED E+1` while the coordinator still
publishes E. Ring E already sends the key to its right owner, which may not be
moving at all; waiting for E+1 would stall it for nothing (R13 replaced R8,
which did wait).
- Any connection failure: fetch a ring that started after the failure, decide
  with the table above, then retry or answer.

An EXISTS refused by any of its owners is redone as a whole under the new view,
never patched: one sum never mixes answers from two views (D11d).

### Budget (D11c, R7)
A client command may spend up to 20s retrying and catching up, counted from its
**first** refusal or failure (not from when it arrived, so time spent paused
doesn't count). After that the client gets the G11 error. That ends before
mrc-check's 30s timeout, and giving up on a refused push is safe because nothing
was applied. A **parked** request is not retrying: it is one request that hasn't
been answered yet, and it has no timeout.

Each retry and catch-up is logged at debug; a command retrying for over 1s logs
a warning.

## 7. Single-key traces
In all traces the ring E has members {S, U}. Key `k` holds the list `[a,b]`.

### 7a. add-node: k moves S -> T while router R2 is paused
Under E+1 = {S, T, U}, k belongs to T. S is a source, T the target, and U is
unaffected. Router R1 is running; R2 is paused with a client's `RPUSH k x` in
hand. This is mrc-check's default schedule (`stop, add, sleep:2, cont`).

```
 R2            R1            Coordinator        S (source)          T (new)
 │ view E      │ view E      │ ring E           │ epoch E           │ epoch 0
 │◀─ RPUSH k x (client C); owner(k)=S under E
 ✕ SIGSTOP
               │             │◀─ MRC.ADDNODE T (cluster-ctl)
               │             │── PING, MRC.INFO ─────────────────────▶│ keys:0, epoch 0
               │             │── MRC.INFO to S and U: epoch E, own ID
               │             │── PREPARE E+1 ──▶│ freeze; snapshot {k,...}
               │             │◀───────── ack ───│
               │── RPUSH k y ───────────────────▶│ k frozen: PARKED
               │── RPUSH j z ───────────────────▶│ j not moving: applied, :n
               │             │── EXPORT ───────▶│
               │             │◀── k=[a,b], ... ─│
               │             │── IMPORT E+1 k [a,b] ───────────────────▶│ stored, still refused
               │             │── SETRING E+1 ──────────────────────────▶│ installs, ID = T
               │             │◀─────────────────────────────── :E+1 ───│ T serves k=[a,b]
               │             │ publish: MRC.RING answers E+1
               │             │── SETRING E+1 ──▶│ install, unfreeze
               │◀────────────── -MRCMOVED E+1 ──│ (parked RPUSH k y released)
               │             │                  │ drop k, ...
               │             │◀───── :E+1 ──────│ (only after the drop)
               │── MRC.RING ▶│
               │◀─ E+1 ──────│ swap view: owner(k)=T
               │── RPUSH k y ──────────────────────────────────────────▶│ [a,b,y]  :3
               │             │── SETRING E+1 to U ── ack
               │             │── +OK to cluster-ctl (exit 0)
 ▶ SIGCONT (2s later)
 │── RPUSH k x ───────────────────────────────▶│ S at E+1: not owner
 │◀──────────────────────────── -MRCMOVED E+1 ─│ nothing applied
 │── MRC.RING ──────────────────▶│
 │◀─ E+1 ───────────────────────│ swap view (S, U pools kept; T pool new)
 │── RPUSH k x ────────────────────────────────────────────────────────▶│ [a,b,y,x]  :4
 │──▶ client C gets :4
```

x and y are each applied exactly once, and neither client sees the refusal.
Client C's request took the pause (the add-node time plus 2s), one refusal, one
fetch and one push; that must stay under mrc-check's 30s.

**Variants, by where R2 was stopped:**
- **R2 had written `RPUSH k x`, and S read it before PREPARE:** S applied it
  (`[a,b,x]`), so the export carries x to T. The `:3` reply waits in R2's socket;
  after SIGCONT, R2 reads it and passes it on. Nodes never close an idle
  connection, so it is still there.
- **R2 had written it, and S read it after PREPARE:** it is parked. At step 6
  `-MRCMOVED E+1` waits in R2's socket; after SIGCONT, R2 continues exactly as
  in the last four lines above.
- **R2 sleeps through two changes** (say, k later moves back to S): R2 still
  sends to S under E, and S, which owns k again under its own ring, simply
  applies it. The node decides by its own ring, never the router's.

### 7b. remove-node: k moves S -> U, and S is then stopped
Under E+1 = {U, ...}, k belongs to U. S is the only source; U is a target.
R2 is paused with `RPUSH k x` for S, and resumes after mrc-check's `--stop-node`
has stopped S.

1. Steps 1-7 run as in 7a with the roles swapped: S freezes, its keys are
   copied into their new owners, targets install E+1, E+1 is published, S
   installs E+1 (owning nothing now), answers its parked requests, drops every
   key, then acks. cluster-ctl exits 0. S is stopped.
2. R2 resumes and writes `RPUSH k x` on its pooled connection to S. It reads
   EOF or a reset: "broke after sending". (On a new connection: "connect
   failed", which is safe at once.)
3. R2 fetches a ring, starting after the failure (R11): E+1. S is not a member,
   so the request was never applied (section 6), and the retry is safe.
4. R2 swaps its view; owner(k) = U. `RPUSH k x` to U: applied once.

If S was not stopped, step 2 instead gets `-MRCMOVED E+1` from S, as in 7a.

### 7c. A key created during the freeze (R1)
During 7a, R1 sends `SET n v` where n doesn't exist yet and its position moves
to T. S checks the position: `owns(E,n) && !owns(E+1,n)`, so it parks the SET.
At step 6 it gets `MRCMOVED E+1`, and the SET is applied on T. Had S applied it
instead, n would not be in the export snapshot, never reach T, and be lost.

### 7d. A key that isn't moving
Key j stays on S (or on U) under both rings. Every command on it is applied at
once, from any router with any view, at every step; S's chunks of EXPORT and
drop work only delay it by one short actor step. A router at E keeps sending j
to S long after the change, and that is correct.

## 8. Why no acknowledged write is lost
A proof sketch, for one change E -> E+1. It applies to every change in turn,
because each starts only when the previous one has fully finished.

**Terms.** A node *claims* key k when its current ring says it owns k. It is the
*active owner* of k when it claims k and k is not frozen on it. Only an active
owner applies commands on k (section 4).

### Lemma: every node's ring is E, E+1, or one under which it owns nothing
- Before step 1, every member reports epoch E and its own ID (validation, R9).
- During the change, members only move from E to E+1 (steps 4, 6, 7).
- A node outside the change is either new (epoch 0, owns nothing), or a removed
  node (its ring is the one that removed it, where it is not a member, so it owns
  nothing). A re-added node is "new" until step 4.

### I1. At most one active owner per key, at every instant
- A key that doesn't move has the same owner X under E and E+1, so only X can
  claim it, whatever ring each node is on.
- A key that moves S -> T is claimed under E only by S and under E+1 only by T.
  - Before step 1: only S is the active owner.
  - From step 1 until S installs E+1 at step 6, S claims k but k is frozen on S,
    so S is not active.
  - T claims k from step 4 on.
  - So: S before step 1; nobody from step 1 to step 4; only T from step 4 on.

### I2. Every acknowledged write reaches the key's later owners
Take a write to k that was acknowledged.

1. **If it was applied on S,** it was applied before S's PREPARE step. After that
   step k is frozen on S, so no write to k is applied there (the check and the
   apply are one actor step).
2. **So the snapshot taken at PREPARE holds k with its final value.** No frozen
   key changes afterwards, and no new key can appear in a frozen range: it is
   frozen by position, not by name (R1). EXPORT therefore returns every write
   ever acknowledged on S for every moving key.
3. **IMPORT puts those values on T before T owns k.** The coordinator waits for
   every IMPORT ack before step 4. A repeated IMPORT stores the same final
   values. A late IMPORT copy arriving after T installed E+1 is refused (R3), so
   it can never overwrite writes T applied after step 4.
4. **From step 4, writes to k are applied only on T** (I1), on top of the
   imported value.
5. **S's copy is gone before anyone could bring k back.** S drops the moved keys
   at step 6 and acknowledges only after the drop, even when the SETRING is
   repeated (R2, R10). So the drop has finished before the change finishes, and
   before any later change could import k into S again.
6. **Copying never loses data.** There is no DEL, so data never shrinks:
   overwriting a whole value on import loses nothing, and a target never has to
   delete anything.

For a list, every acknowledged push is in S's value at the freeze, and every
later push is appended on T. Nothing in between can be applied anywhere.

### I3. A write is applied at most once
- A parked request is never applied; it is answered `MRCMOVED`.
- A router retries only after an outcome that proves nothing was applied: a
  refusal, a failed connect, or a failure from a non-member judged on a fresh
  ring (section 6, R11).
- A SET or push whose outcome is unknown is never retried (R5). So for every
  write there is at most one copy that could ever be applied.

This is what mrc-check's "duplicate list item" check needs (S15).

### I4. Keys that aren't moving are unaffected
They are never frozen and never refused for any router's view (the node checks
its own ring), on any node, at any step. A change touches them only by sharing
the actor with short chunk steps (section 7d).

### I5. Moving keys stall only briefly
A command on a moving key waits at most from step 1 to step 6: export and import
of the moving keys (only those), installing the targets, and publishing. Then it
needs one refusal, one fetch and one retry. The stall grows with the amount of
data that moves, not with the total data. Measuring it is experiment D13.

### Progress: every change finishes, every client gets an answer
- **The coordinator never waits on a client or a router.** Every step only needs
  replies from nodes. Nodes don't crash and the network delivers, so every step
  finishes. A SETRING parked behind a drop waits for a finite drop.
- **A refused router gets closer with every fetch, and reaches the owner once N
  is published.** A router refused with `MRCMOVED N` installs whatever newer ring
  the coordinator publishes and tries it (R13). Each install moves its view
  forward, and the published epoch only grows. A ring the router hasn't seen yet
  may already route the key to its right owner (section 6). If not, N is
  published soon: it was installed at step 4 of the change to N, and step 5
  follows as soon as every target has acked. Only between those two steps can a
  refusal name an epoch that isn't published yet, and only a router that is at
  least two changes behind can get one. A target only gains keys, so a router
  one change behind is never refused by it.
- **Parked requests are always released** at step 6 of the same change.

## 9. Slowness, pauses and stuck steps
**No timeouts decide anything.** Routers (Q7), the coordinator's migration
calls (R3) and its validation calls (R12) all wait for as long as it takes. The
only timeout left is the ~1s per node when `status` collects key counts, which
only shows `?`. Slowness can therefore make a change or a request take longer,
but never take a different path.

**A slow message can arrive late, even after a later message on another
connection.** Every message is safe whenever it arrives:

| Arrives late | What happens |
|---|---|
| `MRC.PREPARE E+1` at a node already at E+1 or later | Error, no change (R3): no freeze is left behind |
| `MRC.IMPORT E+1` at a node already at E+1 or later | Error, no change (R3): it cannot overwrite newer writes |
| `MRC.SETRING` for an older epoch | Ignored, answered with the current epoch |
| `MRC.SETRING` for the current epoch, while a drop is pending | Parked until the drop has finished (R10) |
| `MRC.EXPORT` after the source was released | Error; it is read-only anyway |
| A data command | Checked against the node's ring when it **arrives**: applied, parked or refused. There is only ever one copy of a write in flight (I3) |
| An old `MRC.RING` reply | Not newer than the view: ignored. After a failure, only a fetch started after it counts (R11) |

**A paused router** (section 7a) wakes up with an old view and maybe requests
in hand. Requests it had already sent were applied, parked or refused while it
slept, and their replies are waiting in its sockets. Requests it hadn't sent are
refused and retried. Its retry budget starts at the first refusal, so the pause
doesn't eat it (R7).

**cluster-ctl going away** (killed, or its connection dropped) does not stop a
change: the coordinator finishes it, and `status` shows the result.

**A stuck step** (an error reply from a node, which means a bug) is retried
forever with backoff, logged at error level, and shown as `stuck: <reason>` in
`status` (R4). The change is never rolled back. While it is stuck, moving keys
stay parked, so a stuck change surfaces as client timeouts in mrc-check.

**Outside the failure model.** If someone restarts a node by hand, it comes back
empty at epoch 0 and refuses everything. Routers back off and, after 20s, give
the G11 error, and the next change is refused at validation (R9). Its data is
lost: there is no persistence or replication. A coordinator crash loses the
change in progress (the coordinator is not fault-tolerant).

## 10. cluster-ctl
`cluster-ctl add-node <addr>` and `cluster-ctl remove-node <addr>` send
`MRC.ADDNODE` / `MRC.REMOVENODE` to the coordinator and wait for the reply. The
reply comes only when the change has **finished** (all keys are where they now
belong, and every member is at E+1), or at once when it is refused. cluster-ctl
has no timeout of its own; mrc-check's `--ctl-timeout` is the outer bound (D12c).

### Validation (step 0, D12d, R4, R9, R12)
Nothing is touched before step 1, so a refused change leaves everything as it
was. A change is refused only on a **definite** answer, never because something
is slow.

| Check | add-node | remove-node |
|---|---|---|
| No change is running (else `ERR change in progress: <op> <addr>`) | ✓ | ✓ |
| `<addr>` is a valid `host:port` | ✓ | ✓ |
| `<addr>` is not a member / is a member | not a member | a member |
| It is not the last member (its keys would have nowhere to go) | | ✓ |
| The new node answers, reports 0 keys, and is at epoch 0 or already has `<addr>` as its ID (a removed node being added back) | ✓ | |
| Every member answers, is at the coordinator's epoch E, and reports its own address as its ID | ✓ | ✓ |

The last row catches a node that was restarted by hand, and the identity row
catches adding a member a second time under another name (such as `localhost:7001`
for `127.0.0.1:7001`), which would otherwise be refused forever at step 4.

### Exit codes (D12b)
| Exit | When |
|---|---|
| 0 | The change finished |
| 1 | Refused (validation, or another change running), or failed; the reason is printed |
| 2 | Usage error |

A second change while one is running is rejected at once, not queued.

### `cluster-ctl status` (D6c, D12f)
Shows the current epoch, every member with its key count, and the change in
progress, for example:

```
add-node 127.0.0.1:7101 · Copying · 37/41 keys · 0.12s
```

with the operation and node, the phase (the D12a state, or `stuck: <reason>`),
sources and targets, keys copied out of keys frozen (the snapshot sizes from the
PREPARE acks), and the elapsed time. It also shows how the last change ended
(finished, or refused and why). `--json` carries the same fields.

Between a key's import and its source's drop, both nodes hold a copy, so key
counts can briefly add up to more than the number of keys. Only one of them
serves it (I1).

## 11. Limits and later work
- **The whole moving set is frozen for the whole copy.** A moving key stalls for
  as long as it takes to copy every moving key, not only itself. The design is
  "B-ready": if experiment D13 shows stalls that aren't brief, a live copy with a
  catch-up phase can run first, ending in exactly this freeze on a much smaller
  set (D10a).
- **One request per connection to a node** is required, not just a choice:
  the safe-retry rule for removed nodes depends on it (section 6). Pipelining
  would need a new argument.
- **A write whose outcome is unknown** (the connection to a member broke after
  sending) becomes a G11 error for the client instead of a retry (R5, D11e). The
  failure model says this doesn't happen.
- **Very large values.** EXPORT and IMPORT chunks are limited by bytes, but a
  single value is copied in one piece, so a value bigger than one internal
  message could not be moved. mrc-check's lists stop at 300 items, far below the
  limits. The M3 plan fixes the exact limits.
- **The coordinator is a single process** that keeps everything in memory.
- **No DEL:** the proof relies on data never shrinking (section 8, I2.6). Adding
  a delete command would need the copy to carry deletions.

## 12. How the tests prove it
Each risky step has a test that reproduces it on purpose, using the delaying
proxy (D7c) to hold or slow traffic where needed. Every concurrency test passes
5 times in a row before its milestone merges (D7e).

| What | Test | Proves |
|---|---|---|
| Ownership predicate, frozen predicate, source/target/unaffected split | Unit tests over fixed key sets (D7a) | Sections 2, 4 |
| Node decision order (R6), multi-key EXISTS | Actor tests | Section 4 |
| A refused push changes nothing | Actor test | D9c, I3 |
| A key created after PREPARE in a moving range is parked and ends up on the target | Actor + in-process cluster | R1, trace 7c |
| A parked command is never applied, and is answered `MRCMOVED E+1` at step 6 | Actor test | D10b, I3 |
| A repeated EXPORT with the same cursor returns the same chunk | Actor test | Section 3 |
| The step-6 ack waits for the drop; a repeated SETRING during the drop is parked | Actor test | R2, R10 |
| add-node immediately followed by remove-node keeps every key | In-process cluster | R2, R10, I2 |
| A late IMPORT or PREPARE after the flip is refused and changes nothing | Proxy holds the first copy, releases it after step 4 or 6 | R3, I2 |
| Every coordinator phase in order; a second change rejected while one runs | Coordinator tests | D12a, D12b |
| Each validation failure leaves the ring and every node untouched | Coordinator tests, one per row of section 10 | D12d, R4, R9 |
| A slow node at validation is waited for, not refused | Proxy delays its replies | R12 |
| A transient connection failure during a step is retried and the change completes | Proxy drops the connection | D12e, R3 |
| An error reply shows `stuck: <reason>` in status | Coordinator test | R4 |
| cluster-ctl disconnecting mid-change doesn't stop it | Coordinator test | D12c |
| A refusal, then a successful retry, is applied exactly once | Router test | D11a |
| A push on a frozen key is retried at the target exactly once | Router + proxy | 7a, I3 |
| A paused router resumed after a full migration catches up with no client error | Proxy holds the router's traffic | 7a |
| A stopped removed node's pooled connection leads to a safe retry; a fetch started before the failure isn't used | Router + proxy | 7b, R11 |
| A SET whose connection broke after sending is not retried | Router + proxy | R5 |
| The retry budget starts at the first refusal | Router test | R7 |
| A router two changes behind, refused with an unpublished epoch, retries on the published ring at once | Router + proxy (hold step 4 of the second change) | R13 |
| The whole thing, black box | `scripts/check.sh` (mrc-check): default schedule with 1 router (M3), 2 routers with one paused (M4), and two changes inside one pause (M4) | Sections 1, 8 |

**Limit of the black-box runs (M4-G1).** mrc-check runs its schedule steps one
after another, and `remove` blocks until the change has finished. So a schedule
such as `stop,add,sleep:2,remove,cont` wakes the paused router two changes
behind with both new epochs already published. mrc-check never puts a router
inside steps 4-5 of a change, where a refusal carries an epoch that is not yet
published. That window (R13) is proved by the Router + proxy test above that
holds step 4 of the second change, not by mrc-check.
