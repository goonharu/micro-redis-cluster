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
_TODO_

## 3. Messages
_TODO_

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
