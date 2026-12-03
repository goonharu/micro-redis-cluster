# Micro-Redis Cluster

Mini 3 for GOMS: a sharded Micro-Redis using consistent hashing with virtual
nodes and live membership changes. Rust + tokio.

## Quick start
You need Rust 1.88 or newer, `bash`, and `redis-cli` to talk to the cluster.
Run everything from the repository root.

### Start and stop

```bash
./scripts/start-cluster.sh    # builds, then starts a coordinator, 3 nodes and 2 routers
./scripts/stop-cluster.sh     # stops everything
```

| Process | Ports |
|---|---|
| Coordinator | 7070 |
| Storage nodes | 7001, 7002, 7003 |
| Routers | 6379, 6380 |

The coordinator is not on 7000, because macOS's AirPlay Receiver listens there.
A local Redis on 6379 has to be stopped first.

Pid files and logs are in `run/`, for example `run/router-6380.pid`. The
previous run's logs are kept in `run/prev/`. Set `RUST_LOG=debug` before
starting for more detail.

`scripts/start-node.sh` starts one more empty node and prints its address
(`MRC_NODE_SEQ` picks the port, from 7101 up). `scripts/stop-node.sh` stops the
node named by `MRC_NODE_ADDR`. Adding a node to the cluster comes in M3.

### Talk to it

Any router will do:

```bash
redis-cli -p 6379 SET greeting hello
redis-cli -p 6380 GET greeting
redis-cli -p 6380 RPUSH fruit apple banana
redis-cli -p 6379 LRANGE fruit 0 -1
```

Routers support GET, SET, RPUSH, LPUSH, LRANGE, LLEN, EXISTS, PING and SELECT
(database 0 only).

Every process also describes itself: `redis-cli -p 7001 MRC.INFO`.

### Use cluster-ctl

```bash
./target/release/cluster-ctl status           # epoch, nodes and their key counts
./target/release/cluster-ctl status --json
```

It talks to the coordinator at `127.0.0.1:7070` unless `--coordinator host:port`
says otherwise. A node that does not answer within about a second shows `?`.
`add-node` and `remove-node` come in M3.

### Run mrc-check

With the course tools repository next to this one, at `../goms-2026-t1-tools`,
and the cluster running:

```bash
./scripts/check.sh --schedule ""
```

This runs traffic only, without membership changes. Other mrc-check options can
be added the same way.

### Several machines

Set `MRC_BIND` (the address to listen on, such as `0.0.0.0`) and `MRC_HOST` (the
address others connect to) before running the scripts. A process that binds a
wildcard address needs `--advertise host:port`; the scripts pass it. This has
not been tested yet.

## Architecture
Every process speaks RESP2 over TCP, to clients and to each other, so any of
them can be inspected with `redis-cli`. Internal commands start with `MRC.`;
clients cannot use them through a router, except `MRC.INFO`.

```
redis-cli ──> router ──────> storage node   (the node that owns the key)
                │
                └─ MRC.RING at startup ─> coordinator <── MRC.STATUS ── cluster-ctl
                                              │
                                              └─ MRC.INFO ─> every node
```

- **Storage node** (`mrc-node`): holds keys in memory. One actor task owns all
  of the data and runs one command at a time, so a command is never interleaved
  with another.
- **Router** (`mrc-router`): fetches the ring from the coordinator before it
  starts listening, then sends each command to the node that owns its key. It
  answers PING and SELECT itself. An EXISTS with several keys is split by owner
  and the answers are added up.
- **Coordinator** (`mrc-coordinator`): keeps the ring (epoch, number of virtual
  nodes, members) and collects the key counts for `cluster-ctl status`.
- **cluster-ctl**: the operator's command line. It talks only to the coordinator.

A router keeps a pool of connections to each node, with one request at a time on
each. A request that stalls on a node therefore holds up nobody else. A
connection is reused only after a complete reply; after any error it is closed,
so that a late reply can never answer a different request. If a node cannot be
reached, the client gets `ERR internal error: storage node unavailable` and
stays connected.

A reply from a node can have at most 1,048,576 elements, so `LRANGE` on a longer
list works on the node but fails through a router.

The code is a Cargo workspace: `crates/common` (RESP, command parsing, the ring,
the internal client, the server loop), one crate per program, and
`crates/testkit` (an in-process cluster and a delaying proxy, for tests only).

## Consistent hashing and virtual nodes
Keys and virtual nodes are placed on a ring of 64-bit positions.

- **Keys:** a key's position is the xxh3 64-bit hash, seed 0, of its raw bytes.
- **Virtual nodes:** a node's ID is its address, exactly as given. Its virtual
  node `i` is at the xxh3 hash of `"{id}#{i}"`, for example `127.0.0.1:7001#0`.
  The coordinator's `--vnodes` sets how many each node has (1 to 65536, default
  100).
- **Owner:** the node of the first virtual node at or after the key's position,
  wrapping around at the top. If two virtual nodes share a position, the smaller
  ID owns it.

Everything follows from the member set and the number of virtual nodes, so any
process that knows those two builds the same ring. The ring is built in one
place (`crates/common/src/ring.rs`) and pinned by tests with fixed owners.

Adding a node only moves keys to it, and removing one only moves the keys it
had. Comparing two rings gives exactly the ranges that change owner, which is
what migration will use.

## Migration protocol: why no acknowledged write is lost
_Designed in M2; built in M3. The full plan, with message tables, single-key
traces and the proof sketch, is in [docs/MIGRATION.md](docs/MIGRATION.md)._

A membership change takes the ring from epoch E to E+1. The coordinator drives
it, carries the data, and waits for every node's acknowledgement before the next
step. Nodes that lose keys are **sources**, nodes that gain them are
**targets** (with consistent hashing, no node is both).

1. **Freeze.** `PREPARE E+1` to every source. A source parks every command on a
   key whose position is moving, including keys that don't exist yet.
2. **Copy.** `EXPORT` the frozen keys from each source, in chunks...
3. ...and `IMPORT` them into their targets, which keep refusing them for now.
4. **Flip the targets.** `SETRING E+1` to every target: they now serve the
   moved keys.
5. **Publish.** The coordinator starts answering E+1 to routers.
6. **Release the sources.** `SETRING E+1` to every source: it answers its parked
   requests with a refusal, drops the moved keys, then acknowledges.
7. **Finish.** `SETRING E+1` to every other node; `cluster-ctl` returns.

Why this never loses an acknowledged write:

- **One owner at a time.** A moving key is served by its source until step 1,
  by nobody from step 1 to step 4, and by its target from step 4 on.
- **Every acknowledged write is copied.** A write to a moving key was either
  applied before the freeze, so it is in the export, or parked, so it was never
  applied. Parked requests are refused at step 6 and retried at the target.
- **Nothing old overwrites anything new.** A node accepts `PREPARE` and
  `IMPORT` only for an epoch it hasn't reached yet, so a late copy of either is
  harmless. A source acknowledges step 6 only after its drop has finished, so
  the drop can never delete a key that a later change moves back.
- **Nothing is applied twice.** A refusal means nothing was applied, so the
  retry is safe even for RPUSH/LPUSH. A write whose outcome is unknown is never
  retried.

Before step 1 a change can be refused; after step 1 it can only be finished.
Steps are retried until they succeed, and nothing in the protocol uses a timeout
to decide anything: slowness only makes things take longer. Keys that aren't
moving are never frozen, and the stall for moving keys grows with how much data
moves, not with the total.

## Ownership checks and how stale routers catch up
_Designed in M2; built in M3 (one router) and M4 (several, one paused). Details
in [docs/MIGRATION.md](docs/MIGRATION.md), sections 4 and 6._

**Nodes are the safety check.** Each node knows its own ring, which only the
coordinator changes. Before applying any data command, inside the same step of
its single actor, a node asks "do I own every key of this command right now, by
my own ring?":

- no: it refuses with `-MRCMOVED <its epoch>`, and nothing was applied;
- yes, but a key is frozen by a migration: it parks the command until the
  migration releases it (then refuses it);
- yes: it applies it.

Routers don't send their epoch, and nodes don't care what a router believes. So
a router with an old view still works for every key that hasn't moved since.

**Routers learn lazily.** A router keeps its view (epoch, ring, connection
pools) as one unit, and each request uses one view from start to finish. A
`-MRCMOVED` refusal is never shown to a client. When the refusal names a
newer epoch, the router fetches the ring from the coordinator (one fetch for
all requests that need it), installs it if it is newer, and retries at once.
That works because the coordinator publishes a new ring only after every node
gaining keys has installed it, and before any node losing keys refuses. If a
connection fails, the router fetches a ring (started after the failure) to see
whether the node is still a member; a node that has been removed cannot have
applied anything, so the retry is safe.

A router paused with SIGSTOP in the middle of a membership change wakes up with
an old view. It is refused, catches up, and retries, with no client-visible
error. A retrying command gives up after 20s, counted from its first refusal,
well before mrc-check's 30s timeout.

## Experiments
_TODO (M5): balance, movement, latency during migration, router overhead._

## Testing
_TODO_

## Where AI got it wrong
_TODO (M6): from AI-MISTAKES.md._
