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
node named by `MRC_NODE_ADDR`. Use `cluster-ctl add-node` to make a started node a member.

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

Membership changes block until the change has fully finished, then exit 0:

```bash
addr=$(MRC_NODE_SEQ=1 ./scripts/start-node.sh | tail -n 1)   # e.g. 127.0.0.1:7101
./target/release/cluster-ctl add-node "$addr"
./target/release/cluster-ctl remove-node 127.0.0.1:7001
MRC_NODE_ADDR=127.0.0.1:7001 ./scripts/stop-node.sh       # stop it once it is removed
```

While a change runs, `status` shows its phase, the copy progress and, if a step
is retrying, `stuck: <reason>`.

### Run mrc-check

With the course tools repository next to this one, at `../goms-2026-t1-tools`,
and the cluster running:

```bash
cargo build --release --workspace
./scripts/stop-cluster.sh; ./scripts/start-cluster.sh
MRC_CHECK_ROUTERS=2 ./scripts/check.sh          # 2 routers; router 6380 is paused (SIGSTOP)
./scripts/stop-cluster.sh
```

With no `--schedule`, mrc-check uses its default schedule: pause a router, add a
node, resume the router, then remove a node. Any other mrc-check option is passed
through, for example two changes inside one pause:

```bash
./scripts/start-cluster.sh
MRC_CHECK_ROUTERS=2 ./scripts/check.sh --schedule "sleep:5,stop,add,sleep:2,remove,cont,sleep:5"
./scripts/stop-cluster.sh
```

`MRC_CHECK_ROUTERS=1` runs one router without pauses, and `--schedule ""` runs
traffic only. Start a fresh cluster for each run: the default schedule removes
127.0.0.1:7001. On macOS, turn off VPNs and iCloud Private Relay first, and let
sockets in TIME_WAIT drain (`netstat -an -p tcp | grep -c TIME_WAIT` under about
1,000), because loopback connects can stall for several seconds when thousands
of them pile up.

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
Full tables and the exact commands are in [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md).
Everything ran on one Mac, all processes on 127.0.0.1, release builds; other apps
were open, so absolute numbers are rough and the comparisons are what matter.

**Balance** (100,000 keys on 3 nodes, real ring code,
`cargo run --release -p mrc-common --example experiments`): ratio of the fullest
node to the average.

| Virtual nodes per node | 1 | 10 | 100 (default) | 1000 |
|---|---|---|---|---|
| max / avg | 2.121 | 1.225 | 1.046 | 1.026 |

With one point per node, one node gets 71% of the keys; at 100 the fullest node
holds 4.6% more than its fair share, and 1000 gains little more.

**Movement** (V = 100): adding a 4th node moves 26.3% of keys and removing 1 of 4
moves 21.8%, close to the ideal 1/N = 25%, and only to or from the node that
changes. Naive `hash mod N` would move about 75%.

**Router overhead** (`redis-benchmark -q -t set,get -n 100000 -c 50`): about
69k requests/s at p50 0.69 ms through a router, against about 148k requests/s at
p50 0.18 ms talking to one node directly. The extra hop and one request per node
connection (no pipelining) roughly halve throughput. Caveat: redis-benchmark used
one fixed key, so this is one hot key on one node.

**Latency during migration** (mrc-check gate runs, 16 clients, 2,000 req/s,
2 routers, one paused): p50 0.93 ms and p99 7.09 ms with the default schedule;
p50 1.17 ms and p99 6.17 ms with two changes inside one pause. add-node took
0.36-0.76 s and remove-node 0.03 s. The max (2.4-2.9 s) is the paused router's
requests waiting out the SIGSTOP. Moving and non-moving keys were not measured
separately, so these numbers bound, but do not isolate, how long a moving key
stalls.

## Testing
```bash
cargo test --workspace          # about 450 tests
cargo clippy --workspace --all-targets -- -D warnings
```

- **Unit tests** for the ring, ownership and frozen predicates, RESP parsing, and
  the router's retry rules (budget, which failures may be retried).
- **Actor tests** on a storage node: the order of its decisions, refusals that
  change nothing, parked commands, the drop before the step-6 acknowledgement.
- **In-process cluster tests** (`crates/testkit`): real nodes, routers and
  coordinator in one test process, with a delaying proxy in front of every node
  and router. The proxy can hold one connection's requests or one command's
  reply, cut a connection, or stop a node, so each risky interleaving in
  [docs/MIGRATION.md](docs/MIGRATION.md) section 12 is reproduced on purpose:
  a push held across two changes is applied exactly once, a router held through
  an add and a remove catches up while the other router keeps serving, a stale
  router retries safely past a removed and stopped node, and a checked workload
  through adds and removes loses nothing. Tests assert states and counts, not
  timings; every new concurrency test passed 5 runs in a row.
- **Black box:** `scripts/check.sh` runs mrc-check. M3: default schedule, one
  router, PASS (119,759 ops, 0 failed). M4: two routers with one paused, PASS
  with the default schedule (116,005 ops, 0 failed, run `b7f59503`) and with two
  changes inside one pause (116,878 ops, 0 failed, run `09aa4a9c`).

### Known limitations
- On macOS, loopback connects sometimes stall for about 8 s when thousands of
  sockets are in TIME_WAIT. Routers (20 s retry budget) and mrc-check (30 s per
  command) ride this out, but during `add-node` validation a connect that times
  out still refuses the change; the planned fix (retry a connect timeout during
  validation) is designed but not built. A few unit tests with short deadlines
  (2 s) can fail during such a stall.
- The gate runs were done once per schedule, not three times.
- The migration copy scans all keys in one step, and a list larger than RESP's
  array limit (about a million items) cannot migrate.

## Where AI got it wrong
The full log, with 17 entries, is [docs/AI-MISTAKES.md](docs/AI-MISTAKES.md).
I used one Claude chat as the architect (it proposed designs, I decided) and a
Claude Code agent as the builder. The migration protocol is where they were
confidently wrong.

**1. Freezing a list of keys instead of a range of positions.** The architect
chat's first migration design had the source node freeze "exactly the keys it
will lose" at PREPARE and export that fixed set. A key that does not exist yet is
not in that set. Trace: PREPARE for epoch E+1 reaches source S; then
`RPUSH n x` arrives for a NEW key n whose position is moving to T. n is not in
the frozen list and S still owns it under E, so S applies it and the client gets
`:1`. The export walks the old list, so n is never copied; when S drops the moved
range, n is gone and T never had it. An acknowledged write is lost. The builder
caught it while writing the single-key traces for the migration plan, before any
code existed. Fix (R1): "frozen" is a test on the key's POSITION,
`owns(E, key) && !owns(E+1, key)`, checked on every command, so a new key in a
moving range is parked like any other.

**2. "SET is idempotent, so retrying it is safe."** The architect chat let the
router retry a SET whose connection broke mid-request. Idempotent is not the same
as safe to repeat later: SET k v1 is sent on connection 1, which breaks with the
bytes still unread; the retry on connection 2 succeeds; client B then sets v2;
finally the node processes connection 1's old bytes and k is v1 again,
overwriting an acknowledged write. Caught in the builder's review; fix (R5): a
request whose outcome is unknown is never retried, except reads.

**3. A fix that reopened the bug it fixed.** To stop a late drop deleting keys,
the step-6 acknowledgement was made to wait for the drop (R2). But a retried
step-6 message found the node already at the new epoch and was acknowledged at
once, while the drop was still running, so the original bug was back. A second
review pass caught it (R10: such a retry waits for the drop too).

**4. A test tool that invented failures.** The builder's test proxy closed an
already-accepted connection when its own connect to a node failed. A router saw
"connection broke after sending", could not know whether its push was applied,
and correctly returned an error to the client: a failure the real system would
never produce. Instead of fixing a guess, we added logs and repeated the tests
until one failing run showed the full message order (a machine-wide loopback
stall), then made the proxy wait and retry like a slow network.
