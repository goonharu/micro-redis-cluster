# Experiments (M5, smallest version)

Measured on 2026-12-03 on the development Mac (Apple Silicon, macOS), every
process on 127.0.0.1, release builds. Load average 2.5-9 during the runs (other
apps open), so absolute numbers are rough; the comparisons are what matter.

## a. Balance

`cargo run --release -p mrc-common --example experiments` (real ring code,
`crates/common/examples/experiments.rs`): 100,000 keys `key:<i>` on the 3 nodes
`127.0.0.1:7001-7003`.

| V | 127.0.0.1:7001 | 127.0.0.1:7002 | 127.0.0.1:7003 | max/avg |
|---|---|---|---|---|
| 1 | 18295 | 70698 | 11007 | 2.121 |
| 10 | 40831 | 21730 | 37439 | 1.225 |
| 100 | 32610 | 32513 | 34877 | 1.046 |
| 1000 | 34215 | 32264 | 33521 | 1.026 |

With one point per node, one node gets 71% of the keys. At V = 100 (our default)
the busiest node holds 4.6% more than its fair share; V = 1000 gains little more.

## b. Movement at V = 100

Same program: the fraction of the 100,000 keys whose owner changes.

| Change | Consistent hashing | Ideal | hash mod N |
|---|---|---|---|
| add a 4th node (3 -> 4) | 0.263 | 0.250 (1/4) | 0.746 |
| remove 1 of 4 (4 -> 3) | 0.218 | 0.250 (1/4) | 0.751 |

Consistent hashing moves close to the ideal 1/N, and only to or from the node
that changes; naive `hash mod N` moves about three quarters of all keys.

## c. Router overhead

A fresh cluster (`./scripts/start-cluster.sh`: 3 nodes, 2 routers), then:

```
redis-benchmark -q -t set,get -n 100000 -c 50 -p 6379   # through router 6379
redis-benchmark -q -t set,get -n 100000 -c 50 -p 7001   # node 7001 directly
```

| Path | SET req/s | GET req/s | p50 |
|---|---|---|---|
| Through a router | 69,109 | 69,832 | 0.687 ms |
| One node directly | 148,148 | 148,810 | 0.183 ms |

The router roughly halves throughput and adds about 0.5 ms at p50: one extra
hop, and one request per node connection (no pipelining, Q12). Caveat:
without `-r`, redis-benchmark uses the single key `key:__rand_int__`, which node
7001 owns (checked: 7001 answers `OK`, 7002 and 7003 refuse with `MRCMOVED 1`);
so this is one hot key on one node, not a spread workload.

## d. Migration latency

Not measured separately. From the M4 gate runs (mrc-check, 16 clients,
2000 req/s, 2 routers, router 6380 paused with `SIGSTOP` across the changes):

| Run | Schedule | Ops | Failed | p50 | p99 | max |
|---|---|---|---|---|---|---|
| `b7f59503` | default: `sleep:5,stop,add,sleep:2,cont,sleep:5,remove,sleep:5` | 116,005 | 0 | 0.93 ms | 7.09 ms | 2,423.89 ms |
| `09aa4a9c` | `sleep:5,stop,add,sleep:2,remove,cont,sleep:5` (R13) | 116,878 | 0 | 1.17 ms | 6.17 ms | 2,902.05 ms |

add-node took 0.36 s and 0.76 s, remove-node 0.03 s. The max is the paused
router's requests waiting out the ~2-2.9 s `SIGSTOP`, not the migration. The
latencies of moving and non-moving keys were NOT measured separately, so these
numbers do not show how long a moving key stalls.

Commands for the gate runs:

```
cargo build --release --workspace
./scripts/stop-cluster.sh; ./scripts/start-cluster.sh
MRC_CHECK_ROUTERS=2 ./scripts/check.sh
./scripts/stop-cluster.sh
./scripts/start-cluster.sh
MRC_CHECK_ROUTERS=2 ./scripts/check.sh --schedule "sleep:5,stop,add,sleep:2,remove,cont,sleep:5"
./scripts/stop-cluster.sh
```
