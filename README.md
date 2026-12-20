# RaftKV

A replicated key-value store in Java 21, built on my own implementation of the
[Raft consensus algorithm](https://raft.github.io/raft.pdf). Nodes talk over a
small binary protocol on plain TCP; there is no RPC framework and no Raft library.
The only runtime dependencies are SLF4J/Logback and HdrHistogram (benchmarks only).

Most of the effort went into testing rather than the happy path: a deterministic
simulator that runs the real Raft code under crashes, partitions and message
loss; a linearizability checker for the client histories it produces; and a
real-process chaos test that kills JVMs with `kill -9` and cuts TCP links.

Measured on one laptop with all three nodes on localhost (details under Benchmarks):

| Metric | Result |
|---|---|
| Write throughput, fsync before every ack | 20,070 ops/s at 64 clients (p99 6.5 ms) |
| Write latency, one client, fsync | p50 0.69 ms, p99 1.16 ms |
| Linearizable reads (ReadIndex) | 25,608 ops/s at 16 clients (p99 0.89 ms) |
| Leader failover, `kill -9` of the leader | new leader in 213 ms median, clients writing again in 252 ms (150-300 ms election timeout) |
| Simulated chaos | 200 seeds x 30 s on 3 nodes + 20 on 5 nodes, every build: no invariant violation, no lost write, linearizable |
| Real-process chaos | 10 min, 443,865 acknowledged operations, 119 faults (kill -9, restarts, partitions): no lost write, linearizable |

## Architecture

```mermaid
flowchart LR
    C[KvClient / CLI] -- "PUT / GET / DELETE / SCAN<br/>binary frames over TCP" --> CS

    subgraph Node["raftkv-server (one per node)"]
        CS[ClientServer<br/>virtual thread per connection] --> KS[KvService]
        KS -- "propose / read" --> L
        subgraph L[RaftLoop: single thread]
            RN[RaftNode<br/>Figure 2 state machine]
        end
        RN --> LOG[(FileRaftLog<br/>CRC32C segments)]
        RN --> META[(FileMetaStore<br/>term, votedFor)]
        RN -- apply --> SM[KvStateMachine<br/>TreeMap + client sessions]
        RN -- outbox --> TT[TcpTransport]
        AD[AdminServer<br/>/status, /metrics]
    end

    TT <-- "RequestVote / AppendEntries" --> P1[peer node]
    TT <--> P2[peer node]
```

| Module | What it contains |
|---|---|
| `raft-core` | `RaftNode` (elections, replication, commit, ReadIndex), `RaftLoop`, replication tracking. No I/O: storage, transport and clock are interfaces. |
| `storage` | `FileRaftLog` (segmented, CRC-checked, fsync'd) and `FileMetaStore` (atomic rename). |
| `kv` | Commands, responses, codec, the state machine with request deduplication, `KvService`. |
| `net` | Length-prefixed framing, message codecs, peer transport, client-facing server. |
| `server` | Configuration, wiring, admin HTTP endpoint, `main`. |
| `client` | Java client with leader discovery and retries; `raftkv` CLI. |
| `harness` | Deterministic simulator, fault injection, invariant and linearizability checkers, multi-process cluster with TCP proxies. |
| `bench` | Latency and failover benchmarks. |

Product code (everything except `harness`, `bench` and tests) is about 3,500 lines.

## Design decisions

**One thread owns all Raft state.** `RaftNode` is a plain object with no locks.
`RaftLoop` feeds it inbound messages, client proposals and timer ticks from a
single queue. Network I/O happens on virtual threads that only enqueue and
dequeue. This made the core easy to test (unit tests drive it with a fake clock)
and is what allows the simulator to run the exact same class.

**Persist before anything leaves the node.** Handlers never send directly; they
append to an outbox. After each batch of events the loop calls `flush()`, which
fsyncs the log and metadata once and only then releases the outbox. That gives the
two guarantees Raft needs (a vote or an AppendEntries ack is never sent for state
that is not on disk, and a leader never counts itself toward a majority for
entries it has not synced) and also gives group commit for free: all proposals that
arrived in the same batch share one fsync.

**At most one entry-carrying AppendEntries in flight per follower.** The first
version sent a new AppendEntries on every heartbeat and every reply. Under message
duplication and delay in the simulator this snowballed into millions of redundant
messages per simulated minute. Now each follower has one outstanding append (with
a timeout); heartbeats sent while it is outstanding carry no entries. Followers
that reject a request return the conflicting term and its first index, so the
leader skips back a whole term at a time instead of one entry per round trip.

**Commit only entries from the current term by counting** (Raft §5.4.2, Figure 8).
A new leader appends a no-op so that earlier entries get committed promptly. The
simulator test for this rule only fails if it reproduces the Figure 8 schedule
exactly; random chaos never found the bug because the no-op hides it in most
interleavings (see "Finding planted bugs" below).

**Linearizable reads, two ways.** `read.mode=log` sends reads through the log like
writes. `read.mode=readindex` uses Raft's ReadIndex: the leader records its commit
index, confirms it is still leader with a round of heartbeats, waits for the state
machine to catch up, and answers locally without writing to the log. Both modes are
exercised by the chaos tests (even seeds use one, odd seeds the other).

**Exactly-once writes across retries.** Each client has a random 64-bit id and
numbers its requests. A retry after a timeout reuses the same sequence number, and
the state machine keeps the last sequence number and result per client, so a write
that was committed but whose reply was lost is applied once.

**Detecting dead peer connections.** Each node writes to a peer over one outbound
connection and never reads from it. The first failover benchmark showed elections
taking roughly twice the election timeout, with the term going up by two every
time. The cause: after a node crashed and restarted, the other nodes' connections to
it were dead, but a write into a dead TCP socket succeeds once and the data is
silently lost. Followers rarely talk to each other, so that first lost write was
usually the RequestVote. Each outbound connection now has a virtual thread blocked
in `read()`; it returns only when the peer closes the connection, and the link
reconnects before the next send. Median election time went from 372 ms to 195 ms
(150-300 ms timeouts, 15-trial check).

**Client failover.** After a leader dies, followers keep naming it as leader until
their own election timer fires, and on Windows a connect to a dead local port
retries for about 2 seconds instead of failing. The client therefore ignores hints
that point at a node it failed to reach in the last second, and caps its retry
backoff at 50 ms.

**Storage format.** The log is a series of segment files (4,096 entries or 16 MB),
each record `length | crc32c | term | index | command`. On startup the last segment
is scanned and anything after the last valid record (a torn write) is truncated.
`term` and `votedFor` are written to a temporary file, fsync'd, and atomically
renamed over `meta.bin`.

## Testing

```
./gradlew build                       # all unit, simulation and in-JVM chaos tests
```

**Unit tests** cover voting rules, log consistency checks, conflict truncation,
commit rules, step-down, ReadIndex rounds, log recovery from torn and corrupted
records, and codecs.

**Deterministic simulation** (`harness/sim`). `SimCluster` runs N real `RaftNode`s
on a virtual clock with an in-memory network and an in-memory log whose crash model
discards unsynced writes, or keeps a random prefix of them. Everything is driven by
one seeded `Random`, so any failure replays exactly from its seed. The nemesis
injects, at random times:

- kill the leader / a random node, restart a node, power loss (all nodes crash at once)
- majority/minority partition, leader isolation, "bridge" partition, one-way link loss
- message drop, delay, duplication; pausing a node (GC-pause style)

After every simulated event the cluster is checked against Raft's invariants:
at most one leader per term, log matching, leader completeness and state machine
safety. At the end, the client history is checked for lost acknowledged writes and
then, per key, for linearizability with a Wing-Gong / Lowe search (memoized on a
Zobrist hash of the set of linearized operations plus the register value).
Operations that timed out are treated as "may or may not have happened".

The default build runs 200 seeds on 3 nodes and 20 seeds on 5 nodes,
30 simulated seconds each, which takes about 30 seconds of wall time. To run more:

```
./gradlew :harness:chaos --args='1..1000'              # 1000 seeds, prints failures
./gradlew :harness:chaos --args='42 --nodes 5'         # one seed, replayable
./gradlew :harness:test -Dchaos.seeds=2000
```

**Finding planted bugs.** Three bugs can be switched on through `PlantedBugs`, to
check that the tests actually detect what they are meant to:

| Planted bug | Detected by | Result |
|---|---|---|
| Ack AppendEntries before fsync | random chaos with power loss | caught (e.g. seed 2: leader completeness violation) |
| Commit entries from earlier terms by counting replicas (Figure 8) | scripted 5-node schedule | caught in 20 of 20 runs |
| Do not persist `votedFor` | scripted double-vote schedule | caught in 14 of 20 runs |

With no bug planted, all of these schedules pass. Random chaos alone caught the
fsync bug but not the other two in 60 seeds each, which is why the scripted
schedules exist.

```
./gradlew :harness:chaos --args='1..50 --bug fsync'
```

**Real processes** (`harness/process`). `ProcessCluster` starts each node as a
separate JVM. Every directed peer link goes through a TCP proxy that can be cut,
so partitions are real dropped connections. `ProcessChaosTest` runs five clients
against such a cluster while killing nodes with `destroyForcibly()` (`kill -9`),
restarting them, and cutting links, then runs the same checkers on the history.

```
./gradlew :harness:processChaosTest -Dprocess.durationMs=600000
```

A 10-minute run on my machine: 443,865 operations acknowledged, none
indeterminate, 119 faults (15 kill -9 of a random node, 16 kill -9 of the leader,
19 restarts, 15 majority/minority partitions, 16 leader isolations, 22 bridge
partitions, 16 one-way link cuts), no lost writes, linearizable.
CI runs the simulated tests on every push and the process chaos test nightly.

## Benchmarks

Hardware: Intel Core i7-14700HX (20 cores, 28 threads), 16 GB RAM, Samsung
MZVL2512HDJD NVMe SSD, Windows 11, Temurin JDK 25 (code compiled for Java 21),
on AC power. All three nodes and the load generator run on this one machine, as
separate JVMs talking over loopback TCP. Each point is 30 s warm-up then 60 s
measured, closed loop (each client sends its next request when the previous one
returns), 128-byte values, latency recorded with HdrHistogram. Raw output is in
[`bench/results`](bench/results).

```
./gradlew :bench:writeLatency -PbenchArgs="--fsync always"     # or never
./gradlew :bench:readLatency  -PbenchArgs="--mode readindex"   # or log
./gradlew :bench:electionTime -PbenchArgs="--trials 100 --election 150-300"
```

### Writes

`fsync=always` syncs the leader's log before it counts itself toward a majority,
and each follower syncs before acknowledging. `fsync=never` leaves it to the OS
(not crash-safe; for comparison only).

| Clients | fsync | ops/s | p50 ms | p95 ms | p99 ms |
|---:|---|---:|---:|---:|---:|
| 1 | always | 1,375 | 0.69 | 0.96 | 1.16 |
| 4 | always | 3,475 | 1.10 | 1.45 | 1.85 |
| 16 | always | 10,040 | 1.49 | 2.04 | 4.21 |
| 64 | always | 20,070 | 2.92 | 5.58 | 6.48 |
| 1 | never | 2,577 | 0.37 | 0.51 | 0.67 |
| 4 | never | 6,350 | 0.60 | 0.80 | 0.99 |
| 16 | never | 16,305 | 0.90 | 1.18 | 3.78 |
| 64 | never | 27,761 | 2.07 | 4.85 | 5.81 |

```mermaid
xychart-beta
    title "Write throughput (ops/s) by number of clients"
    x-axis ["1", "4", "16", "64"]
    y-axis "ops/s" 0 --> 30000
    line [1375, 3475, 10040, 20070]
    line [2577, 6350, 16305, 27761]
```

(Lower line: fsync always. Upper line: fsync never.) Throughput keeps rising with
concurrency while p99 stays under 7 ms because of group commit: one fsync covers
every proposal that arrived since the previous one, so at 64 clients the cost of
a sync is shared by many writes. The gap to `fsync=never` is smaller than one
might expect because this SSD syncs quickly; on a disk with slower flushes the
difference would be larger.

### Reads

| Clients | Read path | ops/s | p50 ms | p95 ms | p99 ms |
|---:|---|---:|---:|---:|---:|
| 1 | through the log | 1,308 | 0.73 | 1.00 | 1.19 |
| 16 | through the log | 10,262 | 1.48 | 1.96 | 3.07 |
| 1 | ReadIndex | 3,103 | 0.31 | 0.44 | 0.59 |
| 16 | ReadIndex | 25,608 | 0.61 | 0.77 | 0.89 |

ReadIndex skips the log append and the fsync, and costs one heartbeat round trip.
Reads through the log cost the same as writes.

### Leader failover

100 trials per setting. A client writes continuously; the leader is killed with
`kill -9`. *Election* is the time until a surviving node reports itself leader
(polled every 2 ms). *Failover* is the time until the client's next write is
acknowledged by the new leader, which is what an application sees. Heartbeat
interval 50 ms.

| Election timeout | Election median | p90 | p99 | Failover median | p90 | p99 |
|---|---:|---:|---:|---:|---:|---:|
| 150-300 ms | 213 ms | 278 ms | 499 ms | 252 ms | 324 ms | 570 ms |
| 300-600 ms | 404 ms | 550 ms | 596 ms | 451 ms | 590 ms | 634 ms |

The median follows from the timeout: the first follower times out somewhere
between the minimum and the maximum after the last heartbeat it received, and
with two followers the earlier of two random draws wins. The tail is consistent
with split votes, where both followers time out within a few milliseconds of each other
and another randomized timeout is needed.

Low-concurrency numbers on this laptop depend on its power and scheduling state.
An earlier run of nearly the same code measured 3 to 5 times higher latency at one
client. A rerun of just the changed component, with and without the change,
showed no difference, so I report the later run and note the variance here.

## Running it

Requires JDK 21 or newer. The scripts are bash (Linux, macOS, or Git Bash on Windows).

```
./gradlew installDist
scripts/cluster.sh start          # nodes on 127.0.0.1:7001-7003, admin on 8001-8003
scripts/cluster.sh status
```

```
client/build/install/raftkv/bin/raftkv put user:1 alice
client/build/install/raftkv/bin/raftkv get user:1
client/build/install/raftkv/bin/raftkv scan user: user:~ 100
client/build/install/raftkv/bin/raftkv status

scripts/cluster.sh kill 1         # kill -9 a node (try the leader)
scripts/cluster.sh restart 1      # rejoins from its data directory
scripts/cluster.sh stop
scripts/cluster.sh wipe
```

From Java:

```java
try (KvClient kv = KvClient.connect(List.of("127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"))) {
    kv.put("user:1", "alice".getBytes(StandardCharsets.UTF_8));
    Optional<byte[]> v = kv.get("user:1");
    kv.delete("user:1");
}
```

The client finds the leader by following `NOT_LEADER` hints, retries with backoff,
and throws `IndeterminateException` if it cannot tell whether a write was applied.

Node settings live in `config/node-N.properties`; any of them can be overridden on
the command line (`--fsync=never`, `--read.mode=readindex`,
`--election.timeout.min.ms=300`, ...). `GET /status` and `GET /metrics`
(Prometheus text format) are served on the admin port.

## Known limitations

- **No snapshots or log compaction.** The log grows without bound and a restarted
  node replays all of it. A node that falls far behind is caught up entry by entry.
- **No pre-vote.** A node that was partitioned away keeps incrementing its term and
  disrupts the leader when it comes back. This shows up in the chaos tests as
  extra elections, not as incorrect results.
- **No cluster membership changes.** The node set is fixed in configuration.
- **No leader leases.** Every ReadIndex read costs a heartbeat round trip.
- **The client session table is never trimmed**, so it grows with the number of
  distinct client ids ever seen.
- **Recovery assumes the only damage is a torn tail.** A CRC failure in the middle
  of the log stops the node rather than attempting repair.
- **On Windows, directory fsync is a no-op** (the JDK does not support it), so a
  power loss right after a segment is created or `meta.bin` is renamed is not fully
  covered there. Linux behaves as intended.
- Benchmarks run all three nodes on one machine, so they measure fsync and
  scheduling costs, not network latency.

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014)
- Diego Ongaro, *Consensus: Bridging Theory and Practice*, PhD thesis (2014): ReadIndex, §6.4
- Gavin Lowe, *Testing for Linearizability* (2017); Wing and Gong (1993)
