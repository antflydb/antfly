# Single-shard consensus experiment

From `zig/`, run `zig build shard-consensus-bench -Doptimize=ReleaseSafe`.
The target prints a CSV table and runs the ownership, agreement and replay checks.

## Workload and faults

Three voting replicas replicate 96 writes of three bytes each, arriving every
120 simulated milliseconds. A single client admits one outstanding operation
at a time and queues subsequent arrivals during a stall. Latency includes that
queue time and ends when the first live replica applies the decision. All
surviving replicas must eventually apply the same submitted commands in order.

Both groups start warm with node 1 preferred. One-way network delay is 2–4 ms,
keyed by seed, link and send time. At 2,400 ms the slow case adds 32 ms each way
to every link touching node 1. The crash case stops node 1 permanently at that
instant. The other two replicas remain connected. Each row pools 16 seeds.
The gap column is the largest interval between consecutive first applications
across those runs and includes the 120 ms arrival cadence.

The Raft baseline uses Antfly's RawNode through its test cluster with synchronous
MemoryStorage, pre-vote and quorum checking. Default timing is a 100 ms tick,
30 election ticks and one heartbeat tick, as in the data runtime. The shorter
configuration uses a 20 ms tick, ten election ticks and one heartbeat tick.
The client routes directly to the current live leader once elected.

The benchmark imports the [QuePaxa library](../../lib/quepaxa/README.md). QuePaxa uses one interval summary register per replica per slot and the paper's
four-phase proposer with per-recorder random priorities and a preferred-proposer
first-round fast path. Replicas use a fixed 0/12/24 ms hedging schedule. A
decider sends its decision to its two peers. The experiment uses algorithms 3
and 4 from the [SOSP paper](https://bford.info/pub/os/quepaxa/quepaxa.pdf).

Both protocols model an immediate stable write before acknowledgment. Timings
exclude disk service time, HTTP, client routing, payload dissemination and
worker execution. The simulator supplies the same request to eligible
proposers, with one request per slot and fixed membership. Cross-replica
protocol messages include Raft elections and heartbeats, QuePaxa learning
and hedging, and sends to a failed peer. Traffic is counted from the first
arrival until 120 ms after the final commit. This is a message count. Bandwidth
depends on payload dissemination, encoding, batching and retransmission.

## Ownership and safety checks

The simulated shard applies ownership transfer and publication as ordered
commands. A paused worker captures node A's epoch. Its publication must be
rejected after transfer to B and again after ownership returns to A under
a new epoch. A fresh publication with A's new epoch must succeed. Every live
replica checks the identity of the single published request. External side
effects would also need fencing or deduplication at their destination.

Additional trials give each proposer a distinct value and suppress decision
broadcasts, requiring them to derive agreement independently. The suite runs
256 timed schedules and 16 VOPR arbitrary packet-order schedules with exact
trace replay. A crash test preserves one surviving recorder's copy of a
fast-path proposal and checks that the survivors recover the client's
acknowledged value even when the original proposer never announces it.

## Measured results

| Protocol | Fault | p99 latency (ms) | Longest gap (ms) | Peer messages/write |
| --- | --- | ---: | ---: | ---: |
| Raft, default | Healthy | 7 | 124 | 13.67 |
| Raft, shorter timers | Healthy | 7 | 124 | 36.04 |
| QuePaxa | Healthy | 7 | 124 | 6.01 |
| Raft, default | Slow | 72 | 186 | 15.54 |
| Raft, shorter timers | Slow | 72 | 186 | 45.50 |
| QuePaxa | Slow | 34 | 149 | 21.92 |
| Raft, default | Crash | 4,012 | 4,638 | 8.00 |
| Raft, shorter timers | Crash | 249 | 702 | 26.14 |
| QuePaxa | Crash | 34 | 149 | 14.72 |

The slow-leader result is a reason to test a real network and WAL. The original
Raft leader remains healthy enough to send heartbeats, while the two unaffected
QuePaxa replicas can decide. The crash result is particularly sensitive to
Raft election timing. A deployment comparison would need to include real
request routing, payload fan-out, durable storage and recovery, and measure
owner-dependent writes that cannot finish until their worker produces a result.

## Cold-read repair on loopback

On a three-process macOS cluster with separate WALs, voter C was offline when
A and B recorded a single write. A was suspended with SIGSTOP before announcing
the decision. C restarted and received a fresh read, with B as its only
responsive peer. With a 2,000 ms peer timeout, median wall time across eight
fresh clusters was 2,021 ms on `087c354050` and 17 ms with concurrent repair.
This comparison measures the change to QuePaxa's repair path on one host.
The process recovery suite exercises the same fault with a 120-second RPC
timeout, a 30-second controller deadline, and subsequent writes and rejoin.

## Three-process durable write comparison

From `zig/`, run `zig build shard-consensus-durable-bench -Doptimize=ReleaseSafe`.
The target emits one JSON row per cluster. It runs four paired trials per
fault, alternating protocol and fault order. Use `-- --fault pause --trials 2`
to select the suspended-process case. The default value is a zero-padded
64-byte hexadecimal counter. Pass `-- --value-bytes 4096` to use distinct
4 KiB hexadecimal values derived from each key. Both engines receive the same
bytes and the controller checks every recovered value on every voter. Each
cluster starts three independent processes on loopback
with its own directories, consensus WALs and fully synchronized Antfly shard
projections. Both use the production consensus listener with up to 32 concurrent
connections per voter. Both use the same ordered `put` command bytes and
`RaftApplyStore` projection. The client sends one operation at a time over a
pipe to its selected proposer. Each acknowledgement requires a consensus
decision and durable local application. Raft also checks continued leadership
in the accepting term. This workload uses unique keys and does not retry an
ambiguous write.

Each trial warms up with eight writes and waits for the rows to appear on
all three local projections. It measures 128 writes to distinct keys. Latency includes the client round trip. Throughput includes command
generation and receipt checking. Immediately after the last measured receipt, the controller sends SIGKILL
or suspends the initial writer with SIGSTOP. A suspended writer keeps its TCP
connections open throughout failover. The elapsed gap ends at the first
acknowledged write on the surviving pair. The controller knows which process
it stopped. It sends directly to a QuePaxa survivor or polls the surviving
Raft nodes for the newly elected leader every 10 ms.

Antfly's managed Raft HTTP host uses the data-shard consensus settings, the
WAL replica provider, production backend runtime, asynchronous peer senders
and the progress driver with its 100 ms tick and
event-driven Ready processing. QuePaxa uses the ordered-membership log and
background followers with a ten-millisecond idle interval and a budget of 32
entries per turn. Both use their ordinary peer protocols for replication.
The controller campaigns the initial Raft proposer during setup. Subsequent
Raft elections occur on the configured timers.

After another 16 writes, every remaining process receives SIGKILL. Only the two voters
excluding the last acknowledging writer restart. The cold-majority measurement
starts before process startup and ends when both restored projections contain
all 153 rows. Raft elects a leader, and QuePaxa runs a quorum read that can
recover an unannounced decision. The remaining voter rejoins and must reach
the same state through replication. Data equality checks use local inspection.
The controller then stops all three voters and sums the logical file sizes in
each replica directory, including its consensus and application state.

These measurements cover one host, one raw shard projection and a serial
client. Production HTTP admission, metadata workloads, native document and
index costs, concurrent clients and inter-host latency need separate trials.

### Before the native WAL change

Apple M4 Max, macOS 27.0.1, Zig 0.17.0 ReleaseSafe.

| Protocol | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 0.78 ms | 7.02 ms | 772 | 4,183 ms | 4,188 ms | 4,109 ms |
| QuePaxa | 11.98 ms | 16.16 ms | 82 | 24 ms | 18 ms | 117 ms |

Healthy and cold-majority columns report medians of eight per-cluster
measurements per protocol. Each fault column reports the median of its four
trials. All 16 clusters recovered all 153 expected rows on every voter.
The Raft baseline asserted that its asynchronous sender pool was active.
This was a shared workstation. See the [per-trial results](results/durable-loopback-macos-arm64.jsonl).

### With the native WAL durability boundary

The original QuePaxa adapter called `sync(true)` after every WAL append.
For a synchronous LSM commit, the record and its replay position are already
durable. The extra call also flushes deferred LSM work. The native adapter
now completes these writes at the synchronous commit. When the backend
cannot guarantee a synchronous commit, it still calls `sync(true)`.

| Protocol | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority | Files across three voters after rejoin |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 0.82 ms | 7.76 ms | 724 | 4,883 ms | 4,856 ms | 4,100 ms | 365 KiB |
| QuePaxa | 2.80 ms | 5.54 ms | 354 | 9.7 ms | 4.8 ms | 59 ms | 743 KiB |

On the same workstation and workload, QuePaxa healthy throughput rose from
82 to 354 writes/s. It reached 49% of the paired Raft throughput and used
about twice the total file bytes at the end of this short run. File sizes
include catalog and projection state and any retained WAL. Measuring write
amplification or long-run disk usage requires additional instrumentation
and a longer run. All 16 clusters recovered all 153 rows on all three voters.
The columns use the same per-cluster medians as the earlier comparison.
[Per-trial results with the native WAL change](results/durable-synced-wal-macos-arm64.jsonl).

### Paired payload-size trials

These trials used the same ReleaseSafe replica binaries at both payload sizes on
a shared Apple M4 Max workstation. Each size had four SIGKILL trials and four
SIGSTOP trials per protocol. Every voter recovered all 153 expected keys and
their exact values in all 32 clusters. Each result records the replica binary's
SHA-256. The table gives medians of the per-cluster measurements.

| Value | Engine | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority | Files across three voters |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | Raft | 0.82 ms | 8.40 ms | 709 | 5,258 ms | 3,523 ms | 4,074 ms | 0.36 MiB |
| 64 B | QuePaxa | 2.80 ms | 6.01 ms | 349 | 10.5 ms | 5.0 ms | 65 ms | 0.70 MiB |
| 4 KiB | Raft | 1.01 ms | 14.42 ms | 491 | 3,866 ms | 4,524 ms | 4,135 ms | 7.96 MiB |
| 4 KiB | QuePaxa | 3.59 ms | 12.65 ms | 248 | 12.3 ms | 9.0 ms | 72 ms | 10.95 MiB |

QuePaxa sustained about half of Raft's healthy serial throughput at both sizes.
The first write after suspending the original proposer took 5–9 ms with QuePaxa
and 3.5–4.5 s with Raft under this routing policy and election configuration.
The controller knows which voter it stopped. The timings exclude client failure
detection and cover a single loopback raw shard. [Per-trial measurements](results/durable-payload-sizes-macos-arm64.jsonl).

### Shared vote payloads at 4 KiB

The candidate QuePaxa proposer reads its first-round payload from the WAL once
and shares the bytes across the voter requests. The first comparison used four
SIGKILL and four SIGSTOP clusters per engine. Median healthy throughput was
390 writes/s for Raft and 179 for QuePaxa. Across all 16 clusters, each voter
recovered all 153 acknowledged keys and their exact values.
[Four-trial results](results/durable-shared-payload-macos-arm64.jsonl).

A second run interleaved the same Raft and QuePaxa candidates with the earlier
QuePaxa binary from the payload-size trials. Each fault had six trials. Each
binary occupied every position in the sequence twice per fault. All 36 clusters
passed the same recovery check. The table gives medians of per-cluster results
on the shared M4 Max workstation. The controller knew which voter it had stopped.

| Engine and build | Healthy p50 | Healthy p99 | Healthy writes/s | Gap after SIGKILL | Gap after SIGSTOP | Cold majority |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Raft | 2.71 ms | 32.15 ms | 200 | 3,316 ms | 3,818 ms | 4,220 ms |
| QuePaxa baseline | 6.98 ms | 29.67 ms | 114 | 20.7 ms | 14.6 ms | 150 ms |
| QuePaxa candidate | 6.97 ms | 26.93 ms | 107 | 18.6 ms | 16.0 ms | 146 ms |

Within the 12 matched trial/fault pairs, the candidate beat the earlier
QuePaxa binary on healthy throughput six times. The median candidate-to-baseline
ratio was 0.997, with a range of 0.58–1.83. The reduced WAL read count is
verified by the first-round replication test. This workload showed no consistent
throughput improvement. Raft led the candidate on healthy throughput in all
12 pairs. [WAL read-count test](http_replication_test.zig) · [Interleaved per-cluster measurements](results/durable-quepaxa-builds-macos-arm64.jsonl).

To repeat the three-build comparison, supply a saved baseline replica.

```sh
zig build shard-consensus-durable-bench -Doptimize=ReleaseSafe -- --trials 6 --value-bytes 4096 --baseline-quepaxa /path/to/baseline/quepaxa-test-replica
```

### Cold handoff between engines

From `zig/`, build and run the three-source, three-destination raw shard test with the command below. To exercise the previous Raft reader, also supply its saved `raft-bench-replica` binary.

```sh
zig build quepaxa-raft-handoff-test -Doptimize=ReleaseSafe
zig build quepaxa-raft-handoff-test -Doptimize=ReleaseSafe -- --previous-raft /path/to/raft-bench-replica
```

The controller verifies a pre-seal abort by restarting Raft and committing another row. On the forward path it kills a source after its seal is durable and before its receipt is returned. It interrupts two destination installs, checks that each original voter refuses to restart, writes through QuePaxa, and cold-starts a majority that excludes the acknowledging writer. It compares all rows on every destination and checks retry receipts across the restart.
