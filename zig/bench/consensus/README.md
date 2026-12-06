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
