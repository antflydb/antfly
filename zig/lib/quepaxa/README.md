# QuePaxa

The goal is to replace Raft for Antfly's distributed metadata group and replicated data shards. The library implements fixed-membership agreement, durable payload custody, and recovery of an ordered command log. Antfly currently serves distributed traffic through Raft.

## Single-slot contract

`Slot(Value, voters)` implements the interval summary register and four-phase proposer from [Tennage et al., SOSP 2023, algorithms 3 and 4](https://bford.info/pub/os/quepaxa/quepaxa.pdf). The host supplies a stable ordered voter set for each configuration epoch. Voter zero has the first-round fast path. A different ordering requires a safely installed new configuration. The crash-fault model assumes authenticated, non-Byzantine peers. The host must check the authenticated sender against that configuration before passing its voter index to the core.

The slot key contains the group, configuration epoch and log index. The host must route replies to the proposer that originated the request. The proposer counts each voter once per step, selects a majority, and reuses its per-recorder priority on retry. A preferred proposer's initial value must be durably bound before its first send. Reopening the slot recovers that value even if the retried client request differs. All recorders persist a changed summary before replying. The ordered log supplies payload custody, decision persistence and contiguous-prefix delivery. The host schedules hedging, transports payloads and decisions, and connects the application state machine.

`WalStore` adapts this contract to Antfly's ordered WAL under one serialized owner per replica. It uses a dedicated WAL starting at LSN 1, with stable replica identity and a fixed value-ID width and voter count. Each frame includes a format version, group, configuration and slot. The underlying WAL supplies frame integrity. The store synchronizes each append and stops serving after an ambiguous write or sync failure. Recovery checks every LSN before accepting requests. This first format replays the complete history into memory. Compaction and the format upgrade path must precede deployment.

## Ordered log

`ReplicaLog(voters, Wal)` stores the command bytes, recorder transitions and learned decisions in one dedicated replica WAL. Provision a fresh replica with `create` and use `recover` on restart. Its first record binds the group, configuration epoch, local node and ordered voter list. A different voter ordering fails recovery. Groups with application ID zero retain the original QPL1 manifest and peer authentication. An explicitly provisioned application writes a QPL2 manifest containing its protocol ID. Its peer key is derived from the shared key, group, epoch, ordered voter set and application ID. A mismatched replica fails WAL recovery or HTTP authentication before taking part in the group.

Commands carry a client-supplied, group-scoped 128-bit request ID. The SHA-256 value covers that ID and the exact command bytes. `retain` verifies and persists content before a vote. A replica missing a payload returns `MissingPayload` so the host can fetch it from a peer. `receive` persists the local quorum decision before returning it. `catchUp` validates the sending member, slot identity and content before installing a remote decision.

`receipt` reports the first index of an exact request only after all earlier slots have decisions. `applyOne` resumes at the application sink's durable index. Each entry records whether to execute, consume a duplicate, or reject reuse of a request ID with different content. The sink must atomically publish its state change, any cached client result, and the new applied index. The log stores payloads on disk and retains their locations, per-slot decisions and request history in memory.

## Peer transport and application

Antfly's optional `POST /quepaxa/v1/peer` endpoint mounts one fixed-membership group. Each versioned frame authenticates both endpoints, the slot and its contents with HMAC-SHA256 under a dedicated group key. Responses bind to the MAC of the exact request. The key is shared by trusted crash-fault replicas. Transport confidentiality and key provisioning belong to the host.

`QuePaxaPeer` fans recorder requests out concurrently, installs decisions locally, and supports explicit announcement and pull-based catch-up. A caller can retry a bounded attempt with the same request ID. The host must drive dissemination, scheduling and client routing. `QuePaxaApply` feeds consecutive entries into Antfly's existing state-machine interface. Its cursor must reflect durable completion of every mounted apply delegate. The configuration number in a replayed entry is never an ownership token.

A host that promises local application on a successful write can use `submitApplied`. It waits for the original request index to be committed and applied, reading the same durable cursor as the read barrier. A bounded attempt can exhaust its application budget after committing. Retrying the same ID and bytes resumes from the durable cursor and returns the original index, including when later writes have already applied.

## Reads

For a fixed group, `QuePaxaPeer.readBarrier` obtains fresh responses from a majority. Each recorder reports the highest slot for which it has a durable vote or decision, including slots above a gap. WAL replay reconstructs this number before the recorder answers. A probe carries a random 256-bit challenge, and the response authenticates the exact request. The largest reported index covers every pre-read decision because each decision's voting majority intersects the read majority. A local commit index alone can lag an acknowledged write when its proposer crashes before announcement.

The reader fills its prefix up to that index. It can learn an existing decision from a peer or re-propose a recorder's retained candidate at the original slot and wait for consensus. It applies entries in order and checks the state machine's durable cursor. Callers must open a fresh, consistent snapshot of the same local state machine after the barrier succeeds. Every subsequent linearizable read needs its own barrier. An isolated reader returns an error even with a current local cursor. An unfinished write can be completed during repair. The entry and round budgets limit work per call and a retry keeps durable progress.

The [bounded TLA+ model](../../specs/tla/QuePaxaRead.tla) separates durable votes, decisions, learning, application and individual probe responses. TLC checked all 35,034 distinct states with three replicas and two slots. Reducing the read quorum to one produces a counterexample with an already-chosen prefix. The model assumes single-slot agreement, durable votes across restart and fresh authenticated probes. It checks read-prefix safety within those assumptions.

## Work ownership

The data runtime's context maintenance asks whether the local node leads a group before planning work. Its proposal path treats an absent Raft runtime as local operation. A distributed QuePaxa host needs an explicit group-owner source at both points. The metadata service also admits some commands against an expected Raft term. An equivalent QuePaxa fence must be checked in log order at the mutation destination so a delayed proposal loses authority after handoff. External effect destinations need the same protection or an idempotent operation identity. [Data runtime](../../pkg/antfly/src/data/runtime.zig) and [metadata service](../../pkg/antfly/src/metadata/service.zig).

Antfly's QuePaxa metadata job adapter supplies the existing replicated job persistence interface. A fixed group provisioned for `AFMJOBS1` stores its current worker node and generation in the metadata projection. A successful handoff assigns its committed slot index as the new generation. The adapter reserves the ownership key and admits document and agent job keys. The host owns the local apply cursor and chooses when a member should claim a new generation. [Metadata job adapter](../../pkg/antfly/src/metadata/quepaxa_jobs.zig).

A job mutation takes a quorum read, checks the worker generation and job preconditions, then proposes only at the next slot with `submitAfter`. If a concurrent handoff or another command takes that slot, the adapter must read again and recheck the original generation before retrying. The assignment, row mutations, quota and due indexes use the existing metadata state machine. Within an uninterrupted group history, returning to the same node still produces a different generation. Recovery from a backup that rolls back the group needs its own incarnation fence before workers resume.

The research-job integration exercises admission, discovery of queued work, reclaiming a running attempt by ID, publication and conditional deletion through this adapter. As in the Raft-backed store, a running job stays out of the due index until its lease deadline. A request for the known job can reclaim it immediately under a new generation. It pauses an authorized mutation while another member takes ownership, then hands the group back without touching the job row. The old attempt still matches the row and fails on the group generation. The surviving members recover the eventual terminal result after a cold reopen of the first owner's WAL and metadata projection. Cluster startup, worker routing and ownership of external effect destinations still require integration.

The bounded owner model checks authorization between a worker's observation and the chosen slot. It assumes single-slot agreement and a durable log. With two workers and five slots TLC checked 3,669 distinct states. Allowing a delayed publication to move to another slot yields a counterexample in which the same node publishes under a superseded generation. [Job ownership model](../../specs/tla/QuePaxaJobOwner.tla).

## Replacement qualification

| Deliverable | Evidence required to advance |
| --- | --- |
| Recoverable ordered log | Three and five replicas on independent WALs. Acknowledged batches and payloads survive a minority failure and an unclean restart. VOPR checks identical applied prefixes, validity, request deduplication and eventual catch-up after healing. |
| Reads and work ownership | Linearizability histories cover reads during partitions and restarts. Committed per-group ownership epochs fence publication at the shard and any external effect destination. Metadata reconciliation, enrichment and transaction recovery pass handoff tests. |
| Membership, snapshots and bounds | A configuration transition preserves quorum intersection or seals the old configuration before activating the successor. Snapshot restore, compaction, learner catch-up, rolling restarts and disk exhaustion preserve all acknowledged writes. Memory, queues and retained WAL have tested bounds. |
| Host integration | Both metadata and data exercise real transport, storage, application and operational diagnostics. Run the existing split, merge, transaction, backup, restore and disaster-recovery suites against both engines. |
| Migration and release | A per-group migration records the final Raft prefix and a durable handoff. Mixed versions fail closed. Restart at each cutover boundary and test recovery in both directions without two active writers. Compare p99, longest commit gap, throughput, bytes, fsync cost and resource use under the same workload. Change defaults only after this evidence and operational review. |

The three- and five-voter WAL tests retain eight decided slots, discard all process memory, and restart a surviving majority with the preferred proposer unavailable. The survivors recover the original bytes in reverse slot order. Rejoining replicas install and reopen the same prefix with matching duplicate and conflict outcomes. A separate VOPR scenario runs 32 seeds with competing recovery proposals, a second replica restart, reordered learning, application and rejoin. It checks acknowledged values and application outcomes at every transition and exactly replays each trace. Its vote transitions complete one recorder round trip at a time. The single-slot scenario separately exercises arbitrary packet ordering.

The HTTP qualification uses three real loopback listeners and a separate Antfly WAL for each replica. It stops the preferred proposer after acknowledgment and before announcement. The two survivors recover that command and commit the next one. The test delivers decisions out of order, checks exact retries and conflicts, and requires a lone survivor to refuse a new commit. It reopens the third replica's WAL and shard projection between applications and checks the stored rows and cursor. The read test recovers two unannounced writes with the preferred proposer offline and verifies the actual shard row. A separate register history records invocation and completion order for one writer and two readers on the surviving replicas. Run these tests where local TCP listeners are available.

The POSIX process test starts three voting processes on loopback with separate WALs and shard projections. The controller sends SIGKILL after an acknowledged write. It also kills replicas after a recorder syncs its vote, after a proposer syncs its decision and after the shard applies the command. The last three cuts occur before the corresponding reply. The controller restarts different majorities from the original directories, checks exact request receipts and verifies rows and cursors. A solo replica must reject a fresh quorum read. A full-cluster restart checks the same six-entry prefix on every member. The isolated preferred proposer then votes alone at slot seven. After a different majority decides that slot, the returning proposer must apply the majority’s command and move its own request to slot eight. Two proposers then receive the same request ID with different bytes. Only one command can succeed, and all three replicas must recover the same receipt and value after another full restart. This exercises process and socket loss on one host. Machine power loss and independent storage devices require separate tests.

The metadata case runs the existing binary job-state compare-and-set commands through the same peer transport and Antfly's durable metadata state machine. Two surviving replicas reopen their metadata stores and WALs after a handoff. Each consumes delayed commands that reference the first attempt, both during a later attempt and after that attempt publishes its result. The stored job result and checkpoint are verified at each slot. This uses the job row's existing content-hash precondition and distinct attempt values. General worker fencing needs a durable generation that cannot be reused, including after deletion or restore.

Production qualification still requires multi-group client routing, native document application, metadata service admission and read routing, independent model checking of agreement and reconfiguration, power-loss testing and deployment-scale measurements.

## Verification

From `zig/`, run:

```sh
zig build quepaxa-test quepaxa-wal-test quepaxa-http-test quepaxa-process-test shard-consensus-bench -Doptimize=ReleaseSafe
make tla-check-quepaxa-read tla-check-quepaxa-owner
```

The library also builds independently with `zig build test` from this directory. The [comparison and methodology](../../bench/consensus/README.md) describe the seeded three-replica schedules and their timing assumptions.
