# TLA+ Formal Specifications

Models of Antfly protocols whose bugs live in interleavings, crash windows,
ordering, or partial visibility. `INVENTORY.md` lists every model with its code
anchors, checks, evidence, and known gaps.

Exhausting a bounded model is evidence about that abstraction at those bounds.
It is not a refinement proof of the implementation; see
[Evidence layers](#evidence-layers) for what ties each model to the code.

## Running checks

From `zig/` (TLC and CommunityModules are downloaded to `~/.tla-tools` on first
use by `scripts/tla-tools.sh`; Java 11+ is required):

```bash
make tla-check                      # the full run: audit, SANY parse, core, fast, heavy, every mutant (tens of minutes)
make tla-check QUICK=1              # the quick run: the same without the heavy tier (about a minute)
make tla-check TIER=heavy           # one tier: core | fast | heavy | manual
make tla-check CHECK=AntflyTransaction
make tla-check CHECK=AntflyTransactionBadSkipIntentConflict
make tla-check JSON=/tmp/tla.jsonl  # also write per-check results (relative paths resolve from zig/)
make tla-list                       # every check id with its tier
make tla-audit                      # static hygiene audit only
make tla-clean                      # remove generated configs and TLC state

# Live trace validation (needs traces from a -Dwith_tla=true build)
make tla-trace-raft TRACE_FILES="/tmp/traces/raft/*.ndjson"
make tla-trace-txn  TRACE_FILES="/tmp/traces/txn/*.ndjson"
# Replay NDJSON through any Trace* module that has a .cfgs file, without filtering
# or segmentation (Traceetcdraft keeps a plain .cfg; use tla-trace-raft for it)
make tla-trace TRACE_MODEL=TraceAntflyTransaction TRACE_FILES=segment.ndjson
```

`make tla-check-txn`, `tla-check-split`, `tla-check-snap`, and `tla-check-lsm`
remain as aliases for the corresponding single checks.

The Make targets call `scripts/tla-check.sh`, which can also be run directly
(`bash ../scripts/tla-check.sh --help`). Options: `--json <path>`,
`--artifacts <dir>` (keep each check's TLC log and counterexample), `--jobs <n>`
(concurrent TLC runs for fast checks and mutants; default half the CPUs, at
most 8; core, heavy, and manual checks run one at a time with all workers),
and `-v` (stream TLC output).

### Results

Each check prints one line: `PASS` (positive check passed), `OK` (mutant failed
on a named property, as required), or `FAIL` followed by the reason and, at the
end of the run, the last 80 lines of its TLC output. With `--json`/`JSON=`, the
dispatcher writes one JSON object per check (JSON Lines):

| Field | Meaning |
|---|---|
| `id`, `model`, `section` | check id, model (the `.cfgs` owner), and section name |
| `tier` | `core`, `fast`, `heavy`, `manual`, `negative` (mutants in the gate), or `trace`; a mutant tagged `tier=heavy` reports `heavy` |
| `kind` | `positive`, `mutant`, or `trace` |
| `spec`, `cfgs` | module TLC ran (after `spec=`) and the `.cfgs` path, relative to `zig/` |
| `expected` | `pass`, or `violation` for mutants |
| `expected_property` | the `expect=` name, or `null` |
| `outcome` | `pass`, `violation`, `deadlock`, or `error` (`fail` for traces) |
| `ok` | whether the outcome matched the expectation |
| `violated` | invariant or property TLC reported, or `null` |
| `states_generated`, `distinct_states`, `depth` | TLC's final counts, or `null` if TLC did not print them |
| `wall_seconds`, `tlc_exit`, `workers` | timing, TLC exit status, and worker count |
| `log`, `counterexample` | paths under `--artifacts`, else `null` |

Trace records (`tla-check.sh trace`) carry `trace_file` and `outcome` only.
Missing, unreadable, or empty trace files and preprocessing failures are
failures.

A run passes only if it selected at least one check and every selected check
wrote a passing result record. An unknown or empty tier fails, and the session
directory under `specs/tla/.generated` must be writable.

### Hygiene

Every TLC run gets its own directory under `specs/tla/.generated/` (generated
config, `-metadir`), and TLC is run with `-noGenerateSpecTE`, so concurrent runs
of different checks do not collide and no `*_TTrace_*` files are written next to
specs. `make tla-clean` removes `.generated/` and any stray TLC artifacts.

## Layout and check format

Specs are organized by the code they model (`INVENTORY.md` has each model's
anchors):

| Directory | Code | Models |
|---|---|---|
| `metadata/` | `pkg/antfly/src/metadata` and the data-group transition paths it drives | `AntflyPlacementRepair`, `AntflyPlacementReadiness` (+ `TraceAntflyPlacementReadiness`), `AntflyNodeDrainLifecycle`, `AntflyShardSplit` (+ `ShardSplitMC`), `AntflyShardMerge` |
| `raft/` | `pkg/antfly/src/raft`, `lib/raft/src/runtime` | `AntflyManagedHostLifecycle`, `AntflyRaftReadyPipeline` |
| `serverless/` | `pkg/antfly/src/serverless` | `AntflyServerlessPublication` |
| `storage/db/` | `pkg/antfly-embedded/src/storage` (transactions, derived indexes, enrichment) and distributed-transaction recovery | `AntflyTransaction` (+ `MC`, `TraceAntflyTransaction`), `AntflyDistributedTransactionRecovery` (+ `TraceAntflyDistributedTransactionRecovery`), `AntflyDerivedReplay`, `AntflyIndexLifecycle`, `AntflyEnrichmentLease` |
| `storage/hot_standby/` | `pkg/antfly/src/storage/hot_standby` | `AntflyHAFailoverHandoff` |
| `quepaxa/` | `lib/quepaxa`, `pkg/antfly/src/quepaxa`, the `quepaxa_*` host adapters | `QuePaxaSlot` (all rounds), `QuePaxaRound`, `QuePaxaSlowRecovery`, `QuePaxaJobOwner`, `QuePaxaRead`, `QuePaxaApplication`, `QuePaxaResult`, `QuePaxaMembership`, `QuePaxaSplitPlacement`, `QuePaxaAgentPlacement`, `QuePaxaRaftHandoff`, `QuePaxaToRaft` |
| `replication/` | the contract between the host and either consensus engine (`pkg/antfly/src/replication`) | `ReplicatedGroup` |
| root | | vendored etcd raft family (`etcdraft`, `MCetcdraft`, `Traceetcdraft`), `AntflySnapshotTransfer` (+ `SnapshotTransferMC`), `AntflyLsmLifecycle` |

Module names must be unique across the tree, because checks resolve modules
by name.

Each model `<Model>.tla` has a sibling `<Model>.cfgs` with all of its checks as
sections of verbatim TLC config:

```
==== positive tier=fast
SPECIFICATION Spec
INVARIANTS
    TypeOK
    SomeSafetyProperty

==== heavy-liveness tier=heavy
SPECIFICATION FairSpec
PROPERTY SomeProgressProperty

==== BadSkipFence expect=SomeSafetyProperty
CONSTANTS BuggySkipFence = TRUE
SPECIFICATION Spec
INVARIANT SomeSafetyProperty
```

Header annotations: `tier=` (required on non-mutant sections; on a `Bad*`
section only `tier=heavy` is allowed, which moves it out of the quick run and
into the heavy tier), `spec=<Module>` (run TLC on a wrapper such as `MC` instead of
the model), and `expect=<Name>` (the mutant must violate exactly this
property). Check ids are `<Model>` for
the `positive` section, `<Model><BadX>` for mutants, and `<Model>-<section>`
otherwise. `Trace*` modules use the same format; their `positive` section is
the trace-validation config. The etcd raft family keeps plain `.cfg` files.

Tiers: the gate (`make tla-check`, and CI) runs `core`, `fast`, `heavy` and
every mutant; only `manual` runs on request. The quick run (`QUICK=1`) leaves
out `heavy`. Keep each quick-run check under about 10 s with `-workers 1` (the
quick run is under 2 minutes on a 15-core laptop): when a section grows past
that, run it at smaller bounds in the quick run and keep the
original bounds in a `heavy-*` section, or tag a mutant whose counterexample
needs large bounds `tier=heavy`. Every model keeps at least one fast positive
section.

`make tla-audit` (also the first gate step) fails on duplicate module names,
`.cfgs` without a module, unknown `spec=` modules, sections without a known
tier (or a mutant with a tier other than `heavy`), leftover TLC artifacts
next to specs, and `Buggy*` constants that no section enables. It warns about
mutants that do not pin one named property (`INVARIANT Safety` or a list),
which should be narrowed or given `expect=`.

## Evidence layers

1. **Bounded model checking.** TLC exhausts each `core`/`fast` section on every
   gate run. This shows the model satisfies its properties within its bounds and
   says nothing on its own about the code.
2. **Mutants.** Every `Bad*` section enables one `Buggy*` constant and must fail
   on a named invariant or temporal property. A mutant that passes, or fails for
   another reason (parse error, deadlock, wrong property), fails the gate. This
   is the check that invariants are not vacuous; it only means something when
   the invariant is reachable without the mutant's own ghost state. Some
   `Bad*` sections instead model today's code where the positive sections
   assume a guard the code lacks; `INVENTORY.md` lists them under "Checks that
   encode current behavior as a failing variant".
3. **Live implementation traces (raft and local transactions only).** CI builds
   `antfly-raft-test` and `antfly-storage-db-txn-test` with `-Dwith_tla=true`,
   collects per-process NDJSON from `ANTFLY_TRACE_DIR`, and replays it through
   `Traceetcdraft.tla` and `storage/db/TraceAntflyTransaction.tla`. These are
   the only models tied to running code.
4. **Simulator histories.** `make tla-conformance` records
   VOPR histories, exports each one, and replays it through a Trace module:
   `distributed-transaction-lifecycle` through
   `storage/db/TraceAntflyDistributedTransactionRecovery.tla`,
   `transaction-occ-recovery` through `storage/db/TraceAntflyTransaction.tla`,
   and the metadata scenario's Raft group through
   `TraceetcdraftConformance.tla`; see
   [Trace conformance](#trace-conformance). The same runner checks
   `metadata/TraceAntflyPlacementReadiness.tla` (domain `placement`) and
   `metadata/TraceAntflyNodeDrainLifecycle.tla` (domain `drain`), and
   `raft/TraceAntflyRaftReadyPipeline.tla` (domain `raft-ready`), and
   `serverless/TraceAntflyServerlessPublication.tla` (domain `serverless`). No hand-written fixtures are checked
   in as implementation evidence.

Model headers state their correspondence tier: trace-backed (layer 3),
test-backed (named Zig tests exercise the same rules), or hand-modeled.

## Writing or changing a model

Model a contract here only when the bug lives in an interleaving, ordering,
crash window, or partial-visibility window that deterministic tests cannot
reliably reach. Wrong values, formulas, byte layouts, and thresholds belong in
unit, property, golden, or fuzz tests; a model abstracts away exactly the thing
that breaks.

Every model starts with a comment block containing:

1. **Code anchors**: paths and function/type names (no line numbers).
2. **What it checks**: each safety and liveness property in a sentence.
3. **Deliberate omissions** and any known drift from the code.
4. **Bounds**: the constants that bound the state space.
5. **Checks**: the positive check id and each mutant with the property it fails.
6. **Correspondence tier**: trace-backed, test-backed, or hand-modeled.

Invariants must be falsifiable by a reachable interleaving, not by a ghost flag
that only a `Buggy*` branch sets. Each named invariant needs a mutant that pins
it specifically. Add liveness under explicit fairness where the protocol has a
progress obligation.

Change a model only when product behavior changes an invariant, a permitted
transition order, a durability boundary, or a progress/fairness assumption, and
add a focused mutant for the change. Refactors, symbol moves, and payload
changes need an anchor refresh in the header and `INVENTORY.md`, not model
edits. Run `make tla-check` before handing off.

## Live trace validation

### Raft

`Traceetcdraft.tla` checks that the Zig raft implementation conforms to
`etcdraft.tla` (forked from etcd's spec: elections, log replication,
snapshots, config changes, and the `pendingMessages` -> `Ready` -> `messages`
pipeline).

```bash
# From zig/: build and run the raft tests with tracing; one file per process.
ANTFLY_TRACE_DIR=/tmp/traces/raft python3 tools/run_bounded_zig_build.py --zig zig -- \
  build -Dwith_tla=true antfly-raft-test
make tla-trace-raft TRACE_FILES="/tmp/traces/raft/*.ndjson"
```

1. **Segmentation** (`scripts/tla-segment-raft-trace.py`) splits each producer's
   trace at cluster initialization boundaries and drops segments that cannot be
   validated independently (partial runs, cross-segment snapshots without
   elections, missing nodes).
2. **Validation** (`scripts/tla-validate-trace.sh`) runs TLC on each segment in
   parallel. Every event must map to an `etcdraft!NextDynamic` action, the whole
   trace must be consumed (`TraceMatched`), and these invariants must hold:
   `LogInv`, `ElectionSafetyInv`, `LogMatchingInv`, `QuorumLogInv`,
   `LeaderCompletenessInv`, `MoreThanOneLeaderInv`, `MoreUpToDateCorrectInv`,
   `CommittedIsDurableInv`.

The trace logger is `pkg/antfly/src/tracing/raft_trace_logger.zig`. It
synthesizes events where the Zig engine orders work differently from the
model: a `Ready` before `ReceiveRequestVoteResponse` in 1-node clusters
(self-vote flush), and `Ready` + `ReceiveAppendEntriesResponse` before `Commit`
(self-ack flush). `TracePostDrain` empties message bags after the last event so
TLC's queue drains, with `etcdSpec` relaxed during the drain because
`NextUnreliable` only drops messages with count 1. `HandleSnapshotFromTrace`
accepts a `ReceiveSnapshot` whose `MsgSnap` was sent in an earlier segment.

### Local transactions

`storage/db/TraceAntflyTransaction.tla` replays traces from the Zig
`TxnManager` (writer: `pkg/antfly-embedded/src/tracing/antfly_trace_writer.zig`)
through `AntflyTransaction`. Constants are derived from the trace.

```bash
ANTFLY_TRACE_DIR=/tmp/traces/txn python3 tools/run_bounded_zig_build.py --zig zig -- \
  build -Dwith_tla=true antfly-storage-db-txn-test
make tla-trace-txn TRACE_FILES="/tmp/traces/txn/*.ndjson"
```

`scripts/tla-filter-txn-trace.py` (unit-tested by
`scripts/test_tla_filter_txn_trace.py`, which the target runs first) keeps only
key-connected transaction components whose whole lifecycle fits the model. A
multi-shard or recovery lifecycle cannot be dropped alone, because its intents
or writes could explain another transaction's observed conflict, so its whole
component is dropped. Live traces therefore cover single-shard OCC,
resolution, and record cleanup after resolution, not recovery. `scripts/tla-segment-txn-trace.py` then
splits the result into bounded segments.

`scripts/ci/zig-tla-verify.sh` runs both pipelines in CI and keeps the traces,
and the gate's JSON results, as a workflow artifact.

### Trace conformance (simulator histories)

`make tla-conformance` builds `vopr` (skip with `VOPR=<binary>`), records
`HISTORIES` (default 200) VOPR histories of one scenario with seeds 1..N,
exports each with `vopr tla --domain transaction`, and runs TLC on the Trace
module's `positive` section (for `TRACE_SECTION=X-witness`, section `X`) and,
if that passes, on the `witness` section for labeled steps, once per distinct
export. A run with `HISTORIES` below 1 is an error.
Wired today:

| Scenario | Make variables | Trace module |
|---|---|---|
| `distributed-transaction-lifecycle` | (default) | `storage/db/TraceAntflyDistributedTransactionRecovery.tla` |
| `transaction-occ-recovery` (production `TxnManager`: OCC predicates, intent conflicts, client crash, `recoverTransactions`) | `SCENARIO=transaction-occ TRACE_MODEL_CONFORMANCE=TraceAntflyTransaction` | `storage/db/TraceAntflyTransaction.tla` |
| `metadata-vopr` Raft group (`vopr tla --domain raft`) | `SCENARIO=metadata DOMAIN=raft TRACE_MODEL_CONFORMANCE=TraceetcdraftConformance VOPR_RUN_ARGS="--transitions 64"` | `TraceetcdraftConformance.tla` (labels and network duplicates over `Traceetcdraft.tla`) |
| `placement-evidence` (production `mergeHealthyGroupStatuses` over generated store reports), `metadata` | `SCENARIO=placement-evidence DOMAIN=placement TRACE_MODEL_CONFORMANCE=TraceAntflyPlacementReadiness` | `metadata/TraceAntflyPlacementReadiness.tla` |
| `node-drain` (commands through the production `RaftApplyStore`) | `SCENARIO=node-drain DOMAIN=drain TRACE_MODEL_CONFORMANCE=TraceAntflyNodeDrainLifecycle` | `metadata/TraceAntflyNodeDrainLifecycle.tla` |
| `serverless-publication` (production publishers, retention and a reader over a simulated object store) | `SCENARIO=serverless-publication DOMAIN=serverless TRACE_MODEL_CONFORMANCE=TraceAntflyServerlessPublication` | `serverless/TraceAntflyServerlessPublication.tla` |
| `standby-scaling` (split and merge through the production control loop and transition service) | `SCENARIO=standby-scaling DOMAIN=split\|merge TRACE_MODEL_CONFORMANCE=TraceAntflyShardSplit\|TraceAntflyShardMerge` | `metadata/TraceAntflyShardSplit.tla`, `metadata/TraceAntflyShardMerge.tla` |

`standby-scaling` histories do not replay exactly (a real-clock read on the
routing deadline path), so record them with `vopr run --topology-out
<x.ndjson>`, which captures the same events (from
`pkg/antfly/src/topology_trace.zig`) during recording, and check the exports
with `scripts/tla-conformance.py --validate`.

Raft TLC runs take minutes per history, not seconds, and each history gets a
full check plus the witness run; keep `HISTORIES` small.
The run directory `zig/.tla-conformance/<timestamp>-<scenario>/`
(gitignored) holds the histories, the NDJSON exports, each TLC log and witness,
`results.jsonl`, and `coverage.json`. `scripts/tla-conformance.py --validate
<file.ndjson>...` checks existing exports without the simulator.

`SCENARIO=metadata DOMAIN=raft-ready
TRACE_MODEL_CONFORMANCE=TraceAntflyRaftReadyPipeline` checks the production
MultiRaft Ready pipeline of one host (node 1; `raft-ready-n<K>` picks another)
in the metadata VOPR campaign against `raft/AntflyRaftReadyPipeline.tla`
(synchronous persistence, dynamic groups). The campaign is lightly loaded: it
reaches the cadence lane's fair pass, inline persistence, apply, restarts and
group registration, but not the request lane, continuation passes, admission
denials, membership changes, quarantine, or the asynchronous WAL path.
`DOMAIN=host-lifecycle TRACE_MODEL_CONFORMANCE=TraceAntflyManagedHostLifecycle`
checks the same host's replica lifecycle (catalog restore at start, the phased
reconcile) against `raft/AntflyManagedHostLifecycle.tla`. The campaign only
admits and publishes groups: retirement, aborts, FK retirement, quarantine and
backup restore are not reached.

```bash
make tla-conformance HISTORIES=200
```

`SCENARIO=managed-index-readiness DOMAIN=derived` records the production
managed-index readiness history (LSM primary, one dense index, enrichment
runtime, reopen, repair cancellation) and exports replay journal, derived
catch-up, repair intent, and enrichment lease and pass events. Two Trace
modules read that export: `TRACE_MODEL_CONFORMANCE=TraceAntflyDerivedReplay`
and `TraceAntflyEnrichmentLease` (`storage/db/`). Some seeds hang
in recording; pass `TIMEOUT=30` so they are reported as errors.

- **Pass**: some behavior of the model produces exactly the logged sequence of
  participant-record changes, with driver, network, and recovery steps that
  change no record filled in silently. TLC's shortest such behavior is kept as
  `witness.json`; each step carries `act`, the model action that produced it.
  The positive section must pass first, and the witness must stop on
  `TraceNotFinished` alone. Witness sections list `TraceNotFinished` last, so
  the safety invariants are checked on the final state before the witness
  stops. A pass says the code's record transitions were a legal model
  behavior in that history. It does not say the model's silent steps happened. The
  distributed scenario calls `TxnManager` directly; it logs driver aborts,
  phase-two deliveries, and recovery pushes, which pin those record changes
  to `CAbortC`, `CPhase2`/`CAbortF`, and `RecoverPush`, but the driver and
  recovery code paths themselves are not executed.
- **Rejected**: no behavior matches. `first_unmatched` in `results.jsonl` (and
  `<<"TraceUnmatched", i, name, shard>>` in the TLC log) names the first event,
  1-based in the export, that no behavior could consume; everything before it
  was explained. Read the export up to that line, then decide which side is
  wrong: the Trace module's event mapping, the exporter, or the code. Do not
  fix a rejection by loosening the mapping until the code path is understood.
  A split or merge export with no observation of the transition is rejected,
  not accepted with an empty witness.
- **Violation**: the positive section reached a state that violates an
  invariant or property (`violated` names it).
- **Error**: recording, export, or TLC failed before a verdict, the export had
  no trace events, or the witness and positive sections disagreed (`message`).

Each `results.jsonl` record has `id` (`<TraceModel>:h<index>`), `model`,
`section` (`witness`), `tier` and `kind` (`trace`), `scenario`, `history`,
`seed`, `events`, `trace_file`, `trace_hash`, `expected` (`pass`), `outcome`
(`pass`, `rejected`, `violation`, or `error`), `ok`, `first_unmatched`,
`violated`, `positive_log`, TLC's
`states_generated`/`distinct_states`/`depth`, `wall_seconds`, `tlc_exit`,
`tlc_cached` (true when an identical export was already checked), `log`, and
`witness`. `coverage.json` counts, per model action, the witness steps that
consumed a logged event (`observed`) and the silent steps the witnesses
needed, and lists actions never used. It reflects one shortest witness per
export, not every possible explanation.

**HA failover handoff.** `SCENARIO=ha-handoff DOMAIN=ha-handoff
TRACE_MODEL_CONFORMANCE=TraceAntflyHAFailoverHandoff` runs the
`ha-lease-handoff` scenario (`pkg/antfly/src/vopr/ha_lease_handoff.zig`):
the production Lease `Watchdog`, both `public_gate_state.State` gates, the
mutation barrier, hot-standby `Primary`/`Standby`, the promotion fence and
`Standby.promote`, on virtual clocks. The scenario plays the Lease service,
the operator, the HTTP boundary of `RuntimeLeaseWatchdog.poll`,
`applyDecision`, and the DB commit order. Every model action is logged, so
the Trace module has no silent steps. `SCENARIO=ha-handoff-colony-wait
TRACE_SECTION=colony-wait-witness` runs the same scenario with Colony's
promotion wait (exactly the grace period).

## Root models

- **AntflySnapshotTransfer** (+ `SnapshotTransferMC`): multi-raft snapshot
  creation, transfer, GC, and error classification. The `safety` section (core)
  uses `SYMMETRY MCSymmetry` over the three nodes. The `liveness` section is
  manual: it needs `MCMaxRetries == 1` and `MCMaxSnapshots == 1` in
  `SnapshotTransferMC.tla`.
- **AntflyLsmLifecycle**: allocation-failure safety of LSM cleanup ownership
  handoffs (provisioned cache entry retirement, mutable read snapshot
  retirement, `IndexWriter.removeSegments` temporaries). Safety only.

## QuePaxa models

QuePaxa (`lib/quepaxa`) is an opt-in replacement for Raft on metadata and
data groups; Raft is still the default. The models follow the QuePaxa code
as merged in #2093, and that implementation is still in progress. Every model under `quepaxa/` runs
through the same dispatcher (`make tla-check-quepaxa-*` are aliases).

- **QuePaxaSlot**: agreement for one slot across any number of rounds
  (bounded by `MaxRound`), following `Slot` in `lib/quepaxa/src/root.zig`.
  Competing proposers draw per-recorder priorities nondeterministically.
  Requests may be lost, delayed, duplicated or reordered, and proposers may
  restart with a new value, also after deciding. Besides `Agreement` and
  `Validity` it checks `DecisionLocks` (once a value is decided, every later
  round's request carries it) and the action property `RecorderProgress`.
  Each mutant removes one mechanism of the Zig code and produces two decided
  values:
  - the all-high fast-path test;
  - the majority quorum;
  - the preferred voter's durable binding;
  - the phase-3 carry;
  - the comparison of `submitted` against what this incarnation sent;
  - the recorder's prior-aggregate reset when it skips steps.

  The last two are not obvious. Without the `submitted` check, a pre-crash
  request delivered after a restart counts as an acknowledgement of the new
  proposal. The skip reset needs two backup priority levels and two rounds,
  deeper than exhaustive search reaches. That mutant runs on a scripted
  schedule (`QuePaxaSlotSkipWitness`). The same schedule against the real
  code is the `skip-witness` section, whose liveness property shows that
  every scripted step was taken.

  The model's bounds are listed in its header. Held replies across a restart
  and multi-level priorities across rounds are `manual` sections that have
  not finished. Liveness is probabilistic in QuePaxa and is not checked.
- The other `QuePaxa*` models came from upstream (#2093), where they ran
  from plain `.cfg` files. Each correctness switch (`PinSlot`, `FastAll`,
  `RememberBinding`, ...) is now a `Bad*` section pinned to the property it
  breaks. All 31 produce counterexamples. They take single-slot agreement as
  a premise, which `QuePaxaSlot` checks.

`replication/ReplicatedGroup` states what host code needs from either engine:
an agreed log, single ownership defined by the last decided grant, and fresh
reads. QuePaxa pins the publication slot (`positive`), which also
guarantees the work was computed on the immediately preceding state. An
expected-generation check (`-generation`) gives single ownership but not
that guarantee (`BadGenerationNotPinned`). Raft by itself gives less.
Entries are ordered by term, but a proposal carries no expected term, and
`raft/leader_runtime.zig` tracks leadership as a boolean, so work prepared
before a lose-and-regain can be published afterwards
(`BadLeadRaftLeaderCheckOnly`). Raft-backed host code gets single ownership
only from its own apply-time checks. `quepaxa/ENGINE_COUPLING.md`
classifies each existing model by how much of it depends on Raft
specifically.
