# Published search reads

## Release acceptance checklist for main

Qualify the native implementation on main. Record each command, revision
and result in the [experiment archive](published-search-reads-evidence.md). Results apply only to the
tested revision. Historical release-branch comparisons are controls and
carry no rollout requirement. Distributed document tables require native
visibility on both Raft and QuePaxa. Verify existing Lite files separately.

### Current acceptance criteria

This table is the release checklist for [#2172](https://github.com/antflydb/antfly/issues/2172).
See the [query contract](#query-contract), [storage responsibilities](#owner-responsibilities),
[connector qualification](#connector-qualification) and [reproduction instructions](#reproducible-check).
An isolated timeout stays open until its cause is understood and its
reproduction passes. Use the [experiment archive](published-search-reads-evidence.md)
to look up prior results and superseded designs.

| Capability | Main implementation | Evidence still required |
| --- | --- | --- |
| [Public conformance](statement-visibility.md#replication-conformance) | One parametrized suite for standalone, hot standby, Raft and QuePaxa. The release ladder requires all 16 cases, including competing requests for one key. | Each adapter must preserve the original response, row version and value on retry, reject changed payloads, recover after loss and serve consistent concurrent projections and aggregates. No skips. |
| [Mutation admission](statement-visibility.md#mutation-admission-and-execution) | One participant plan and one statement mutation executor. Each constraint owns its receipts and terminal policy. The coordinator checks the sealed owner and drives recovery. Raft and QuePaxa retain their own proposal fences. | Verify replay and payload conflicts across leadership and topology changes. Require a fresh read guard to commit once, a stale guard to abort, no changed source to spend a reservation and zero second proposals on ambiguous dispatch. Require one discovery per physical table, identical edge ownership, rejection of conditional standalone deletes and a definite conflict even when its diagnostic read fails. |
| [Recovery ownership](statement-visibility.md#mutation-admission-and-execution) | Recovery uses the caller’s sealed owner. Generated upload resumption cannot admit a new operation. | A stale worker must make zero retirement, vote or delivery calls on a replacement. Reusing a catalog, operation or table ID must never settle a different admission. A competing request in the original catalog can win before PREPARE. |
| [Single-primary receipts](local-replication-boundary.md#client-retries-and-promotion) | Native storage records receipt and row effects together. A versioned batch carries the original identity through standby replay. | Verify local reopen, actual promotion after lost acknowledgement, activation during retry, former-primary fencing and minimum-revision reads during index lag. Test synchronous failure and asynchronous loss separately. |
| Simplification | Main uses one decoder vote, durable format and decision path. One operation identifies the required installation action. There is no query publication archive or cross-shard migration round. CREATE publishes one complete, signed cover. | Test direct Raft install, QuePaxa prefix handoff and both engines after owner loss. Require zero query-driven metadata writes, one native lifetime per statement and no leaked ownership on error. Verify Lite independently. |
| Topology | Merge uses the split successor protocol with two parents. The receiver persists a private copy cursor and verifies both parent keys. Only the signed successor replaces both parents. Reconciliation preserves signed placements during handoff, including hidden destinations. | Recheck queued placement proposals, split-child recovery and lost quorum. Require exact donor and receiver inventories on every voter, including timestamps, vectors and their source evidence, no partial publication, donor retirement, full recovery after interruption and safe rollback on incompatible rows. |
| Native visibility | Raft and QuePaxa initialize a durable timeline on CREATE. Lite keeps its existing native path. | Fresh Raft and QuePaxa clusters must survive split, failover, restart and lost acknowledgments without consulting earlier queries. |
| Statement execution | Primary, index and temporal readers belong to one statement. Sorted first pages and exact fallback keep the same cut. Explicit replay validates the original leased cover before executing at the retained cut. | Repeat #2164 with one proof per shard, exact hourly buckets and one batch version. Cover hybrid, scoped, Lake replacement, graphs, joins and deferred fetches. No avoidable 503s or timeouts. |
| Commit completion | A durable decision, participant visibility and derived coverage have distinct guarantees. | Verify coordinator projection can depend on followers. Confirm recovery at write level cannot satisfy a later indexed barrier prematurely. |
| Bounded lifetime | Sealed windows coalesce independently of active writes. Maintenance shares bounded worker capacity. | Require writer progress, release on cancellation or failure, and two independent zero-debt observations within 30 seconds after the last confirmed write. Check memory, WAL and compaction pressure. |
| Diagnostics and speed | Query profiles and transaction timings feed the local qualification harness. | Correlate slow requests and their critical workers. Compare identical optimized 120k workloads without competing builds. Report cold and steady-state latency separately. |
| Authorization and applications | Local native Sources checks cover scoped text and external vectors. | Require no results after revocation and no cross-user leakage through search or delivery. Verify Engineering, private Drive, Calendar, Gmail and delegated Slack with two consenting accounts. |
| Rollout | The native-only build needs release qualification. | Qualify the merged main candidate, then validate development and the managed deployment before promotion. |

The [visibility protocol](statement-visibility.md) defines the read cut.

Use the 120,000-row, 16-shard [#2164 workload](https://github.com/antflydb/antfly/issues/2164)
with 1,200 alternating 24- and 120-row replacements, three ordinary readers
and one forced scan reader at a 100 ms cadence on an idle host. Each p99
must be strictly below the applicable limit.

| Operation | Release limit | Engineering objective |
|---|---:|---:|
| Statement acquisition | 75 ms | 20 ms |
| Materialized hourly histogram | 100 ms | 50 ms |
| Forced exact hourly histogram | 200 ms | 200 ms |
| Confirmed `full_index` commit | 350 ms | 250 ms |

**Release gates** require three consecutive clean optimized candidate runs.
Compare each with native main. Require zero mixed versions, incorrect buckets,
unauthorized results, lost decisions, leaks, avoidable 503s and timeouts.
Investigate material regressions, multi-second outliers and progressive
slowdowns across the run even when p99 passes. Verify bounded retention,
writer progress during slow reads and eventual reclamation independently.
Run balanced, read-only, saturation and slow-reader controls separately.

## Current evidence

**Release remains blocked.** The optimized comparison covers a private
integration on 7c57786b03 and predates the latest SQL changes. Each row records
what a particular build proved. Run the [release checks](#required-on-one-candidate) together
on the same candidate before promoting it.

| Check | Evidence | Remaining verification |
| --- | --- | --- |
| [Merge and revocation](published-search-reads-evidence.md#delivery-and-failover-controls) | On 78ba28d9bd the one-page QuePaxa case passed ten repeats. All 20 public checks and four additional revocations passed. | Repeat on the integrated build with one client submission, including delivery after owner replacement. |
| [Lite export](published-search-reads-evidence.md#lite-export-after-deferred-reclamation) | On 7c57786b03 two [live exports with a full log](published-search-reads-evidence.md#full-redo-log-during-maintenance) failed. On 1701589107 three runs passed 597 checks each and six restart probes in total. | On the integrated tree include both redo layouts, the crash oracle, physical handoff, stable exports and bounded maintenance under pressure. |
| [Pacing](published-search-reads-evidence.md#reader-admission-while-the-limiting-shard-is-idle) | On cd7c2f9da3 an early wake scheduled 2 ms instead of the remaining 250 µs. | Reproduce and retest the 750 µs wake. Compare per-request waits and alignment across all four clients. |
| [Hourly comparison](published-search-reads-evidence.md#hourly-sentinel-and-the-six-rejected-trials) | All six trials failed the final sentinel because the harness changed the write destination. The small control now observes both changed histograms. A moving baseline invalidates the series. | Repeat on the integrated candidate with clean machine and timing records, including the final indexed write. |
| [Recovery owner](published-search-reads-evidence.md#follow-up-recovery-on-main) | cbb802bdf1 stopped the stale worker before retirement and allowed the owner to resume. | Repeat lost replies and successor races with both quorum protocols. |
| [Vote read](published-search-reads-evidence.md#lost-vote-observation) | A dropped reply produced HTTP 500. Both trials on fb8fee26a3 recovered the identical vote from a surviving voter under one client submission. | Verify the full suite with that fault active. |
| [Graph discovery](published-search-reads-evidence.md#busy-graph-binding-after-cycle-rejection) | On 711cd51df3 both protocols recovered the forced busy read under one POST. | Require the same catalog fence and read controls on the release build. |
| [Delivery](published-search-reads-evidence.md#recovery-and-graph-integrity) | All 81 public checks passed on a4179b8098, including reparenting and all 16 shared cases. Two additional lost cleanup replies passed separately on the same server. | Require all 83 together on the final binary. Preserve exact outcomes through PREPARE, delivery, release and handoff reply loss without inventing a receipt. |
| [Graph policy](published-search-reads-evidence.md#recovery-and-graph-integrity) | All 25 graph, repair and journal tests passed on a4179b8098, including both previously failing rollbacks. | Repeat with the complete release ladder. Require continued replay after cleanup and eventual reclamation after successful replacement. |
| [Provider checks](published-search-reads-evidence.md#inference-free-clients) | On 15547fd5bf the four failing knowledge reads, 375 concurrent Lite reads and both restart probes passed. Local storage passed all 597 Sources cases. | Close the separate [Lite retained snapshot failure](published-search-reads-evidence.md#lite-resolver-and-catalog-reads) in the full suite. Verify live permissions and revocation. |
| [Readiness](published-search-reads-evidence.md#ready-readers-and-close-delivery) | All 170 ranked cases and both catalog timing and admission checks passed on a4179b8098. | Bound retries after unrelated notifications and preserve ready order under load. |
| [Earlier comparison](published-search-reads-evidence.md#optimized-paired-hourly-diagnostic) | Two clean a4179b8098 trials met the new latency limits. Both builds showed rising median commits. A separate diagnostic missed drain confirmation by 0.6 s. | Run the six-trial series on the final binary. Check every slot, same-size commit drift, resource recovery and two successive clean drain samples within 30 s. |
| [Measurement](published-search-reads-evidence.md#optimized-native-main-comparison) | Three consecutive candidate trials met the release limits with 22,887 correct reads, nine missed slots and 3,600 confirmed replacements. Median commit latency rose on both arms. | Attribute the increase. Repeat on the final tree with the balanced, read-only, saturation, reclamation and slow-reader controls. |
| [SQL session ownership](published-search-reads-evidence.md#sql-session-ownership) | The terminal write and acknowledgment preserve the admitted guard and coordinator lineage. The build with #2303 passed all 36 session checks at 170c7317f6. The corrected ranked cohort passed all three steps at 5538132f15. | Verify public COMMIT and replay under owner replacement on the exact release revision. |

See [earlier public checks](published-search-reads-evidence.md#earlier-public-recovery-and-placement-checks)
for failover and topology results. The earlier [medium 504 and ambiguous metadata outcomes](published-search-reads-evidence.md#main-run-2127k4)
still require a causal explanation and regression.

### Required on one candidate

#### Mutation and recovery

- [ ] Require one typed submission for rows and reservations, identical replay through local and forwarded requests, no new proposal after ambiguous delivery, identical conflicts and original terminal outcomes after handoff. Run all 16 common checks, four schema-change cases including a windowed retry, two predicate-only guard cases and both moved and retained source splits on Raft and QuePaxa. Verify incomplete external decisions block the split.
- [ ] Race reservation removal against commit and cycle rejection. Replay the winner, preserve uncertainty when lookup fails and never abort a replacement owner. Reject invalid publication captures before admission. Recheck QuePaxa policy refusals against the applied prefix on mounted and log-only replicas.
- [ ] Use one transition driver per range. Fail public lifecycle, split and merge simulations on internal 500s even when a later request succeeds. Distinguish a busy applied prefix from an invalid ownership proof.
- [ ] Complete scoped DROP and document TRUNCATE with a fresh physical owner. Reopen both quorums, preserve unrelated scopes, reject stale fences and replay a refused position with the same decision. Validate cycle rejection and successful reparenting after DAG activation and coordinator replacement.

- [ ] Reject an unmarked document table on every CREATE, schema and restore path, including physically indexed SQL and memory owners. Reject a stale decoder vote, incompatible transport, stale route marker or incomplete split receipt. Exercise the first write under protected Raft and both backup paths on a cold majority.
- [ ] Prove a common instant across all owners before exposing a retained cursor. Preserve order, projection, reranking and authorization through updates, deletes and coordinator replacement. Reject expired leases.
- [ ] Admit a donor image only if it fits the receiver’s replay capacity. Publish both parent cuts and every donor key together. Recover the same receipt after owner loss and before publication, then verify the old donor retires. Require zero stranded charges, mixed reads or timeouts.
- [ ] For a batch spanning tables, bind each participant to its own catalog identity, validate the complete roster, and commit at a common logical instant. A failed producer must abort all changes. Replacing the coordinator must preserve the outcome and permit retirement.
- [ ] Copy direct and generated dense and sparse vectors on every voter without contacting the producer. Validate producer, definition, generation and source. Reject incompatible input after a partial copy, reopen both parents, remove hidden state and retry with a changed donor. Restart between adoption and publication. Leave a reservation gap on one voter and verify rollback, cold scrubbing and recopy. Check the first deletion after a late index build. A concurrent close or busy signer must preserve the copy attempt. A cold index must prove readiness before the receiver advances its cursor.
- [ ] Verify clock ownership, replay, split, membership and WAL recovery. Require an unmerged single-shard profile and HTTP 404 for proven absence. Re-elect the source, destination and metadata leaders and replay after coordinator replacement. Lose an acknowledged two-parent install, move both leaders and require the new owner to return the original decision and log position. Include a restart after CREATE and before a table has installed its timeline.

#### Statement execution and resources

- [ ] Build the merged server, kernel and clients. Run every mandatory
  component case, including workerless vector replay, graph intent
  recovery and restore without a producer. Require zero failed or leaked
  tests and no missing executables. Use the default process stack.
- [ ] Check authenticated counts, empty and ordered pages, key subsets,
  token continuity and row revocation on local and routed owners.
  Verify that implicit text indexes never divert these primary reads.
- [ ] Repeat the fresh-owner Raft and QuePaxa checks from 2122 on the
  release candidate. Require recovery after lost replies, root enrollment,
  successor splits and leadership changes. Require mounted split decoder
  enrollment, quorum recovery, exact successor cuts and fenced rollback
  on QuePaxa. For both protocols restore a table, split the middle
  range, reopen a cold majority and carry a minimum revision across
  voters. Require an atomic update and delete across both children.
  Replay a three-range changefeed
  across a cold restart on both protocols. Verify another group can commit
  and serve a read while ordered row, transaction, control or projection
  apply is blocked. Require the blocked work to complete after resume.
  Reject invalid parent digests, gaps, inconsistent terms and a native
  position ahead of the durable projection during cold replay.
- [ ] Preserve the [#2165 fixes](https://github.com/antflydb/antfly/pull/2165)
  integrated in 78218f3a9f. Decline an unpublished algebraic namespace
  during backfill. Accept an empty result from a published generation.
  Hold the last complete text reader until the final replay chunk succeeds
  and verify that an earlier pinned reader keeps its membership.
- [ ] Confirm #2164, the ranked and hybrid suites, retained pages, joins,
  permission changes on both buffered and typed delivery, reclamation,
  replacement and cold reopen. Require
  the exact histogram and no unpublished reads at each injected barrier.
- [ ] Exercise the physical tick boundary, stationary and lagging clocks,
  rotating participants and outstanding reservations on both protocols.
  Four writers on sixteen ranges should need twelve idle closes for the
  first decision and none for a covered successor. Require an unchanged
  visible cut during unresolved delivery. Count actual proposals, repeats,
  repins and the latency of minimum revision admission.
#### Comparison and deployment

- [ ] Compare current main and the candidate with native visibility,
  identical optimized builds and local inference disabled. Record
  acquisition, materialized reads, exact scans and indexed commits
  separately. Account for every scheduled slot, including missed offers.
  Keep the historical activation control separate from this comparison.
- [ ] Qualify the default main build on both distributed engines. Run the
  two-account application checks and staged rollout only after qualification.

## Query contract

One native read transaction owns each operator in a statement. It binds
row identity, schema, policy and projections to the same primary cut.
Ranking, graph traversal, joins, sorting, highlighting, deferred fetches
and aggregation fallback must keep that cut. Recheck current authority
before returning results, including on every retained page.

| Concept | Question answered |
| --- | --- |
| Visibility | Which versions belong to this statement after transaction decisions and ownership changes? |
| Coverage | Can a reader produce those versions from its index, exact pending changes or a pinned primary scan? |
| Freshness | How far is the visible cut behind the target sampled at admission? |

`published` selects a proven compatible view. A later publication cannot
invalidate it. `at_least` also requires a database-issued revision.
Release inadequate pins before bounded waiting. The opaque revision
carries no leases or permissions. An optional `snapshot` retains a
specific view subject to expiry, scope, accounting and reauthorization.
Lite can serve ordinary statements without retaining cross-request state.

Compute hourly counts from materialized bins plus exact insert, update
and deletion corrections when the journal proves complete coverage.
Scan uncovered ranges on the same transaction. Combine only additive
outputs with disjoint range proofs. Preserve filters, exclusions and
the distinction between matching rows and timestamps contributing to
a bucket. Reject inconsistent or unprovable results.

With profiling enabled, `execution_stats.temporal` distinguishes
materialized and exact owner counts. Pending owners contributed nonempty
partials after evaluating a journal correction. `pending_keys` counts keys
evaluated and `pending_cells` counts returned cells from those owners.
A key outside the filter may have no effect on a bucket. Discarded probes
never count toward the delivered result. Validate the actual effect with
the pinned insert, move and delete regression.

## Owner responsibilities

An index activation binds the expected incarnation and configuration
to the groups the worker can publish. A local worker checks its replica
assignments. A dispatcher covers all routed groups. An explicit resident
command covers its named group. All three validate the whole table's
topology and the current owner before exposing an observation or a
terminal failure. Replacing a replica invalidates its acknowledgement
even when the range and group ID stay constant. Completing the new
handoff cannot mark a displaced replica's cached observation fresh.

| Owner | Required behavior |
| --- | --- |
| Lite | Pin a native read transaction and protect its file generation until the final reader releases. |
| LSM | Retain the sequence, memtables, segments and obsolete files still reachable by active readers. |
| Full-text and vector | Share immutable readers and deletion masks. Bind each overlay and filter to the visible document versions. |
| Lake | Use one manifest, immutable segments and WAL boundary throughout ranking and hydration. |
| Raft and QuePaxa | Recover a compatible cut from durable owner state. Preserve per-group apply order while other groups and consensus progress. |
| Coordinator | Intersect certified visibility intervals. Use the same readers for every operator. Release all partial acquisitions on failure. |

The [commit and recovery protocol](statement-visibility.md#write-protocol)
defines admission floors, pending votes and durable completion.
Capture references under a short synchronization boundary. Execute after
releasing it. A slow reader may delay reclamation. It cannot block
publication or writes indefinitely.

## Reproducible check

Use a clean worktree and run one stage at a time from the repository root.
The ladder sets `-Dstrip=true -j1` for Zig. Keep failure injection confined
to isolated local clusters. Use the normal optimized binary for timing.
For the 16-shard fixture, give the test shell a soft file descriptor
limit of 2048 or higher. Record the effective limit with `ulimit -Sn`.
A shell default of 256 on Stinkbug exhausted persistent descriptors at
CREATE. Run low-limit admission tests separately.

```sh
scripts/ci/zig-statement-ladder.sh component
scripts/ci/zig-statement-ladder.sh small
scripts/ci/zig-statement-ladder.sh medium
scripts/ci/zig-statement-ladder.sh isolation
scripts/ci/zig-statement-ladder.sh recovery
scripts/ci/zig-statement-ladder.sh topology
scripts/ci/zig-statement-ladder.sh release
```

### Native timing on main

For revisions containing #2166, run the `fresh` fixture on each native
binary. Build both servers without local inference. The hourly fixture
writes documents, waits for `full_index` and queries temporal indexes
and primary rows. It needs no model runtime or inference service. Keep
the default build for tests that exercise local models.

The historical `upstream` arm assumes a server without native
visibility and does not verify the same proofs. A single native run
measures absolute latency. It cannot establish a speedup over main.

Run from the repository root in a clean shell without inherited test
settings. Use a new output directory for each run and keep the machine
free of other builds and database workloads for the whole measurement.

```sh
(
  set -eu
  cd zig
  ulimit -Sn 2048
  python3 tools/run_bounded_zig_build.py -- build antfly --release=fast \
    -Dlocal-inference=false -Dstatement-terminal-trace=false -Dstrip=true -j1
  out="$PWD/.zig-cache/hourly-$(date -u +%Y%m%dT%H%M%SZ)"
  mkdir "$out"
  git rev-parse HEAD > "$out/revision"
  export ANTFLY_BIN="$PWD/zig-out/bin/antfly"
  shasum -a 256 "$ANTFLY_BIN" > "$out/binary.sha256"
  export ANTFLY_E2E_STATEFUL_RAFT=1 ANTFLY_E2E_DISABLE_PROCESS_REUSE=1
  export ANTFLY_E2E_DATA_CONTROL_TICK_MS=5 ANTFLY_READER_PERIOD_MS=100
  export ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation
  export ANTFLY_COMPARISON_ARM=fresh ANTFLY_COMPARISON_SIZE=release
  export ANTFLY_COMPARISON_WORKLOAD=concurrent ANTFLY_COMPARISON_LAYOUT=skewed
  export ANTFLY_COMPARISON_REPORT="$out/comparison.json"
  export ANTFLY_COMPARISON_PROGRESS="$out/progress.json"
  uv run --project e2e/antfly python ../scripts/ci/run_e2e_case.py --timeout 3600 \
    python -m pytest -p no:cacheprovider -qs --tb=short \
    e2e/antfly/test_hourly_comparison.py::test_hourly_comparison
)
```

Check `workload_verified`, per-route progress, the four reader streams
and the one-second host samples before quoting `p99_observations`. Keep
the observed request percentiles separate from the scheduled workload
when the reader streams miss slots. Repeat with `balanced` as a control.
For an isolated measurement use `large`, `serial` and a zero reader period.
This runs the same row count with one reader at a time, then 100 writes.

### Native main comparisons

Use a clean checkout of `origin/main` alongside the candidate. Both
builds must include native statement visibility. Run the supervisor
from the candidate checkout with an unused output path in that worktree.

```sh
uv run --frozen --project zig/e2e/antfly python \
  scripts/ci/zig-statement-compare.py ../bench-main \
  zig/.zig-cache/statement-paced --native-main --size release \
  --reader-period-ms 100 --release-series
```

The comparison builds each revision serially with `--release=fast`,
`-Dlocal-inference=false -Dstatement-terminal-trace=false -Dstrip=true -j1`.
Both servers omit the unused local model runtime. Each trial uses a
new data directory and the candidate's fixture. The default order is main,
candidate, candidate, main. `--release-series` adds a third candidate
and a final main trial in the same invocation. Each trial must prove native
coverage, revision progress, correct buckets and complete admission clocks.
A slow control still measures the baseline. Only the candidates must pass
the absolute limits. Reject a failed or contaminated series intact. Never
pool the repeats or substitute a later trial for a failed one.

The manifest preserves the engineering observations in `metrics`.
Each trial's `release` replays the same raw request clocks at the release
limits. Require the 100 ms limit for the normal stream including fallback,
200 ms for forced scans and 75 ms for fixed 3:1 admission. Check both issued
requests and scheduled deadlines, including dispatch delay. Replay each
reader's own slots across all routes. A different idle reader cannot cover
a missed slot. Use client validation completion for throughput and HTTP
delivery for the overlap with confirmed writes. Require both materialized
and exact reads to observe advancing data during that overlap. The
`three_clean_candidates` result covers timing and workload validity.
`performance_review` stays pending for the comparison against main,
within-run drift and independent resource checks.

```sh
uv run --frozen --project zig/e2e/antfly python \
  scripts/ci/zig-statement-latency.py \
  zig/.zig-cache/statement-paced/manifest.json --window 200
uv run --frozen --project zig/e2e/antfly python \
  scripts/ci/zig-statement-latency.py --compare \
  zig/.zig-cache/statement-paced/manifest.json --window 200
```

Check write latency by batch size and read latency by route in each
200-replacement window. Assign reads by the last confirmed replacement
at dispatch. Preserve the matching admission, delivery and validation times
of slow requests. Earlier reports without read start times support whole-run
read analysis only. Replaying a report never changes its original verdict.
For commit diagnosis use a separate run with `ANTFLY_COMPARISON_DEBT=1`
and `ANTFLY_SLOW_OPERATION_MS=0`. The median and p99 samples report
matched clocks only when one transaction can be paired with its write.
Check whether the critical worker was applying the mutation or waiting for
index visibility. Nested timings overlap. Missing clocks stay absent.

On a shared build host, replace `--release-series` with `--build-main-only`
to reserve one build slot for the control. Its output has no timings.
From the qualified candidate, choose a new output path and pass
`--reuse-main CONTROL_DIRECTORY`. This checks the control's source,
host, toolchain, flags and binary digest, builds the candidate and
runs the requested trials. Any change to `origin/main` requires a new control.

For paced trials both arms use the same client and monotonic origin.
Each reader waits on its own selector. The final write closes a shared
socket to wake all four readers. Assign each request to its actual start
slot. Never issue a burst to fill missed slots. Unpaced trials open no
timer sockets. Record `reader_timer` alongside the Python version.
See the [timer controls](published-search-reads-evidence.md#reader-dispatch-controls)
before comparing with older trials.

For paced traffic, record the scheduled, issued and missed requests
per stream. If a stream issued too few requests to observe its offered
p99, the report preserves verified service timings in `issued_p99` and
excludes the trial from the paced comparison. A missing slot has no
measured latency. A competing compiler, an incomplete transaction or a
mixed revision disqualifies the affected timing evidence.

### Historical controls

Use `scripts/ci/zig-statement-compare.py` with a clean upstream checkout,
a new results directory, `--disabled-root PATH` and `--size release`.
Give the supervisor a separate clean detached worktree of `5edb82f473`
for the historical disabled arm. The common main baseline for that
comparison is `5f8050c0bc`. Only the historical checkout receives the old
build flags. The fresh arm always uses the native production path.
Compare unmodified, disabled and fresh results separately. Record failures, skipped arms, reader cadence,
host contention, CPU time, queue wait and wall time alongside throughput,
latency percentiles and retention. A failing baseline cannot establish a
speedup.

### Comparison validity and diagnostics

Use `--reuse PREVIOUS_RESULTS` with a fresh output directory to repeat a
matrix cell or to change only runtime parameters. A release comparison
requires a verified build on the same host with identical clean source
revisions, toolchain, build arguments, executables and set of arms.
Recheck the binary digests on every invocation. A discarded timing run
can supply a verified build. Its observations never count in the next
run. Check the layout, timing, four reader streams and alternating 24- and
120-row receipts against the requested workload. Report both batch
sizes alongside pooled write latency.

For diagnosis use `--size large --optimized --isolated --serial`.
This keeps the release dataset and the medium run length. One worker
runs three streams of 100 ordinary requests and one of 100 forced scans,
then measures 100 replacements with no readers. Repeat without
`--serial` for four simultaneous readers, or without either isolation
flag for concurrent replacements. Use `--size medium` with the same
options to change only the seed volume. Check the recorded route and
report any fallback separately. These short runs are diagnostics.

The release ladder also runs a separate traced convergence workload
with 120,000 rows and 1,200 replacements. Require every decision to retire
and two independent debt-free observations within 30 seconds of the last
receipt. Check both pending flushes and retired immutables still held by
readers. Record obsolete paths by pin or retry reason. The component suite
also releases exact readers out of order and verifies reclamation while
newer readers remain active. Exclude these probes from timed trials.

Use a clean `origin/main` checkout as the control.
A commit ID is only a diagnostic control. Reuse requires a matching base
ref, commit, platform and binary provenance.

Use `--size release --reader-period-ms 100 --release-series` for the paced gate.
Omit the period and series flag for the separate saturation run. Both enforce
the release p99 limits. Report all measured durations. For a release comparison, each
population must contain enough replies to distinguish the nearest p99
rank from the maximum rank (at least 100 per repeat). This establishes rank
resolution. Statistical confidence requires additional evidence. A busy server
that routes almost every normal request to exact fallback can otherwise
appear to meet the materialized target with a single fast reply.
Each balanced run is a control and cannot qualify the original
skewed workload. The 5 ms maintenance tick is the comparison reference.
The 100 ms serving default has its own control label. Other cadences
are diagnostic. For every concurrent release run, require both a
materialized reply and a forced scan strictly between the first and last
confirmed replacements. On the native arm each of those responses must
advance every populated shard past its seed revision. Both batch sizes
touch every populated shard. An idle shard closing its frontier or a
later quiet read cannot substitute for this evidence.
For each group of 200 confirmed replacements, require the highest read
revision on every populated shard to advance on both paths. Assign a
request to a group at dispatch. Report each path's fraction of lagged
replies and p99 and maximum revision gaps within individual shards.
These gaps measure local storage revisions. They convey neither elapsed
time nor a count of distributed batches. A control without native history
cannot certify progress.
The paced reader drops overdue slots and rejects duplicate dispatches. Report scheduled, issued, drained
and missed slots per stream alongside latency for completed requests.
Require each stream to issue at least the nearest rank of the offered
p99. For 100 slots that is 99 requests. A reader issuing only four of
six slots can report its own response times but cannot qualify that
cadence. Also require enough validated replies before their scheduled
deadlines in each reader class. With 200 offers and 198 attempts,
all 198 must finish in time to cover rank 198. A shortfall in attempts
means insufficient evidence. Missing slots receive no latency or route.
Compare dispatch delay and scheduled-to-finish times for issued slots
in `reader_clocks`. Compare delivery times across arms separately
from client validation because the fresh arm checks additional proofs.
`read_samples_ns` pairs each buffered HTTP delivery with the full client
clock and any admission measurement. Use `delivery_comparable_to_fresh`
to choose comparably covered `delivery_p99_by_route` samples across all
repeats. Compare `forced` for matched requests and `forced/scan` for a
matched execution route. Delivery includes transport and client scheduling.
Keep the full checked client time for the latency targets.
The primary percentiles include connection setup. Use `latency_by_start`
to inspect first requests separately from later requests. For successful
requests over budget, inspect `native_phases_by_route` and its
`client_misses` counters. They compare admission and execution on the
same request against its full client budget. Either phase, both or
neither can individually exceed that budget. Critical worker CPU counts
only when every wave reports its last finisher. The capture backoff breakdown
counts actual time parked after a single observed registry, storage, replay
or pin conflict on that worker. Sum those components only within one
request. The residual includes remote and ambiguous pauses. Older profiles
without these observations contribute no breakdown. A slow request
that finishes during drain still counts if it started during the run.
Require both quiet routes to agree on the ending revision of every shard.
Every seeded shard must advance. Empty shards can remain at zero.
Record four p99 targets for acquisition, materialized requests, forced
scans and confirmed full-index writes. Report ordinary requests including
scan fallback separately. Require a verified accelerated response before
the last write completes on every arm. A release comparison requires
every repeat of each control to cover ordinary, accelerated and forced
reads and every confirmed write. Legacy servers may lack the internal
admission timer. The manifest lists missing comparisons separately
from target misses. A normal request may fall back during replay
only for stale coverage or a temporarily unavailable materialization.
For paced runs also reconstruct admission at the intended three-to-one
mix from the raw latencies. This checks whether missed slots masked a
slow stream. Keep `--layout balanced` as a separate control.

The execution profile's `preparation` records the policy check at entry
and the routing session, routed span and preflight for the selected attempt.
Identity validation is part of preflight. These stages and statement
admission contribute to `before_execution_ns`. Keep `admission.elapsed_ns`
as the acquisition metric. For temporal histograms `merge_ns` includes
coordinator reduction of materialized and exact partials after each wave.
A terminal `ranked_execution` event can also report `handoff` after the
response has been encoded. It separates reader checks, local authority,
current policy and pin release. Missing values indicate unmeasured stages.
The full post-execution interval can also include encoding, caller
authorization, delivery and cleanup.

With `ANTFLY_SLOW_OPERATION_MS=0`, the public binding also reports
`preparation.catalog`. Compare RPC attempts and total RPC time with
the accepted catalog owner's local durations for identity validation,
the metadata barrier, projection and encoding. Apply wait is a subset
of projection. Count it only when the owner supplied a sample. Rejected
peers contribute to transport time but cannot supply accepted owner
timings. If no peer supplied a complete profile, leave the missing clocks
unknown. Neither peer clocks nor elapsed durations authorize a read.
Record this diagnostic separately from a tracing-disabled comparison.

The diagnostic report groups terminal events in `logged_execution` by
the route that supplied the result. Each successful sample partitions its
own inclusive wall time. A worker wave contributes its elapsed time once
even when workers run concurrently. Merge time includes work discarded
during a fallback. Compare the number of complete events with failures,
truncated events and events with missing or inconsistent clocks.
These percentiles describe only logged requests. Use the client responses
for the release targets.

For diagnostic runs with `ANTFLY_SLOW_OPERATION_MS=0`, compare
`temporal_scan.scan.cpu` with the elapsed time of each phase on that
same operation. This splits worker CPU into ordinal lookup, visibility
and loading, filtering and folding, and remaining cursor and page work.
The CPU parts sum to `thread_cpu_ns`. A missing clock or interrupted
sample leaves the breakdown unavailable. Page timings stay in internal
diagnostics because even the number of scanned pages can disclose rows
excluded by policy. `logged_scan_projections` counts complete logged samples,
projected rows reused and dictionary saturation within the measurement
window. Failed scans count separately. Higher log thresholds can omit fast
scans. Use ordinary logging for performance comparisons.

Capture setup, sampled and teardown host load. Sample competing processes
every second independently of disk walks and write progress. The resource
sampler runs every ten writes and records missed samples when its only
worker is busy. Pause experiments deliberately bracket the pause with
synchronous samples. Report sampling time separately from gaps between
confirmed writes. End workload and drain clocks at the last receipt even
if a sample or reader is still in flight.

For medium and release runs, exclude the two fixture processes from
the outside workload check. Record an overlap if another Antfly process
or group of processes uses at least 50 ms of CPU and a quarter of a core
in one sample interval. This check can miss short processes between
samples. Keep host load and memory pressure alongside the activity
report and reject intervals with competing compilers. A complete
correctness result on a busy host cannot qualify latency.

## Connector qualification

Check source grants before and after delegated viewer checks. Repeat this
check before passing citations to a generator and before returning the
answer. A provider allowing the item cannot restore a revoked source grant.
Require a successful published source outcome to carry either scalar
freshness or a nonempty list of independent shard observations. Reject
missing or contradictory evidence before producing human or JSON output.
Live and legacy responses can omit the database observation.

Qualify direct document fields and generated passages separately. A
direct-field index can rank `content.text` while a different index evaluates
`source_id` and `doc_type`. Resolve membership before selecting the top hits.
A document without passages supplies its own single nested match. Project
the parent and nested match independently from the statement's pinned rows.
A shard returning a deferred match must use the reader that selected the
winner, even after a replacement changes the source and text.

Projection also determines which rows leave the index. When a replacement
removes a selected field, the mapper can emit no posting. In a versioned
index, retire the previous posting at the incoming row's original journal
position. Both inline writes and replay must carry that withdrawal through
the same version resolver used for replacements. Keep the key in the
prepared chunk so that a retry or an older chunk cannot remove a later
copy. A reader admitted before the replacement keeps its previous view.

Each field scorer can hold one compatible pair of references to native
statement cuts. Another field can advance with the same primary while
this scorer is behind. The two fields need no shared replay barrier.
On the first affected write of a catalog plan with one eligible document
index, seed replay for the direct fields before their first query. Skip
generated inputs and let the request choose when the primary is ambiguous.
Replay can publish the requested pair when either side finishes. Keep
previously used pairs current even when there are no reads. At every 64th
journal revision the two workers can reserve that same revision in their
existing pending slots. A relative interval since each worker’s last
publication would let workers that advanced separately stay out of phase.
The interval is a scheduling hint. Admission checks each binding,
revision, identity and freshness bound again.
Expiration, storage pressure and retirement release catalog references.
Retire by the actual reader identity even if another request has since
changed the hint. A statement keeps its readers until release.

The text worker offers its immutable reader after replay and checkpoint
processing, before making the applied sequence visible to a synchronous
writer. It takes the same shared catalog lease as replay input. It has
already released the scheduler and index writer locks and never waits
for database apply admission. Caller-driven replay takes a shared
catalog lease after checkpointing, even for its last batch. Inline commits
reuse the lease they already hold.

Under the index's publication mutex, completion closes the revision in
the current root and schema namespace and takes the pending primary, if
any. Reservation checks that boundary both before opening the primary
and when installing it. Closing a revision prevents a late reservation
from waiting for a callback that already ran. It proves no index coverage.

If the index is busy, the replay worker owns the claimed primary through
its bounded retries. A retry checks the actual primary sequence under
the index guard before pairing it with postings. A worker without a claim
can seed a current pair but cannot take another worker's reservation.
Finish or release the original claim even if another publisher advances
the watermark first. A waiter whose reservation was released can then
reacquire a compatible statement without waiting for another write.
Dense lifecycle notification runs after the watermark, outside the
scheduler lock.

Background merge planning also needs a live reader. After it releases
apply ownership, it pins the writer tip while inspecting segment sizes
and deletion masks, including when allocation fails. Replay can replace
the tip during this work.

The replay cursor reports progress to waiters. A newly opened primary
read must prove text coverage against that cursor or the replay journal.
A published pair already proved coverage at its own revision. During
handoff its revision can lead both the reported and persisted cursors.
Keep enforcing the binding, identity, lag, pressure, quarantine and
minimum revision checks on that pair. Generated payloads still require
an independent coverage check.

Lite can install a text update inside the primary commit. The staged
checkpoint borrows the consumer name from the pinned catalog entry
because the commit removes inline targets from the ordinary wait list
before staging. After successful installation the writer releases the
index lock and offers the reader under that same catalog lease. This
path can precede the target notification, so it also consults the
cached scope plan. Neither abort nor failed installation publishes a
reader. Retention remains bounded after the write completes.

Caller-driven replay and Lite can make a checkpoint durable before
the completion callback runs. A later writer may have installed a
different tip by then. Under the index guard, verify that no inline
install is pending and the durable checkpoint still names the claimed
revision. The document store may already be ahead.

Even a replay worker can be overtaken if a writer advances its cursor
across a journal interval with no text changes. Only native-catalog
indexes support this inline path. For these workers reject a durable
checkpoint newer than the claim, but allow deferred checkpointing
behind it. A seed without a reserved primary always requires the
current primary at the exact publication revision.

A physical multi-range read can require the exact primary revision
selected under overlapping fences. Moving a predicate out of the
scoring list must keep its reservation. Before execution, check that
both reserved snapshots cover the same fenced revision and document
generation and that the predicate has ordinal coverage. Advance them
together or leave the original pair intact. Beginning statistics or
ranking releases unused reservations and fixes the statement view.

Once an owner has reserved the exact target, poll that reservation under
the statement deadline and replay budget. Acquiring the owner again can
race the next write and discard every other shard's usable reader. If a
publisher drops a pending slot without fulfilling it, wake the reader at
its next poll so it can abandon the whole cut. A remote owner can report
that retirement only as an acknowledged admission failure. A lost reply
cannot authorize retrying the operation on the same handle.

A shadow index takes a fresh instance ID from the serving catalog at
adoption. Detach drops private replay state. The catalog unlinks dependent
readers before retiring the predecessor so the later close need not walk
a catalog that may have changed.

The public router binds the document index from the same request catalog
as the scoring alias. A worker requires both incarnations. The receipt
names the physical scorer. Local and routed scoring use the same filtered
population for term frequencies and field lengths. For an exact phrase,
count each word once per eligible document, then include its inverse
document frequency once per position when scoring. Apply the same weights
inside Boolean queries. A shard honors the coordinator's combined statistics.

Map matching primary documents to ordinals one segment at a time. A sparse
filter can seek into a scoring segment's inverse ordinal column. Dense
filters and older segments use the forward column. Use whole-segment term
frequencies only when all physical rows survive ownership, deletion and
scope checks. For filtered queries, sum the permitted rows’ stored length
norms even if every row qualifies. A segment’s exact field length can
differ from the sum of its rounded norms. A merge that introduces an
unrelated row must leave the score unchanged.

Deferred expansion checks each winning key, ordinal and scope in bounded
pages before reading the requested fields from the original transaction.

Enabling a query profile or setting a verification budget must preserve
the indexed statement and its receipt. With no dense component, a
profiled request uses ordinary statement capture. An indexed query that
requires no logical value verification can carry an unused scan allowance.
The owner keeps the original limits. Admission still checks real value
predicates, scan plans and work counters separately.

`TestNativeSourceSearchDirectField` exercises the ordinary public endpoint
with a higher-ranked foreign row, a matching row of the wrong type and a
single permitted result. Require one HTTP query per search, a valid
published receipt for the selected field, the correct snippet and zero
hits for an empty scope. Repeat the alias check with a one-byte scan
allowance, both with and without profiling. Exercise one and three LSM
ranges and single-range Lite. Keep compatibility reads on releases that
cannot return this evidence.
See the [scoped direct-field checks](published-search-reads-evidence.md#scoped-direct-field-reads)
for the paired-reader regression and its negative control.

The release stage of `scripts/ci/zig-statement-ladder.sh` builds both
executables. It runs `scripts/ci/check_source_native.py --no-build --binary`
with the installed server, then the public federation tests with the
installed grepaf. The Go delivery tests require `GREPAF_TEST_BINARY`
to point to that client. Require each named check to pass, including
distributed freshness, catalog pagination and revocation for Google and
Microsoft accounts. Follow with the same searches in the managed environment. Discover and search on the public interface.
Require indexed delivery to honor current provider permissions and source
ownership. Never use a prior catalog page when the current lookup fails.

| Source | Positive case | Negative case |
| --- | --- | --- |
| Engineering Drive | A viewer with current Google access finds a known document. | A denied or revoked viewer receives no document or excerpt. |
| Personal Drive, Gmail and Calendar | Each owner finds their own known items and sees current sync health. | The other participant cannot discover, search or retrieve private items. |
| Slack | The requesting user gets live ranked results through delegated authorization. | A disconnected account gets no other user's results. No live content persists. |

Record counts, availability and error categories. Omit query contents,
personal data and credentials. Distinguish local provider simulations
from production verification.
