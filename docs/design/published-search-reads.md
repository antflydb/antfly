# Published search reads

## Release acceptance checklist (both main and v0.3.x)

Build and diagnose on main only until the main candidate passes the
architecture and workload gates. Then backport the qualified changes
together and independently qualify the release branch. Check a release gate only after **both** branches
pass, with commands and revisions in the [evidence](#current-evidence). Historical
results apply only to the tested revision. **Distributed activation remains opt-in.**

### Current acceptance criteria

This table is the release checklist for [#2172](https://github.com/antflydb/antfly/issues/2172).
See the [query contract](#query-contract), [storage responsibilities](#owner-responsibilities),
[connector qualification](#connector-qualification) and [reproduction instructions](#reproducible-check).
An isolated timeout stays open until its cause is understood and its
reproduction passes. Use the [experiment archive](published-search-reads-evidence.md)
to look up prior results and superseded designs.

| Capability | Main implementation | Evidence still required |
| --- | --- | --- |
| Native visibility | Fresh distributed tables use a durable timeline when enabled. Keep Lite compatible. | Fresh Raft and QuePaxa clusters must survive split, failover, restart and lost acknowledgments without consulting earlier queries. |
| Statement execution | Primary, index and temporal readers belong to one statement. Exact fallback keeps the same cut. | Repeat #2164 with one proof per shard, exact hourly buckets and one batch version. Cover hybrid, scoped, Lake replacement, graphs, joins and deferred fetches. No avoidable 503s or timeouts. |
| Commit completion | A durable decision, participant visibility and derived coverage have distinct guarantees. | Verify coordinator projection can depend on followers. Confirm recovery at write level cannot satisfy a later indexed barrier prematurely. |
| Bounded lifetime | Sealed windows coalesce independently of active writes. Maintenance shares bounded worker capacity. | Require writer progress, release on cancellation or failure, and two independent zero-debt observations within 30 seconds after the last confirmed write. Check memory, WAL and compaction pressure. |
| Diagnostics and speed | Query profiles and transaction timings feed the local qualification harness. | Correlate slow requests and their critical workers. Compare identical optimized 120k workloads without competing builds. Report cold and steady-state latency separately. |
| Authorization and applications | Local native Sources checks cover scoped text and external vectors. | Require no results after revocation and no cross-user leakage through search or delivery. Verify Engineering, private Drive, Calendar, Gmail and delegated Slack with two consenting accounts. |
| Rollout | Default activation and release remain pending. | Qualify main before backporting. Independently test v0.3.x before merge and RC. Validate development and the managed deployment before promotion. |

The [visibility protocol](statement-visibility.md) defines the read cut.

Use the 120,000-row, 16-shard [#2164 workload](https://github.com/antflydb/antfly/issues/2164)
with 1,200 replacements and four readers at 100 ms. The p99 targets are
20 ms for acquisition, 50 ms for materialized reads, 200 ms for exact
reads and 250 ms for indexed commits. Measure the original distribution
and the balanced control separately on an idle host. Also run read-only,
saturation and deliberately slow-reader workloads.

**Release gates** require no mixed revisions, unauthorized delivery, leaks,
lost committed decisions or avoidable availability failures. Slow readers
must permit writer progress and recovery must converge. Latency targets
are engineering objectives. Investigate material regressions on comparable
workloads and report outliers separately from correctness failures.

## Current evidence

- [x] Merged upstream main through `2070d57fa3` locally. The
  `2118` build passed 45 data-runtime and eight Raft checks,
  13 grepaf cases and six targeted Sources tests. Three storage and
  owner failures require reruns. See the [test records](published-search-reads-evidence.md#implementation-and-qualification-evidence).
- [x] The `2118mediumA` diagnostic verified 2,059 reads over 100
  replacements with 103 of 103 decisions retired. Concurrent builds and
  missed reader slots exclude it from performance qualification.
- [x] Run `2120attribution` passed 189 offline harness tests at
  `0991139788`. Six were skipped and 36 live cases were excluded.
- [ ] Rebuild and rerun remount, both failed repair cases and the
  second replacement after backfill cleanup. Repeat delivery, split,
  revocation, mixed histogram and cleanup tests on the same build.
- [ ] Prove that four participating owners in a stable 16-range table
  require at most 12 idle closes per isolated decision across periodic
  boundaries. Require zero additional proposals when all ranges are
  current. Verify recovery after a lost notice and leader changes.
- [ ] Verify eager execution cannot delay sibling submission. Require
  one residual wave for nonadjacent exact scans, accurate contributing
  owner counts and an intermediate tagged result during replacements.
- [ ] Repeat the optimized comparison without competing builds. Record
  throughput, CPU, resource peaks and per-route p99s. Report limited
  temporal coverage, missed slots and time outside admission.
- [ ] Independently qualify v0.3.x. Verify the public interfaces and
  cross-account isolation in the managed deployment before promotion.

<details>
<summary>Required main qualification cases and fault injections</summary>

- [ ] Requalify `3da50bbe51` or a successor. Repeat remount and
  replay across a busy close. Pin a histogram during actual algebraic
  replay while backups remain excluded. Require progress for a concurrent
  file image and a fenced reader, including cancellation and timeout.
  Renew warm routing descriptors only on confirmed unchanged authority.
- [ ] Verify revoked delivery in the component suite and confirm split
  recovery retains the unconsumed suffix. A new indexed batch must
  advance the full-text cursor past it.
- [ ] On `3ce2af7cdf` or later verify bounded replay, release of
  cancelled admissions and monotonic progress across inline publication.
  A paused worker must retain the older graph and vector mutations.
  A fresh catalog check must reject replaced owners after a probe.
- [ ] Qualify `c49b10a071` or later. An active replay worker must
  allow a pinned histogram and bounded corrections. Untrusted
  checkpoints must fall back on the same primary root. Unreadable
  prior facts must roll back replay without advancing progress.
- [ ] Repeat `2118backfillA` with the inactive cleanup fix. The second
  replacement must materialize after a cancelled scan, even when the
  first checkpoint was never written and cleanup collected its directory.
- [ ] Qualify the integrated repair, prefix and scheduling fixes.
  Require the old rows and ordinals throughout a pinned page, then the
  new hourly count after replay. Both builds of a replacement must
  converge while queries succeed. Verify zero backend acquisitions
  for unpinned LSM mutations and successful local prefix reuse on both
  engines. Run all of these on the same binary as the recovery checks.
- [ ] Rerun both failures after `267e3bca0f` and `f13fef9260`. An
  inline full-index barrier must not skip an earlier text insertion.
  Splits must distinguish a pending mutation from a read-only vote.
- [ ] On a repeat of `2118mediumA`, report descriptor batch reuse,
  owner contention and capture wakes separately from alignment waits.
  Validate fresh placement after an owner change and use the same
  read deadline for every attempt. Compare optimized acquisition,
  exact and materialized reads and indexed writes on the full fixture.
- [ ] Prove `55e81b1482` correct for 64 changes in 32 KiB of scratch,
  legacy JSON and malformed artifacts. Test `67467ae8b6` with a lease
  expiring during fanout and preserve completed delivery receipts.
- [ ] Check published freshness in the rebuilt grepaf before rendering
  text or JSON. Verify isolation with two actual identities after rollout.

- [ ] Recheck all four failures from the 2114 storage suite. Require
  allocation-free scalar evaluation, safe name reuse after durable cleanup
  and parent and child search immediately after both LSM splits.
- [ ] Interrupt a split at parent manifest publication. Preserve existing
  readers, the exact committed journal tail, identity and child rows. The
  reopened parent must reject re-copy and cancellation, allow finalization
  and accept a higher sequence. An empty left half and an abandoned
  reservation must never advance either side beyond committed progress.
- [ ] At `2de3757ca7` or later, verify failed standalone copies cannot
  finalize, pending votes block copying, child writes survive reopening
  and streaming splits still journal moved writes. Check empty cuts.
- [ ] Verify a held owner registry defers a clock sample, pending owner
  retirement completes on control and disconnected samples are discarded.
- [ ] Verify that the final ranked pin rejects a disconnected or
  expired request and releases both the capture and rejected reader.
  A watch crossing retirement must wake at an unchanged applied index.
- [ ] At a fixed clock, recover a lost close after leader handoff or
  a cold start. A future hint must leave a reachable decision runnable.
  Require no extra sweep for late delivery of an attempted decision.
  Keep the final busy owner runnable and announce a newer pending floor
  even when the first publisher pauses. Retain the lower eligible
  notification in either order if the clock rolls back between delivery
  and dispatch. Require idle followers to avoid active retries. Test independent leaders with no shared memory, stationary and oscillating clocks,
  voter rotation and a later prepare that aborts. Require the restored
  committed row time and reject stale routes, seals and late replies.
- [x] Run 2116indexA completed 80 indexed replacements over 32,000 rows
  on one shard with 851 correct reads. Repeat on the integrated build.
- [ ] Repeat the 32,000-row plain and indexed controls. Require every
  batch to finish without ambiguous outcomes or internal timeouts.
  Pause a caught-up worker and verify one pending journal record,
  refusal of the full-index barrier during a manual pause, exact
  persisted cursor recovery after reopening and both hourly counts after
  receipt redelivery. A replay must advance the derived sequence once.
- [ ] Park row apply, participant commit and projection independently
  for ten seconds. Require sibling writes, ReadIndex and exact indexed
  histograms during the hold. Forbid early success, then verify all
  ten parked rows and buckets without resubmission.
- [ ] Verify decision receipts with handoff disabled, normal handoff,
  remote forwarding and all four restart cases. Both completed and
  pending decisions need a usable revision. Check empty, mismatched
  and lost replies as well as cancellation during final confirmation.
  No failed observation may erase a commit or weaken an indexed write.
- [ ] Verify `e954923584` and `384a79a1dd` on both consensus engines.
  Only fully delivered local decisions may skip a second quorum read.
  Confirm the source and publication cuts survive canceled wait slices
  and reject a different root. Count successful bindings and fallbacks.

- [ ] Remount the final QuePaxa owner at a fixed physical clock.
  Reject the stale proof, then advance through the pending logical
  counter exactly once without a new user write.
- [ ] Separate routing lookup and descriptor loading within admission.
  Report both for skewed and balanced runs using one build throughout.
- [ ] Qualify single-decode histogram plans and confirm that a missed
  apply notification permits a single early retry per new position.
- [ ] Require one forced checkpoint per dirty worker under overlapping
  waits. On repair rollback, preserve both the live cursor and durable
  progress. On replacement, drain callbacks and rebind the paused
  worker to the sealed generation before replay resumes.
- [x] Run 2109 passed the LSM and Lite empty-cut checks, pinned
  identity traversal during replacement and both reader cohort suites.
  The replica replacement test failed before readmission. Missing cached
  output also prevented several dependent suites from linking.
- [ ] Reject an unpublished index even at a current replay cursor.
  Repeat replica replacement after the checkpoint changes. Verify
  immediate reuse after scheduled cleanup and authority-only graph
  replacement and resolver notifications.
- [ ] Verify grouped counts, pending corrections and per-list filters
  across replay, schema changes and index replacement. Require the same
  pinned revision through scoped joins or a clear unsupported response.
  Require identical source paths for accelerated and exact reads,
  including index aliases, dotted keys and typed or JSON Pointer filters.
  Compare visible ordinals over immutable runs, tombstones and inserts.
- [ ] Qualify a completion owner once before ReadIndex. Require the same
  binding and applied prefix through the final read. Reject a changed
  binding and preserve the original deadline.
- [ ] Validate owner cooldowns across ranges, terminal failure and
  cancellation. Verify slow catalog admission leaves time for repair
  within the original deadline. Check that a fast close sweep reuses
  its projection and a slow one yields without dropping a dirty floor.
- [ ] Recheck selective wakeups, mixed remote refresh failures and
  cancellation with two pinned cursors. One applied change can trigger
  another probe but cannot certify a cut.
- [ ] Verify that losing the final duplicate retirement hint after an
  indexed acknowledgement still leads to recovery after process death
  without resubmission. Interrupt a replacement at replay 2/2 and verify
  follower publication without another write.
- [ ] Recheck the optimized control and candidate at the same cadence.
  Report close attempts and acceptances per replacement, descriptor
  reuse, time aligning readers, critical shard CPU and queue delay.
  Keep the original layout and the balanced control separate. Include
  normal requests that fell back to a scan in the end-to-end p99.
  Report missed slots by reader type alongside the four latency targets.
  Runs 2108d and 2110d passed the content oracle but failed host isolation.
- [ ] Verify a stationary local prefix defers only redundant captures.
  Expiration, replay and minimum reads must still get a full probe.
  Check the same pinned identity directory over 32 pages with a concurrent
  replacement. Require bounded block ownership and exact row counts.
- [ ] Verify a transient owner miss on the final visit retains the
  original decision. Park a projection and require later owners to make
  progress while the full-index acknowledgement waits.
- [ ] Park follower acknowledgements after a coordinator seal. Require
  a control probe and transaction resolution to progress under pressure.
  Join all children, including failed sends, and release their capacity
  before rediscovery or final coordinator retirement.
- [ ] Verify adjacent LSM seeks preserve ordering, snapshot isolation and
  deletion visibility across skipped sidecars. Require fair rotation of
  repair debt, a single wake after overlapping structural leases and no
  early retry of actual failures. Return unused capacity on partial
  retirement dispatch even when inline work is canceled.
- [ ] Exercise single-range restart and opaque minimum revisions on real
  replicated owners. Compare clipped grouped counts with pinned exact
  scans, including pending corrections and sparse groups.
- [x] Earlier [component and integration evidence](published-search-reads-evidence.md#prior-main-checkpoints)
  covers native repository recovery, both consensus drivers and simulated
  provider revocation. Repeat on the release candidate before rollout.
- [ ] Reproduce [Run 2063](published-search-reads-evidence.md#implementation-and-qualification-evidence)
  on a single candidate. The first full-index seed returned pending after
  an HTTP 500 at 5.011 seconds. A second run left five of six QuePaxa
  voters backfilling. Later successful runs 2078 and 2080 alone cannot
  explain these failures. Require correlated admission and delivery
  evidence, retirement of all decisions and convergence on every voter.
- [ ] Test a request that expires before submission and a request whose
  reply is lost after submission. An alternative voter can report only
  what happened to its own attempt. Require authoritative evidence of
  the original decision before an abort or a new commit.
- [ ] Close partial joins, orphaned readers and their apply fences
  within one cleanup budget. Track physical storage with overlapping
  readers, including a rolling sequence that never has zero readers.

</details>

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

```sh
scripts/ci/zig-statement-ladder.sh component
scripts/ci/zig-statement-ladder.sh small
scripts/ci/zig-statement-ladder.sh medium
scripts/ci/zig-statement-ladder.sh isolation
scripts/ci/zig-statement-ladder.sh recovery
scripts/ci/zig-statement-ladder.sh topology
scripts/ci/zig-statement-ladder.sh release
```

Use `scripts/ci/zig-statement-compare.py` with a clean upstream checkout,
a new results directory and `--size release`. Keep unmodified, disabled
and fresh results separate. Record failures, skipped arms, reader cadence,
host contention, CPU time, queue wait and wall time alongside throughput,
latency percentiles and retention. A failing baseline cannot establish a
speedup. Include the release line when backport qualification begins.

For diagnosis use `--size large --optimized --isolated --serial`.
This keeps the release dataset and the medium run length. One worker
runs three streams of 100 ordinary requests and one of 100 forced scans,
then measures 100 replacements with no readers. Repeat without
`--serial` for four simultaneous readers, or without either isolation
flag for concurrent replacements. Use `--size medium` with the same
options to change only the seed volume. Check the recorded route and
report any fallback separately. These short runs are diagnostics.

Use `--size release --reader-period-ms 100` for the paced latency gate.
Omit the period for the separate saturation run. Both enforce the p99
targets. Report all measured durations. For a release comparison, each
population must contain enough replies to distinguish the nearest p99
rank from the maximum rank (at least 100 per repeat). This establishes rank
resolution. Statistical confidence requires additional evidence. A busy server
that routes almost every normal request to exact fallback can otherwise
appear to meet the materialized target with a single fast reply.
Each balanced run is a control and cannot qualify the original
skewed workload. The 5 ms maintenance tick is the comparison reference.
The 100 ms serving default has its own control label. Other cadences
are diagnostic. During the concurrent release run require both normal
and forced replies delivered strictly between the first and last
confirmed replacements. For the native arm, both a materialized reply
and a forced scan must show a higher seeded row revision during that
interval. A later quiet read cannot substitute for this evidence.
The paced reader drops overdue slots. Report scheduled, issued, drained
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
The primary percentiles include connection setup. Use `latency_by_start`
to inspect first requests separately from later requests. For successful
requests over budget, inspect `native_phases_by_route` and its
`client_misses` counters. They compare admission and execution on the
same request against its full client budget. Either phase, both or
neither can individually exceed that budget. Critical worker CPU counts
only when every wave reports its last finisher. A slow request
that finishes during drain still counts if it started during the run.
Require both quiet routes to agree on the ending revision of every shard.
Every seeded shard must advance. Empty shards can remain at zero.
Record four p99 targets for acquisition, materialized requests, forced
scans and confirmed full-index writes. Report ordinary requests including
scan fallback separately. Require a verified accelerated response before
the last write completes on every arm. A release comparison requires
both repeats of each control to cover ordinary, accelerated and forced
reads and every confirmed write. Legacy servers may lack the internal
admission timer. The manifest lists missing comparisons separately
from target misses. A normal request may fall back during replay
only for stale coverage or a temporarily unavailable materialization.
For paced runs also reconstruct admission at the intended three-to-one
mix from the raw latencies. This checks whether missed slots masked a
slow stream. Keep `--layout balanced` as a separate control.

For diagnostic runs with `ANTFLY_SLOW_OPERATION_MS=0`, compare
`temporal_scan.scan.cpu` with the elapsed time of each phase on that
same operation. This splits worker CPU into ordinal lookup, visibility
and loading, filtering and folding, and remaining cursor and page work.
The CPU parts sum to `thread_cpu_ns`. A missing clock or interrupted
sample leaves the breakdown unavailable. Page timings stay in internal
diagnostics because even the number of scanned pages can disclose rows
excluded by policy. Use ordinary logging for performance comparisons.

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
