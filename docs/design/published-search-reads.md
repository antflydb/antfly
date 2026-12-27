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
| Authorization and applications | Local native Sources checks cover scoped text and external vectors. | Require no results after revocation and no cross-user leakage through search or delivery. Verify Engineering, private Drive, Calendar, Gmail and delegated Slack for AJ and Boris. |
| Rollout | Default activation and release remain pending. | Qualify main before backporting. Independently test v0.3.x before merge and RC. Validate development and the managed deployment before promotion. |

The [visibility protocol](statement-visibility.md) defines the read cut.

The immediate release blockers are the intermittent failure to converge
after voter replacement and a resolver timeout during the indexed seed.

### Work in progress on main

| Workstream | Main implementation under test | Required evidence |
| --- | --- | --- |
| Completion | Carry one deadline through voter selection, decision recovery and participant delivery. Wait for the requested index revision once. | Replace owners and race retirement. Both engines must avoid early acknowledgments, missing writes and duplicate decisions. |
| Aggregation | Require a compatible count layout for grouped hourly results. Charge the pinned scan and replay corrections to one budget. | Compare mixed and exact buckets and revisions after filtered deletes, updates, named index replacement and replay. |
| Lifetime | Account for overlapping Lite pins and physical LSM retirement. Bound remote cleanup and Lake reads. | Cancel or expire construction, drop cursor and fork replies, reject late pages and verify reclamation and sibling survival. |
| Performance | Coalesce exact decision hints, use a bounded queue for temporal work and borrow scalar values during projected reads. | Confirm fewer disjoint captures and closes per replacement. Exercise skew, strict transfer limits, cancellation and pending corrections. Compare admission, ordinary and forced reads, and indexed commit under the same reader cadence. |
| Simplification | Use the replicated activation queue and a decoder floor for fresh tables. Remove coordinator history and table-name nomination. | Use a new coordinator, check the first read on both engines, restart with recovery only and verify Lite compatibility. |

| Qualification step | Required observation |
| --- | --- |
| Local storage | Reject an unpublished index even at a current replay cursor. Resume a paused replica build after reopening. Preserve recipes through schema changes. Verify global, negative and per-list filters at the pinned revision. Keep member-backed requests on one compatible reader or reject an unsupported explicit guarantee. |
| Fresh distributed tables | Require a confirmed indexed seed. Distinguish unavailable owners, deadlines and ambiguous proposals through the callback and HTTP boundaries. Restore participant delivery during a single in-flight query. No second write or client retry. Verify exact results, one observation of every replacement voter through its own revision, then accelerated reads on every frontend. |
| Sustained workload | Pass [#2164](https://github.com/antflydb/antfly/issues/2164) with the 120,000-row, 16-shard fixture. Check read-only, mixed and slow-reader execution, transaction retirement, zero leaked pins and eventual replay convergence. |
| Performance | Measure acquisition, materialized, exact and full-index commit p99 against 20, 50, 200 and 250 ms. Use identical optimized flags, 120k rows, 16 ranges, 1,200 replacements and four readers at 100 ms. Report the original distribution and a separate balanced control. Exclude runs overlapping compilation from timing claims. |
| Stack | Repeat public Sources and CLI tests. Verify AJ and Boris receive only currently authorized results. Test delegated Slack separately from the four indexed sources. |

**Release gates** require no mixed revisions, unauthorized delivery, leaks,
lost committed decisions or avoidable availability failures. Slow readers
must permit writer progress and recovery must converge. Latency targets
are engineering objectives. Investigate material regressions on comparable
workloads and report outliers separately from correctness failures.

## Current evidence

- [x] Run 2108 on `425ab6d9c2` executed all 123 required component
  checks. Both cohort suites passed, including sparse refresh, tied
  frontiers and cancellation. The QuePaxa mounted suite passed all 52
  tests. Across all suites 488 tests passed, two failed and none leaked.
- [ ] Fix the two empty-shard comparisons on LSM and Lite. Check
  equivalent date bounds in the index and pinned scan before and after
  the first write. A cold distributed table must materialize all 16
  ranges, including the 12 that remain empty at 5k, 10k and 12k rows.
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
- [x] Run 2109py5 passed 116 offline checks. Six more checks covered
  participant diagnostics and lost replies. Failed attempts count toward
  client latency. Incomplete native samples cannot qualify admission.
  Unidentified routes invalidate materialized timing. A pending receipt,
  a partial sample or a write-only run cannot qualify indexed commit. Debug runs cover the
  original and balanced layouts, async resource sampling, paced readers
  and the isolated serial control. Repeat the timings in ReleaseFast on
  a quiet host before attributing a performance change.
- [x] Run 2101 verified that an indexed wait drains only through its
  confirmed transaction. The Lake reopen case failed and is recorded in
  the [experiment archive](published-search-reads-evidence.md). All 95
  native repository tests passed after the storage path fix in Run 2102.
- [ ] Exercise single-range restart and opaque minimum revisions on real
  replicated owners. Compare clipped grouped counts with pinned exact
  scans, including pending corrections and sparse groups.
- [x] Main `6f5734db1f` passed 286 of 286 build steps in Run 2099.
  Fifteen suite summaries recorded 441 passes with zero skips or leaks.
  The linked consumer ran the relational cancellation case and the catalog
  router cases. The implementation suite ran graph cursor cleanup. Run
  2098 had rejected a consumer filter in the implementation suite.
  QuePaxa advanced a second group during a ten-second storage hold.
  The pinned projection tests covered nested fields and numeric fallback.
  Reproduce from `zig/` on an isolated host with
  `zig build statement-admission-test antfly-statement-admission-test antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test antfly-statement-frontier-worker-test antfly-statement-frontier-test lite-reclamation-test quepaxa-mounted-table-test raft-mounted-batch-writer-test quepaxa-shard-http-test source-vector-contract-test antfly -Dstatement-timeline=fresh -Dstatement-terminal-trace=true -Dstatement-test-faults=true -Dstrip=true -j1 --summary all`.
  The fault-enabled binary is for local qualification only.
- [x] Run 2099q passed disjoint QuePaxa participant resolution during
  index replacement on `6f5734db1f` with a frontend outside both voter
  groups. Run 2099r passed the Raft index replacement case. The earlier
  intermittent voter and timeout failures below remain open.
- [x] Run 2097 passed 181 of 181 build steps on main at `c8f9739d8a`.
  The 81 cohort, 67 retained-reader and 43 admission cases reported no
  skips or leaks. They cover the first owner wait, lost decisions, fresh
  creation, restart recovery and cancellation during capture. Build from
  `zig/` with `zig build statement-admission-test antfly-statement-admission-test antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test antfly-statement-frontier-worker-test antfly-statement-frontier-test -Dstatement-timeline=fresh -Dstatement-terminal-trace=true -Dstrip=true -j1 --summary all`.
- [x] Main `813157cab5` passed `GOWORK=off GOMAXPROCS=2 go test -p 1 -count=1 ./...`
  from `go/pkg/sources`. The catalog reports temporary indexed failures
  separately from permission failures and malformed responses.
- [x] Local runs 2091 and 2092 checked final delivery after revocation
  and live discovery during an indexed outage. The broader run passed
  80 tests using PostgreSQL with simulated provider responses.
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

Use `--size release --reader-period-ms 100` for the paced latency gate.
Omit the period for the separate saturation run. Both enforce the p99
targets. Each balanced run is a control and cannot qualify the original
skewed workload. Other cadences are diagnostic.
The paced reader drops overdue slots. Report scheduled, issued, drained
and missed slots per stream alongside latency for completed requests.
The primary percentiles include connection setup. Use `latency_by_start`
to inspect first requests separately from later requests. A slow request
that finishes during drain still counts if it started during the run.
Require both quiet routes to agree on the ending revision of every shard.
Every seeded shard must advance. Empty shards can remain at zero.
Compare ordinary requests including scan fallback with the accelerated
subset and the forced-scan stream. A slow fallback cannot be hidden by
a fast accelerated p99. Keep `--layout balanced` as a separate control.

Capture setup, sampled and teardown host load. The sampler attempts one
observation every ten writes and records missed samples when its only
worker is busy. Pause experiments deliberately bracket the pause with
synchronous samples. Report sampling time separately from gaps between
confirmed writes. End workload and drain clocks at the last receipt even
if a sample or reader is still in flight.

## Connector qualification

Run the local native contract using `python3 scripts/ci/check_source_native.py --no-build`
with the qualified server and CLI. Follow with the same searches in the
managed environment. Discover and search on the public interface.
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
