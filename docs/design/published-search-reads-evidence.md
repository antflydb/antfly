# Published read experiments and historical evidence

The [release checklist](published-search-reads.md) tracks the active candidate.
This archive preserves results, intermediate implementation notes, commands
and negative controls from their original revisions. A checked item here
records an observation on that build. A superseded command may use old flags
such as `-Dstatement-timeline=migrate`. For current qualification use the
[reproduction instructions](published-search-reads.md#reproducible-check).

## Scoped direct-field reads

The selected index ranks the direct field. A separate table-wide index
can decide membership in the allowed source. The pair participates in
one statement. Only the selected index contributes scores. Capture a new
pair when both indexes describe the same revision and document identities.
During uneven replay, use the previous compatible pair while it remains
within the existing retention limits.
Report its actual read revision and the current target. A minimum revision
still excludes older pairs.

Resolve source membership and exclusions before selecting the top hits.
Nested matches use the winning keys and the same document transaction.
A deferred winner has to match the ordinal and the allowed set from the
original statement. The nested field list is independent of the parent
field list and observes the same projection grants.

On the [main CI build](https://github.com/antflydb/antfly/actions/runs/53182109830)
at `596ea96be6`, the direct Sources query returned HTTP 422 with an
explicit published read and a source predicate. The first local change
admitted both readers independently. Pausing primary replay and advancing
the field index from revision 1 to 2 produced `IndexRebuilding`. The
regression reads the earlier document during the pause and confirms that
a request for at least revision 2 cannot use that pair. The moved document
leaves the results when primary replay reaches revision 2. The test then
reverses the replay order for revision 3. Deferred expansion of the
original winner must still return the text from revision 1.

Review of `4a3d35adfe` and the follow-up exposed these cases.

- A live replacement inherited the shadow catalog's local instance ID.
  The regression failed with `ReplacementReusedPeerIdentity`. Keep one
  statement open through replacement of the scorer and then its primary.
  Require fresh owner IDs, retirement of old pairings and the same permitted
  result from both the new query and the retained one.
- A second field could advance with the primary and displace the first
  field's last common revision. Pause each worker in turn. Require the
  current pair from the second field and the prior pair from the first.
  Verify that replay publishes the requested pair before another query.
- A field pair could expire while other sources wrote to the same table.
  After 1,025 unrelated replacements with no reads, the first query with
  the document worker paused failed with `IndexRebuilding`. Keep a common
  sampling boundary for both workers. The test exercises single-attempt
  capture and ordinary search while the document worker remains paused.
- A field that had never been searched did not get a pair until first
  use, even when only one document index was eligible. Start the same
  sampling on the first affected write. Exercise the cold and previously
  requested field together. Verify that a second possible document index
  prevents implicit selection and that removing either candidate retires
  only its own retained readers.
- Moving the predicate out of the scoring list dropped its reservation.
  With a single active range out of three, admission chased writes until
  the writer stopped. On a longer run the public endpoint returned HTTP
  503 at the five-second limit. Retain both reservations for admission.
  Test both replay orders and advance past the fence before consuming
  them. Revision 2 excludes a document that matches at revisions 1 and 3.
- On Lite, replacing a row that contained the selected field with a row
  lacking that field left its old text searchable. The original PR
  reproduced it with one row and a full-index acknowledgement. The
  current row and an old posting were visible even with caught-up
  freshness. Test both a withdrawal-only write and a replay chunk with a
  surviving sibling. Keep a statement open across the change, then put
  the field back. The public Sources test moves the row into an otherwise
  empty source and requires zero hits.
- A predicate on an absent field failed when the paired document reader
  lost its complete coverage flag. Test both inclusion and exclusion on
  the retained revision.
- The local scorer used the whole collection to compute term statistics.
  Within the selected source, one row contains `alpha` and two contain
  `beta`. Four unrelated rows contain `alpha`. Local and retained
  execution must rank the eligible `alpha` row first with the same score.
- With a repeated word in each row, the same setup exposed an independent
  phrase scoring error. A disjunction of `alpha alpha` and `beta beta`
  ranked B ahead of A. The positional and Boolean scorers now use the
  eligible document count, frequencies and mean length. Sorted lists and
  bitmap filters must also agree when several postings share one ordinal.
- A shortcut for segments containing only permitted rows used raw token
  counts. The same two visible rows contributed 253 tokens in a complete
  segment and 250 after adding an unrelated row. Use per-document scoring
  norms in both layouts. The whole-segment term frequencies remain usable
  when every row qualifies.
- A public alias selected the right field but omitted the document
  incarnation and produced HTTP 422. Exercise the alias on the wire and
  verify the receipt against the physical target. A worker still rejects
  an incomplete pair or either stale incarnation.
- The stored-row evaluator classified an unknown predicate as a malformed
  argument. The retained-writer test caught the change in error semantics.
  Unsupported operators must fail with HTTP 422 even under a negation or
  Boolean expression. Invalid arguments to recognized operators and
  ambiguous expressions must fail with HTTP 400. Neither error may return
  hits. The public matrix checks physical and alias routes with default
  and explicit published reads.

The delayed projection fixture uses 65 winners in reverse order on both
Lite and LSM. Change the row on the second page and retire the original
catalog reference before expanding. Require the original text for every
key, 64 matches on a fresh statement and no stale pair after dropping
the document index.

### Initial PR and release control

The original PR at `4a3d35adfe` was built on `e0ee416b67`, with debug
assertions enabled on Darwin arm64. The public direct-field and existing
stream suites passed on local storage and Lite. Each direct-field call
made one query. The two scopes returned the single permitted document
with its exact snippet and an empty result, respectively.

A separate loopback probe rewrote 80 keys per batch with `sync_level=write`.
Even batches admitted even keys and odd batches admitted odd keys.
Other documents included the search term three times. Every search had
to return the 40 permitted keys, the same batch on every parent and the
corresponding text under the nested match. A successful page also had to
name the selected index and field, with coherent read and target revisions.

| Storage | Mode | Batches | Reads | Behind target | Reads spanning a commit | Incorrect or failed |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Local | Explicit published | 180 | 250 | 242 | 164 | 0 |
| Lite | Explicit published | 180 | 597 | 590 | 164 | 0 |
| Local | Default | 180 | 248 | 241 | 165 | 0 |
| Lite | Default | 180 | 352 | 350 | 170 | 0 |

All four trials converged to revision 181 and reopened on the final batch. These
are correctness checks under host load. The workload and build differ
from the optimized distributed performance gate.

A local integration run used the Colony v0.2.140 worker with a
disposable PostgreSQL database and a synthetic mailbox. A shared
`knowledge` table held two constant documents under a different source.
The worker imported 6,616 messages, applied a one-message change and
recovered a replacement after uncertain delivery. It verified 6,616
selected messages and 13,233 total writes.

The published client made one query per sample while the worker ran.
All 2,130 samples returned the two expected keys and exact nested snippets,
including 648 samples during the initial import and 717 during replacement.
Thirty-four overlapped a merge dispatch. Including preflight, 214 responses
were behind the target by at most two revisions. On the release control
the same single-match workload recorded 442 successful samples and eight
incomplete-index errors after the compatibility retry. These local results
do not establish the cause of any production error.

For the release control, both storage profiles of
[`v0.3.13-rc.11`](https://github.com/antflydb/antfly/releases/tag/v0.3.13-rc.11)
returned all 40 scoped rows and snippets on ordinary search. The same
request with only `consistency.mode=published` added returned HTTP 400 on
each profile. The analyzer lock ordering fix in that release addresses a
separate issue. The text segments omit the document source, and the
release does not pair a retained text reader with a historical document
transaction. The older Lake visibility setting cannot serve as a ranked
search receipt.

### Scoped scoring comparison

The comparison held the base at `e0ee416b67`. It used the original PR
`4a3d35adfe` and the reviewed scoring changes at `a2694e7a52`, before
merging the later OCR work and adding idle replay sampling. Both servers
used the same stripped Darwin arm64 Debug configuration with local
inference disabled. Run one loopback server at a time. For each case run
the original and revised servers in order and then in reverse order.
Warm up each one with eight requests and time 200 more. The table reports
the mean of the two process CPU costs per query and the midpoint of the
two per-run p99 wall times in milliseconds. The host was also compiling
unrelated projects. These are diagnostic measurements.

| Storage | Rows | Hits | Original CPU | Revised CPU | Original p99 | Revised p99 |
|---|---:|---:|---:|---:|---:|---:|
| LSM | 128 | 10 | 3.63 | 3.63 | 6.29 | 6.85 |
| LSM | 6,616 | 10 | 5.20 | 5.50 | 6.93 | 8.05 |
| LSM, common term | 6,616 | 65 | 9.98 | 10.55 | 11.61 | 14.27 |
| Lite | 6,616 | 10 | 5.85 | 5.70 | 8.31 | 8.51 |

Insert rows in batches of 256 with full indexing. Select a named index
over `content.text`, search for `scopeprobe`, filter by both `source_id`
and `doc_type`, and request one direct snippet per parent. Put matching
rows at alternating keys within the first twice the hit count. For the
common-term case, put the same term three times in every other source's
row. Check every identity, snippet, revision and freshness response.

The original used out-of-scope corpus counts. The revised scorer computes
statistics over the selected rows. The larger local cases cost about
0.30 and 0.58 ms more CPU per page in this sample. A separate profiled
run with 6,596 permitted rows and ten hits used 11.64 and 11.48 ms of
CPU respectively over 500 requests. Do not treat these standalone numbers
as distributed release qualification.

### Integrated public checks

The integrated server at `a9eaf9e530` includes main `ad78b1a304`.
The following loopback probes ran on both Lite and local LSM with debug
assertions enabled. Each engine passed all of these checks.

- Compare a scoped query with a fresh table containing only eligible
  documents. Use 28 term, phrase, expansion and Boolean expressions with
  a source predicate and a category exclusion. Run once on 512 rows and
  again after each of three batches changing membership and deleting a
  row. All 112 result sets matched by key and score. Repeat on 961 rows
  with offsets 0, 2, 13 and 39 and limits 1, 3, 7 and 12. All 112 pages
  matched by score at each position, allowing ties. Also check four long
  field queries with no foreign row, one in the same segment and one in
  a separate segment. The scores were identical across layouts.
- For the physical field and a public alias, cross both consistency
  settings and both parent-only and grouped projections with eight valid
  predicates, four unsupported shapes and three malformed expressions.
  All 120 responses had the expected status and scope. Reorder the valid
  requests into 16 NDJSON batches of eight, changing filters on successive
  lines. All 128 responses retained their own receipt and projection.
- Swap an alias 16 times between two fields with different winners.
  Repeat each swap using the same idempotency key. The initial read and
  all 64 subsequent alias and physical reads returned the expected
  index, eligible rows and snippets.

The direct and Streams client contracts passed independently on both
engines. All 14 top-level native Sources cases passed, including the
two restart checks. In the four alternating-source runs described above,
all 1,211 reads across 720 replacements were correct. Of those reads,
700 spanned a commit and 1,199 observed a revision behind the target.
Every run caught up to revision 181 and returned the same final batch
after restart.

A disposable PostgreSQL instance and the v0.2.140 JobsAF worker repeated
the mailbox scenario above. The worker selected all 6,616 messages and
verified 13,233 writes. All 1,336 Engineering queries returned two correct
hits, including 426 during initial import and 464 during replacement.
Twenty-two overlapped a merge dispatch. Including preflight, 187 reads
lagged the target by one revision and 1,150 were current.

### Concurrent two-field comparison

On Stinkbug (Darwin arm64), each write replaced all 16 rows with
`sync_level=write`. Flip source membership on every replacement. Rank on
`content.text` and `content.title` alternately, with one writer and one
reader issuing successive loopback requests. Require all eight hits and
their snippets to come from the batch corresponding to the returned
revision. Lite used the default read mode and LSM requested published
mode. Repeat after restart on both fields. The table compares the
original PR on `e0ee416b67` with `a9eaf9e530` on `ad78b1a304` in
stripped Debug builds. Count one internal failure per public query
warning, excluding the matching debug line.

| Engine | Build | Writes | Reads | Read p99 ms | Write p99 ms | Internal IndexRebuilding |
|---|---|---:|---:|---:|---:|---:|
| Lite | Original | 2,200 | 364 | 953.89 | 76.49 | 252 |
| Lite | Revised | 2,200 | 3,953 | 65.15 | 75.04 | 0 |
| LSM | Original | 1,200 | 94 | 360.96 | 17.23 | 58 |
| LSM | Revised | 1,200 | 1,332 | 30.65 | 22.85 | 0 |

All four runs converged and reopened with no public failures or mixed
batches. Faster reads increased the number of requests competing with
writes. The revised LSM run handled more than 14 times as many reads while write
p99 rose 5.62 ms. The workload holds the number of replacements fixed.
It does not hold read traffic fixed.

Lite writes slowed on both builds as revisions accumulated. In a
separate run, stop writes every 400 replacements, wait for both fields
to catch up and measure 60 reads. First and last groups of 400 writes
had median latencies of 11.38 and 32.97 ms for the original and 10.94
and 29.79 ms for the revision. With the revised server at rest, median
reads took 2.30 ms at the start, 2.43 ms after 2,400 writes and 2.27 ms
after reopening.

To check whether retained search readers caused that growth, repeat
6,400 writes on the original PR, with no queries until after ingestion.
The control with fixed terms alternates the same two versions of every
document. The third case keeps only the default document index. The
times below are median HTTP latencies in the first and last 400 writes.
Each run used a fresh Lite file on Stinkbug with write profiling enabled.

| Indexes | Terms | First ms | Last ms | Median read ms after reopen |
|---|---|---:|---:|---:|
| Document and two fields | New revision number | 10.89 | 65.31 | 2.29 |
| Document and two fields | Fixed | 10.79 | 69.87 | 2.35 |
| Document only | New revision number | 6.86 | 30.21 | 1.51 |

In the first case, mean primary staging rose from 3.30 to 9.05 ms
between the first and third blocks of 2,000 writes. Mean ticket wait
rose from 3.61 to 7.59 ms and total concurrent merge time per write
from 20.13 to 59.35 ms. Segment construction remained near 3.5 ms.
The phases overlap. No scoped readers or growing vocabulary were
necessary to reproduce the slowdown. This does not establish which
storage operation caused it.

### Omitted fields and cold readers

Run the public direct-field case on an existing Lite index and after
restart. The original PR could keep a posting after an update omitted
the selected field. Filtering by the row's new source found the old word
even when the response said the index was current. Reproduce at scale by
seeding 6,400 keys in 100 batches. Include `content.text` only on every
eighth key and rotate that subset twice, replacing every row each time.
The original optimized server returned stale keys in all 100 top positions
on the last page and after restart. The revised debug build on `f224b57797`
had zero stale keys on either page.

A read cannot retroactively generate a missing withdrawal on a database
written by the original code. Opening the affected Lite database on the
new server reproduced the stale hit. A normal replacement of the affected
key removed the stale posting on the original index. For unknown affected
keys, build a new field index from the primary rows, verify its results
and switch the alias. Both corrections survived restart. No repair or
alias switch runs automatically.

Check 1, 65, 1,025 and 8,183 rows on Lite and LSM. Replace a searchable
field with a missing path, an empty object, an empty string, a null
parent, a null leaf and a different word. Verify ordinary and filtered
results at the reported revision and require the new version with
`at_least`. All 48 cases passed. A published read can be behind the
write. A lagging response must still describe its own row version.
An independent sparse corpus check passed 192 score comparisons. Four
alternating forms of the field under 160 replacements per engine yielded
811 correct pages, including 314 that overlapped a write, and both engines
converged after the last batch.

With two direct fields and 2,200 replacements per engine, delay the
first read until at least 2,000 writes have completed. The first read
on Lite took 26.14 ms at revision 1,984 with target 2,001. On LSM it
took 5.60 ms at revision 2,002 with target 2,002. These two runs and
two further runs starting reads immediately returned 7,070 correct
pages with no internal admission failures. All four reopened at the
final revision of 2,201. These are debug observations under load.

The same build passed 14 public Sources tests using the native client,
including the distributed grepaf, Drive, Microsoft 365 and SharePoint
cases, on each engine. In the isolated Colony v0.2.140 worker run, all
1,601 Engineering searches returned the two expected documents through
the 6,616-message mailbox replacement and uncertain write recovery.

### Physical fence regression

On `f224b57797`, a three-range search through an alias could discard
a usable physical fence every time another write arrived. With two idle
ranges and 194 keys replaced on the third, the public regression hit
HTTP 504 after 919 admission attempts in five seconds. Reproducing with
a longer stream also hit 504 and a profiled repeat hit 503.

On `a83128ed69`, the same regression passed three times alone and with
the other eight membership tests. Six runs on the stateful Raft fixture
also passed. The release ladder exercises both routes. The test checks
the three shard receipts, exact set of 97 matching keys, a single
version, the source scope and the snippet for each key during
concurrent writes. The deterministic cohort case refuses a second
admission. A separate cancellation case retires one side of a pending
reservation before alignment and verifies that neither reader
advanced. The client recognizes an acknowledged retirement during
alignment and still rejects a lost reply.

Longer standalone debug runs also checked convergence and restart.
Each overlapping page spanned at least one acknowledged replacement.

| Distribution | Readers | Replacements | Correct pages | Overlapping pages |
|---|---:|---:|---:|---:|
| One busy range | 1 | 520 | 153 | 152 |
| All three ranges | 1 | 160 | 73 | 70 |
| One busy range, second host | 1 | 1,200 | 259 | 259 |
| One busy range, second host | 4 | 520 | 280 | 277 |

All four runs finished with zero mixed versions, failed reads or
timeouts. These checks exercise physical range alignment on a single
server. They do not measure failover or quorum latency.

The regression also reuses each published token on the next request
with `at_least`. The earlier build timed out again after 1,111 attempts.
In five standalone and five Raft runs, every participating shard
respected its previous floor while the same writer continued.

An independent differential check used 497 keys, seed 284 and five
rounds of deterministic replacements and deletes. Some replacements
omitted the field or set it to null. For every round including initial
load and reopen, build an eligible-only index from the current rows.
Compare the scoped alias against it using the 28 search forms above and
a limit of 100. Check the matching keys and scores, then compare source
fields and nested snippets to the input rows. All 588 comparisons passed
on single-range Lite, single-range LSM and three-range LSM.

On the same debug build, 1,903 scoped pages passed during 720
replacements on Lite and LSM with implicit and explicit published
requests. The JobsAF replay returned exactly two hits on all 1,391
Engineering searches during 13,233 writes. Its largest observed lag
was one revision. A separate ordinary Lite search on the unmodified
RC.11 repeated the 6,400-key field-removal control and found no stale
top hits, including after restart. That result concerns field removal
only. The RC still lacks the paired published read.

### Replay publication during active writes

On `db52689e24`, the continuous-write test returned `IndexRebuilding`
in 28 of 30 runs. In one failure the query had a published reader at
revision 16, the worker reported 15, and the primary was at 18.
Pausing a real worker between reader publication and progress notification
made the rejection deterministic at revision 1 with both cursors at 0.

After using the text coverage proof carried by the retained reader,
the forced handoff passed 500 times. In the companion continuous-write
test 497 runs passed and three crashed. All three crash reports placed
the background merge worker in `buildSegmentInfosAlloc` while checking
whether to schedule another merge. Replay can replace the index tip
during that check. The merge worker now holds a reference to the tip
through policy evaluation and releases it on every return.

With the merge tip pinned, all 1,000 paired repetitions passed. Each
pair ran the forced handoff and the concurrent replay check. Across
2,000 executions the runner reported no failures, skips or leaks.
A separate allocation-failure regression checks the tip reference
during policy evaluation and after cleanup.

A different test held the index busy until the last replay callback
returned. Before the fix, the original primary could stay pending with
no writer left to trigger publication. The regression now checks that
the original claim is settled, that a late reservation cannot miss
completion, and that an intervening write cannot pair an older primary
with newer postings. A caller-replay test separately holds the catalog
exclusive through the last checkpoint notification.

The workerless Lite control saves a primary reservation, commits a
replacement, then delivers the earlier checkpoint notification. In one
case only the primary advanced and the old pair must remain usable.
In the other, the replacement's postings also landed and the earlier
reservation must be released without a result.
Run the same ordering through the worker callback to model an empty
text interval that a foreground writer fast-forwarded. The overtake
case failed first for the caller and again for the worker when the
guard covered only caller notifications.

### Reproduction

Reproduce the deterministic admission tests and the local HTTP check
from `zig/` with the pinned toolchain. The release ladder also runs these
cases. The loopback workloads above are separate from that ladder.

```sh
python3 tools/run_bounded_zig_build.py -- build antfly-query-capture-test \
  -Dtest-filter="text merge policy pins the writer tip" \
  -Dtest-filter="published text query pins a completed reader" \
  -Dtest-filter="published text query pins one document generation under continuous replay" \
  -Dtest-filter="published text query pins settle a reservation" \
  -Dtest-filter="published text query pins a caller replay boundary" \
  -Dtest-filter="published text query pins reject replay overtaken" \
  -Dtest-filter="io threaded applied callback observes" \
  -Dtest-filter="published text query pins the routed primary scope" \
  -Dtest-filter="published text query pins public source projection" \
  -Dtest-filter="published text query pins multiple text indexes" \
  -Dtest-filter="native text stats fallback" \
  -Dtest-filter="prepared pattern filters distinguish" \
  -Dtest-filter="db index repair" \
  -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build persistent-delete-regression-test \
  -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build search-performance-test \
  -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build antfly-storage-db-text-query-test \
  -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build graph-admission-test \
  -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build antfly-api-ranked-cohort-test \
  -Dlocal-inference=false -Dstrip=true -j1
python3 tools/run_bounded_zig_build.py -- build antfly \
  -Dlocal-inference=false -Dstrip=true -j1
ANTFLY_SOURCES_KNOWLEDGE_SCALE=6 GOMAXPROCS=1 \
  python3 ../scripts/ci/check_source_native.py --no-build --binary "$PWD/zig-out/bin/antfly"
ANTFLY_BIN="$PWD/zig-out/bin/antfly" uv run --project e2e/antfly --frozen \
  python -m pytest -q e2e/antfly/test_query_membership.py::test_scoped_ranked_replay_with_one_busy_range
```

## Follow-up on the encryption qualification branch

### SQL session ownership

A guarded completion must carry the original transaction session tenure
through the terminal write, coordinator acknowledgment and acknowledgment
receipt. Reading the latest session to rebuild that guard could let an
expired owner overwrite a newer commit. On 2eba75b539 the 35 session
maintenance tests passed, including delayed completion by an expired owner.
The Lite native crash and redo filters passed 35, 1 and 8 tests. The C API
relational sweep passed both steps (2 and 3 tests). With
`ANTFLY_TEST_FAIL_ON_ERROR_LOGS=1` all three targets passed without leaks
or unexpected errors. The native tests matched twelve injected diagnostics
and the maintenance tests matched one. The vacuum oracle checks the actual
durable prefix after an injected publication failure.

An isolated integration at 828fa7f2cd included the separate mixed-table
transaction work from #2303 at 3ae140e68a. Before the retained BEGIN fix
the same six cases failed on 3b4f35570c. The signed roster contained both
the document and private control table lineages. Ordered validation rejected
that combination even though the transaction coordinator had admitted it.
After the change the ranked cohort steps passed 22 and 160 tests and all
six public cases passed with the same fixture. Run these cases in
`zig/e2e/antfly/test_tenant_failover.py` on pgwire-rw, Raft and QuePaxa.

- `test_tenant_managed_sql_after_writer_barrier`
- `test_tenant_pgwire_transactions_after_writer_barrier`

A terminal reply carries the coordinator lineage recorded at admission.
For a retained cross-table decision, even a single acknowledgment uses the
explicit member ID and the grouped route. A missing route leaves the receipt
pending. The retry must use the same ID. Do not fall back to a table-derived
participant ID or adopt the new session owner's guard.

On d38700a194 all three managed SQL cases passed. All three pgwire
cases stopped at the initial relational INSERT with `IncompatibleTimeline`.
That INSERT also checks a document control record. It needs the mixed
catalog decision implemented in [#2303](https://github.com/antflydb/antfly/pull/2303).
Keep the ordinary coordinator's timeline check. The merge at 7815da3409
uses the mixed decision for these operations and preserves the session
guard through the terminal record and acknowledgment.

The combined build exposed four stale validation calls in the retained
registry test. At 170c7317f6 they supply the routed table, as the production
validator requires. On this revision the hosted acknowledgment steps
passed one and two tests, and the filtered public API steps passed eight
and three. Neither target leaked. The comparison and latency suites passed
42 and 13 tests. The hourly comparison module passed 176 local checks. Six
live decision cases and the measured run require a distributed fixture.
These checks supply no timing results.

The server built in 87 steps on 170c7317f6. All 36 session maintenance
checks passed. One ranked admission test still expected a partitioned
voter to wait for a local owner. Before dispatch this refusal must allow
the caller to try a reachable owner immediately. A cold local owner can
wait within the original admission budget. After dispatch, loss of an
acknowledgment never authorizes blind resubmission.

The test-only change at 5538132f15 checks the two refusal paths and keeps
the uncertain-delivery assertion. The three ranked cohort steps passed
1, 22 and 167 tests with no skips or leaks. These counts are per step and
can overlap. Use the following commands from `zig/` to run these checks.

```sh
zig build antfly-api-session-maintenance-test -Dlocal-inference=false -Dstrip=true -j1
zig build antfly-api-ranked-cohort-test -Dlocal-inference=false -Dstrip=true -j1
```

Use stripped, single-job builds with local inference disabled for these
server tests. Verify coordinator receipt custody across the full retention
period, response loss before the session receipt becomes durable and
ownership handoff independently of the SQL cases.

## Post-merge checks for 2316

The [follow-up](https://github.com/antflydb/antfly/pull/2316) compares
against 977aae4178, the merge of #2312. The initial checkpoint and
ff726aef65 have the same tree. Test counts below are per step.
They can overlap.

### Optimized paired hourly diagnostic

Run `pair165a` used the native comparison command without `--release-series`
on the 14-CPU Stinkbug host. Main was 977aae4178 and the candidate was
a4179b8098. Both used ReleaseFast, local inference and terminal tracing
disabled, a stripped binary and one build job. Each process started
with 120,000 documents on 16 skewed shards, a 5 ms control tick and
four 100 ms readers. Three requested materialized histograms and one
forced exact execution. Each trial confirmed all 1,200 alternating 24-
and 120-document indexed replacements. The four trial logs had no host
exclusions, wrong buckets or rejected requests. Missed slots are separate
from the 29,315 successful reads.

| Trial | Reads | Missed slots | Acquisition | Materialized | Exact | Indexed commit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Main 1 | 7,499 | 1 | 57.900 | 87.121 | 113.017 | 320.054 |
| Candidate 1 | 7,143 | 1 | 52.480 | 64.362 | 92.057 | 263.405 |
| Candidate 2 | 7,410 | 10 | 52.724 | 77.608 | 102.582 | 290.269 |
| Main 2 | 7,263 | 1 | 48.477 | 58.625 | 85.633 | 279.496 |

All times are p99 milliseconds. Recomputing the admission mix and
offered-slot checks from these clocks meets the revised latency limits.
The original supervisor failed the tighter engineering objectives. The
two pairs reverse order, so this does not establish a speedup. The
slowest candidate query took 351 ms, with 294 ms attributed to visibility
alignment. The median commit for the last 200 replacements exceeded
the first 200 by 18–28 ms in all four trials. This run predates complete
read-start clocks and the third candidate requirement. Keep it outside
the release series. Its manifest SHA-256 is
`e6e57f3c335f81f0c8748dfad69d7ea2e750d529fe3fd0ee59f0ffbd06ac7237`.

For separate diagnostics enable `ANTFLY_COMPARISON_DRAIN=1` and
`ANTFLY_COMPARISON_DEBT=1` in the direct fixture. Set
`ANTFLY_COMPARISON_PAUSE_EVERY=600` and compare
`ANTFLY_COMPARISON_PAUSE_MS=0` with `15000`. On a4179b8098 both
runs detected compiler overlap and must be excluded from timing.
The uninterrupted run made 7,616 correct reads. It observed one
immutable table at 9.1 seconds and clean samples at 19.2 and 30.6
seconds. This failed the 30-second confirmation deadline. An initial
pause trial stopped at the disk floor after 870 writes. After clearing
old test objects, the paused run returned 8,170 correct reads and
confirmed drain at 23.8 seconds. The 100 commits before and after the
pause had medians of 155 and 153 ms. This gives no clear evidence of a
latency reset. Investigate continued commit drift and verify both
independent samples within the existing deadline on the final build.

### Public recovery rerun and indexed delivery

On a4179b8098 all 81 tests in the 37 public selectors passed with zero
skips. This included reparenting, 16 shared conformance cases, four
schema-change variants, membership changes, rolling restarts, lagging
voters and minimum revision admission. The graph policy and retirement
checks (25), participants (236), ranked cohorts (170), SQL lifecycle
(30), availability (21), lineage (7), graph owner (12), catalog timing
(4), public admission (38), catalog peers (1) and grepaf (51) all passed.
These are step totals. A test may run in several steps.

Using the same server, two new public cases in feb95ac3e2 passed on
Raft and QuePaxa. Each submitted one anonymous cross-table `full_index`
write, lost the external participant cleanup reply after dispatch and
required a terminal 201 with unchanged document versions after cold
restart. Blocking delivery before visibility must still yield 202.
Reproduce with `ANTFLY_E2E_QUEPAXA=1` and
`test_graph.py::test_hosted_dag_transactions_across_replica_sets`
on the isolated cluster fixture. The release ladder now requires six
cases there and 83 across the full public selection.

The optimized build on a4179b8098 exceeded its memory claim. On
native arm64 macOS, Zig 0.17.0 reported 25,020,006,400 bytes for
`antfly-runtime-api_kernel`, above its previous 24,432,397,568-byte
claim. The stripped fast profile in 2ea5e8b41e uses the measured peak
with the existing 20% allowance. The resulting 30,024,007,680-byte
reservation fits the 30,923,764,531-byte host budget. The build exited
successfully and produced a verified binary despite the overrun. Keep
its comparison as a diagnostic control and qualify the updated build
separately.

### Lite resolver and catalog reads

Using the prebuilt server a4179b8098 and the fixture in 26cbe636e4,
the navigation, batch and completion cases passed on local and Lite.
The completion fixture waits for primary durability before observing the
blocked generator. Waiting for `full_index` there depended on the same
test releasing the generator. A retained enumeration before completion
must return an empty lower bound and preserve it after publication.
A new read must see the generated member. Lite checks fresh statements
on either side without requiring retained pagination.

The eleven-case Lite smoke passed. An extended run also exercised
knowledge resolution. With data in one Lite file, prefix resolution
returned 500 `InvalidCatalogRecord`. Ordinary, migration and private
domain renders each returned 404 `ResolverNotFound`. The unmodified
optimized binary from 977aae4178 reproduced all four outcomes. Inspect
`resolverQueryDescriptorsTxn` when values from a cursor need to survive
another step or close. The stored descriptor must own its string fields
through sibling selection, expansion and encoding.

For the synthetic graph workload set `ANTFLY_SOURCES_KNOWLEDGE_SCALE=125`
and run `TestNativeSourceKnowledgeCardinality` on a disposable Lite
server. Use the same two physical tables, eight readers and 5 ms control
tick. The optimized 977aae4178 control on a busy local host completed
all 375 measured graph reads but logged 11 routing timeouts in the
sequence including PDF and multimodal checks. On the stripped Debug
a4179b8098 server, one reader alone still produced 11 routing timeouts.
With eight clients and query profiling, 379 requests including readiness
probes averaged 46 ms for routing, 18 ms for preparation and 1,922 ms for
execution and release. These are diagnostic runs, separate from the
distributed hourly benchmark. Record both public failures and internal
timeouts when rerunning. Keep the catalog durability fence until the
native read is pinned. Subsequent expansion can then run independently
of catalog writers.

Commit b87066f487 made the resolver retain the descriptor before the
cursor moves. Commit 867fd8cd92 keeps graph contributor selection inside
the statement and shares the expansion limit. On 15547fd5bf the four
previously failing knowledge cases passed. The same eight-client
stripped Debug test completed 125 cold and 250 hot reads. Hot p99 fell
from 3,061 ms on a662233db8 to 53 ms and internal catalog timeouts fell
from eight to zero. These loopback timings include client overhead.

Local storage passed all 597 Sources cases and two more after restart.
Two full Lite runs on 15547fd5bf passed 596 and 595 of the 597 cases
respectively. Both passed the two restart probes with no catalog
timeouts. Both saw HTTP 500 during PDF search with `FileBusy` at
snapshot capture. The second also failed the multimodal test. The
PDF test passed alone. Keep the full-suite failure open until a causal
test covers the retained image and the full run passes.

### Restore and standby boundaries

On 95f26f2909 the Lite reclamation suite passed 79 cases. Targeted redo
tests passed 132 with one skip. On 40dc38721b the opaque storage owner
finished the restore that previously stalled in generated projection
replay. The graph runtime target passed 220 checks including hot standby
retirement. The new standalone missing-projection fixture failed on
reopen with `InvalidIndexRootPointer`. Fault injection must remove only
postings from the physical generation and preserve its manifest, primary
artifacts and ID mappings. Require both vectors and the expected generated
manifest after a cold reopen.

### Recovery and graph integrity

With local inference disabled on 711cd51df3, tests passed for ranked
cohorts (169), transaction participants (236), SQL lifecycle (30),
availability (21), split lineage (7), graph owners (12) and build
memory accounting (42). The public suite completed 80 of 81 cases.
Both quorum protocols recovered the forced binding refusal. Raft
drained the held follower live and after restart. All 16 shared
conformance cases passed, four each for standalone, hot standby,
Raft and QuePaxa.

In `test_stateful_dag_activation_preserves_existing_edges_and_atomic_reparenting`
the server rejected six cycles. The next valid edge-only write took
345 ms and returned `committed_pending` after `CatalogGenerationChanged`
during delivery. The log does not establish which worker advanced the
operation. On a5939a073c the deterministic control in `antfly-api-transactions-test`
lost a resolution race to a worker with the same sealed owner. It
returned `CommitPropagationIncomplete` despite a resolved record.
Require matching ownership, a committed decision and all requested
barriers. Only a confirmed, anonymous write-level PREPARE can use
later operation absence in the same registry as proof of handoff.
A missing PREPARE reply cannot establish that proof.

On ece91eda8a all 236 participant checks passed, including the
previously failing lost resolution. This test used a confirmed PREPARE.
The lost PREPARE and lost final acknowledgment cases need separate
coverage. A resolved record can prove indexing, even when the caller
cannot observe retirement. An unavailable receipt cannot turn an unknown
decision into a successful write.

The separate DAG reopen group passed 9 of 10 on 711cd51df3. Reopening a
promoted graph failed with `ArtifactRepairRequired` on afc7a2406a as
well. On 859ce23631 the checkpoint still named the prior definition.
A policy-only change must preserve the physical replay prefix while
rebinding the configuration in the catalog transaction. On 580ff9f6b9
all ten checks passed, including rollback with an unrelated checkpoint,
replay of outstanding work on reopen and an identity-preserving restore.

The eleventh case on ece91eda8a failed. A repaired graph also has
an immutable `READY` manifest. Changing the checkpoint alone leaves
the manifest bound to the preceding definition. On 9c813fb639 the
promotion records the selected manifest's original identity in the
receiver's configuration transaction. Keep the original generation
immutable. A subsequent repair that rolls back must recover both
the predecessor root and the exact cursor belonging to that root.
Test an altered manifest separately from an ordinary policy change.

On bc498d1a0c, 12 graph reopen and integrity tests, 236 participant
tests and 170 ranked tests passed. The prebuilt QuePaxa server also
passed `graph:stateful_dag_activation_preserves_existing_edges_and_atomic_reparenting`
in isolation. This does not explain the earlier pending response.
On 5eaf45c9ae, corrupting the replacement after its clean checkpoint
left the selected predecessor unusable. On 371abb258b, a lost participant
release reply raced another worker's retirement and returned
`CommitDecisionUnknown` even after a proven anonymous full-index write.
The expanded graph filters on b99dab5da5 through 371abb258b were rejected
by the fixed statement target's inventory. They produced no graph result.

The follow-up requires the predecessor's projection epoch and journal
suffix to survive through rollback. Exercise a rewind between the two
retirement samples and repeat cleanup after both pointer loss and a
well-formed pointer to a missing replacement. A completed successor must
permit reclamation. Exercise lost release and handoff replies with and
without repair debt. A confirmed anonymous outcome need not imply
retirement. An identified or session operation still needs its receipt.

On 7f23962cab the missing-pointer case passed, but both canonical and
adopted predecessors still failed rollback. The native store deletes
**through** its requested sequence and Lite deletes **before** it.
Giving both stores the consumer's exclusive limit N + 1 allowed native
cleanup to delete the first unapplied entry. 876e8c1dd8 translates the
limit to the physical store's boundary *before* clamping the requested
watermark. Truncating the request itself would leak its final eligible
entry. A durable rewind invalidates any outstanding sample that paired
the successor cursor with a released rollback pin.

On 7ecd40c1ed the targeted `statement-admission-test` run passed
25 cases with no skips or detected leaks, including both rollbacks,
the malformed and missing pointer tests, and physical deletion with
a slower managed or external consumer. The earlier `graph-admission-test`
filter on a160edc4dc did not select these tests. The intervening
`count` name collision prevented runs through 98f5481ea8. Neither
kind of build failure counts as exercising a test.

On a160edc4dc the extended participant test reproduced another false
negative after a lost routed acknowledgment. On 7ecd40c1ed both
transaction suites passed all 236 cases without skips or leaks. The
resolved graph case covers timeout before dispatch, a lost release
reply, leader unavailability and a lost final handoff. It checks both
a satisfied index barrier and an exact repair result. No roster release
is issued after expiry. Session commits, ownership conflicts and an
incomplete barrier cannot use this shortcut.

Reproduce the recovery checks under `zig/` with
`python3 tools/run_bounded_zig_build.py -- build statement-admission-test antfly-api-transactions-test -Dstatement-terminal-trace=true -Dstatement-test-faults=true -Dlocal-inference=false -Dstrip=true -j1`.
The 25-case subset selects DAG activation and graph transaction cases,
repair pins, shadow cleanup and both stores' retirement checks. Run the
complete target for release.

### Inference-free clients

On 711cd51df3 the native Sources checks passed all 12 tests. The runner
also counted six stream and transcript subtests separately.
The matching grepaf run passed 51 Zig tests, 13 Python tests and
34 top-level Go tests with no skips. These are synthetic provider and
authorization checks. Live consent, search and revocation still require
the managed environment.

### Ready readers and close delivery

The ranked cohort control on 89b81c4805 failed two of 170 tests.
When a remote and local owner tied at the lowest published frontier,
the waiter missed its eligible local notification. A delayed retry also
won before an eligible sibling in the close worker. Both passed on
4a2635c349, along with the other 168 tests in `antfly-api-ranked-cohort-test`.
These checks establish wakeup and ordering behavior. Measure the impact
on read and commit latency independently. For the follow-up, require
that repeated unproductive notifications cannot spin and a yielded
vote cannot jump ahead of a waiting retry.

### Timer control

Run 2127m130timer reused the exact c05aa09e80 optimized server and
the ff726aef65 client timer on the skewed fixture. All 1,200 indexed
replacements and 7,619 reads passed. Of 5,715 materialized reads,
446 included pending corrections. The other 1,904 reads forced scans.
The client missed 17 of 7,636 offered slots. The host monitor detected
an unrelated Zig process starting at batch 1,171. Exclude the entire
trial from latency comparisons. Of 565 admissions at or above 20 ms,
533 needed to pin readers again. Analyze alignment and initial catalog
binding separately before assigning a cause.

The clean repeat `2127m130timer2` used the same binary and timer,
120,000 documents, 16 shards, a 5 ms control tick and four readers at
100 ms periods. All 7,768 slots produced correct responses. There were
5,826 materialized reads, including 439 corrected for pending changes,
1,942 forced scans and 1,200 confirmed writes. No host or timing
exclusions were reported. The timer caps throughput at about 40 reads/s.
This is a control for the fixture on c05aa09e80. The native-main
comparison uses independently identified optimized binaries.

| Measurement | Samples | p99 in ms | Objective in ms |
| --- | ---: | ---: | ---: |
| Statement acquisition | 7,768 | 52.055 | < 20 |
| Materialized response | 5,826 | 79.500 | < 50 |
| Forced exact response | 1,942 | 101.165 | < 200 |
| Fully indexed confirmation | 1,200 | 313.017 | < 250 |

Of the 584 acquisitions at or above 20 ms, 556 acquired readers again.
The 6,655 first attempts without repinning had a 17.38 ms p99. The
1,098 first attempts with repinning had a 77.47 ms p99 and another 15
needed multiple attempts. Across slow admissions, alignment waiting
accounted for at least half of elapsed time in 245 requests and capture
backoff in 188. These timings describe overlapping phases. All 3,378
selective repins followed disjoint visibility intervals. This does not
attribute the delay to opening the readers. Compare the responsible
waits and the owner apply path before changing admission policy.

The comparison driver now stores the delay between each assigned slot
and actual dispatch. It checks the 50 ms and 200 ms client budgets
against that delay plus the corresponding end-to-end response. It also
recomputes the 3:1 admission percentile from the original nanoseconds.
An admission cannot exceed its own buffered HTTP duration. When legacy
reports lack delivery clocks entirely, only the outer client duration
can be checked. Missing live fixture processes, probe errors and
unreadable competing process clocks disqualify new timing runs. Linux
uses process CPU ticks instead of whole seconds. Earlier control data
cannot establish these additional checks retroactively.

## Follow-up recovery on main

The control for [#2312](https://github.com/antflydb/antfly/pull/2312)
reused an operation ID and changed only the sealed plan. On 530f6bbd07
with the regression added, the stale worker entered native retirement
once (expected zero). With cbb802bdf1 the call count was zero for both
a preparing successor at expiry and a prepared successor. Neither record
changed. Reopening an existing job required no new admission. An absent
job could not be recreated by a resume.

Use the bounded wrapper from `zig/` with `-Dstrip=true -j1`,
`-Dstatement-terminal-trace=true` and `-Dstatement-test-faults=true`.
Each row reports executions in that step. Some checks are shared.

| Revision | Build step | Passed |
| --- | --- | ---: |
| cbb802bdf1 | `antfly-sql-transaction-lifecycle-test` | 30 |
| cbb802bdf1 | `antfly-api-execution-budget-test` | 36 |
| cbb802bdf1 | `antfly-metadata-graph-logical-test` | 22 |
| cbb802bdf1 | `antfly-api-sql-prepared-transaction-test` | 4 |
| cbb802bdf1 | `antfly-fk-validation-transactions-test` | 21 |
| cbb802bdf1 | `antfly-data-runtime-test` with the five filters below | 12 |
| cbb802bdf1 | `antfly-api-ranked-cohort-test` | 169 |
| cbb802bdf1 | `antfly-statement-apply-test` | 16 |
| da6b5eca0e | `statement-admission-test` for both vector ingress tests and four sparse projection tests | 6 |
| da6b5eca0e | `antfly-api-transactions-test` | 235 |
| da6b5eca0e | `antfly-metadata-sql-prepared-test` | 22 |

The runtime filters select `QuePaxa routed rows survive a linked owner restart`,
`QuePaxa mounted baseline checks exact prefix`, `QuePaxa shard work transfers between voters after a durable statement drain`,
`QuePaxa two mounted groups` and `data runtime commit requirements`.
The predicate-only vote originally declared the ordinary producer twice,
so decoding failed before negotiation. The corrected fixture tests the
rejection and then sends the valid envelope. It does not relax validation.

On da6b5eca0e the standalone, hot standby, Raft and QuePaxa adapters
passed the same increment replay checks after graph activation, lost
responses and concurrent requests. The schema test exercises standalone,
Raft and both explicit and issued QuePaxa request keys. The cold QuePaxa
test also replayed its issued key through a nonvoter. Both distributed
backends accepted the original cross-table guard and returned 409 for a
stale version after reparenting. This resolves the PREPARE and window
failures recorded on earlier builds.

Two controllers then raced on one sealed job. The lifecycle suite on
7a4d6eb400 failed with `CatalogGenerationChanged` when the second worker
lost the first decision compare-and-set. On 0ab95136c0 all 30 lifecycle,
235 transaction and 22 registry checks passed. A later worker accepted
the winner's version and skipped acknowledged rows. An unchanged revision
remained a conflict, and a successor under the same ID received no work.

The standby reproduction blocked a completed request behind a later
unacknowledged batch after restart. Inspection was closing the temporary
owner and joining its delivery worker. On c92481201c ten store checks and
two owner-lifetime checks passed. The public restart and promotion cases
confirmed that a pending outbox can stay live until catch-up. On 4d7bcc4fce
all 30 lifecycle and 235 transaction checks passed with the partial
retirement barrier and the negative lost-handoff case.

#### Placement and delivery races

The six-node stale-fence test rejected both invalid acquisitions. On
c92481201c all six replicas reported the expected index identity, but
the initiating Raft node kept one stale group. Its local reconciler
expected an acknowledgement for a remote group. The two-placement
worker test failed on 8e3f57ea06. On c7f210bfc4 the worker test passed
and both distributed adapters completed the public stale-fence test.
The Raft reparent operation also returned a committed outcome.

On d68d0d5116 a concurrent activation winner still left the caller with
`ConnectionResetByPeer`. A sealed SQL handoff returned
`SqlPreparedTransactionNotFound`. Rebinding a completed status transition
incorrectly retained the prior handoff. The direct dispatcher fixture
initially missed the slot reserved by normal queue admission. With the
slot reserved on dfa793fa56, both worker regressions failed assertions.
The first exposed a remote result during a failed catalog check. The
second marked a displaced local replica fresh when its replacement
acknowledged. Both passed on e29dffa401. Use
`history-resolution-routed-test` with
`"-Dstorage-owner-source-test-filter=compiled structural reconciliation publishes"`.

On e29dffa401 the two worker checks, 30 lifecycle checks and 11
`antfly-api-sql-implicit-abort-test` checks passed. The
`antfly-api-derived-coverage-test` step passed both executables
(132 and 108 checks). The SQL path reopens the sealed decision after a
concurrent handoff under the original deadline. Delivery accepts a peer's
durable acknowledgement only for a strictly newer revision of the same
decision with every missing participant accounted for. The 235 transaction
and 22 registry checks also passed on that revision.

On 99851fef2a the 30 lifecycle and 235 transaction checks passed again.
For an anonymous commit, the driver can return the resolved preimage it
actually read after its peer wins the final handoff. The check requires
both participants and the entire requested visibility barrier, preserves
the repair bit, and rejects a missing initial lookup. The same tests
cover ambiguous Raft acknowledgements, cancellation and owner changes.

Three additional regressions on 9c270bfb4b failed in the status cache.
A failed create blocked a coalesced drop, a fresh observation from a
remote owner stayed stale after local completion, and a negative reply
inherited the previous owner's serving state. These tests exercise the
cache independently of a running consensus group.

On e9853e0cdd both derived-coverage executables passed (134 and 108
checks). Incremental and whole-table refresh preserve a fresh remote
observation without counting that group as a local acknowledgement.
The same placement test delivers an old observation for an incoming
group before and after a positive reply. Completing another index cannot
make that row fresh. A current owner sample restores it.

#### Public recovery checks

Use `-Dserver-link-map=true` with the stripped debug server, terminal
events and fault injection enabled. Confirm the source revision in each
test log, read the individual JUnit cases, and count setup errors and
skips separately from assertion failures. All instances use loopback
and synthetic documents.

On e9853e0cdd both dispatcher tests passed again. The restart test
returned the earlier standby receipt while a later write still awaited
its own acknowledgement. Both six-node activation runs rejected the
stale requests and completed the valid handoff. The Raft cycle check
then permitted an atomic reparent and returned `committed`.

The 32 JUnit reports for this server contain 72 public cases. Of those,
69 passed, including every failure from da6b5eca0e, the six minimum
revision cases, rolling restart on both engines and promotion with an
unacknowledged tail. Three cases required a new run.

| Case | Initial observation | Required check |
| --- | --- | --- |
| Standalone graph activation | Fixture refused setup with 14.52 GiB free, below its 16.25 GiB minimum. | Run the complete 20-case matrix again with the same storage guard. |
| Two-shard QuePaxa graph publication | The fixture timed out assigning the second voter. Stopping a process can move an earlier shard. | Interrupt the claimant's probe to the incumbent for this one group and verify the complete assignment twice. |
| QuePaxa lost reply across replica sets | Reparent returned HTTP 500. The final preparation phase reported `HttpConnectionClosing`. | Lose a successful vote observation at the gateway. Confirm an identical reply from a different voter without resubmitting the mutation. |

#### Lost vote observation

With adequate free space the four conformance workloads on all four
adapters and the four schema cases passed on e9853e0cdd (20/20). No
storage limit changed. Both QuePaxa handoffs passed on the same binary
after limiting the fault to the intended probe. This isolates a placement
problem in the fixture.

For a separate control, pair that server with the proxy in 15e2608438.
Run `test_hosted_dag_transactions_across_replica_sets` with parameter
`lost_reply-dag_source_commit_reply-quepaxa`. After the original authority
loss and cycle rejection, the gateway drops the first successful vote
read for the reparent. The server returned HTTP 500 without observing a
second voter. The component test on 15e2608438 reproduced
`HttpConnectionClosing` (235 other transaction checks passed). Require
the original mutation to be submitted once and the observer to recover
the same sealed response from a different voter. Malformed replies must
still fail. Losing every eligible voter must leave the result unavailable.

On fb8fee26a3 the transaction components passed 59 and 177 tests.
The original lost vote now succeeds. Explicit controls exercise a closed
connection, an aborted connection, a broken pipe, an incomplete response
and an unexpected end of stream. All 30 SQL lifecycle checks also passed.
Neither step reported skips or leaks.

The same three public controls passed on the fb8fee26a3 debug server.
This includes two-shard publication and three-shard authority loss. In
the lost-reply case the expected cycle rejection still arrived, then one
reparent request succeeded despite the closed vote stream. Two distinct
voters returned byte-identical receipts containing an external vote.
A separate run of the single injected disconnect also passed.

Five additional cases passed on fb8fee26a3. Raft reported a preexisting
cycle at activation. Each distributed backend replayed the outstanding
index backlog on a rolling restart and repaired a cold voter after a
proposal larger than the generic HTTP response limit.

Upstream merged #2309 on afc7a2406a. The recovery diff has the same
stable patch ID before and after merging that commit. The test root on
c05aa09e80 also imports the availability checks directly, so their
discovery does not depend on instantiating a particular transport.

The merged c05aa09e80 debug build passed the following checks without
skips or reported leaks. The read suite explicitly ran the truncation
and endpoint classification tests. Both consensus engines handled
the lost commit reply and blocked delivery across unequal replica sets.
The QuePaxa lost-reply case also dropped the sealed vote observation.

| Build step | Tests passed |
| --- | ---: |
| `antfly-api-transactions-test` | 236 |
| `antfly-sql-transaction-lifecycle-test` | 30 |
| `lib-api-distributed-query-availability-test` | 21 |

#### Busy graph binding after cycle rejection

On c05aa09e80 Raft rejected a cycle with HTTP 409. The next valid
reparent returned 503 `graph_constraint_not_ready` in 47 ms. Its gateway
logged `StorageReadTemporarilyUnavailable` on the remote binding read.
That error identifies a transient refusal. It does not identify which
storage operation held the owner. The old diagnostic classifier also
missed the short single-table error body.

Run `test_hosted_dag_source_rejects_stale_activation_fences` in
`test_graph.py`. With the test fixture from f9a43ac8cf and the same
c05aa09e80 binary, both Raft and QuePaxa returned 503 instead of 201.
The proxy rejects the first `dag_bound_domains` read for the child
after the cycle. Require one public POST, matching read controls and
catalog fences, a successful owner reply, and a committed batch. Keep
the earlier checks for an unknown activation, a stale acquire and a cycle.

### Resolving a decision during DAG installation

On c05aa09e80 the extended fresh-process suite passed 77 of 79
cases, including all 16 common adapter cases. Two Raft runs failed.
One saw the binding refusal above. In the other, the preexisting-cycle
test waited 120 seconds for a terminal status. The retained tail had
30,984 apply deferrals at one position (7). The other participant kept
advancing from 364 through 1185.

With `ANTFLY_BENCH_WRITE_STALL_TRACE=1` one rerun passed and the next
stalled. On the second run the durable coordinator was committed.
Delivery of the outstanding resolution timed out at position 8.
Historical owner acquisition for that same position repeatedly reported
`StorageBusy` while opening uncovered graph indexes. The diagnostic recorded
no owner, concurrent reservation or contended owner mutex.
The proposal had already been accepted. Waiting for the new DAG at
resolution can block the very intent drain needed for certification.

The forced control used the c05aa09e80 server and ebcb41556b test.
Hold recovery on the remote participant, issue one cross-range proposal,
observe `committed_pending`, declare the graph and release recovery.
The old server missed the same 120-second deadline. The release test
also requires proof the fault fired, a single logical commit that retires
and both rows at or above the returned revision. The restart variant
preserves the preexisting unconstrained graph and checks traversal in
both directions even after the new DAG correctly rejects the cycle.

### Sources and viewer checks

On c05aa09e80 the same debug server passed all twelve native Sources
tests with four stream subtests and two transcript subtests. Run
`scripts/ci/check_source_native.py --no-build --binary "$ANTFLY_BIN"`
with `ANTFLY_SOURCES_KNOWLEDGE_SCALE=6`. All eight cases required by
the release script executed. These include contribution ACLs, private and
shared reopening, scoped text reads, external vector search and rejection
after removal of a recipe receipt.

On a0f382403f a separate Go run passed 32 top-level provider, federation,
cancellation and reader checks. The catalog pagination test skipped
without `GREPAF_TEST_BINARY`. All of these checks use synthetic data.
Live provider consent and search remain separate deployment checks.

### Reader dispatch controls

On c05aa09e80, a stripped Fast server with local inference disabled
completed 4,527 materialized reads, 1,476 forced scans and 1,200
`full_index` replacements on the skewed #2164 fixture. All 6,003 reads
matched their expected totals, hourly bins and version checks. The run
missed 1,117 of 7,120 scheduled slots. A concurrent Zig compiler also
disqualified the timing run. Do not use it as a latency baseline.

Only 31 issued reads took over 100 ms. Client dispatch delay on the
ordinary path reached 95.64 ms at p99. To isolate client timing, run
two threads per wait primitive against the same 100 ms monotonic
schedule on the benchmark host. Issue no database calls. Record slots
at actual wake, including the same directory stat as the reader, and
do not catch up after a late wake.

| Timer-only trial on Apple Silicon | Scheduled per primitive | Event misses | Other misses |
| --- | ---: | ---: | --- |
| First | 400 | 92 | 93 with sleep, 91 with select, 0 with kqueue |
| Repeated with a socket registered | 560 | 103 | 0 with DefaultSelector, 0 with kqueue |

In the second trial, p99 wake delay was 145.8 ms for `Event.wait`
and 2.182 ms for `DefaultSelector`. On a second Mac with Python 3.13,
both methods reached all 1,200 slots in a four-thread timer-only
control. This establishes a source of missed dispatches on the benchmark
host. It does not attribute server wait time to the timer. Retain the
client clocks, late dispatches and compiler exclusions in the verdict.

## Verification after #2316

[PR #2316](https://github.com/antflydb/antfly/pull/2316) merged at
9acfc08b1a with the same tree as 24095f12c9. The new test clock shadowed
the Zig function `repin` and blocked compilation. fb1d71d17a renamed the
local variable to `repin_elapsed` in the merge included in 7c57786b03. Keep 977aae4178 as the
pre-change control for the comparison that started before the merge.
These results describe the mainline controls and the original #2324
fixture. The stacked branch must qualify its own combined tree after
[#2300](https://github.com/antflydb/antfly/pull/2300) incorporates #2316.
The optimized instrumentation build 07529a784b predates the pacing and
Lite fixes. Run a separate series on their final tree. A build on which
an injected failure never reaches the intended event cannot prove recovery.

### Optimized native main comparison

The skewed 120,000-row fixture ran on a 14-core host with Zig 0.17.0.
The control was 7c57786b03. The private integration tree 94f42dbef5
(commit 0aecf3228d) included the admission changes, corrected hourly
sentinel, forced Lite maintenance publication and deadline accounting on
the same baseline. It predates the SQL admission changes. Neither binary
contains local inference or terminal tracing. From a clean checkout of
the candidate with its own caches, use a separate clean checkout of main.

```sh
ulimit -Sn 2048
python3 -Bu scripts/ci/zig-statement-compare.py "$main" "$output" \
  --native-main --layout skewed --size release --reader-period-ms 100 --release-series
```

Each run confirmed all 1,200 alternating 24- and 120-row replacements
across 16 shards. Four shards held data. Three paced readers requested
materialized hourly histograms. One requested exact scans. Both final
sentinels passed for every run. Every issued request passed the version
and bucket checks. No host activity excluded a trial. Times below are
p99 milliseconds. Missed dispatch slots did not issue a request and
are counted separately.

| Trial | Successful reads | Missed slots | Acquire | Materialized | Exact | Full index |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Main 1 | 7,786 | 2 | 56.64 | 78.86 | 106.32 | 326.79 |
| Candidate 1 | 7,620 | 4 | 58.14 | 78.58 | 99.79 | 324.90 |
| Candidate 2 | 7,667 | 1 | 50.32 | 76.12 | 95.83 | 305.20 |
| Main 2 | 7,586 | 2 | 58.53 | 73.27 | 94.89 | 306.12 |
| Candidate 3 | 7,600 | 4 | 48.21 | 71.10 | 97.03 | 297.88 |
| Main 3 | 7,692 | 0 | 53.73 | 74.42 | 98.75 | 304.87 |

The candidate passed all four release thresholds three times in a row.
The median trial improved acquisition by 6.32 ms, exact execution by
1.72 ms and confirmed writes by 0.92 ms. Materialized p99 increased by
1.70 ms. The measured rate of about 40 correct reads per second on both
arms reflects the offered rate. Peak sampled aggregate RSS was 2,265,552
KiB for the candidate and 2,311,600 KiB for main. Peak disk was 872,860
and 865,796 KiB respectively. These samples do not prove reclamation.

**Sustained latency remains open.** Pooling the first and last 200 writes
of each trial per arm, median confirmed latency rose from 136.77 to
158.18 ms on the candidate and 138.87 to 163.32 ms on main. Candidate
writes above 250 ms rose from 13 to 36 per 600. Main rose from 8 to 44.
The longest observed commit was 504 ms on the candidate and 472 ms on
main. For candidate admissions over 20 ms, alignment backoff accounted
for 54.5% of cumulative materialized admission time and 52.6% for exact
reads. Separate index and maintenance work from alignment in a traced
control before assigning a cause. Repeat the balanced layout, unpaced
throughput, read-only, drain and slow-reader controls on the final tree.
The manifest SHA-256 is
`db036eeaed810478eb9f43337ff2963ad698a6aadfbf7ecbe307659515e8a9ed`.

### Hourly sentinel and the six rejected trials

`series180a` used `--native-main --release-series --size release
--reader-period-ms 100` on Stinkbug. The pre-merge baseline was
977aae4178 and the instrumentation build was 07529a784b. The first pair
had no host exclusions. The last four trials overlapped another compiler.
Each trial confirmed 1,200 replacements. All 44,488 measured reads and
both quiet histograms in each trial passed. All six then returned HTTP 400
on submission of batch 1,201. None qualifies.

The reader report loop used `name` as its timing variable. Its last
value, `release`, replaced the table name captured by the write closure.
The 960-row, four-shard control on the same 07529a784b executable recorded
20 successful replacements on `hourly_activation` followed by a one-row
POST to `/tables/release/batch`. The fix binds a single submitter when
the table opens. With that change alone, the same control sent the final
row to `/tables/hourly_activation/batch` and both new histograms passed.
Compilation overlapped the latter run. This verifies routing only.

Use the small comparison fixture with the production clock reduction and
run `test_comparison_sentinel_uses_original_table_and_index_barrier` for
both acknowledgment levels. The seed and final row must always use
`full_index`. Keep the terminal event probe on the separate trace-enabled
build. It observes no events on a timing binary built with
`-Dstatement-terminal-trace=false`.

### Reader admission while the limiting shard is idle

Between the early and late trials in `pair165a`, normal readers that
started in one 3 ms interval sometimes finished admission far apart.
For each group of four readers dispatched during the same 24-row
replacement, compare the slowest and fastest admission. The p99
differences for main, candidate, candidate and main were 38.35, 51.53,
52.03 and 38.01 ms. The original samples did not separate waiting for an
applied position from waiting out the retry interval. Measure the requested
delay, actual elapsed time, overrun, registration, park, release and
unconditional delay on the same request. A request interrupted by a
notification can spend less than the delay it initially requested.

The ranked test on cd7c2f9da3 failed exactly this assertion. The case wakes the waiter at 750 µs of a 1 ms interval
without advancing row visibility. The original logic scheduled a fresh
2 ms wait. b5bb785188 charges the first wake and reader acquisition
against the original interval. 2811a699b4 also exercises a 100 µs repin,
a 350 µs repin, a subsequent watch on the new cursor and cancellation.
The remaining waits should be 150 µs and zero respectively. 24095f12c9
uses nanoseconds on the native clock as well. Verify time under the
controlled clock separately from program latency under concurrent load.

### Lite export after deferred reclamation

The deferred reclamation tests on 0c9d1a44b3 failed in three ways. A
regionless reader saw `FileBusy`, a mapped reader observed revision 10
after 11 had synced, and an uncertain hint update produced the wrong
outcome. With 20bc0cdaf2 included, cd7c2f9da3 passed all three test
groups (35, 1 and 10 cases) with zero skips or leaks.

On b876050596 two full Lite runs passed all 597 source checks and both
restart probes. One of those logged a background catalog timeout. Two
more runs lost one check each. The first failure exhausted a short
test-only sync deadline. 146e1e382b tracks one submitted native job
to completion and joins the worker before cleaning up its tables. The
second failed on media search after all six native jobs completed. The
retained reader reported `FileBusy` opening the image. The persisted
checkpoint was ahead of the synced regionless visibility hint. Retrying
a query or reopening the writer first would hide that condition.

The storage regression in 0c9d1a44b3 keeps the writer lease while it
opens the reader. 20bc0cdaf2 advances the folded checkpoint only when
no pending overlay remains, then publishes the synced watermark.
24095f12c9 reconciles an uncertain slot before a subsequent sync can
release the writer. Verify cold and warm reads, a missed slot write,
a failed visibility update followed by a second failure during handoff,
and a bounded snapshot export followed by a newer committed row.
The old image must still return the original row. Run the full Sources
suite and restart probes after these storage checks pass.

A separate allocator warning during vacuum involved counting references
to pages whose successors had not yet been reserved. All 41 focused
vacuum tests passed after 48b7cfd431. Keep these checks independent of
the publication failure. The restore checks on 6edc9a482b passed all
six targeted cases, 170 ranked cohort checks and one applied-prefix
notification check.

#### Full redo log during maintenance

Two clean-directory runs on 7c57786b03 each passed 596 of 597 Sources
tests and both restart probes. Both failed `TestSourceMediaArtifactIntegration`
with four `FileBusy` events at the retained reader's pin step. One also
reported a catalog routing timeout. Two reduced runs reproduced the
same failure in 40 tests with no routing timeout.

One reduced run sampled the two physical slots and the synced hint every
32 ms. The nearest samples before each failure showed the following
sequence numbers. The samples bracket reader admission rather than
observing the reader's exact instant.

| Attempt | Newest physical slot | Folded through | Synced hint |
| --- | ---: | ---: | ---: |
| 1 | 21104 | 20961 | 20961 |
| 2 | 21516 | 21177 | 21177 |
| 3 | 22319 | 21771 | 21771 |
| 4 | 23542 | 23227 | 23227 |

Force the WAL to one remaining byte immediately before a deferred
ledger reclaim and a deferred fold. A real slot write must publish its
fold boundary and visibility proof even if the caller requested a
deferred commit. A deferred record that actually fits must keep the
previous durable boundary until sync. Exercise mapped and regionless
readers while the writer still holds its lease. A cold export must see
the same committed row without a second write, a close or a query retry.

The one-byte control on 0b89540e29 expected checkpoint 11 but observed
10. After the fix, a local integration of a56ca7d581 onto 7c57786b03
(1701589107) passed all 40 reduced checks and three runs of 597 Sources
checks. Each run used a fresh Lite root with the same grepaf client, then
reopened the root and passed both restart probes. All three complete runs
included media export. None required a client retry to overcome a busy pin.

In the #2300 stack, c4b6e50ac0 still lost the durable frontier of a
single extent (expected 2, found 1) and synced a reset in no-sync mode.
On f7d0664b78 the Lite redo selection passed 99 checks and skipped the
opt-in crash oracle. The separate reclamation selection passed 24.
Reproduce the targeted storage tests with

```sh
cd zig
zig build lite-native-test -Dstrip=true -j1 -Dlocal-inference=false \
  -Dstatement-terminal-trace=true -Dstatement-test-faults=true \
  '-Dtest-filter=lite redo log checkpoint' '-Dtest-filter=lite reclamation' \
  '-Dtest-filter=redo overlay' -Dtest-filter=redo-only \
  '-Dtest-filter=ride-along passes force no sync' \
  '-Dtest-filter=redo differential oracle' \
  '-Dtest-filter=an idle physical fold publishes its slot' \
  '-Dtest-filter=a second writer-mode handle catches up'
zig build lite-native-test -Dstrip=true -j1 -Dlocal-inference=false \
  -Dstatement-terminal-trace=true -Dstatement-test-faults=true \
  '-Dtest-filter=lite redo deferred reclamation' \
  '-Dtest-filter=lite redo log a non-durable reclaim' \
  '-Dtest-filter=lite redo regionless slot-only commit' \
  '-Dtest-filter=lite redo mapped slot-only publication' \
  '-Dtest-filter=lite redo log vacuum captures' \
  '-Dtest-filter=lite redo idle recovery prefers' \
  '-Dtest-filter=lite query snapshot' '-Dtest-filter=lite redo checkpoint reconciliation' \
  '-Dtest-filter=lite redo handoff' '-Dtest-filter=lite redo writer handoff' \
  '-Dtest-filter=lite allocator v4 certificate uncertain' \
  '-Dtest-filter=lite redo stable snapshot' '-Dtest-filter=lite redo no-sync handoff' \
  '-Dtest-filter=lite pipelined lease handoff'
```

Include the differential crash oracle explicitly
with `ANTFLY_LITE_REDO_ORACLE_CRASH=1` before closing the recovery gate.

One full run and the reduced run each logged a background context
catalog timeout. A failing idle probe can consume its entire routing
budget. Starting another discovery with the expired deadline backs off
every worker sharing that round. The controlled clock on 3fa61936f0
shows that a spent hint yields, only the context sweep is paced and
the next attempt acquires routing with a fresh budget. The three focused
checks passed. The log alone cannot identify which read used the budget.

### Delivery and failover controls

The isolated b876050596 server passed the four hourly failover and
restore cases and the four cold merge variants. One of four held-page
merge trials returned HTTP 503 (`distributed_query_unavailable`) on
QuePaxa after replacing the metadata owner. This was the one-page case.
The first data owner had returned a new published floor after an ordinary
write. The second failed the first ranked `at_least` request for that
floor after the merge finalized. Keep the original acknowledgement level
and require one successful operation. A later passing response would not
explain this failure.

The same single-request check failed in one of six further runs of
`test_statement_merge_resumes_after_metadata_owner_loss[one-page-quepaxa]`
with `ANTFLY_TEST_HOLD_MERGE_PAGE=1` and `ANTFLY_STATEMENT_PHASES=1`.
The first attempt failed during pinning. The second recorded
`ConnectionRefused` on a retained RPC during admission, after 9.5 ms of
acquisition and 16.6 ms of client time. The text of the transport error
alone cannot establish the delivery state. Require explicit proof that
no request was sent before changing the admission route.

On both quorum protocols the remote revocation fixture failed to observe
a completed ranked response. It watched the old query path. The new
check uses the physical table identified by the pinned placement and
requires a published page with the expected authorized IDs before
changing the grant. The join check waits for the pinned right-hand page.
After a revoked credential is rejected, no retained read may reach the
owner. Both cases passed on the same server after changing the fixture.
Run `test_remote_document_revocation.py` with a packaged `antfly` binary
and `ANTFLY_E2E_QUEPAXA=1`. A skipped backend cannot qualify delivery.

On 78ba28d9bd ten separate one-page QuePaxa reproductions passed.
The larger public run also passed all 20 checks, including the four
one-page and multi-page merge cases, rollback, recovery, cold quorum
changes, hourly reads, suspended portals and both owner revocations.
Four separate query-builder revocations passed without skips.
The route change applies only when transport proves the request was
refused before dispatch. It preserves the original read floor and
deadline. A lost response cannot authorize replay.

On the #2300 stack a rejected renewal consumes that retained snapshot.
Trying to cancel a join on the revoked handle therefore failed first
with `RetainedReadNotFound`. d4e150a4ea uses separate retained handles
to require both revocation and cancellation. On c4b6e50ac0 the table
and scope groups passed 318 checks, and the retained join and related
groups passed 182. These are separate Debug suites, with no skips or leaks.

On 78ba28d9bd the public schema-change, graph activation, lost reply,
concurrent statement and racing retry scenarios each passed across
standalone, hot standby, Raft and QuePaxa. Standby promotion after a lost
reply, independent acknowledgement tracking and promotion with an
unacknowledged tail also passed. These results span three invocations
of the same binary. Earlier attempts included four startup refusals for
insufficient free disk. Repeat together with enough space before release.

## Earlier public recovery and placement checks

The public suite passed the common receipt cases, the four schema cases
and both predicate-only guards. The cold-quorum search check uses the
same verified `at_least` floor before and after quorum loss. Ordinary
published reads may serve an already certified prefix. On c7f210bfc4
both distributed engines passed activation with disjoint source voters
and stale-fence rejection. See the [race controls](#placement-and-delivery-races)
for the failed and corrected placement checks.

[The preceding regression cases](#main-runs-2127m85-and-2127m86)
require independently versioned vector receipts, one retry owner per
transaction window and graph admission after a lost reply.
[Merged main checks](#main-runs-2127m82-through-2127m84)
cover generated sparse merges after cold restart on both engines,
loss of a Raft receipt, external sibling retention, and a certified empty
dense publication. Still require deterministic join/split replay, the
median handoff, cross-range graph recovery, output-only
edits, public lifecycle checks and final resource qualification. Only a
pre-dispatch rejection or a confirmed abort permits a stateless graph retry.

[Main recovery evidence](#main-run-2127m69)
covers the 12 cold, interrupted, refused-page and lost-receipt cases,
six disjoint QuePaxa cases and Raft coordinator replacement. The
[public simulation reruns](#main-runs-2127m67-and-2127m68)
cover split, restart, leader partition, remote median selection and merge.
The [follow-up runs](#main-run-2127m73)
cover two-table Raft recovery and expose a cold QuePaxa admission failure.
[Retry and cleanup evidence](#main-run-2127m75)
records all 12 range recovery passes, seven QuePaxa coordinator-loss
passes and six disjoint-owner histories. The simulations still emitted
internal errors on that build. [The next run](#main-run-2127m76)
passed all 45 public simulation cases with no internal transition errors.
[The following recovery run](#main-runs-2127m76-to-2127m79)
passed the ten split scenarios and both backends' direct-vector, stale
donor, lost-receipt and cross-table coordinator-loss cases. The remaining
cases on that build included generated sparse projection and DAG rejection.
[Control ownership and replay](#ordered-catalog-and-graph-work)
lists the negative controls to reproduce with the corrected drivers.
The [storage and replay checks](#main-runs-2127m71-and-2127m72)
require a correctly labelled frozen packet and a follower with inference
disabled. Recheck both live delivery and the complete public simulation
target on the same build before release.

## Main runs 2127m93 onward

Use the bounded wrapper in the Zig directory. Each build uses
`-Dstrip=true -j1`. Synthetic public tests use loopback only with
`ANTFLY_E2E_WORKERS=1`. Enable `ANTFLY_E2E_QUEPAXA=1` for distributed
fixtures. Retain the server revision independently of the test checkout
when a new regression runs on a prior binary.

* 850ede6a1e passed 26 public checks in one run. They comprise four
  scenarios across four backends, two independent single-primary cases,
  four distributed DAG activation or removal cases and four split cases.
  In particular, a complete set of delivery acknowledgements now permits
  a retired metadata decision to drain without a local ordinal. The
  statement, owner recovery and ABI runs passed.
* Two controls then failed on that server. In `test_replication_recovery.py`,
  `test_windowed_batch_replays_through_nonvoter_after_cold_quorums` issued
  a valid key but received 400 on the first use. In
  `test_replication_conformance.py`, `test_identified_insert_replays_after_schema_change`
  received 400 instead of the original 201 after changing type enforcement.
* 7ccb774cf2 passed 309 statement-admission checks and 15 statement-apply
  checks with no skipped or leaking tests. Unknown forwarded 409 responses
  produced `UnexpectedHttpStatus` instead of an unknown submission outcome.
  The data-runtime and Raft selections also failed test inventory checks.
  Do not count successful compilation as proof those tests executed.

* fef7dedcbf passed the four forwarding-outcome checks, two Raft
  selections (six and two tests) and the runtime compile check. Its
  standalone handoff target linked the same file through two modules.
  766adecb2a isolated the request envelope. The cold handoff target,
  27 owner checks, 15 apply checks, 11 runtime adapter checks and the
  server build passed on that revision.

* 766adecb2a passed bounded replay after losing both quorums, standalone
  replay after a schema change and recovery of two independent standby
  acknowledgements. The extended fixtures from a4ede1b9c6 exposed
  `graph_constraint_not_ready` on both distributed engines for the
  cross-table read guard and the empty batch after graph activation.
* a4ede1b9c6 passed the runtime compile check, 15 apply tests, 11 adapter
  tests, 309 admission tests, eight Raft checks and the QuePaxa graph
  admission case. The guarded write on
  QuePaxa then failed during PREPARE with `UnsupportedTimelineEffect`.
  Both the wire decoder and storage required a row change even when the
  participant held a version predicate. The batch-hook selection against
  the broad API target matched no runnable test. Use
  `antfly-api-execution-budget-test` for that case.

* 766adecb2a with the expanded schema fixture returned HTTP 400 on
  both distributed retries. 68b302ec84 passed all three durable
  schema cases, the bounded retry through the nonvoter and four cases
  each for lost responses, simultaneous retries and split receipts.
  The standalone graph invocation failed its storage headroom check.
  Both distributed guarded transactions returned HTTP 500 at PREPARE.
  A pure read guard has no producer postimage to freeze.
* 68b302ec84 passed 22 metadata checks, 15 ordered apply checks, 5 Raft
  cancellation checks, 69 text checks, 168 query and executor checks
  and 310 admission checks. One of 11 adapter tests failed after a cold
  return. The authoritative fixture defaulted to a zero catalog
  revision. Require the current revision before any sealed replay and
  reject a newer requested revision without advancing the log.

* A windowed retry on the 68b302ec84 server with the expanded schema
  test from 36d8bcebc1 returned 400 after a schema change. The latter
  revision passed 16 apply tests, the runtime compile check, all 11
  adapter tests including cold return, 169 query and executor tests and
  the server build. The build host reached its free disk threshold before
  the separate handoff target started.

* On the 36d8bcebc1 server, the guarded write on Raft failed with HTTP
  500. Re-encoding the predicate-only PREPARE selected a legacy document
  version even though the vote already carried the negotiated version.
  QuePaxa accepted the fresh guard and rejected the stale one during HTTP
  preflight. That response knows the key and versions but has no
  participant. Check a participant ID only for a participant rejection.
* 42f0f09729 passed 30 API execution budget checks, 169 ranked cohort
  checks and 16 statement apply checks. These are component results.
  They do not establish distributed public replay or guard outcomes.

## Main runs 2127m87 through 2127m92

Use the bounded Zig build wrapper on one host with `-Dstrip=true -j1`.
The public workload runs the server built at each recorded revision.
Use `zig/e2e/antfly/test_replication_conformance.py` for the four shared
cases and the identified batch and DAG regression cases in `test_graph.py`
for both distributed adapters. Preserve the separate owner restart and
promotion cases in `test_standalone_identified_batch.py` and
`test_standby_identified_batch.py`.

At 5f3bf89f85 and 4d7a386b84 storage learned to commit the client key
with the ordered effects and expose its history at the applied cut.
The public suite at 93ea44e1c2 and a81fe1dcf1 grew to include conflicting
payloads, lost responses, promotion and competing retries. After merging
upstream b0f31d975d, 81f5db8eea exposed a local producer classification
failure and an early Raft graph recovery rejection. All four graph split
cases timed out at split admission. A metadata-owned terminal decision
could have a complete delivery roster and no native ordinal.

At e732fb63eb the public workload passed 16 of 16 cases across standalone,
promoted hot standby, Raft and QuePaxa. The lost-response subset ran again
after a fixture disk guard. Both separate single-primary cases and four
distributed DAG activation and removal cases passed. On storage with no
public DAG installation support the suite checks the explicit rejection
and continued idempotency. It does not claim a successful schema change
on that adapter. The additional component run passed 306 statement checks,
10 recovery checks, 27 API budget checks and the ABI checks. These results
precede the unified admission changes and the split drain correction.

## Main runs 2127m85 and 2127m86

At 547d2cd8aa a document at position 9 with a vector-only update at
10 failed export because the receipt still described the old output.
The remaining 284 statement checks passed. Verify each output position
independently of the input through another cold reopen. Recheck both
directions under partial replacement, including a change of input after
the acceptance probe, a second writer to the same key and a missing
receiver receipt. The live sparse transfer fixture now splits the donor
primary, dense and sparse writes across three different positions.

The QuePaxa identified increment failed on the first fresh identity
*after* DAG activation. A trace confirmed a plain proposal reached a
graph route. The earlier ordinary replay and conflict both succeeded.
Verify a new identity requests graph reservation without advancing the
prefix. Replaying an accepted identity must still use its original
outcome. Assert the public response, cycle rejection and final counter.

At d841698038 two participant tests failed. Placement redelivery from
upstream retried in a worker before the native window could join and
rediscover. A persistent abort refusal triggered sixteen calls. A commit
refusal lost its classification. Require two attempts for explicit
placement refusals, one for an ambiguous outcome and no lost projection
hints. Preserve scoped restore delivery and cancellation behavior.

## Main runs 2127m82 through 2127m84

Main includes 3445339a1c. At 741319e32e both generated sparse cold
restart cases passed, including the dropped Raft reply. Both graph
authority-loss cases passed. The fresh QuePaxa identified increment returned
HTTP 500 after DAG activation. Both Raft and QuePaxa then passed generated
page refusal, rollback, donor replacement, cold restart and retry. A
locally overloaded Raft fixture timed
out during enrollment, before its lost graph reply case. On Stinkbug
the same candidate passed both scope retirement and both online restore
merge cases, plus all four graph transaction delivery cases.

The 284 storage checks passed. The join/split simulation diverged at
transition 31,158 during exact replay. Five of the six runnable identities
matched. Keep exact replay as a gate. Dense replay returned IndexRebuilding
for a certified empty publication on cold reopen.

At 59c0275ec9 the new external vector regression failed with an outdated
input receipt after a document edit. At d841698038 all 285 checks passed.
This includes a quarantined external index, explicit clearing and refusal
to export without a receipt. All 42 dense replay checks passed, including
the original cold repair and a request whose minimum exceeds the available
publication. These are stripped Debug checks with serial compilation.

## Main run 2127m80

At d76fb8b336 the stripped debug gates passed 281 storage checks,
four LSM pressure cases, 32 writer cases, 71 QuePaxa maintenance cases,
15 stored-apply checks, four placement cases and one Raft maintenance
case. The prepared transaction, participant and registry targets
passed. The disk guard stopped the ladder before the ranked target.

The public simulation passed 44 of 45 cases. The median transfer did
not observe the requested leader. Check the metadata driver turn and
term progression in the rerun. A generated sparse QuePaxa merge
survived restart. Raft rolled back after the surviving seal changed
leaders. The first Raft proxy rejected an absent QuePaxa hash. The
corrected proxy reproduced the rollback against the same server.

The live tests also exposed an unsupported identified graph request,
an unavailable QuePaxa decoder and a Raft graph discovery read failure.
A broadcast join returned all rows but reported zero groups queried.
A recovery selector encountered a Python conflict marker during the
upstream merge. Rerun it from the resolved test tree. No
collection error counts as a product test.

## Main runs 2127m76 to 2127m79

The loopback tests for df97e8d1cf passed all ten cases in
`test_hourly_split.py`, four owner replacement and restore cases in
`test_hourly_failover.py`, and four participant delivery and concurrent
DDL cases in `test_hourly_participant_loss.py`. Three split tests
initially timed out waiting for fault injection. The proxy still looked
for the former top-level fields. The servers had already ordered freeze
at 26 and successor at 27. The corrected proxy matches the tagged
action and verifies injection. Rollback and both overtaking writes
then passed on the same binary in 38, 32 and 34 seconds. Preserve the
timeouts and prove the fault fired.

53d74977a8 includes main through a41203f0dc. The serial stripped run
passed the registry (22), participant (231), ranked (167), owner (70),
mounted (71), statement apply (15), history recovery (9), protected
storage (73), metadata transfer (2), membership (7) and I/O ABI (11)
checks. The placement regression must be selected through the placement
test owner rather than both runtime and placement targets. Storage passed
275 of 277. The remaining controls were graph preparation conflicting with
a pending LSM rotation on the direct test path and cancellation of a
fenced source during rollback.

Public loopback on 53d74977a8 passed both TRUNCATE tests, direct vector
merges, recovery after losing a split receiver receipt, partial rollback,
refusal and retry of a stale generated-vector page, and two-table
coordinator replacement on Raft and QuePaxa. The page fixture changes a
document version while retaining valid vector evidence. It requires both
parents to serve unchanged after rollback, then retries with a fresh donor.

Two negative controls remain on that build.

* Both encrypted generated sparse merges failed before the receiver seal.
  Each donor stopped at the fourth producer obligation. The physical
  projection required an external vector and the certificate required
  authored acceptance. Qualify generated acceptance against the current
  input, producer, output, posting and durable references. Lose the seal,
  restart data and metadata quorums and forbid inference during handoff.
* A cyclic edge after DAG activation returned 503 twice. The registry
  rejection has no ordinary row batch. Propagate the classified vote to
  the matching term and index, advance the durable prefix and require
  HTTP 409 followed by a successful reparenting write. Independently
  exercise grouped-source maintenance, including the empty plan after GC.

## Ordered catalog and graph work

With b2feec4f7f, the authenticated document TRUNCATE fixture returned
DDL PENDING on both engines. Neither job published within 45 seconds.
Raft reported MembershipChangeFenced while forwarding the predecessor
fence. The two scope retirement cases also failed. A job receipt is
evidence of admission only. Poll that job and compare both physical
IDs and their range groups. Require an empty result before writing the
replacement row, then repeat the read after cold majority restart.

On b2d337ceb8, graph activation made no visible progress for 120 seconds.
The owner reported InvalidSourceAdmission on 112 activation attempts.
The native batch validator treated a DAG control as a producer write.
The activation regression must also test an ordered catalog refusal
after the graph source was fenced or the plan was withdrawn. The
subsequent multi-owner graph mutation and decision recovery need their
own proof, independent of activation.

## Main run 2127m76

On df97e8d1cf the ranked, mounted QuePaxa and writer targets passed 167,
71 and 28 cases respectively. Storage passed 273 of 274. A new rollback
case returned IntegrityTopologyCutoverRequired because the rollback deleted
the topology fence before validating the graph retirement intent against it.
2fb40cff95 stages both checks under the actual mounted fence and reopens
admission only after commit. Rerun cancellation, abort with a lost BEGIN,
duplicate delivery, durable seal and late cancellation after remount.

Both engines passed SQL scope retirement, direct-vector cold restart,
generated dense page refusal and retry, mixed dense adoption, typed
sort, first-page admission and grant revalidation. The QuePaxa coordinator
loss test also passed. Both TRUNCATE jobs published fresh identities, read
empty and accepted a replacement before the test asked the two intentionally
stopped voters for a full-cluster topology. Read from the recovered majority
before reopening those voters and checking all replicas. The Raft graph
test passed initial source admission, then timed out on index status.
The apply worker waited for the replay index whose own activation was
queued at position six.

The direct sparse fixture supplies coordinates. It cannot establish that
a generated sparse artifact has a matching producer. Exercise sparse-only
production separately with two different source values, a denied provider
during both restarts, exact per-shard coverage and a changed winning posting
after replacing the source. Reject a dense frame at a sparse destination
and the reverse. Check generation, source digest, published authority
and the reissued receipt on the receiving voter.

The complete public lifecycle, split and merge simulation passed all 45
cases with no skips or leaks. The full log contained zero occurrences of
UnexpectedHttpStatus, no unexpected transition errors and no status=500
entries. The preceding run had 161 unexpected transition errors with a
passing suite. Retain the internal error check even when every external
request eventually succeeds. The signed receipt interruption and
ineligible-page rollback cases each passed on Raft and QuePaxa.
The build stopped before the owner targets at the free space threshold.

## Main run 2127m75

The 45 public-simulation target tests passed, but the complete trace
showed 159 merge and two split steps reporting UnexpectedHttpStatus.
During native merges the simulation also issued ordinary receiver
commands. Raft refused the second driver. During split preparation
ReadUnavailable crossed the transition RPC as an internal error.
c8e0c2bf3a checks driver ownership before the first recovered action
and fails public scenarios on any internal transition 500.

The independent server run completed 54 of 55 cases successfully. Only
DAG activation failed, as detailed above. The 12 range cases comprised
four cold restarts, four interrupted copies, two incompatible-page rollbacks
and two split receivers with lost installation receipts. Both direct and
mixed direct/generated vectors survived rejoin, including sparse inputs.
The generated-page refusal and recopy passed three times on Raft and once
on QuePaxa. The restored table merged online on both engines. Raft also
passed the hourly participant-loss and cross-table coordinator-loss cases.
This is evidence for the earlier build only. Repeat with the final ordinal
rule and with the internal transition error check enabled.

Seven independent QuePaxa runs of the cross-table coordinator-loss
case passed in 19.9 to 34.4 seconds. All six disjoint-owner cases
passed in 393.6 seconds total. Both direct-vector cold restarts passed,
as did the first Raft and QuePaxa generated-vector refusal, crash
and recopy in 113.6 and 74.7 seconds respectively. The two sorted cursor, two authorization and two typed
first-page runs also passed. The encrypted-storage tests used the
storage-only fixture, without an encrypted host volume requirement.

On b2d337ceb8 all 270 storage, 167 ranked and 28 writer cases passed
without skips or leaks. The server linked with `-Dstrip=true -j1` on
Stinkbug. These include a deliberate replay reservation gap followed
by rollback, restart, cleanup, validation and recopy. A slow voter now
uses the ordered coverage generation and reconciles its complete
producer plan after a partial no-op update. The routing test uses the
current catalog for all tables before dispatch. Validate the real
three-voter paths independently. The next candidate must also cover
an index created after a merge that had no consumers and the first
subsequent deletion. This build used the first possible replay
generation for hidden rows. That generation can be taken by the delete.

## Main run 2127m73

On b2feec4f7f, with origin/main at a41203f0dc, 28 writer, 167 ranked
and 43 history and admission checks passed. Four public simulations
covered remote median selection, a metadata leader restart during merge,
a missing receipt across two leadership transfers and forwarding through
a non-owner after merge. Both partitioned split simulations passed,
as did four public HTTP tests for non-host lifecycle, split, merge and
delayed automatic split. The split test required HTTP 201 and four
inserts, then fetched a key from the successor. The ten cases reported
zero failures and zero leaked allocations.

Two live commit-requirement cases, two online restore-and-merge cases,
the QuePaxa incompatible sparse-vector test and the one-table and
two-table Raft coordinator-loss cases passed. The six disjoint QuePaxa
tests passed in 401.86 seconds. The orphaned prepare was aborted and
retired after 58 exact reads. The lost acknowledgment required recovery
of the committed version. These checks are separate from the cold
two-table test below.

- Storage passed 268 of 269 checks. The lagging voter now returned
  `StorageReadTemporarilyUnavailable`. Two independently created dense
  indexes default to distinct coverage generations. Also, the two
  explicit definitions omit the generator declared by the index itself.
  Reuse the leader's index identity in the fixture and verify the entire
  installed catalog converges after one partial no-op refresh.
- The seven-node QuePaxa cross-table test failed at the first stateless
  write with HTTP 503 and `transaction_precommit_aborted` before any
  owner transaction RPC or placement timer. One of six additional runs
  on b06fd1042a failed at the same point. The graph preflight chose a
  cached view using only the first table. A pending second table can
  therefore reject admission before the transaction writer runs.
  Even two serving timelines do not prove a cached graph definition is
  current. Require a deterministic regression on both catalog transports
  and repeat the cold test without retrying its initial write.

The original local cluster sequence executed 40 cases. Of these, 37
passed, including all 12 cold, interrupted, refused-page and lost-receipt
cases from `test_statement_merge.py`. The cold cross-table case above
and two additional cases failed.

- In `test_encrypted_mixed_merge_retries_after_generated_page_refusal`
  Raft follower data-5 returned `InvalidDocIdentity` at entry 60 during
  the second copy. A hidden page could persist a speculative generation.
  After restart its scrub could write an older tombstone. The stripped
  trace identifies the failure and ordered entry. It cannot establish
  which ordinal triggered it.
- In `test_encrypted_mixed_merge_rejoin[quepaxa-atomic]` the signer
  reported `InvalidTimelinePosition` after a close. HTTP reduced this
  to `GroupLeaderUnavailable`. Its inspection then timed out and the
  coordinator started an alternate-parent rollback. The same projection
  at slot 57 took 5.32 seconds on one voter and 0.30 seconds on the other
  two. This timing alone does not establish the source of contention.

An independent two-case `test_distributed_sql_scope_retirement` run
also failed. After 90 seconds the DROP SCHEMA receipt was still pending
on each engine. Raft reported 86 `MembershipChangeFenced` deferrals
and QuePaxa reported 82 `TopologyChanged` deferrals. Retest both DROP
SCHEMA CASCADE and DROP DATABASE WITH (FORCE), including surviving row
access and durable receipts, with the ordinary installed timeline.

## Main runs 2127m71 and 2127m72

Both include upstream through a41203f0dc. Use the stripped, serial
commands from the release checklist.

- On ef88f9c0e9 the two ranked suites passed 22 and 145 tests, including
  the proposal-size bound, recovery with a fresh coordinator and rejection
  after a roster change. The apply test now fails a charge and the final
  stage in separate attempts and verifies the original intent, visibility
  and document before retrying. A receiver lookup required the index
  manager's existing mutable handle for a read under the catalog fence.
- On a5207d1491 all 43 apply, admission and timeline checks passed. The
  storage suite passed 268 of 269 cases. A cold receiver rejected the
  second page's mismatched producer, reopened and cleared both abandoned
  rows. The retry omitted one row and replaced the other. Both old proof
  bodies were gone before the replacement write. The omitted row retained
  the deletion stamp after reopen. A stale artifact or source revision in
  a pinned image rejected transfer without changing ordinary apply errors.
- The seed test reached the ordered envelope check with an unlabelled
  request. Assert explicit rejection before the apply receipt moves.
  Then test the labelled request against both the current and lagging plan.
- The 236 Python checks for comparison accounting, recovery evidence and
  hourly statement validation passed without a server. These validate
  the harness independently of the end-to-end workload.

## Main run 2127m69

On b06fd1042a, both split partition simulations, remote median selection,
three merge recovery cases, all 71 mounted QuePaxa checks and the
transaction history suites passed. A fresh Raft coordinator completed
a cross-table decision and retired it before its predecessor returned.
The single-table participant loss test also passed. Encrypted Raft and
QuePaxa clusters rejected an incompatible generated page and completed
a fresh attempt. Both direct-vector restart and both source-grant cases
passed. All 12 cold, interrupted, rollback and receipt checks passed.
All six disjoint QuePaxa cases passed in 399 seconds. After losing the
submitter and every coordinator voter before decision, the orphan test
observed prepare, abort, seal and retirement on all three voters without
a commit. The lost-acknowledgment case required the committed version.

Three distinct failures require reruns on the corrected candidate.

- The ranked test detected excess proposal storage for a full roster and
  votes. The append plan can bind to the roster in the writer's existing
  observation. The wire command still needs every group and lineage.
- The storage suite passed 267 of 268 cases. Seed capture requires the
  leader's runtime. Suppress its workers, give the follower no runtime
  and require zero inference calls while replaying the accepted vector.
- Both direct-enrichment variants rejected the observer after the first
  timeline mutation. Check the failure paths for both charging and final
  staging, including the original participant state after abort.

A separate QuePaxa sparse run stopped at producer BEGIN during setup.
The log reported temporary storage unavailability without distinguishing
a lost conditional proposal from missing admission evidence. Exercise
both refusal paths while keeping uncertain delivery non-retryable.

## Main runs 2127m67 and 2127m68

- The m66 stripped local server passed all 12 cases in
  `test_statement_merge.py` covering cold quorums, metadata owner loss,
  refusal and interrupted receiver publication across both protocols.
- b8a97f7baf passed seven offline projection and recovery checks, both
  ranked suites (22 and 142), and all four public simulations for non-host
  lifecycle, split, merge and delayed split. The lifecycle test checks
  the projected table, persisted writes and final drop after a pending
  acknowledgment. The new voter regression failed with
  `MissingTimelineClock` before generating a proposal. The owner recovery
  test also needed an explicit optional error type in its assertions.
- 58b9d3cb0f passed 73 storage protection tests, nine committed-owner
  recovery checks and two snapshot transfer checks. The voter fixture
  reached seed validation after separating capture from ordered writes.
  The generic asset rejected the submitted seed. This run passed 267 of
  268 admission cases. Require a supported dense seed, no publication
  during capture, no rejection receipt while the voter plan is behind,
  then identical seeded vectors on leader and follower after refresh.
- The same m68 build passed both ranked suites (22 and 143), six
  public lifecycle and split simulations, remote median selection, three merge
  recovery simulations and two split partition cases. The stripped server passed the sparse
  producer and encrypted generated-page rollback tests on Raft and
  QuePaxa, both direct-vector restart cases, the protected adoption
  restart, and both live source-grant checks. The earlier Raft restarts
  left unpublished segments and a QuePaxa proposal lost its admission
  slot. Repeat these cases after the roster changes.

## Main run 2127m66

On d3f44f3330 the stripped serial ranked suites passed 22 and 142 cases,
the merge storage suite passed 267, and the committed owner suite passed
nine. The non-host merge passed alone and within four recovery simulations,
including the lost receiver reply after leadership and coordinator changes.
Both partitioned split and leadership-replacement simulations passed.

- Encrypted direct-vector restarts, sorted pages, member validation and
  generated-chunk permission checks passed on Raft and QuePaxa.
- Both direct enrichment tests accepted a single-table transformed mutation,
  rejected a malformed partial batch, then returned HTTP 500 on the first
  two-table batch. The coordinator required identical table IDs and lineages
  before BEGIN. Preserve the original table-relative proofs in recovery.
- After forced donor-page refusal, the Raft retry reached the stopped audit
  with an unfinished temporary full-text segment. Keep the offline audit
  strict and distinguish writer recovery from verification.
- The earlier build f6bf024e28 passed both sparse merges, but QuePaxa
  rolled back a second time when a prefix changed during observation.
  The new build distinguishes this error from owner replacement.

## Main runs 2127m62 to 2127m65

Use the commands in [the ladder](../../scripts/ci/zig-statement-ladder.sh).
Run one stripped Zig target at a time with -Dstrip=true -j1.
The encrypted tests use real server processes and independent data roots.

- 6c03f9508a passed 265 merge storage cases, seven sparse reader cases
  and 45 frontier cases. A sparse receipt requires actual terms and
  weights, or a proven removal, under the matching projection identity.
- ad63460b59 passed 266 merge storage cases, the four targeted public
  lifecycle simulations and both partitioned split simulations. A lost
  reply forced a new coordinator and leadership transfers for both
  receiving storage and metadata. The same install receipt and position
  had to survive recovery and donor retirement. The encrypted suite found
  a pre-dispatch catalog deferral becoming HTTP 500 both directly and
  through a forwarded request. A remote unsupported grouping lost its
  HTTP 422 status. One QuePaxa cold merge rolled back after unclassified
  prefix races. Raft default-text publication stalled before revocation.
- f6bf024e28 passed 77 reader tests, eight owner recovery cases, 266 merge
  storage cases and both split simulations. Both encrypted sparse merges
  passed, along with the Raft generated-page refusal, rollback and changed
  donor retry. Both sorted first-page and both typed member cursor cases
  passed using the full reduction window. Three of four targeted lifecycle
  simulations passed. The non-host merge case exhausted 512 simulated turns
  in round 15 with an existing root refresh still active and no outstanding
  HTTP or Raft requests. Keep this failure open despite the prior pass.

## Main runs 2127m59 to 2127m61

- `94c0802a22` passed encrypted direct-vector cold rejoin, mixed
  Raft, progressive refusal on QuePaxa and atomic QuePaxa rejoin.
  Both generated-page refusal tests stalled before exposing the
  injected failure. The donor could have one native artifact left
  without an accepted receipt. Sparse projection closure and restart
  during guarded adoption also timed out. The two scoped sort cases
  encountered an unprovisioned second voter. Masked sort aggregates
  returned 422. These are distinct failures.
- `c30168a50f` passed the two partitioned split cases, both forwarding
  cases, 28 metadata admission tests, 264 storage tests and 163 ranked
  tests. Three of four lifecycle cases passed. After losing an install
  receipt, both leaders moved, a fresh coordinator recovered the same
  decision and the donor retired. The non-host case still hit the
  managed maintenance deadline following a private transition error.
- `a8f342da4a` shares observation and transition error classification,
  checks masked totals and page-local aggregates on the pinned
  population and provisions the scoped grant on both processes.
  Debug builds distinguish preparation, committed postimages and
  certificate retirement without emitting keys or vectors.

## Main run 2127m57

On `3c42f63662`, all four targeted recovery cases passed, including
loss of a merge reply with two leader transfers. Follow up by discarding
the coordinator's volatile state and requiring the original installation
receipt, a rotated receiving leader, decision cleanup and HTTP 201.
Both partitioned split tests failed. One reported canceled teardown I/O
after the scenario completed. The other encountered storage admission
pressure while applying the split. Recheck the public contract and
resource cleanup separately. A passing split on an earlier build
cannot clear either failure.

- Both direct-vector cold restarts passed. Raft mixed generation and
  rollback with retry passed. Both QuePaxa mixed rejoins reached the
  retained inventory check but failed validation of secondary files.
  Require authenticated recovery record validation, with incomplete
  publications still rejected.
- Two QuePaxa fault scenarios waited on a native producer before
  transfer. They did not prove rollback. Generated-source authorization
  passed on Raft but timed out on QuePaxa.
- Both member sort replays and online restore merges and all three
  PDF projection cases passed. The embedded vector suite passed 259
  cases and failed one on initial fence acquisition. Keep the fence
  admission wait bounded and require the first execution to succeed.

## Main run 2127m54

On `b508dbf2ca`, the two partitioned split scenarios passed, along
with 161 ranked, 71 mounted QuePaxa and two encrypted sorted member
replays. The Raft generated-page refusal test observed rollback and a
successful retry. QuePaxa atomic rejoin passed. These are individual
checks, with the following open cases.

- A different QuePaxa rejoin stalled before merge admission. A checkpoint
  advanced while no graph seal was available. Check ordered replay before
  producer activation and retain the graph's original authority.
- Two of 255 statement admission checks failed on control isolation and
  algebraic sparse filtering. Generated text authorization also stalled.
  Source capture never published a checkpoint. The host rejected its
  dependency proposal on the installed timeline.
- The lost receiver reply case failed alone and passed among 12 merge
  cases. The combined run failed registration in a different case before
  the requested restart. Inspect the receiver and metadata leader both
  before and after the transfer, then verify the original acknowledgment.
- Remote merge page buffers leaked even in passing simulations. Two
  160-byte encodings and the 24-byte terminal encoding were outstanding.
  Count allocations after teardown independently of the main test runner.

## Main runs 2127m50 and 2127m53

These are intermediate results on the main branch. Use the targets in
`scripts/ci/zig-statement-ladder.sh` with `-Dstrip=true -j1`. The linked
public document cases use production storage and simulated transport.
The physical metadata tests also cover relational transitions.

- Run 50 on `89b544b5a1` passed the single-range public lifecycle and
  the delayed source restart. The full public suite still failed two
  partitioned split checks and two forwarded queries. After finalization,
  reading each half separately could return stale metadata. Verify both
  halves with one authoritative route snapshot. Preserve an explicit
  pending admission at the source barrier across the metadata RPC.
- The encrypted mixed merge passed on Raft. The two QuePaxa cases stalled
  on artifact drain or timed out. QuePaxa was declining maintenance with
  `TopologyChanged`. Order LEANN records under their mounted owner and
  persist the receipt with graph work, preserving the document revision.
  A separate schema-replay check exposed a projection upgrade reported
  as an unsupported query. Retry only an identified rebuild.
- Both sorted member cursor cases passed on the run 50 binary with the
  corrected fixture. A 202 response can precede publication. Require a
  confirmed write and every replay to serve on the first attempt.
- Run 53 on `49b0cb6208` passed 161 ranked and 45 frontier checks,
  all six sparse incarnation checks and the isolated Raft maintenance
  test. Storage passed 248 of 249 with no leaks. The LEANN fixture wrote
  activated rows without binding a source owner. QuePaxa passed 70 of 71,
  including mounted LEANN admission. Before publication the owner reports
  `MountedOwnerPending`. Test a conflicting published timeline separately
  for `TopologyChanged` and require neither refusal to advance the log.

## Main runs 2127m46 and 2127m47

These checks used stripped serial debug builds on the merged main branch.
Run the component targets with `-Dstrip=true -j1`. Use the matching
binary for public encrypted tests with `ANTFLY_E2E_INDEX_STORAGE_ONLY=1`
and `ANTFLY_E2E_QUEPAXA=1` to include both consensus backends.

- Run 46 found a borrowed document key outliving an iterator refill in
  merge validation. Run 47 on `289e296f56` used the owned key instead.
  It passed 242 of 243 statement checks with no leaks. The remaining
  rollback case attempted to enroll a vector without a primary row.
  Use a real stale document in that case and retain the independent
  orphan refusal test.
- Encrypted direct-vector merge and cold restart passed on Raft and
  QuePaxa. Online restored document merges passed on both. Mixed
  direct and generated tests failed on the initial LEANN query with
  HTTP 422 before any handoff. A diagnostic run excluding that query
  saw HTTP 400 on the local posting check. Neither counts as evidence
  of successful generated-vector transfer. Sorted member pagination
  also returned 503 on both backends.
- The simulator passed 26 production replay cases including the previous
  frame 4586 failure, delayed split, restart during split, the non-host
  split and seven storage lineage cases. Non-host public lifecycle
  reached the single-shard profile assertion with a spurious merged
  flag. Preserve the assertion. Repeat after fixing metadata and after
  tightening the absence checks to require HTTP 404.

## Main runs 2127m41 through 2127m45

All builds used `-Dstrip=true -j1` serially. The application fixtures use
the corresponding debug binary and synthetic local clusters.

- `a5471a826f` passed all 19 public query, pagination, handoff and
  histogram checks. Seven of eight additional document recovery cases
  passed. The online restored Raft merge returned 503 on an unsent owner
  request. Retain ambiguous-delivery failures and recheck the operation
  after classifying only confirmed, unsent admission refusals. Four
  encrypted restart cases, six backup checks and the encrypted APFS Raft
  majority merge passed. Both direct-vector tests crashed on ranged files.
- `95b6d6681d` passed ten component groups. Public lifecycle, restart,
  delayed split and exact replay stayed open. The first divergent reply
  after 4,585 identical frames returned a metadata routing deadline error.
  Repeat with the same replay choices and no wall-clock conversions in
  executor-scoped reads, including response encoding.
- `718b4ee0bc` passed the two filtered `statement-admission-test` cases
  for encrypted retained files and idle dense replacement. With
  `ANTFLY_E2E_INDEX_STORAGE_ONLY=1` the Raft and QuePaxa cases of
  `test_encrypted_direct_merge.py` reached a deterministic merge rollback.
  They remain negative controls for donor vector support.
- `ef3d3fbc07` stopped compiling on a duplicate replay prefix, ambiguous
  local names and an invalid carried-segment reference. `42c9385ae9`
  merged main through `a41203f0dc`. On `68aa694b5f`,
  `antfly-statement-frontier-worker-test`, `antfly-api-ranked-cohort-test`
  and `antfly-api-execution-budget-test` passed. The last includes an
  executor-only expiry test at 125 ms. Rerun public simulation and the
  complete recovery matrix before closing any release gate.

## Main run 2127m40

The integration branch merged upstream main at f433cd56dd. On e88c14575d,
the stripped Debug plan, range and frontier worker checks passed. The
ranked test selection audit rejected a consumer test on an implementation
root. Keep that check on the HTTP consumer target. The server build also
rejected a local parent callback that still took a raw deadline. Local
preparation now forwards the same budget as the remote path, including
cancellation and the issuing clock. Run the public and simulated cases
again on the corrected revision.

## Main run 2127m39

The stripped Debug server at 47162a266d passed the 19-case loopback
matrix with both consensus implementations. It covered two sorted first
pages, four retained-page and aggregate cases, two split-receiver cases,
four metadata interruptions during copy, four cold quorum replacements,
two reversible failures and a single-shard hourly control. The previously
intermittent right-donor Raft quorum case also passed three repetitions.
Election rejections remained visible internally. Requiring a one-row
reranker candidate budget then reproduced four retained 422 failures
and four ordinary sorted failures. Count and aggregate the entire filtered
input independently of the coordinator's scoring window.

Eight document merge checks passed. Protected QuePaxa passed the
five-voter merge and two relational controls. Six first-backup checks
used the original server with a revised fixture. Document groups backed
up on the surviving quorum. The relational control rejected the first
attempt, then accepted it after every voter returned. Protected Raft
failed at the first document write. Installation allowed a private split
decoder, then an ordinary transfer barrier hit the sealed command fence.

The ranked, Lake, SQL and schema submission, consensus ticker, restore
staging and frontier checks passed. The worker ran 33 of 34 and simulation
ran 24 of 25. Choice 27145 diverged on replay. Public simulation exposed
a post-DDL write rejection, rebuilding reads, a leaked reply buffer and
a stalled metadata restart. Qualify the fixed paths independently of the
successful loopback run. Keep cold transfer, cancellation, replay and
memory gates open.

## Main run 2127m38

At `a1a49a7c45` the stripped Debug build passed the statement frontier,
ranked cohort, retained and join suites, QuePaxa proof and metadata binding.
The local public server passed sorted first pages (2/2), original retained
capture and reranking (4/4), split-receiver recovery (2/2), metadata owner
loss during copy (4/4), rollback (2/2) and the single-shard hourly case.
Use the test names in `zig/e2e/antfly/test_statement_merge.py` and
`test_distributed_query_finalization.py` with the fixture flags in the ladder.

Cold quorum recovery passed 3/4. A Raft right-donor read immediately after
replacement took 5.72 s in admission, including 2.51 s sleeping and 112
rejected admissions. Several voters logged WAL appends over 2 s. Repeating
that case three times passed twice and exposed a 503 after an acknowledged
NotLeader rejection during fence acquisition. Do not treat a clean rerun
as resolution. Keep the public read immediately after metadata recovery.

Four expanded cases on the same binary reproduced missing retained relation
metrics with one shard and 422 with two. All four public simulation cases
failed. In baseline replay (24/25), choice 11928 had different HTTP headers
for byte-identical 119-byte schema work requests. The catalog grant issuer
and verifier consulted host time during simulation. Check exact replay and
property success independently after the clock and driver changes.

## Main run 2127m34

On `e6d4c34638`, both sorted first-page cases and all four cold
donor-side merge cases passed with the stripped server. Keep recovery
open. The Raft split-child receiver and rollback cases still saw
`InvalidTimelineOwner`. The captured synthetic metadata changed
placement version from 2 to 3 for a watermark change after the signed
handoff. The fix under test defers placement changes across both
source and pending destination ranges until the transition completes.
Two Raft quorum-loss cases also timed out. A removed group discarded
a pending ReadIndex request while its caller kept polling.

The retained rerank checks returned the expected scores and order but
included source fields on an empty projection. Public lifecycle, split
handoff and delayed failover in the deterministic simulator remain open.
The source-leader restart simulation was interrupted after repeated
failed prepares. Count this as unresolved. The binding test invocation
also needs a rerun after correcting an apostrophe in a test filter.

## Main run 2127m32

Tested `0a2af9583e` on Stinkbug with serial stripped Debug builds,
statement fault injection and terminal tracing. The synthetic local
three-voter tests used the same binary, verified by digest. The 240
statement admission tests included eight merge cases. The 256-row case
verified that a failed second page releases the earlier reservation
and that a restart and replay recover all text keys. Both ranked groups
(19 and 129), 44 frontier checks and 50 metadata checks passed.

| Scenario | Outcome |
| --- | --- |
| `test_statement_merge_survives_cold_quorums` | Passed both merge directions on both engines, including a lost acknowledgment. |
| Ineligible copy page | Both engines rolled back. |
| Loss of metadata owner during copy | Three passed. The multi-page Raft case timed out on ranked admission with HTTP 504. |
| Restart before publication | Raft could not reproduce the receiver acknowledgment. QuePaxa recovered the acknowledgment but rejected the new first-key range during a later restart. |
| Typed first page and cross-coordinator cursor | Both passed. With the later explicit published-mode assertion, both returned HTTP 400. |
| Reranking with hidden source fields | All four added cases produced the original order, including both one-shard cases. |
| Public document simulation | 20 of 31 passed. Investigate the CREATE response when committed visibility is pending and complete catalog reconciliation before exercising writes. |

The extended pagination assertions in `81b7905cde` ran against the
earlier binary as negative controls. Qualify the fixes on a fresh build.
A further 73 Python contract and reconciliation tests passed on the
checkout after merging upstream `18e08d307e`.

## Main runs 2127m30 and 2127m31

On main `c34162a6ca` (m30), the stripped serial build passed 44 frontier
checks, 12 worker checks, 239 statement checks, 31 pooled reader checks
and both ranked groups (19 and 128). The local server passed the single
Raft shard hourly case, two sorted-first-page cases and six standalone
checks for retained cursors and failed reranking. The longer replay test
from `b4b0aa7f25` passed on QuePaxa. A Raft continuation returned an
unrequested field after coordinator movement. A remote owner producing
the complete page must receive the final projection and aggregations.

All ten merge scenarios reached the successor on m30. Reads on an older
route repeatedly requested a retired donor. A separate read found five
primary rows and only three indexed rows. The copy had advanced replay
while those keys lay outside the receiver's serving range. Reproduce
with `test_statement_merge.py`, both receiver ordinals and the receipt,
ineligible-page and parked-copy variants in the qualification ladder.

Run m31 (`b4b0aa7f25`) built the production simulation targets after
correcting the test root import. Baseline exact replay failed at scheduler
choice 18,721 (24 passed, one failed). The public document suite passed
20 of 31. Nine write failures reported missing settings authority.
The new displacement test used an invalid metadata incarnation and
failed before performing route validation. The other 128 checks in that
group passed. These results do not establish a production cause.

## Main run 2127m28

The stripped build at `449de37174` passed the frontier, lineage, data,
focused admission, QuePaxa metadata and delivery, retained query, join,
ranked cohort and Lite reclamation groups. Rebuilding a frozen follower
and the parent RPC deadline regression passed. The live cold restart
and rollback suites failed on both engines.

Code review identified three defects on these paths. The owner projection
lost the second parent key when forwarding the decision. The coordinator
required the previous owner count plus one for every publication, including
merges. QuePaxa nominated a merge without the mounted decoder authorization
that its apply routine requires. These hypotheses require a new cold run
through actual publication, followed by a read from each restarted owner.

## Main run 2127m27

At `98b2ddfcc0`, the stripped server, retained snapshot and join suites,
and focused service and admission checks passed. Sorted first-page
queries passed against both three-node backends. The two Raft cold
merge cases reached successor delivery and failed there. The metadata
client treated the receiver as a new split daughter and tried to
verify the donor proof with the receiver key. Both QuePaxa cases
reported an unknown admission outcome before publication. A broad
leader hint alone does not establish whether a mutation was committed.

The metadata fixture also attempted to notify an unowned apply outcome.
The data suite found two different deadline errors at the same parent
admission boundary. Replay qualification stopped at incompatible
simulation and linked-owner types. These are failures of this candidate
and remain open until rerun.

## Main runs 2127m15 through 2127m25

All component builds used `python3 tools/run_bounded_zig_build.py -- build`
from `zig` with `-Dstrip=true -j1`. The numbered runs on Stinkbug
used statement trace and test fault instrumentation. Passing groups apply
only to the named revision.

* `1ab6c4b1cc` passed four rewrite checks and 37 cohort checks.
  Five split and single-range cases passed across Raft and QuePaxa.
  The ranked group still failed a projection guard.
* `60394b56bd` exposed a generation change at revocation.
  `3f234d9a0a` passed all 144 ranked tests, including revocation. An
  owner test still made an outdated queue assertion.
* `1f9c9de412` passed 50 proof, 55 owner, 41 history and 513 recovery
  checks. This includes the repaired native owner fixtures from 2127m12.
* `6835de4b38` passed the frontier group (42 tests), QuePaxa delivery,
  ranked and cohort groups and produced the server binary. The ordered
  merge envelope hit the stack guard, the baseline replay diverged at
  choice 12024 on a 626-byte packet, and the public cluster reported two
  unexpected HTTP statuses and nine setup timeouts. A server binary and
  correct certificates alone do not qualify the range transfer. Recheck
  the complete transfer and crash paths with the linked DataServer.

## Main run 2127m12

The stripped serial build at `9b6affe399` includes upstream
`5f8050c0bc`. It used terminal diagnostics and test fault injection,
with no activation or ordered-apply flag. The twelve component groups
reported 1,058 passes, two failures, no skips and no leaks. This includes
78 Lite, 73 graph, 71 statement and 157 join checks. Both failures were
`MissingStatementBase` on unmarked compiled-owner fixture tables.
The preceding graph failure and stale writer selection did not recur.
The totals count test invocations across groups, including overlap.

## Main runs 2127m6 through 2127m9

These are pre-cutover measurements on the dedicated validation worktree
using serial stripped builds. At `85e56d1806`, the hourly and QuePaxa
proof suites passed 67 and 50 tests respectively. An owner filter matched
no tests and was corrected. At `56ed76942d`, 55 owner, 266 focused,
152 join and 144 ranked checks passed without leaks. Following the merge
of `5f8050c0bc`, the workspace fixture needed a compile fix. At
`5edb82f473` the rerun passed 144 ranked, 153 join and 3 public checks,
including cleanup after an unadmitted join. These results do not qualify
the subsequent removal of the build switches.

## Implementation and qualification evidence

### Main run 2127m5

At `ed454377ab` the 16-shard CREATE tests exhausted persistent
descriptors under an SSH soft limit of 256. The storage admission pool
allowed 127 ordinary slots. The 16 owners each need four writable roots
with two persistent locks per root before transient opens. The identical
binary with a shell limit of 2048 passed all three affected cases (27,
53 and 108), including 1,052 reads during 32 replacements. No timeout,
consensus or admission limit changed in the product.

On Stinkbug at `fef6ff396c` (upstream `5edcd14af2`), fresh stripped
Debug passed 152 retained/query, 21 writer and three public cases. The
server built. The admission group passed 66 cases with one error in the
expired post-commit receipt window. The hosted path returned
`DeadlineExceeded` before dispatch, while the local worker could classify
the same expiration as an unknown decision. Commit `660d647bbf` makes
both use the same deadline check after the decision is known.

The QuePaxa HTTP suite passed 49 cases with one registration failure
after removing the older voter. The same test failed twice on the
candidate and once on unmodified `5edcd14af2` (46 of 47 passed).
The surviving group could no longer enroll a higher decoder. The fix
requires a fresh linearizable read of the existing proof for the exact
membership when the optional upgrade definitely did not apply. Never
lower the floor or retry an ambiguous proposal as a weaker command.

### Main run 2127m1

Merge `4218d9e659` includes `ff15a3270c` from upstream main. This changes
native directory protection, split and merge machinery, owner descriptors,
worker authorization for joins and managed checkpoint recovery. Rebuild
all participants. A successful pre-merge run cannot qualify those changes.
Use this upstream revision as the baseline for the controlled comparison.

The first build exposed two protocol collisions. Retain upstream error
identity 1330 and checkpoint successor log tag 134. The experimental
publication command now uses 146. Use fresh clusters for these checks.

### Main run 2127m2

On Stinkbug, the pre-fix storage test at `5196627697` passed 224 of
226 tests without leaks. Both new negative controls failed as intended.

- A match-all hourly histogram with stored hits disabled saw
  `CatalogGenerationChanged` after declining a stale materialization.
  The row scanner consulted the caller’s hit projection while the fold
  expected full input. Both paths must use the normalized internal page.
- With the aggregation slice fully reserved, the clean index still returned
  an encoded partial. Charge corrected and clean shard work and coordinator
  merging through the last result allocation. A budget decline must still
  pass the live policy check.

Reproduce with `statement-admission-test` and the ladder’s fresh flags.
The private payload session test passed. It requires one reference per
transaction and reads an external vector after releasing both ancestors.

### Main runs 2127m3 and 2127m4

The merged server built at `9a4e9a5c80` on Stinkbug. The frontier, apply,
admission and timeline targets passed 67 cases. All three public authority
checks and the 188 authentication, changefeed and history-control tests
passed. Storage passed 226 of 227 without leaks. The original hidden-hit
and exhausted-budget regressions cleared. A second case requested only
`other` and failed with `UnsupportedQueryRequest` before fallback began.

At `ed454377ab` the same 227 storage tests passed, along with 144 ranked
tests, without skips or leaks. `48c5a03e25` separates the hit capability
probe from the internal aggregation page on both sides of the wire.
For a stale or incompatible materialization, the regression now requires
a count of three visible documents and exactly two contributions at
13:00 UTC, including the moved document. It also validates all three
pinned rows after the exact fold.

These checks use the ladder's fresh flags. Reproduce the two focused
groups with `statement-admission-test` and `antfly-api-ranked-cohort-test`.
They do not qualify the optimized workload or later edits.

### Main run 2127k4

The stripped Debug build at `2c8729ab89` includes upstream `dc690a91c2`.
It used the ladder's fresh timeline, fault injection and terminal tracing
with one Zig job. The server built and the focused groups passed 2 lineage,
61 data, 574 storage and API, and 142 ranked tests. The 15
focused integration cases passed, including four joins, graph predicates,
three-range feeds after a cold restart, manual splits, restore and a
cold majority on the split middle range of a restored table. Both Raft
and QuePaxa recovered on that last case. This run did not reproduce the
cold Raft rejection from [2127k2](#main-run-2127k2).

The parked control case took 41.53 seconds overall. The paused group
logged three read-index timeouts. The HTTP path reported eight
`MetadataMutationOutcomeUnknown` errors before the test completed.
These are injected-fault observations. The test established progress
on a sibling group. It cannot identify the cause of each ambiguous
reply. The next build must verify exact matching of a concurrently
completed control, the unique actor on a lost BEGIN reply, independent
table filters, password rotation and replacement of a principal during
verification. An unproved outcome must remain unresolved.

The medium stage completed 761 reads across 32 replacements on a
12,000-row dataset with 16 shards and four readers. The PREPARE crash test performed
60 checks while a decision was unresolved, then observed abort and
retirement. The COMMIT and seal crash cases passed. The host was also
compiling unrelated code. These are functional results only.

The second selection completed 90 more integration cases with zero
failures. It includes rollback after writes overtook the split copy with
and without an election, lost successor and split acknowledgments, and
participant loss during resolution. In total, 105 cases passed. This
excludes the recovery-only binary and does not qualify the next merge.

The proposal change in `9ab25228d0` follows the
[write protocol](statement-visibility.md#write-protocol). It bounds
additional idle coverage to the low logical suffix of the current
decision. The comparison must report both accepted closes and statement
reacquisition. Test the original and balanced distributions independently
and keep an unmodified main control.

### Main run 2127k2

The stripped debug build at `67148adeaf` includes upstream `febf5f8972`.
The server built and the data target passed 59 checks. The component
suite failed both pinned text aggregation tests on a count-only phrase
query with `UnsupportedQueryRequest`, once on Lite and once on LSM.
Run the filtered component tests with their original stack limit.

Of 15 local integration cases, 13 passed. These include graph traversal,
four joins, three-range feed replay after restarting cold voters, restore
and manual splits for both protocols and the restored middle-range split
on QuePaxa. Two cases failed.

- In the restored Raft table, the cold voters rejected the predecessor
  at term 1, index 14 against the installed successor at term 1, index 21.
  The current projection, ordered entry, retained transition chain and
  mounted receipt now determine coverage. The follow-up checks a cold
  receiver, incompatible term or bounds, a malformed parent digest and
  a native head past the raw projection. An uncertain original result
  stays uncertain.
- A sibling wrote a batch and read it under ReadIndex during the
  ten-second ordered control pause. The paused enrollment returned
  five retryable 409s before a timeout. The trace does not distinguish
  the causes of those responses. The next run records the initial and
  reconciled status separately, the failed step and POST durations.
  No deadline or retry budget changed.

The next build also exercises the count-only path, explicit expectations
for injected errors, progress after driver contention, paired route and
history admission, and page-local timestamp buckets. None of the local
successes qualifies tail latency. The earlier diagnostic build at
`165a2acb1e` completed 4,841 ordinary materialized histograms using
77,456 shard readers and zero primary scans. In 352 results the temporal
path corrected 11,282 pending keys across 455 shard readers. Execution
p99 was 3.98 ms and admission p99 was 124.88 ms. All 4,878 alignment
repins were due to disjoint visibility intervals. The 4,005 requests
without a repin had admission p99 of 18.03 ms. Repeat on an uncontended
host before attributing a change to coordination or storage.

### Main runs 2127k and 2127k1

Both include upstream `febf5f8972`. The first build caught a shadowed
timer and an invalid digest finalization call. The second uses
`95f1c0849a` with those fixes. Run the Debug server and component checks
with the flags from 2122. Keep the normal process stack limit. Require
the mounted split and restore controls on real voters as well as the
decoder enrollment and quorum recovery cases. See the
[mounted split rules](statement-visibility.md#quepaxa-split-authority).

Measure the shared close wait separately from query execution. Each
eligible owner in a wave can try once more when its own applied prefix
has been published. The owners share up to 5 ms of waiting after the
first pass. Revalidate the placement and prefix on every turn. A
replacement owner or an unrelated wake must not authorize a proposal.
Use the full skewed and balanced fixtures before attributing a latency
change to this scheduling policy.

At the ordinary stack limit the ordered envelope test that crashed on
2127j passed. Both data executables passed all 57 cases in total. The
mounted QuePaxa executable passed 62 cases. Two additional metadata
fixtures used a repeated binary 7 for the cluster incarnation and
failed during cutover. Recheck with canonical hexadecimal identities
in `5044f53073` and `2756f5811f`.

The 24 combinations of authentication on or off, explicit, implicit or
absent text index and initial query shape returned 200. Twelve profiled
checks and five graph and join cases also passed. Standalone controls,
parked apply, both cold clusters, both manual splits and Raft restore
passed. The QuePaxa restore failed before the first read with
`InvalidTimelineOwner`. The combined restore, middle split and cold
majority case reproduced this on QuePaxa. Raft got past the split and
then failed to start the cold voters with `InvalidTimelinePosition`.
Compare the persisted entry position with the installed route and verify
the matching native receipt before concluding that a replay is redundant.

Both medium runs used Debug with 12,000 rows, 16 shards, 100 replacements,
a 5 ms control tick and four readers at 100 ms intervals. Both overlapped
other Antfly and Zig processes. Both retired 103 decisions and drained.
Run A recorded 2,044 good reads and one HTTP 504 after 5,402 ms. The
critical lane measured 5,254 ms validating and under 1 ms of CPU.
Four other groups recorded about 5.25 s in WAL append at the same time.
The records establish overlap. They cannot isolate filesystem delay,
worker scheduling or diagnostic output. Run B disabled per-phase
diagnostics and completed 868 good reads, missing 16 slots. It lacks
the required retirement handoff trace and fails that evidence check.
Repeat with handoff evidence on an idle host. Exclude both from release
timings.

`6cb8fca46d` schedules runtime status sampling after synchronous native
index coverage on registered timeline writers. One earlier optimized
replacement (batch 1141) spent 265 ms sampling status after 3 ms of
coverage wait. `18cfcd01c5` makes the completed read position the source
of notifications for disjoint intervals and busy closes. Check that a
writer outcome on its own never releases a read, a recovered position
wakes it and a remount invalidates the subscription. Neither change
has a qualified speedup yet.

### Main run 2127j

At `295fd7689b`, with upstream `febf5f8972`, use the Debug flags of
run 2122. The server and 55 data cases passed. The admission component
run stopped at the ordered envelope case. The stripped executable
reproduced a stack fault in isolation at the default 8176 KiB limit
and passed at 49152 KiB. The larger limit was diagnostic only.
`07eea63c14` separates row and control decodes and test frames.
Require the same case on the default stack.

The cold three-voter Raft changefeed passed. Authenticated standalone
terms and primary requests returned 422, including on empty tables.
The capture profile identified a graph callback on a non-graph read.
The unauthenticated control succeeded for terms and failed for plain
pages. Require the same active roster, exact counts, projected IDs and
current row grants on local and routed owners, including a table with
a default full-text index. See `4abe2d11a1` and `3a770ec69d`.

After enrolling QuePaxa roots, cold restart reached the same 422,
backup begin failed with `InvalidBatchRequest`, and a manual split
failed with an ambiguous metadata outcome. The backup fixes in
`4f3ec26091` need an end-to-end run. The split driver submitted
legacy admission on a table protected against legacy range mutations.
Keep this failure open through successor publication and cold recovery.

The 2125longA skewed profile showed disjoint windows on 582 of 616
admissions above 20 ms. Forced exact execution alone was 59.65 ms p99
and materialized execution was 3.98 ms p99. These exclude admission and
delivery. At `0c8729a7dd` the close worker can take one new turn after
a same-mount apply when the final dirty owner was still busy. It waits
at most 5 ms within existing deadlines, after all siblings, then checks
the placement and prefix again. Measure progress waits, time and extra
turns against the earlier build. No improvement has been established.

### Main runs 2127f through 2127i

All three builds include upstream main at `febf5f8972`. The Debug builds
use the flags from run 2122. These are separate checkpoints. Combining
their test counts would overstate coverage on any one revision.

* At `90f3b10e05`, the kernel and error ABI targets passed 281 cases,
  ranked cohort 139, data runtime 55, the component group 554 and
  maintenance 223. The server and grepaf built. The client run passed
  all 13 federation checks. The companion Go suite also passed the
  delivery revocation check. The release-only tests failed to compile an
  assertion that read the scheduler notification flag as a boolean.
  The flag is atomic. Read it with acquire ordering in the test.
* At `c8762822c9`, `statement-admission-test` passed 224 cases without
  skips or leaks. A real LSM owner applied a history policy, rejected
  a conflicting replay and a foreign lineage, and recorded the outcome
  of an invalid namespace. After restart the owner replayed the
  rejection and accepted the next document write. Neither control
  consumed a document timestamp.
* The initial focused HTTP build selected every listener integration
  test at compilation and lacked the dependencies for that partition.
  At `e375a34127`, compile-time selection matches runtime selection.
  The two retained executor tests and the execution-budget target
  passed together.
* The 2127f diagnostic workload reported `capacity_unavailable` and
  some other fixtures refused to start below their 20 GiB disk floor.
  After reclaiming private test artifacts, the indexed 8,192-row
  diagnostic and all six decision-floor variants passed. A medium
  run refused admission again. These runs establish no optimized
  timing result.

The changefeed failure was a separate local reproduction. On a fresh
three-range table at `43478ee731`, seed insertion returned 201 but
enrollment returned 500 three times. The installed group rejected an
unstamped proposal with `MembershipChangeFenced`. The storage test above
does not exercise the replicated envelope. Use the ladder's
`owner-controls`, `owner-controls-raft`, `owner-controls-quepaxa` and
`isolation-control` cases to verify enrollment, a cold page replay,
acknowledgment, removal and unrelated group progress. Require the same
active group roster before and after the restart.

### Main run 2127c

At `43478ee731`, using the Debug flags from 2122, the policy suite passed
68 cases, the data runtime passed 55 and the component suite passed 688.
The QuePaxa metadata target passed 50, the owner target nine and Lite
78. The public catalog NDJSON test passed. The rerun includes both a
cold-load cancellation at a real suspension and cancellation during
a policy scan. These counts apply to the individual build targets.

On the earlier server at `5743f3b809`, 67 of 68 distributed cases
passed on their first attempt. The restart-coalesced case stopped while
requesting an enrollment proof, before the first application write.
The original process returned exit code 1 without a diagnostic, so its
cause remains unconfirmed. A separate test started the metadata service
before the data owner at 5, 100 and 1,000 ms control intervals. In each
case the real CLI returned `FileNotFound` before local registration
and could issue a proof once the matching live identity was advertised.
At `29b88081be` the fixture checks the advertised reporter, physical
root and verifier before its single proof request. All six restart and
visibility cases passed with the revised fixture and the earlier server.

The trace on that earlier server also showed different errors at the two
ends of a synchronous callback. For example, the owner reported
`NotLeader` and the receiving runtime reported
`InvalidRelationalPredicate`. Treat those old receiver labels as
invalid diagnostic evidence. Test the checked dispatch boundary at
`1b84cdc276` and `77a74ec77b` with foreign callbacks and compare
matching owner and handler events by group and local deadline on traced
builds. The fixture retains at most 128 pending comparisons and never
reports the contents of a query.

### Main runs 2126 and 2127

Both runs used the Debug flags from 2122 and included upstream `febf5f8972`.
Counts below refer to executed test cases within each target. Some targets
exercise the same cases through different module boundaries.

| Run | Commit | Result |
| --- | --- | --- |
| 2126 | `140e4af9f5` | All 78 Lite cases passed, including dense delete and reopen. The explicit minimum let the warm workerless text test pass in the component suite. A missing cached inference archive prevented linking several other targets. The QuePaxa proof test used an invalid hexadecimal fixture. |
| 2127 | `5743f3b809` | Rebuilt the missing archive and used a valid proof fixture. All 687 component cases and 50 QuePaxa metadata cases passed. The HTTP timing fixture passed. The standalone data runtime target passed 53 of 54. |

The cold metadata test in 2127 observed seven cancellation probes and
expected six. A probe count cannot identify whether the request reached
the lock. `9a25249a93` advances a test clock or cancels on the first
actual suspension and requires zero requests to the transport.

The next candidate propagates the original clock and cancellation through
policy lookup, including cached, remote and coalesced reads. The storage
cursor uses the same transaction for the catalog revision, table records
and ranges. Only a nonblocking cancellation probe runs during that scan.
A canceled builder must release its projection and let a waiting request
retry with its own budget.

For performance analysis, `c105560343` partitions a missed client target
using paired clocks for preparation, admission, execution, delivery and
client verification. Catalog resolution is inside public binding. The
delivery residual can include scheduling, transport and final policy checks.
It does not establish how much time the server spent on each. The focused
offline harness passed 211 cases, with six cluster cases skipped.

### Main runs 2124 and 2125

Use server `165a2acb1e` with `--release=fast -Dstatement-timeline=fresh
-Dstatement-terminal-trace=false -Dstrip=true -j1` and the comparison
client at `c7842316bb`. These are diagnostic samples. All overlapped
unrelated Zig builds, and the first and last also overlapped other
active servers. The workload checks and drain passed. The host checks
correctly excluded all three timings. They cannot establish an improvement
or regression.

| Run | Rows | Replacements | Correct reads | Missed slots | Acquisition | Materialized | Exact | Indexed commit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2125probe | 12,000 | 100 | 500 | 0 | 70.39 | 84.32 | 87.56 | 174.56 |
| 2125largeA | 120,000 | 100 | 432 | 0 | 52.87 | 69.67 | 94.78 | 153.01 |
| 2125longA | 120,000 | 1,200 | 6,438 | 258 | 120.73 | 178.58 | 269.28 | 524.31 |

Latencies are per-operation p99 in milliseconds. Run from the client's
`zig` directory with `ANTFLY_BIN` pointing to the optimized executable.
Use `medium`, `large` and `release` in order for the three sizes.

```sh
ANTFLY_E2E_STATEFUL_RAFT=1 ANTFLY_E2E_DATA_CONTROL_TICK_MS=5 \
ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation \
ANTFLY_COMPARISON_ARM=fresh ANTFLY_COMPARISON_SIZE=release \
ANTFLY_COMPARISON_LAYOUT=skewed ANTFLY_COMPARISON_READERS=mixed \
ANTFLY_READER_PERIOD_MS=100 ANTFLY_COMPARISON_SYNC=full_index \
ANTFLY_COMPARISON_UNIQUE_DOCUMENTS=0 ANTFLY_HOURLY_ENROLL_LOCAL=1 \
ANTFLY_COMPARISON_DRAIN=1 ANTFLY_COMPARISON_DEBT=1 \
ANTFLY_HOURLY_DIAGNOSTICS=1 ANTFLY_SLOW_OPERATION_MS=0 \
ANTFLY_COMPARISON_REPORT="$PWD/comparison.json" \
python -m pytest -qs e2e/antfly/test_hourly_comparison.py::test_hourly_comparison
```

The long run completed 4,841 materialized reads and 1,597 forced scans.
Of 616 admissions at or above 20 ms, 363 spent at least half their time
waiting for visibility alignment and 89 spent at least half waiting on
capture. Across 31,477 attempted closures, owners accepted 17,284. These
results predate the preserved prefix hint and bounded close retry rounds.
A histogram of successful readings alone omits the 258 missed slots.

The six consecutive groups of 200 writes contained 1, 0, 1, 5, 4 and
46 commits over 250 ms. All 57 matched transaction records. Their mean
wall time was 421 ms with 4.85 ms of coordinator CPU, 200 ms in delivery
and 87.55 ms in routing (84.71 ms in lookup). The worst delivery spent
1,166 ms validating the decision. Other outliers came from participant
apply and index ownership. Aggregate WAL sync time and external CPU
activity both rose late in the run. These samples cannot establish
causation or attribute a shared metric delta to an individual request.

### Main runs 2122 and 2123

These runs include upstream `febf5f8972`. Both used Debug with
`-Dstatement-timeline=fresh -Dstatement-test-faults=true -Dstatement-terminal-trace=true -Dstrip=true -j1`.

- `1e7b012de6` (2122) built the server and kernel. The local distributed
  test reports contain 72 cases with zero skips, errors or failures.
  Coverage included split handoff, injected lost acknowledgements,
  owner changes, joins and hourly reads. The component logs contain
  994 passes, three failures and zero reported leaks. The metadata proof
  target also failed to compile after the upstream restore API changed.
- `a5175c3616` (2123) ran the affected targets, Raft and grepaf.
  734 cases passed with zero reported leaks. The 49 proof checks ran
  again, QuePaxa transferred shard work, and Lite reopened a dense
  deletion gap. The workerless Lite text case admitted a query after
  the identity fix, then failed when the warm published generation was
  1 and the test required 2. `4c6aeeefbe` requests an explicit minimum
  for that phase. It still requires a rerun. Earlier data, owner and
  maintenance results cannot substitute for a full candidate pass.
- The installed grepaf from 2123 passed 13 federation tests plus six
  Sources client checks. A separate loop against the 2122 server failed
  on its fourth transcript case with `ExtractionReprocessRequired` after
  one transcription. The preset left the resource version unbound.
  With `df16814b3b` the test checks both concurrent creation and late
  publication of a passage consumer. Twenty pairs passed with one
  transcription per recording. A separate loop also passed without the
  binding, so timing alone does not establish causation. The new
  storage regression forces receipt replay with and without a version.
  The tenant SDK and two restart checks passed against the 2122 server.

These are local correctness observations. Optimized timing, cross-account
provider tests and production rollout remain separate gates.

### Main run 2120

`425447043b` used Debug with `-Dstrip=true -j1 -Dstatement-timeline=fresh`,
test faults and terminal tracing. The server and grepaf built. The
owner, component, data, Raft, Lite and maintenance binaries reported
983 passed, six failed and one leak in a failing test. Two cached grepaf
unit executables were missing. Separately the local client checks passed
13 grepaf and six Sources cases including scoped delivery. Those checks
do not certify the missing unit executables or production access.

| Failing check | What to verify again |
| --- | --- |
| Owner descriptor admission | Use the canonical timeline identity. Sample the current root. |
| Full-index transaction at an older prefix | Stop at the confirmed prefix without losing the published reader. |
| Collection before the first repair checkpoint | Preserve the new repair root. Release every allocated path after interruption. |
| Overlapping Lite pins | Count file growth once across page reuse and replacement. |
| Immediate dense query after a synchronous write | Both isolated reruns returned `IndexRebuilding`. Check the physical root, durable cursor, queued publication, a missed lock, a delete and cold reopen. |
| Hidden restore without a producer | The isolated page failed with `CommitVisibilityNotSatisfied`. Keep incomplete vector coverage outstanding until sealing. |

The tagged hourly case and pending-delta case passed. The 12,000-row
medium diagnostic made 100 replacements, retired 103 decisions, and
checked 2,021 reads (1,744 entirely materialized and 277 forced scans).
It missed 987 scheduled starts. Concurrent compiler load, tracing and
Debug prevent using these times as release measurements. The successful
reads establish neither a latency improvement nor sustained capacity.

Lost-reply cases returned 503 twice, a separate boot returned 426, and
one split did not expose the fourth range within the test budget.
A successful isolated retry does not resolve these failures. The blocked
row apply case also missed the final trace after filling the recorder.
Recheck each on the merged build using the same fault points.

### Main checks through run 2118

- [x] Merged upstream main through `2070d57fa3` locally. The
  `2118` build passed 45 data-runtime and eight Raft checks,
  13 grepaf cases and six targeted Sources tests. Three storage and
  owner failures require reruns. See the [test records](#implementation-and-qualification-evidence).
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
- [x] Earlier [component and integration evidence](#prior-main-checkpoints)
  covers native repository recovery, both consensus drivers and simulated
  provider revocation. Repeat on the release candidate before rollout.
- [ ] Reproduce [Run 2063](#implementation-and-qualification-evidence)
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

- After the upstream merge through `2070d57fa3`, run 2119 failed to
  compile at `3da50bbe51`. A repair fixture reused a local name and the
  native layout check rejected an anonymous DAG publication type.
  `08f5413d25` names both inline batch types and the replacement intent.
  Run 2120 starts from `425447043b`. It includes delivered temporal
  coverage, per-owner budget declines and the disjoint scan wave.
  The periodic scheduler and eager dispatch changes came later.
- In diagnostic `2118mediumA`, 1,371 of 2,709 accepted close proposals
  had no decision hint. The count includes necessary repairs. It is
  an upper bound on speculative work. A forced scan spent 1,112.5 ms
  submitting a wave lasting 1,113.6 ms, with 13 calls on the submitting
  thread. Load exceeded the host's core count. Use this observation to
  reproduce the scheduling hazard, never to infer a release speedup.
- `1044d5f6fb` limits clock advances after complete local observation.
  `8c663053fd` defers eager work during admission and histogram
  submission. Measure admission latency and accepted proposals on
  the integrated build to establish the effect of these changes.
  `0991139788` reports missing clock pairs, admission consuming at least
  half the client time and residual misses after subtracting the same
  request's admission. Offline verification in `2120attribution` passed
  189 cases with six skipped and 36 live cases excluded.

- Run `2118` exercised all 205 registered case names and reported
  three failures across the storage and owner suites. The Raft checks
  passed 6 and 2 cases. The compiled owner suite passed 8 of 9.
  `2118clients` passed 13 local grepaf and six Sources tests using
  the built grepaf client. The Sources cases included revocation while
  rechecking a viewer and denial during federated delivery.
- At `265a293f58` the compiled remount regression failed 5 of
  12 isolated repetitions. With `ANTFLY_BENCH_WRITE_STALL_TRACE=1`
  it failed 9 of 20. Every traced failure recorded `close_apply`
  contention at index 3 with a concurrent writer. The fixture used a
  single nonblocking delivery for the idle close. `8afba85809` drives
  the same decoded entry through worker admission on a temporary
  refusal. Verify exact term, position and route, reject stale
  deliveries and require the persisted decision after remount.
- Candidate `3da50bbe51` includes the remount change, versioned replay
  at `686f1a0823`, unchanged route renewal at `aecf4a6b38` and
  retained file lock ordering. Run `2119` uses the stripped debug
  build with the fresh timeline, fault injection and tracing. Keep
  it separate from measurements of the optimized binary.
- The `2118` suite at `265a293f58` passed 537 storage cases, with
  two failures and no reported leaks. A workerless index barrier
  missed the earlier text insertion, and an in-flight split returned
  `SchemaInUse` in place of `SplitInProgress`. The data runtime
  groups subsequently passed 5 and 40 cases. Both fixes need a new
  build. The worktree includes upstream `2070d57fa3` via `a0e910f105`.
- In `2118mediumA`, 664 of 1,185 admissions of at least 20 ms
  spent half or more of that time on descriptor reads. Acquisition,
  descriptor reads, capture backoff and alignment backoff had
  independent p99 values of 499, 234, 224 and 155 ms. The busiest
  shard's median scan took 311 ms of wall time and 41 ms of thread
  CPU. The final sample included 3,763 misses during replay mutation.
  Each count describes an internal attempt. Several can occur within
  a single successful request. The run predates routing generation
  reuse (`0498d6a73a`), shared owner leases (`5f04743f1f`) and
  wakeups on completed local owner progress (`2c6f31494b`).
  `2118wake` checked the new counters offline. Measure all three
  changes before assigning a latency improvement to any one of them.
- The stripped debug server at `265a293f58` passed native Sources
  (scale 16), tenant publication and private/shared reopen in
  `2118tenant`. These use a local server and synthetic principals.
  They do not verify the production OAuth grants.
- At the same revision, `2118mediumA` ran 100 indexed replacements
  on 12,000 rows in 16 ranges, three ordinary readers and one exact
  reader at 100 ms. All 2,059 completed reads were correct. Of the
  ordinary reads, 1,778 used the histogram and 85 reported
  `scan_temporal_index_not_ready`. There were 196 forced scans and
  1,801 missed arrivals out of 3,860. All 103 decisions retired.
  One-minute load rose from 38 to 57 on 14 CPUs. Write, ordinary
  and forced-scan p99 were 2,417, 698 and 1,191 ms. Use these figures
  only to reproduce contention. They cannot qualify release latency.
- `c49b10a071` samples the live consumer before pinning the root
  and validates lifecycle, configuration, effect ceiling and progress
  against the pin. The catalog protects the immutable recipe. Replay
  can commit cells concurrently. Only a certified durable prefix and
  a complete journal permit a partial correction. A disappeared
  deletion before-image forces exact execution on the same reader.
  `8f342bb254` prevents replay from discarding a malformed prior
  fact and committing the replacement on top of an orphaned count.

- The Raft and QuePaxa `test_statement_delivery` cases passed in
  runs 2118remoteR and 2118remoteQ on `265a293f58`. In 2118backfillA
  the first population completed, but all 180 queries in the second
  cycle used the pinned exact scan. The aggregate replay counter showed
  8/8 across four shards. Group 7926155223354391450 logged a cancelled
  repair before the first checkpoint and two subsequent `FileNotFound`
  failures during preparation, 31.74 seconds apart. The last trace
  showed one exact shard. Disk headroom exceeded 42 GiB. This is a
  replacement failure even though reads were exact.
- `f6290da117` handles a missing shadow directory after verifying
  that its candidate is inactive. The regression exercises persisted
  building state without a resume cursor. Replay also checks snapshot
  admission deadlines, keeps ordinary progress monotonic and preserves
  deliberate repair resets. `b88313ae02` checks the worker cursor
  before contributing inline graph or vector mutations.
- `e042264c5b` can derive the initial history probe from a matching
  physical descriptor and routing generation. A new authoritative
  observation, frozen proof and route are required for both positive
  and negative results. `3ce2af7cdf` measures the owning catalog session
  and last completed participant of the slowest preflight wave.
  Do not sum nested clocks with the enclosing phase. Raw clocks and
  identity checks are independent of transaction success.
- Run 2118clock4 checked nested clock filtering, paired client and
  server clocks, replacement readiness fields and comparison coverage.
  A repeat that misses an offered stream's p99 rank retains measurements
  for requests issued but loses matched-load comparison eligibility.

- Run 2117 rejected optional unwrapping of resolved storage settings.
  After `a5cfafe9b6`, run 2118 built a stripped Debug server from
  `265a293f58`. Run `2118graphA` passed the replicated
  `test_hourly_ranked_reachable_replacements` workload (23.99 s test
  body). This tests the scoped graph results across owners. The
  coordinator owns the release callback and checks it at delivery.
  The release callback cannot cross the owner transport.
- The next integration tree through `b5d655829c` routes workerless
  projection through the durable journal in order. Inline writes
  require a covered predecessor. Caller replay claims the lane before
  selecting its cursor, stops at the statement cut, and records progress
  only after applying effects. Graph expiration leaves untrusted
  checkpoints to repair. An ordered row lost after commit is checked on
  reopen. The storage boundary checks the batch option layout.
- In Debug run 2110d, 500 full close projections occupied 11.20 s of
  17.13 s of close worker time. `897549a910` retains at most one complete
  table projection and validates authority and revision against a fresh
  compact probe before reuse. No lease, placement or consensus proof
  survives dispatch. `b5d655829c` evicts inactive entries. Run
  2118token2 passed 179 offline harness checks (six skipped and 36 live
  cases excluded). Measure reuse, missed targets and end-to-end tail
  latency on an uncontended optimized build before claiming a speedup.

- The 2116 replicated cluster tests passed owner replacement, restore
  isolation, catalog activation, both `hourly_pinned_ranked_join`
  variants, revocation and displaced delivery. Graph tests remained
  placement dependent. `2116graph26p2` rejected inclusion, exclusion,
  both together, and the same clauses without projection or profiling.
  Plain text and a two-ID filter returned 200 on the same seed. All
  eight failures recorded `blocking_field=derived_release` at pin.
  The local owner saw a borrowed HTTP callback absent from the wire.
  `17a74bc28f` keeps it on the coordinator, with the authorization
  filter and policy version on both owner requests. Repeat from every
  node. Do not infer a production cause from this local reproduction.
- The last embedded component in 2116 passed 154 of 155 checks without
  leaks. Three isolated repeats of the parent-manifest test returned
  `IndexRebuilding`. Background workers are disabled in this fixture.
  `f34040ed18` requires indexed completion on the final write, verifies
  the durable cursor crossed the suffix and retains the pre-reopen
  journal and pinned-reader assertions. This test change needs a rerun.
- In the 2116 backfill trace, 50 manifest estimates consumed 1.58 s
  in total with a maximum of 181 ms. `029b3b579e` estimates the private
  overlay before late writer admission. A refusal can retain the size
  bound until mutation. Debt admission and WAL publication still use
  live backend state. `05494b93d4` separates candidate costs in traces,
  preserves the memory charge during root exchange and closes failed
  bulk writers without releasing a second writer's mode. Measure
  actual effects under matched load.

- Integration through `23f5333abc` introduces a pinned rebuild page
  and an `index_repair` span. The page uses the source transaction for
  postimages and ordinal lookup and the destination transaction for
  the shadow's own accumulated facts. Each slow record splits setup,
  open, snapshot, scan, capacity, apply, checkpoint, catch-up, drain,
  publication and cleanup time. Per-phase intervals are disjoint.
  CPU, WAL and backend wait counters overlap these intervals.
  Repair now attempts primary exclusion after draining workers and
  releases it before successful teardown. Re-run the repair ladder
  before attributing an availability or latency improvement.
- The stripped 2116 suite on `4ee76cda07` stopped in the idle-close
  schedule and exposed two stale test call sites. With two alternating
  clocks and a higher outlier, promoting a logical suffix could discard
  a usable lower assignment. A separate schedule hid the next future
  tick behind a higher previous attempt. `50b08a3cb1` and
  `84bdc4b215` retain bounded scheduling hints. Admission still checks
  the live owner and completed prefix. Hints never certify visibility.
  The standalone schedule model passed after these changes. Repeat
  the Zig suite including follower acknowledgments and the mounted
  handoff. Run 2116rpass25 passed 179 offline harness checks, skipped
  six and deselected 36 live cases.
- Run 2116 on the same stripped Debug server passed the six
  `hourly_decision_floor` cases (live, inline and four restart cuts),
  both grouped and both minimum-revision checks. Five mounted
  fixtures passed, including both single-range variants, Raft,
  QuePaxa and disjoint placements. The 8,192-row, four-shard cases
  completed 40 replacements each with 1,289 indexed, 1,107 plain
  and 840 bounded-scan reads. All decisions retired. The bounded scan
  first returned `capacity_unavailable` below the 16 GiB free-space
  guard and passed on a fresh fixture with 39 GiB free. This is
  correctness evidence under load. Exclude all these runs from p99
  comparisons.
- On 2116, `hourly_statement_versions[backfill-8192-4-0]` failed
  independently of that disk guard. One run timed out in the second
  activation with 42,552,930,304 bytes free. A separate traced run
  stayed on exact fallback for 180 reads in the first activation.
  The 46 repair calls accounted for 65 seconds of cumulative owner
  reconciliation time across four groups. This does not isolate
  the time within a page. Keep both failures open through integrated
  qualification. The medium comparison also timed out on its first
  5,000-row seed under compiler load. It returned no receipt. Repeat
  under controlled conditions without changing the deadline.

- Run 2116 on `4ee76cda07` passed the three independent ordered-worker
  isolation cases. Each holds one of rows, commit and projection for
  ten seconds while a sibling completes an indexed write, a read barrier
  and a histogram. Each also checks recovery without resubmitting the
  parked write. Run the isolation step of `scripts/ci/zig-statement-ladder.sh`
  on a stripped debug build with test faults enabled.
  The one-shard `hourly_statement_versions[indexed-32000-1-80]` case
  passed with local enrollment and no preinstalled timeline. All four
  readers returned exact batches across 80 replacements. Of 851 reads,
  818 were materialized and 33 used a scan while the index caught up.
  Run 2116floorA stopped at the 20 GiB free-space check before any
  decision-floor assertion. Its six cases provide no restart evidence.

- Diagnostic runs 2104cpu23c through 2104cpu23e used optimized
  `6a2410988a` with tracing disabled under compiler load. Seed
  `hourly_config(shards, "distributed_fallback")` in 5,000-row fully
  indexed batches and then alternate ordinary and compound hourly
  queries without writers. These are medians in milliseconds from
  six pairs at 12,000 rows and eight at 120,000. CPU sums shard
  workers and wall time includes admission and response delivery.

  | Rows | Shards | Forced wall | Admission | Execution | Worker CPU |
  | ---: | ---: | ---: | ---: | ---: | ---: |
  | 12,000 | 1 | 152.87 | 2.96 | 124.12 | 34.25 |
  | 12,000 | 16 | 49.49 | 5.13 | 37.44 | 35.59 |
  | 120,000 | 16 | 1967.97 | 4.37 | 1947.75 | 491.88 |

  The skewed 120,000-row ordinary route reported
  `scan_temporal_materialization_declined` and a 24.3 ms median.
  Exclude it from materialized timings. Run 2104cpu23b hit
  `capacity_unavailable` below the storage free-space reserve.
  In separate debug run 2110cpu23a on `6385a2a964` a 6,000-row shard
  used one directory seek over 94 pages. Directory work took 7.8–17.6 ms
  and filtering plus folding took 39.7–76.4 ms. Compare neither those
  samples nor these medians with release p99 targets.

- Run 2116 on `4ee76cda07` completed its data stage in 99 build steps.
  The implementation suite passed four cases and the consumer suite
  passed 39, including protocol compatibility, ordinary ordered history
  with ReadIndex and recovery under capacity pressure. The later routed
  delivery, journal targeting and standalone split commits need a fresh
  build. This debug run under concurrent compiler load is ineligible for
  latency comparisons.

- Run 2114 on `38e28e1eff` failed four of 151 storage tests. The
  retained executable reproduced all four failures in 2114shortRed.
  Two parent split searches raised `IndexRebuilding`. The physical
  left rewrite removed all keys after the document boundary, including
  replay, identity and split state. A live replay cache could mask the
  missing committed tip. The other failures were a cleanup race and an
  allocating number parse under a failing allocator. Run 2115 also found
  an unbound test fixture identifier, repaired in `8b70063aba`.
- Candidate fixes at `60ed6e4927` and `51dd92efb8` preserve internal
  keyspaces in the parent manifest and persist the narrowed range and
  finalizing phase together before pruning. Once sealed, retry
  `finalizeSplit`. A new prepare could otherwise copy a pruned parent
  over the only intact child. Seed the child from the committed journal
  tip. Reservations and index cursor maxima cannot identify that tip.
  These changes require fresh Zig qualification.
- Run 2115pyRed reproduced eight timing validation failures. Run
  2115py2 at `3726578532` passed 159 offline checks, six skipped and
  36 live cases deselected. For the current server require route lookup
  and descriptor timings for every admitted request. The sum of these
  disjoint clocks cannot exceed the enclosing route time, which cannot
  exceed acquisition. Validate before rounding. The rotation captures
  only complete log lines, including isolated reads before writer start.
  The command runs the offline cases in `test_hourly_comparison.py`,
  `test_hourly_statement.py` and `test_hourly_participant_loss.py`.
- At `3b0d63b58a`, 2114py6 passed 150 offline comparisons, six
  skipped, 36 cluster cases deselected. Injected transport failures,
  malformed responses, HTTP 503 and a nested 504 each consumed exactly
  one timed slot. The next call ran, the diagnostic delay was excluded
  and the failure still disqualified the run. Commit `8b2fd51d33`
  also counts unsuccessful route attempts before shard capture.
  Validate its phase counters with the next binary.
- At `88d56af76a`, run 2114auth passed the SDK and Sources suites
  with `GOWORK=off GOMAXPROCS=1 go test -p 1 -count=1 ./...` in each
  module. With only the test overlaid on the old Sources implementation,
  four cases of `TestRankedGrantRevokedDuringViewerRecheck` failed.
  With the fix all five passed three times. Each used one published
  query. A provider continued to allow the file in every case.
  Revoking the enclosing grant during the last provider call blocked
  output or the pending model call. Revocation after generation
  discarded the answer. This tests synthetic policies locally.
- With the pre-change grepaf, `test_published_freshness_required_before_output`
  failed for missing scalar and empty shard evidence in text and JSON.
  The rebuilt client must pass the release script before qualification.
- Run 2114 on `38e28e1eff` passed both Raft suites. Case 20 of 39 in
  data-runtime aborted in the ordered history fixture. Matching the
  stripped crash offsets to the original object identified the routed
  feed proposal and its caller. The fixture left the HTTP server
  uninitialized before checking `raft_directory_transfer`. The fault
  address matched that field's offset. The earlier `StorageBusy` on
  the direct write took a different path. Commit `5890979a0b` uses
  the HTTP host constructor with the network listener disabled.
- Run 2114py5 at `3585b2300b` passed 141 offline comparisons, with
  six skips and 36 cluster cases excluded. The negative controls
  cover seed-only timed reads bracketed by advancing quiet probes and
  198 calls in 200 slots with only 197 on time. A late validation
  cannot turn an earlier delivery into concurrent progress.

- At `f6c9afa76d` run 2114py3 passed 138 offline checks, with six
  skipped and 36 cluster cases excluded. The red control previously
  lost the projection when it completed before the timeout. The report
  now keeps the last 64 positions and follows up to 16 timed-out
  positions through completion, even across workload phases.
- On debug server 2110 (`6385a2a964`), control A completed the plain
  32,000-row and distributed fallback cases. The indexed single-range
  seed returned HTTP 409 with an unknown outcome in A, B and C. No
  batch was resubmitted. In B and C, the second 5,000-row batch stalled
  at log position 15 after projection took 461 and 260 ms respectively.
  Native work took 6,515 and 11,092 ms. Collection took 6,520 and
  11,097 ms. Both had zero measured dispatch delay. In C, about 7.38 s
  elapsed between primary input and footprint staging. This interval
  includes commit participants and does not isolate algebraic work.
  The host had concurrent builds. These are failure traces, not latency
  samples for the optimized comparison.
- The stronger worker isolation checks in `704326d73b` passed on server
  2110 for parked participant commit and projection (2110commitC and
  2110projC). Both observed three sibling full-index writes, ReadIndex
  reads and exact accelerated hourly results during the hold. The
  literal row negative control on that server failed to reach the hold.
  Repeat all three with row dispatch from `76c96f9463` and deferred
  ordered algebraic work from `4d9b5fa5f1`.

- Run 2114py1 on `7d1c91c950` passed 137 offline tests, with six skipped
  and 36 cluster cases excluded. The new negative control failed first
  on `38e28e1eff`. A control arm accepted a generic scan as an ordinary
  accelerated request. All three arms now reject unplanned fallbacks,
  including missing materializations and scan budget exhaustion.
- Run 2113 stopped at duplicate suite ownership in the data-runtime
  inventory after the Raft checks. At `38e28e1eff` run 2114 repeated
  the eight Raft checks successfully. Require each of the repair, graph
  routing and successor preflight checks to execute once.
- Pre-merge controls on `6385a2a964` used the stripped debug server and
  isolated temporary Raft clusters. Run 2110singleA passed single-shard
  backfill of 8,192 documents. Run 2110boundedA passed the 120,000-row
  bounded scan across 16 shards with two out-of-range documents and all
  25 decisions retired. Run 2110coverageA passed four 8,192-row cases on
  four shards. Backfill, indexed, bounded and plain paths retired 2, 42,
  43 and 42 decisions respectively with no pending decisions. These runs
  establish correctness controls only. Repeat on the merged candidate.

- Run 2113 on `9ee49b07c1` includes upstream `2070d57fa3` and
  passed all eight filtered Raft tests. The later inline receipt,
  remount, scan and scheduling changes through `9bfd1e8866` require a
  separate Zig run. A remount can occur after the worker detaches its
  final goal. A later physical sample alone cannot reconstruct a higher
  logical counter at the same tick.
- Run 2113py4 passed 133 offline checks in the hourly comparison,
  statement and participant loss modules. Six were skipped and 36
  cluster cases excluded. The joined OpenAPI and Rust spec checks
  and 14 OpenAPI path and graph error tests passed. At `098ccc52dc`
  the Go SDK and Sources package suites passed with `GOWORK=off
  go test -p 1 -count=1 ./...` in each module. Twelve SDK packages
  and four Sources packages contained tests. These results cover
  the shared public contract independently of live cluster behavior.
- Run 2110d checked 2,506 reads across 100 replacements on 12,000
  rows and 16 shards. All 2,092 materialized and 414 forced results
  matched. Compilation overlapped the run. Among 1,788 acquisitions
  above 20 ms, routing took at least half the time in 1,111. This
  observation motivated separate lookup and descriptor timers.
- Run 2110matrix matched materialized and exact histograms with
  0, 5,000, 10,000 and 12,000 rows. The Raft replacement and lost
  participant cases, disjoint QuePaxa index replacement, grouped
  aggregation and minimum revision probes passed on the debug build.
- Run 2110floorB lost the revision on the fourteenth live replacement
  and 2110liveE on the nineteenth. Run 2110liveD passed all twenty.
  Run 2110floorC passed the four restart cases. Its live response
  completed with a revision sooner than the previous assertion allowed.
  Keep an inline completion case with handoff and observation disabled.
- Run 2112 failed to compile the storage-free QuePaxa claim check for
  the three and five voter configurations. The merged candidate
  specializes the storage-only error branch at compile time.
- [x] Run 2108 on `425ab6d9c2` executed all 123 required component
  checks. Both cohort suites passed, including sparse refresh, tied
  frontiers and cancellation. The QuePaxa mounted suite passed all 52
  tests. Across all suites 488 tests passed, two failed and none leaked.
- [x] Run 2108matrix used materializations on all 16 ranges and
  matched exact scans at 0, 5k, 10k and 12k rows. The skewed fixture
  leaves 12 ranges empty. All four decision-floor checks passed.
- [x] Run 2110 at `87b1841894` passed 462 component checks and three
  owner tests without leaks. This includes the previously failing replica
  restart at replay 2/2. The data target compiled an earlier revision
  and failed. This run does not qualify a single revision.
- [x] Run 2108tenant14 passed all 13 synthetic Sources and tenant tests
  with 16 permission domains, including private and shared restart.
- [x] Run 2112py2 passed 130 offline checks at `148669199b`. Require
  independent host probes and materialization during the writer window.
- Run 2112py2 at `148669199b` passed 130 offline tests. Six were
  skipped and 35 local cluster tests were excluded. The host sampler
  observed a process that started after the baseline during a stalled
  write. Its failure propagates even if foreground work completes.
  The fixture now validates normal fallback reasons and reports four
  operation targets separately from two client workload checks.
- Run 2108tenant14 used the archived stripped 2108 binary with
  `ANTFLY_SOURCES_KNOWLEDGE_SCALE=16` and `--tenant-sdk`. All 13
  top-level tests passed, including tenant publication, recipe revocation,
  permission-filtered retrieval and two process restarts. The first
  attempt failed before the tenant test started because the Go module
  proxy did not resolve. The offline retry used a temporary Go module
  with local SDK and Sources replacements and their existing checksums.
  It ran the unchanged tenant test. This is synthetic, single-owner
  evidence only.
- Run 2110 at `87b1841894` passed 462 component checks plus three
  descriptor admission cases with zero leaks. The temporal replacement
  resumed from 2/2 on the follower. Both empty-range engines, typed
  predicate matching, paired LSM cursor cancellation and the timed
  catalog repair case passed. The earlier data target still needs
  qualification on matching code.

- Run 2110py5 at `c92251dce0` passed 127 offline Python tests with
  six skips and 35 cluster checks excluded. Ruff formatting and lint
  passed. Regressions cover idle and busy neighbors, the fixture's
  own processes, partial worker timings and missing control metrics.
  Attribute the initial admission probe, decision collection, refresh
  and terminal confirmation separately when present. Preserve the
  unclassified residual for older workers.
- Run 2110 began at `6385a2a964`. The data-runtime build rejected an
  overly broad error return from typed temporal filter handling. The
  remaining suites use `87b1841894` with allocation failure narrowed
  to the declared error set. Rerun data separately. This mixed build
  cannot qualify one release candidate.

- Run 2110py2 passed 119 offline comparison and statement checks plus
  six selected participant-loss checks. The posted-response timer
  stops before decoding and validating the proof. The official clock
  still includes those checks. Attempts with no response have a separate
  failure duration. Compare scheduled and issued shares per reader type
  so missed forced scans cannot silently change the mix.
- Run 2109 at `4682a7c107` produced no qualifying server timings.
  Both ranked cohorts passed (15 and 98). Embedded storage passed
  115/116, including empty cuts on both engines and pinned traversal
  during a concurrent replacement. Replica-local temporal replacement
  failed with `IndexArtifactCleanupPending` after removal at replay 2/2.
  The follower persisted the same cleanup reservation as the leader but
  never signaled its worker. A still-running startup pass could consume
  it, masking the missing wake. Drain startup before deletion in the
  regression. Require cleanup to finish without polling admission, a
  fresh write or a restart. The separate worktree cache failure was a
  manifest referencing an absent local query archive. Do not count
  dependent suites that failed to link as executed checks.
- Debug runs 2108matrix, 2108floor and 2108d used server `425ab6d9c2`.
  A cold 16-range table used the maintained histogram and agreed with
  the pinned exact scan at 0, 5000, 10000 and 12000 documents. The four
  live and restarted minimum-revision cases passed. During 100 replacements
  the skewed medium fixture returned 1014 correct reads, including 806
  materialized, one stale-index fallback and 207 forced scans. All
  decisions drained. Concurrent compilers invalidated the timing run.
  Of 4102 close attempts, 1675 were admitted and 1670 encountered
  sufficient coverage. Catalog work used 2.70 s of 4.73 s of cumulative
  close time, including descriptors and projection loading. These
  observations motivate separating costs. They cannot establish a
  throughput or p99 improvement.
- Run 2108 on `425ab6d9c2` used the serial component commands in
  `scripts/ci/zig-statement-ladder.sh`, with terminal tracing, fault hooks,
  fresh tables and stripped Debug artifacts. The Raft and data filters
  passed 8 and 36 tests respectively. The ten-target suite passed
  444 of 446. Both `statement repair folds untouched temporal owners`
  variants failed with `InvalidArgument`. The exact filter compiled
  only numeric field names while the range planner also accepted
  `start` and `end`. Retain this negative control. Separate totals,
  routes and revision checks must pass before using the new plan for
  latency comparisons.
- Run 2107cpu2 on the balanced four-shard Debug fixture returned 335
  correct reads over 20 indexed replacements. Of 253 materialized
  requests, 182 completed on their first outer attempt despite internal
  misses, 65 completed on their first attempt without misses and six
  retried with misses. The other 82 forced a scan. There were 405 owner
  and 636 native fence misses. Report internal misses, outer retries and
  actual queue, capture and alignment time separately. A sampled gate
  is evidence of overlap, not proof of the waiting cause.
- Run 2107tr on the same shape completed 240 reads and retired the
  decisions. Two duplicate retirement paths spent 119 and 129 ms
  inline despite zero occupied worker slots out of 24. The 18 ordinary
  handoffs took at most 0.60 ms. Run 2107hot found one 6,000-row
  shard using 82.4 ms of CPU including 39.6 ms in identity lookup
  and 34.8 ms in filter and fold. These traced Debug observations
  motivate controlled experiments. They do not qualify optimized p99.

- Run 2104quiet used Debug server 2103. Setting only the drain option
  must reserve the health endpoint even with operation tracing disabled.
  Four isolated streams completed 80 correct reads. All 20 replacements
  were confirmed. The second distinct clean maintenance sample arrived
  9.19 seconds after ingestion stopped. This checks the measurement
  path under host load. It cannot establish release latency.
- For 53 historical reports with all three quiet reads, the final
  materialized and exact revisions agreed on every shard. Every range
  with a positive initial row revision advanced. This retrospective
  check supplements the per-request batch and histogram assertions.
  The representative 16-range seed writes 30k, 10k, 20k and 60k rows
  to four ranges. The balanced control seeds all sixteen.

- Before testing the admission change, diagnostic 1920 reported 4,521
  accelerated queries. Of those, 2,651 revisited shards. All 115,453
  reacquisitions came from disjoint logical intervals. The p99 for
  admission was 117.7 ms and for time in alignment backoff it was
  88.09 ms. These are separate distributions. Compare the number of
  skipped captures with actual replacements, end-to-end latency and
  any missed slots. A shorter wait alone does not establish a speedup.
- A 120,000-row exact scan previously forked a pinned read for each
  page of at most 64 document IDs. That is at least 1,875 forks. The
  candidate uses a resettable block scope of the same primary transaction.
  Inspect one slow shard's directory, visibility and loading, filtering
  and folding, and remaining cursor time together. Only completed pages
  contribute to the first three intervals. A failed page stays in the
  remainder. Measure actual scope opens and verify the held values are
  released on success, cancellation and error.

- Baseline code checkpoint `6a2410988a`. Run 2104pacing used the revised
  measurement client on Debug server 2103. Across 20 indexed writes,
  435 reads were correct and replay drained. The exact stream issued
  106 of 124 slots with one in-flight completion after the last write.
  No resource samples were skipped. The isolated serial control ran
  80 reads followed by 20 confirmed writes and drained too. Both were
  loaded harness checks while a separate server build was running.
- The older diagnostic 1920 completed 577 exact requests across 1,509
  scheduled slots. Synchronous resource sampling consumed 5.46 seconds
  of the 150.85-second writer window. Re-run the pre-change binary with
  the same measurement client used for the candidate.

- Performance baseline 2104 uses main candidate `961ee720ce` plus the
  Zig worktree diff (binary patch SHA-256
  `326369430bd4f980c44ebebaa1397f7fe06fdae42fd97f6b14055b500d14405d`).
  Run `zig build antfly --release=fast -Dstatement-terminal-trace=false -Dstatement-timeline=fresh -Dstrip=true -j1`.
  The original 120k fixture puts 30k, 10k, 20k and 60k rows on four
  different ranges. Four successive groups of four readers each contain
  a single populated range. Run 1920 spent about 292 ms on a sampled
  forced scan, with about 292 ms of cumulative worker CPU. A separate
  `--layout balanced` run places 7,500 rows on each range. Keep the
  original layout as the primary comparison. The balanced control changes
  how many shards participate in each transaction as well as scan skew.
  Run 2104py passed 93 offline checks including the partial-commit oracle.
  The two 960-row, four-shard Debug controls against server 2103 gave
  508 correct reads and 40 confirmed indexed replacements in total.
  Both drained. These loaded controls establish correctness only.
- Run 2103 passed 217/226 steps. Grouped hourly counts declined before
  JSON decoding. Both the one- and three-range cases chose a scan.
  Check group coverage before selecting a count layout. The retirement
  test lacked an immutable source and the owner-deadline test lacked
  the linked runtime. Run 2103cli passed 19/19 steps separately.
- Run 2102 passed the Raft and QuePaxa replacement tests with index DDL,
  and both single-range cases. Both profiled minimum-revision tests gave
  HTTP 422. Repeat them after permitting profiles on pinned ranked reads.

- Run 2100 stopped at compile time. Run 2101 passed 203 of 205 steps
  after the fixes. It exercised 66 storage admission tests including
  one bounded full-index drain despite later writes, 85 ranked cohort
  tests and 73 Lite reclamation tests. The external Lake vector reopen
  test failed with `Unsupported` after local cache loss. A protected
  filesystem backed by chunks attempted to use a filesystem link marker.
  Run 2102 uses the same filesystem eligibility check for publication
  and reopen. Its native repository suite passed all 95 cases, including
  expiry on cached reads. The 72 statement admission tests covered numeric
  precision, signed epochs, unsupported shapes and dense replacement
  pressure. Run 2103's 44 Python oracle checks cover both one and multiple
  ranges. They exercise the assertions independently of a running server.

- [x] Run 2094 reproduced an unnecessary pending response after a lost
  decision acknowledgment. Run 2096 passed all 134 steps including that
  regression, mixed temporal fallback, isolated snapshot cancellation and
  the shared cleanup deadline. Run from zig/ with
  `zig build antfly-statement-admission-test antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test -Dstatement-timeline=fresh -Dstatement-terminal-trace=true -Dstrip=true -j1`.
- [x] Run 2092 passed 80 local PostgreSQL-backed authorization and
  federation tests. Provider responses were simulated.
- [x] Run 2085 reproduced Slack delivery after revocation during final
  catalog lookup and loss of live discovery on an indexed outage. Run
  2091 passed both with real PostgreSQL grants and simulated Slack hits.
  Run 2090 checked catalog errors. Live consent still needs verification.
- [x] Run 2087 passed 43 storage admission tests without leaks, including
  rejection of an incompatible schema before publication and reopen
  after interrupted temporal backfill with inserts and deletes.
- [x] Run 2084 passed 86 cohort tests, including a slow idle close during
  sustained writes. The aggregate build failed on an empty selector.
- [x] Runs 2078 and 2080 on Run 2076 passed the index_ddl cuts of
  test_disjoint_completion on QuePaxa and
  test_hourly_index_ddl_during_resolution on Raft. Decisions retired in
  328 and 432 ms respectively. All placed voters finished backfill and
  replay before the post-recovery queries.
- [ ] **Recheck one candidate on main.** Run 2065 passed 39 of 40
  storage checks. A member-backed summary list incorrectly entered the
  parent-only vector path. Automatic admission must decide the owner
  before any list executes. Explicit published reads must fail closed
  for unsupported member mappings.
- [ ] **Indexed seed and replacement.** On the Run 2034 server, Run
  2063 returned a pending seed before the fault. A resolver returned
  HTTP 500 after 5.011 seconds. The original logs cannot identify which
  wait failed. Run 2067 got past the seed but five of six QuePaxa voters
  still had active backfill after 60 seconds. Neither run qualifies.
- [x] Run 2070 passed 90 selected Python checks including bounded
  resolver diagnostics. The fixture distinguishes catalog deadlines,
  unknown proposals and unclassified failures without recording rows
  or request bodies. This does not verify delivery over the network.
- [x] Main through `24197091fd` includes upstream `18c8f10f4b`.
  Run 2055 used the Run 2034 server and
  `ANTFLY_SOURCES_KNOWLEDGE_SCALE=6 python3 scripts/ci/check_source_native.py --no-build`.
  All 12 top-level local cases passed including the cardinality check
  and two restarts. Live provider isolation still needs verification.
- [ ] **Replica coverage after DDL**. Run 2052 on the Run 2034 server
  reproduced the QuePaxa failure in 134 reads. Four of six physical
  copies still reported backfill. Two of those already reported replay
  at 2/2. Run 2060 on the same server exposed the gap on Raft as well.
  All three leaders were ready but six follower copies still reported
  backfill at 2/2 after 60 seconds. Correct public reads through every
  frontend can all use the same owner. After the original response and
  retirement, require one metadata observation containing every placed
  voter, only the replacement recipe, completed backfill and replay
  through each shard's actual statement floor without a triggering
  query. Then check all frontends. Run 2058 passed 88 harness checks,
  including rejection of duplicate, stale and rebuilding observations.
- [ ] Run 2057 passed 33 source cases but exposed a public/storage config
  mismatch in the repair fixture and a missing revision in standalone
  vector list execution. Require the same admission checks for direct
  snapshots, policy revalidation after scoring, and a complete pinned
  predicate on each list before fusion. Test both Lite and LSM.
- [x] Run 2040 on the Run 2034 server passed the disjoint QuePaxa
  participant control. The transaction retired 322 ms after delivery
  resumed. The frontend with no local data used owner-local pins without
  synchronous quorum admission or exporting a fence. Run 2035 on the old
  binary failed this path assertion despite returning the correct buckets.
- [x] Runs 2041, 2042 and 2044 passed the focused and package-wide Sources
  and CLI checks. Reject partial transport, envelope and scalar results.
  Keep verification budgets under CLI control even with a supplied vector.
  Run 2047 passed 87 Python checks with 10 skipped and 30 deselected.
- [x] Run 2043 passed the native Sources stream fixture against the Run
  2034 server. The transport counted one query POST per published read.
  Scoped text and vector reads excluded other sources. The best eligible
  vector won at limit one even with a better out-of-scope match. Removed
  and mismatched receipts yielded no hits. Multi-list lag and hosted
  transport parity are separate gates.
- [x] Raft Runs 2028, 2031 and 2050 completed the original histogram
  request across index replacement. Decisions retired 760, 426 and
  765 ms after healing. Frontends resumed materialized execution.
  Run 2060 separately checks the physical replicas.
- [ ] On disjoint QuePaxa groups, Run 2030 returned HTTP 503 during
  `ranked_temporal` with `RaftApplyWriterUnavailable`. After forwarding
  owner-local pin capability, Runs 2048 and 2049 returned correct buckets
  and retired in 533 and 864 ms. Both failed to regain acceleration in
  60 seconds. In Run 2049 all 163 coverage checks reported
  `scan_missing_temporal_index` with both groups at 2/2. Local replica
  repair excluded every materialization, including deterministic temporal
  counts. Require repair under the replica ownership fence, exact results
  throughout and eventual use of the replacement on all voters.
- [ ] Run 2046 passed the 15 and 84 ranked cohort cases but failed
  compilation of storage tests due to a shadowed identifier and a source
  edit during compilation. Require a complete rerun on unchanged input.
- [ ] **Pending commit during index replacement** on main. Require one
  original public request to finish before its existing deadline when
  participant delivery resumes. Check every voter's exact counts, one
  version, all shard proofs, use of the replacement materialization, and
  retirement without a second write. Recovery must survive losing all
  volatile hints. The scan and point worker share the same resolver.
  A hint contains only a transaction ID and confers no ownership.
  Drop or coalesce notifications on saturation, retain the independent
  durable cursor and apply bounded backoff even for a full retry queue.
- [x] Runs 2001 and 2002 passed 13 targeted admission tests each. The
  replicated route is only a candidate. Admission still checks authority,
  timeline, placement and index definitions. The expired postcommit wait
  test requires all participant receipts before asynchronous retirement.
- [ ] Runs 2003 and 2004 reproduced a 504. Run 2003 held delivery past
  the deadline. Runs 2004, 2006, 2010 and 2012 restored delivery during
  the request. Retirement took 8.50 s in Run 2006 and 5.06 s in Run
  2010. Run 2012 still timed out at 5.03 s and retired at 5.07 s on
  the initial scan-based wakeup. Controls without DDL retired at 1.06 s
  and 0.65 s in Runs 2005 and 2013. These are fault-injection results,
  independent of the original Workspace incident. Runs 2007–2008 exposed
  an uncertain-create fixture mismatch covered by `287b0c1d63`.
- [x] Run 2009 built a server but failed the context cache sizing test.
  Scheduling membership must survive without retaining declaration data.
  Run 2011 passed 83 scheduler/runtime tests including notification under
  a held coordinator mutex, but server tests failed to compile on an
  ambiguous Config reference. Run 2014 passed 190 tests with the
  qualified type and compact participant list. After fixing a shadowed
  variable from Run 2015, Run 2017 passed 142 build steps and 117 tests,
  including a worker notification behind the cursor and delayed retry.
- [ ] Run 2021 still returned HTTP 504 after 5.02 s with DDL. Admission
  retained the same cohort through 112 selective repins. Retirement
  followed at 5.08 s. Run 2022 without DDL retired in 428 ms. Require
  disjoint nonempty windows before releasing the fault. Release the whole
  cohort if selective recapture exhausts its backoff without progress.
- [ ] Runs 2018–2020 reproduced HTTP 422 for scoped external vectors
  locally. Text passed. The compound filter left the native path and the
  encoder rejected a result without revision evidence. Verify the pinned
  primary supplies all authorized ordinals before ranking, including when
  top-k is smaller than the qualifying population. Require the matching
  external recipe proof on every shard and no results after withdrawal.
- [x] Run 2000 on main `87a79246fd` passed 56 build steps. This
  included 742 LSM tests (24 skipped), the file descriptor check and
  116 producer maintenance tests. No leaks were reported. Run 1993
  exposed a timer assertion that advanced its own test clock and a
  dense-search test hook bypassed by native admission. The new tests
  bound the timer against the observed clock interval and exercise
  admission on the native path. Recovery runs without scheduling work
  on an owner whose address can still change. Leaving bulk mode rearms
  scheduled work without depending on a future mutation.
- [x] Run 1995 on the Run 1989 server passed five functional checks.
  The indexed case hit HTTP 503 `capacity_unavailable` with 7.7 GB free.
  After reclaiming build-cache space, Run 1996 passed the three indexed,
  bounded and plain workloads with 2,355 verified reads and 127 retired
  decisions. Record free disk space when this guard fires. The successful
  rerun does not erase the capacity failure. Runs 1997 through 1999
  passed hourly activation on Raft, QuePaxa and disjoint QuePaxa voters.
- [ ] Decision routing on main. Reuse a replicated destination only
  for the bound metadata authority, active timeline and transaction
  topology. Require fresh leader admission before ordering. Reject
  a stale index definition even when placement did not change. Test
  lagging metadata, index replacement during participant recovery and
  replay after a lost acknowledgment without a second mutation.
- [x] LSM recovery guard on main `c01e178d7e`. Run 1978 passed all
  740 selected LSM tests with 24 skips, plus the native file descriptor
  test. WAL recovery drains inline before the backend reaches its final
  address. The scheduler must never publish a callback to that temporary
  backend. Two separate transaction targets in this run failed to compile
  a test assertion comparing an optional error. Keep that result separate.
- [x] More local Raft checks on the Run 1976 server. Run 1981 passed
  both tagged workloads (333 reads on four shards, 238 on sixteen),
  each with 10 batch changes and restart. Replacement backfill and both
  index creation cases passed. The indexed test rejected its fixture mode
  before checking retirement. Run 1982 checked the actual number of seed,
  rotation and outlier transactions. Indexed, bounded and plain all passed
  with 1,992 verified reads and 127 retired decisions. Runs 1985 and 1986
  kept the sibling owner responsive during separate ten-second holds of
  commit and projection. Run 1984 passed four proposal and restart floors.
- [x] Run 1983 passed all 78 build steps after the optional-error
  assertion fix. Run 1989 passed 128 steps including the server and
  12 admission checks. Cancellation and expiry after delivery leave
  the durable decision intact and cannot confirm index visibility.
- [x] Run 1987 is a negative control using the earlier server. The
  write-level restart passed and the indexed restart correctly rejected
  the missing projection measurement. A materialized result alone cannot
  establish whether the foreground write waited for it. All four
  floors passed on the Run 1989 binary in Run 1991, including a
  matching projection span for the indexed restart. Run 1994 passed
  the fixed-roster restart and sparse, single-owner cases.
- [x] Run 1992 on that binary verified 256 reads on four shards and
  observed two fresh clean LSM samples at 2.58 and 7.69 seconds.
  The 16 overlapping transaction traces attributed 1.09 seconds to
  projection and 1.43 seconds to delivery in total. These are Debug
  measurements under load. Recheck after changes to admission and
  retirement, including the 16-shard release fixture.
- [x] Main storage check on the Run 1976 Debug binary (86/86 steps).
  Run 1977 performed 20 replacements and 224 verified reads on 4 shards.
  All 21 decisions retired. Two fresh, debt-free owner samples arrived
  at 5.64 and 10.76 seconds. Run 1980 performed 100 replacements on 16
  shards with 12,000 documents. All 103 decisions retired and 1,082 reads
  were exact (986 materialized and 96 scans). Both final probes and both
  changed-data sentinels passed. The last 4,105,015 logical bytes drained
  between 9.25 and 14.40 seconds. The second clean observation arrived at
  20.04 seconds. Every observation covered all 16 owners. **Timing gate
  failed** because other compilers overlapped. These checks precede the
  projection barrier and the startup guard. Repeat on the combined binary.
- [ ] Check the two-stage commit path on a fresh cluster. Verify every
  enlisted owner sees the same transaction ID, version and per-owner epoch
  during delivery and projection. Force one delivery lane and a dependency
  on the final follower. Require no new prepare, no rollback after decision,
  no full-index success before all projection receipts, and safe retirement
  on cancellation, leadership change or a lost reply. Compare projection
  time separately from delivery, rediscovery and acknowledgment.
- [x] Run 1975 passed 740 LSM cases and the separate file-descriptor
  test with 24 skips and no reported leaks. The sealed primary idle
  interval is capped at 15 seconds. Mutable batching retains 30 seconds,
  the minimum size still applies, and adjacent seals cannot move the
  original maximum age. A partial window waiting for more data no longer
  scores as runnable. Admission pressure and complete windows still take
  priority. A contended timer poll requests a bounded wake. The detached
  owner probe retries a refused flush without another producer.
- [ ] Recheck linked storage drain using actual per-owner timestamps.
  One HTTP publication can reuse an earlier observation. Require every
  shard in the isolated fixture to contribute, and require all owners in
  a confirmation to be newer than the previous observation. Start the
  clock on the final confirmed write, run the sampler concurrently with
  reader shutdown and issue the sentinel only after the drain measurement.
  The Python helper suite passed 81 cases with five skips and 24 live
  cases deselected. Keep the exact initial group set across concurrent
  reads on this fixed topology. Repeat after merging the transaction path.
- [x] Main merge 37b839c570 includes 18c8f10f4b (#2277). Run 1969
  passed 200/200 build steps and 670 tests without leaks. Native
  Sources HTTP and restart checks passed, with the opt-in knowledge
  cardinality test skipped. The upstream benchmark helpers passed
  69 Python tests and 25 subtests.
- [ ] Qualify idle maintenance separately from replay. Runs 1970 and
  1971 checked 1,074 and 1,081 reads but failed the 30-second drain
  check. The five-second HTTP cache reused a 60-second LSM snapshot.
  Run 1971 observed two clean samples only after 73.8 seconds.
  Main 8f0afa18d6 samples the linked storage summary on each publication
  and requires independent LSM observations. Direct storage retains its
  separate snapshot budget. Run 1972 built 86/86 steps. Runs 1973 and
  1974 passed 1,157 and 1,097 reads with 100 replacements and 103
  decisions retired per run. Both failed the strict drain check.
  The immutable flush counter advanced as the last table cleared at
  28.14 and 29.999 seconds. Confirmation took 33.76 and 35.63 seconds.
  The primary idle timer is itself 30 seconds. Keep the distinction
  between first observed zero debt and confirmation. The extra minute
  of diagnostic sampling never changes the original outcome. Recheck
  on an idle host before attributing latency to scheduler contention.
  Run 1974 overlapped six to seven other compilers.
- [x] Main merge bd58b1c357 includes 889e1c57e7. Run 1928 passed 432
  transaction, cohort, snapshot and mounted QuePaxa tests. Run 1933 passed
  154 cold-split tests with the linked owner page sample skipped. Sources,
  Colony 81171b6b7 Cloud and importjobs, and Cloud CLI bd2ec64 passed
  Go tests with GOWORK=off. Nectar fast-forwarded to 79347bd.
- [x] Run 1935 passed 40 storage tests for commit-time closure. Explicit
  assignments, ordinary writes and participant commits now publish the
  row position and monotonic close together. Existing votes cap the read
  interval until resolved. Old readers retain their original interval.
- [x] Main 23a4b37d7c separates durable decision, visible participant
  effects and requested index coverage. Runs 1936/39 passed 432 tests.
  Run 1937 checked 176 reads and all 20 handoffs drained. Run 1941
  passed four live and restart cases including process loss after
  synchronous write and full-index confirmation with sealing held.
  Reuse the observed read revision for the restart visibility check.
- [x] Main 974830330c rotates workers within each class and the first
  class across capacity-limited passes. Run 1942 passed 85 tests including
  the deterministic starvation regression. Run 1943 passed 117 common
  tests with one skip. The Python workload checks passed 80 with five
  skips. Repeated scrapes of one metrics generation count as one sample.
  The metrics cache age, millisecond rounding and client request duration
  bound publication time. The report separates writes between scrapes
  from possible overlap with publication. Neither establishes causality.
- [x] Main ac17861dd9 removes the query issuance callback and moves
  physical fence state to legacy cohorts. Main 415908eaa3 shares
  scalar projection across histograms and numeric folds. Run 1949
  passed 200 build steps and 661 tests, including pinned aggregation
  on Lite and LSM. This supersedes 1944 (shadowed declaration) and
  1946 (an invalid cross-suite filter). Run 1948 passed all 86 tests,
  including live rotation, cancellation and replacement under saturation.
- [x] Debug 1950 checked 132 materialized and 44 exact reads across 20
  replacements. Of 68 admissions at or above 20 ms, 57 replaced readers
  due to disjoint visibility intervals. Run 1951 checked 1,042 materialized
  and 101 exact reads across 100 replacements. All 103 decisions retired.
  Five or six competing compilers invalidated 1951 for timing comparison.
  Recheck the admission distribution on the optimized workload.
- [x] Sources 597c519138 passed the full Go module suite. Native text
  selects the stream once and validates the returned proof. Index
  comparisons remain isolated to compatibility paths.
- [x] Run 1955 checked 255 reads and 20 replacements on the debug
  fixture. With ANTFLY_COMPARISON_DRAIN=1, metrics generations 4 and 5
  showed zero replay debt, immutable backlog and L0 stall pressure after
  writes stopped. This check requires two consecutive new publications
  within 30 seconds. Missing gauges, resets or a timeout fail the check.
  It does not prove compaction completion or file reclamation.
  Of 94 slow admissions, capture backoff occupied at least half the
  request in 35 cases and alignment backoff in five. These categories
  can overlap. The concurrent optimized build rules out timing comparisons.
- [x] Main dfea7f9c5f lets up to four capture workers take new ranges
  independently. A completed capture releases its fence before taking
  more work. Join every worker before validating physical intervals
  or transferring pins. Failure compacts acquired readers in route order
  for one unwind. Run 1956 passed 96 tests, including a 65-owner check
  that blocks the second owner until the last one pins, then exercises
  delivery, cancellation and rejection. Run 1957 passed 434 tests across
  158 steps. Debug 1960 verified 184 reads during 20 replacements, all
  21 decisions retired and tracked debt drained. Exclude timing because
  of compiler overlap. Run 1952 lost its build cache and produced no
  benchmark candidate.
- [x] Main 8503dbe909 allows standalone management profiles to require
  published full-text evidence. Run 1958 passed the Sources module.
  Run 1959 used the local grepaf executable with a synthetic provider to
  check distributed freshness and revocation. A response without proof
  failed after one request. Live verification remains open.
- [ ] Verify the recovery race on both Raft and QuePaxa. A terminal
  receipt prevents duplicate application. A retry requesting full index
  coverage must still wait if recovery applied the mutation at write
  level. Check cancellation, delayed projection and successful retry.
  Run 1963 (main through c11d2ccf58) passed the simulated blocked
  owner case and the transaction and mounted QuePaxa suites. It did
  not verify the race end to end on a live replica.
- [x] Native Sources HTTP fixture on main 0e669596b0. Run 1962
  reproduced HTTP 422 on the pre-fix server with published text and a
  scoped named artifact. Verify a matching parent produces one hit,
  a different source produces none and both responses prove freshness.
  Include Lite and LSM asset and chunk cases in statement-admission-test.
  Reject unrelated index names and mismatched parent generations.
  Run 1963 reused a parent binding after removing the scope predicate
  and failed four cases. Run 1964 separated the routed and unbound
  cases and passed all 36. The HTTP fixture on 1963 still returned
  503 for scoped and unscoped generated text with both indexes ready
  at 4/4. Primary search succeeded. Runs 1965 and 1966 passed native
  HTTP search, transcripts and restart tests with profiling on and off.
  The opt-in knowledge cardinality case was skipped. These are synthetic
  local results and do not establish a production cause.
  For generated text, prove producer coverage with the checkpoint in
  the pinned primary transaction. Accept a gap only when the journal
  proves there is no enrichment work. The initial 1965 unit fixture
  assumed precomputed writes queued replay. Run 1966 uses explicit
  journal entries, checks both sides of checkpoint publication on Lite
  and LSM, and passed 37 admission tests with no leaks.
- [x] Main 0e669596b0 debug run 1967 checked 192 reads during 20 batch
  replacements. All 21 decisions retired and tracked debt drained. All
  20 deliveries matched. The worst slow delivery spent 56.7 of 113.2 ms
  on index visibility. Run 1968 passed all four decision floor cases,
  including restart after visible and indexed confirmation. These runs
  do not measure release performance.
- [x] Run 1963 passed rolling capture with equal-priority failures in
  different lanes (b3c2b32bcd) and numeric fallback for a 4,096-element
  array under constrained scratch space.
- [ ] Verify sustained worker progress and bounded debt for each class
  under saturation, including cancellation, replacement and shutdown.
- [ ] Measure admission separately on the merged build. Coalesce repeated
  cached metric observations before interpreting maintenance deltas.
  Trials 1923–26 never started because other compilers remained active.
  Compare equal workload arms, reporting completed work and reader costs
  alongside write latency. Keep the current Lite behavior.

- [x] Runs 1914/15 passed medium controls. Optimized runs 1916–20
  (120k rows, 16 shards) passed 27,495 reads and 6,000 confirmed writes.
  Maximum observed materialized, forced scan and confirmed write times
  were 364.7, 755.6 and 789.2 ms. Exclude 1911–13 and 1921–22 for compiler
  overlap. The maximums apply only to these five clean local runs.
- [ ] Meet 50/200/250 ms p99 for materialized/scan/full-index commit.
  Immediate 1916 measured 144/397/305 ms. Pausing five seconds every
  200 writes gave 122/399/282 ms. Write-only durability with readers
  gave 115/378/185 ms. Spaced frontier runs measured 125/393/178 and
  124/384/165 ms. Accepted closes fell from 25,469 to 19,853/19,724.
  Isolate this effect with repeated interleaved trials. Route discovery
  averaged only 2.2 ms on 1916's 22 slow deliveries, versus 63 ms for
  acknowledgments and 49 ms for visibility. Preserve route validation.
- [x] Main through 83f24bc1b5, runs 1905/1907/1908/1909. Paired all
  4,800 optimized replacements with coordinator events and kept worker
  timings from the last finisher in each fanout. Writes-only p99 was
  164/210 ms immediate and 173 ms spaced. Exclude 1906 for compiler overlap.
  Immediate mixed passed 5,169 reads with 167 ms write, 109 ms materialized
  and 389 ms exact p99. These measurements do not clear the release gates.
- [ ] Measure pre-proposal work, local apply and visibility separately
  on the rebuilt server. The delivery trace now records statement
  admission across all attempts, including terminal observations. Local
  apply measures Raft confirmation or QuePaxa apply through the chosen
  slot. Charge neither nested CPU nor sync to the wall-time sum. Exclude
  older traces with missing phase observations from this breakdown.
  Fixture analysis passed 80 tests with five skips and 24 live cases
  deselected. Run 1908 batches 148 and 394 waited 264 ms for apply and
  93 ms for index visibility respectively. Proposal lock wait averaged
  under 0.02 ms for ordinary deliveries. Repeat under controlled load before
  attributing the earlier tail regression to frontier advancement.
- [x] Run 1857 after merging through 2fd5922bae passed 144 build steps
  and 213 Zig tests. The handoff fixture negotiates context ownership
  before testing stale tokens. The unfiltered temporal fold requires a
  pinned primary total from every owner. Missing evidence must fall back
  to an exact scan. The sparse-row unit case counts two hits and one bin entry.
- [ ] Run the ordinary hourly suite on isolated fresh Raft tables with
  `ANTFLY_HOURLY_ENROLL_LOCAL=1`, `ANTFLY_E2E_STATEFUL_RAFT=1` and
  `ANTFLY_E2E_DISABLE_PROCESS_REUSE=1`. Verify sparse totals and buckets
  after backfill and replacement. Investigate the run 1856 seed failures
  (409 apply timeout and 500 MembershipChangeFenced). Never replay a
  mutation with unknown outcome. Diagnose the run 1845 scoped restore
  timeout separately even though the later suite passed.
- [x] Merged origin/main through 83f24bc1b5 in 3bb1b51ea6. Run 1859
  built the server with diagnostics. Run 1861 passed 40 replacements
  on four shards with the temporal index defined at creation.
- [x] Repair the first write after index DDL. Run 1864 reproduced
  `MembershipChangeFenced` in `test_hourly_index_activation_write[late]`
  with one shard and two documents. The initial-index control passed.
  The durable route and proposed target digests differed with projection
  and applied positions both 5 and no pending configuration. Run 1860
  showed the same target mismatch on one and four shards. Require both
  controls, backfill and replacement to pass without weakening follower
  descriptor validation. Keep the independent 409 investigation open.
  Run 1869 passed all 213 targeted Zig tests. Run 1870 passed both
  initial and late index cases, including writes during absence and
  sparse totals after replacement, and both 8,192-row backfills on
  one and four shards. Runs 1866–1868 exposed a second failure in
  exact fallback. Only a constrained source time range guarantees
  that histogram mass equals the pinned primary count.
  Unfiltered requests allow missing timestamps on both scan paths.
- [ ] Requalify after upstream updates. Recheck the 120k workload with
  no competing compilers. Use `slow_commits.paired_delivery` to isolate
  acknowledgment time from remaining delivery time on matched writes.

### Projection and write-tail evidence after 948a7b4230

- [x] Isolate the Debug projection cost. In run 1877 each put or delete
  scanned growing staging lists. An unsplit batch with no prior document
  overlay now indexes the final operation by key and checks ownership of
  every input. Split and merge state or control operations retain ordered
  execution. Run 1878 passed 157 storage tests including duplicate rows and
  prior overlays. Median effects time in logged seed batches fell from
  1,290 ms (five samples) to 6 ms (six) in 1879.
- [ ] Eliminate remaining single-owner apply timeouts. The 32k fixture
  passed alone in 1879 and optimized in 1882. In 1880 both 120k cases
  passed, but 32k returned 409 at index 13. The effects phase took 13 ms.
  Replay took 5.04 s wall and 4.80 s CPU. Investigate replay and native
  apply separately. Never retry a write with unknown outcome.
- [ ] Meet latency gates repeatedly. Run 1881 built ReleaseFast with
  `-Dstatement-timeline=fresh -Dstatement-close-experiment=true`,
  terminal tracing off, `-Dstrip=true -j1`. Each comparison uses a fresh
  local Raft fixture, 120k documents, 16 shards and 1,200 replacements.
  Use `test_hourly_comparison`, arm fresh, size release, maintenance
  sampling on, 100 ms reader cadence, full_index unless indicated.
  Pauses last 5 s every 200 writes. Excluded compiler overlap in runs
  1885, 1886, 1887, 1890, 1896, 1897, 1898.

All latency columns show p99 milliseconds. WAL seconds are cumulative
worker sync counter deltas over the timed window, not critical-path time.

| Run | Readers | Close cadence | Correct reads | Write | Normal | Exact | Writes >250 ms | WAL s |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1883 | mixed | immediate | 5282 | 184.1 | 108.7 | 401.9 | 0 | 8.11 |
| 1884 | mixed | spaced | 5108 | 173.9 | 120.5 | 384.9 | 0 | 7.58 |
| 1888 | normal | immediate | 6236 | 198.6 | 108.7 | — | 3 | 7.9 |
| 1889 | mixed + pauses | immediate | 6073 | 175.6 | 109.3 | 394.3 | 0 | 8.01 |
| 1891 | mixed + write sync | immediate | 5178 | 254.0 | 127.8 | 395.9 | 13 | 9.1 |
| 1892 | none | immediate | 0 | 379.5 | — | — | 30 | 17.38 |
| 1893 | none + pauses | immediate | 0 | 231.4 | — | — | 8 | 9.47 |
| 1894 | none | spaced | 0 | 163.3 | — | — | 0 | 6.98 |
| 1895 | none | immediate | 0 | 423.9 | — | — | 56 | 17.82 |

The write tail reproduced without readers. In 1892 and 1895, 19/30 and
34/56 slow writes occurred in the final 400 batches. Of 13.42 s spent
delivering those 86 commits, 4.38 s was acknowledgment. Sampled replay
debt peaked at three sequences or fewer. The paused control 1893 had
zero slow writes in both adjacent 20-write windows around every pause.
No recovery effect is established. Correlate worker sync and native apply
with individual proposals before changing the default close cadence.
Run 1883 admission p99 was 101.2 ms with alignment backoff p99 74.27 ms.
The exact scan traces in 1891 repeatedly show one shard scanning 60k
rows, half the fixture. Preserve this skew when comparing changes.

### Index changes on an activated route

The installed route is immutable split and recovery evidence. Admission
compares the table, statement binding and storage descriptor independently
of mutable index definitions. Staged prepare reuse additionally requires
the exact catalog revision and definitions. Statement profile 15 and
mounted profile 17 carry the admitted index definitions and revision
in the ordered envelope. The follower validates the installed binding,
rejects older catalogs and conflicting same-revision definitions, and
uses the entry's owned definitions for apply. Entries without a catalog
still require the exact installed descriptor. Replay never consults
the latest catalog to reconstruct a past write.

### Native diagnostics before performance tuning

- [ ] At the default 1 s threshold, capture every slow query and record
  the internal cause of every 503 and 504. Cover writes, recovery,
  replay, flush and compaction. Never emit literals, documents or credentials.
- [ ] Correlate distributed operations through trace context and optional
  OpenTelemetry export. Expose the same statistics in profiles, CLI
  explain-analyze and logs. Identify the critical path including admission,
  queueing, storage, CPU, remote execution and merge across all engines.
- [ ] Export bounded Prometheus series for execution, admission, transaction
  age, consensus, LSM, publication, resources and scheduling. No per-query,
  table, tenant, user or shard labels.
- [ ] Demonstrate bounded continuous CPU and off-CPU profiling plus
  pre-trigger and post-trigger history through injected stalls. Verify
  safe incident retrieval, rearming, redaction and disabled overhead.
  Cloud dashboard work is excluded.

The ranked path measures synchronous per-owner text statistics, shard
search, numeric folds and background domain acquisition. Those spans
include local result handling and have no scheduler observation. For
temporal fanout compare total wave wall time with the sum of wall time
on the last worker to complete in each wave. Tail CPU and lock wait
measurements refer to those same workers. Missing CPU samples reduce
the measured count. The last worker can spend time waiting on siblings
or an owner. These counters cannot attribute kernel sleep time.

For temporal fanout, each worker samples its own thread clock and backend
mutex waits. Combine results after joining the wave. Inline worker CPU
overlaps the caller's CPU. Remote calls measure local CPU and include
transport in elapsed time. Missing CPU samples stay unknown. The largest
submission-to-completion interval identifies a slow shard but does not
by itself establish the critical path of multiple waves. Never infer
I/O or scheduler waits by subtracting CPU time from elapsed time.

#### Reading main diagnostics

Use `antfly query --table docs --text example --explain --analyze` to
execute with `profile: true`. The CLI returns the server profile. Both
flags are required. There is no plan-only mode. For pinned ranked queries
inspect `profile.execution_stats`. Durations are nanoseconds. Admission
includes route discovery, fencing, pinning and alignment retries.
`before_execution_ns` includes admission. Worker sums overlap and may
exceed wall time. Submission-to-start includes executor dispatch. The
backend lock measurement covers instrumented LSM mutex acquisition only.

`ANTFLY_SLOW_OPERATION_MS` sets the logging threshold in libc builds
(default 1000). Slow and failed instrumented operations emit JSON with
operation kind, elapsed time, thread CPU where available and error name.
Ranked execution reports both span wall time and wall time including
preparation. Coordinators with I/O generate a random statement ID
with bit 127 set. Admission, ranked execution, temporal workers and
storage scans and retained owner RPCs including preparation carry this ID. Preserve integer precision
when reading JSON. Local paths without I/O can emit process-local clock
IDs. IDs carry no authorization or visibility information. Values from
different monotonic clocks cannot be ordered across machines.

For public batch writes, match `write` and `transaction_commit` by
`statement_id`. The coordinator span is nested in the write. Its
`commit` measurements are successive, non-overlapping intervals for
routing, coordinator and follower BEGIN, prepare, revalidation, decision
and follower delivery. The tail includes cleanup or the unfinished
phase on early return. A null lap means the boundary was never reached.
Participant count can be smaller than the number of query shards.
Time in decision and delivery includes lower-level waits. The coordinator
thread CPU cannot account for work performed on sibling threads.
The diagnostic tools accept raw JSON and the scoped text and JSON
log formats. Keep `scripts/execution_log.py` beside both tools.

When admission dominates, compare `alignment_rounds` with the number
of repins. The counter `antfly_statement_alignment_repins_total` breaks
attempts down by limiting condition. `empty` means there is no closed
window, `replay_lag` exceeds the physical replay bound, `floor` falls
short of the requested minimum and `disjoint` misses another reader's
logical interval. A zero physical lag does not imply logical overlap.
The counters describe attempts on paths reporting admission statistics.
They do not measure elapsed time or establish an underlying storage cause.

Scrape the health listener's `/metrics` after its refresh interval. Check
`antfly_operation_duration_seconds`, `antfly_operation_failures_total`,
`antfly_temporal_rows_scanned_total` and `antfly_flight_dropped_total`.
Physical rows include discarded candidates and failed scans. They stay
out of user profiles. The
`antfly_operation_thread_cpu_seconds_total` counter measures calling
thread CPU. Its denominator is `antfly_operation_thread_cpu_samples_total`.
Parent spans include inline child work. A slow recovery reports the
sum per coordinator read, participant read and delivery phase along
with the slowest individual call and group. The native collector uses
a shared accessor across
separately linked ELF and Mach-O modules. Other formats have module-local
counters until linked collector support is qualified.

Set `ANTFLY_LOG_FLIGHT_RECORDER=1` on a server with metrics refresh to
emit bounded incidents to its local execution log. Five-second events
can freeze up to 96 events including the trigger and collect 32 more.
The next refresh after the tail fills or 30 seconds elapse copies the
incident and rearms the recorder. Reassemble chunks by process, incident
and first event offset. Concurrent reporters can drop samples. A restart
loses undrained events. Raw incidents are never part of the metrics
response. The recorder samples completed events and cannot by itself
explain a permanently blocked thread.

For an offline OpenTelemetry file run
`python3 scripts/export_execution_otlp.py --role data < data.log > spans.jsonl` once
per server lifetime. Each line contains an OTLP JSON trace export request.
The converter never contacts a collector. It estimates Unix timestamps
from the event's clock offset and preserves monotonic durations. Clock
corrections can move spans relative to each other. For older logs supply
`--clock-offset-ns` only with a known capture-time clock calibration.
Distributed IDs map to the same 32 hex digits in separate exports.
The exporter uses decimal strings for unsigned group identifiers,
including IDs above the largest signed OTLP integer. Pass the emitting
role (`metadata`, `data`, `standalone` or `serverless`) on each invocation.
Compare `retained_rpc_client` with `retained_rpc` on the owner. The
former includes serialization and transport. A transport failure can
leave only a client span. The server clock measures local execution.
Local IDs receive a random per-invocation prefix. These are partial spans without inferred parentage.
Incident windows can repeat slow events. Use metrics for counts.

Ordered storage jobs report separate `consensus_apply` and
`consensus_projection` spans. Match the shard and `apply_index` to the
timeout backlog. The submit-to-worker delay is `queued_ns`. Worker wall
and CPU clocks start after dispatch. The slow threshold includes queue
time. A timeout can precede the worker completion record. An unavailable
backlog sample means the diagnostic could not acquire the driver
immediately. It does not imply an empty queue.

QuePaxa records each entry application and each retry of a pending
checkpoint completion under the peer lock. Both contribute to
`consensus_apply`. They update counters and the flight recorder only.
Formatting and log I/O stay outside the peer lock. No executor queue
delay is inferred on that synchronous path. Recorder entries distinguish
projection from apply and expose the unsigned position as `apply_index`.
The operation selects whether one numeric field stores a row count or
a position, keeping both recorder windows within 20 KiB.

For acquisition, the slowest wave reports the last worker's shard,
queue delay, backend wait, backoff and thread CPU where available.
Capture failure counters distinguish routing, admission, fencing,
pinning, validation, visibility and replay. Preserve these measurements
from one request when diagnosing tail latency.

#### Availability and sampling

Count returned HTTP 503 and 504 responses at the direct, linked, hosted
and host authorization boundaries via `antfly_http_availability_failures_total`.
Match the status to `availability_failure` logs. Causes come from a fixed
list. Unrecognized bodies produce `unclassified_timeout` or
`unclassified_unavailable`. These counters exclude errors synthesized
outside the handler and failures embedded in successful HTTP envelopes.
`antfly_aggregation_executions_total` counts ranked aggregation paths
including fallback reasons. `antfly_statement_repins_total` distinguishes
alignment and interval retries at admission, including failed attempts.
The admission event records the phase breakdown directly. The same
snapshot appears in the successful execution profile. Count it once.

During a local reproduction run
`python3 scripts/profile_execution.py PID --seconds 60 --period-ms 100`
alongside the affected server. The sampler keeps at most 1,200 observations
by default and prints JSON lines at completion. Each observation counts
thread states and sums CPU deltas for threads seen at both endpoints.
Sampling stops on process replacement. At most 1,024 threads contribute
per observation. Use Unix time for approximate alignment with the trace.
Linux reports runnable delay when scheduler accounting is available.
macOS reports null for this metric. State counts include idle workers.
This sampler cannot identify a blocked call stack or charge a wait to a
specific request. Run performance controls without sampling.

To preserve samples around a slow operation use
`python3 scripts/profile_execution.py PID --seconds 600 --incident-log data.log --trigger-ms 5000 --after 32`.
Use the local execution log for that process. Sampling starts at the end
of the open file and ignores old records. The first qualifying completed
slow operation marks the observation where it was noticed. The sampler
retains up to 32 subsequent samples in the same bounded history and
exits. The marker can lag completion due to logging or polling delays.
No marker means the sampler reached its duration or the process ended
before it observed a match. The file must remain open without rotation.
Events below the server log threshold cannot trigger the sampler.
Oversized lines are skipped. Log contents never appear in sampler output.

#### Incremental diagnostics comparison on main

Run 1751 alternated the stripped Debug builds from 1746 and 1750b in
A/B/B/A order. Each local Raft fixture used the `stress-medium` case
with timeline activation, forced scans, 12,000 rows, 16 shards, four
readers and 32 replacements. Sampling, verbose logs and diagnostic
scrapes were off. Both builds retained terminal tracing support, default
slow-operation logging, counters and the ring buffer.

| Build | Reads/s | Read p99 ms | Materialized p99 ms | Exact p99 ms | Batch p99 ms |
|---|---:|---:|---:|---:|---:|
| 1746 | 37.71 | 375 | 232 | 409 | 307 |
| 1750b | 39.69 | 421 | 372 | 473 | 369 |
| 1750b | 37.33 | 415 | 223 | 442 | 262 |
| 1746 | 38.48 | 375 | 220 | 464 | 269 |

All 1,161 reads passed and all 140 decisions retired. Overall read p99
increased in both candidate runs. Exact scans had only 23–30 observations
per run. Repeat with larger optimized samples and an uninstrumented
control before attributing the increase or clearing the overhead gate.

#### Diagnosing the full workload

Run 1743 used the stripped Debug server on a shared host. From `zig/`
with the stateful fixture dependencies installed, reproduce it with

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_E2E_STATEFUL_RAFT=1 \
ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation \
ANTFLY_HOURLY_ACTIVATION_SCAN=fresh ANTFLY_COMPARISON_ARM=fresh \
ANTFLY_HOURLY_BATCHES=1200 ANTFLY_HOURLY_FORCE_SCAN=1 ANTFLY_HOURLY_RETIREMENT=1 \
ANTFLY_LOG_FLIGHT_RECORDER=1 ANTFLY_HOURLY_RESOURCES=1 \
ANTFLY_HOURLY_DIAGNOSTICS=1 ANTFLY_HOURLY_CLI=1 \
python -m pytest -qs e2e/antfly/test_hourly_statement.py::test_hourly_statement_versions -k distributed-120000-16-20
```

The slowest materialized request took 2,299 ms, including 2,271 ms in
admission, 1,697 ms of visibility alignment backoff and 8 ms executing
the histogram. The slowest forced scan took 10,911 ms. Admission took
406 ms, worker CPU summed to 3,081 ms and the slowest worker measured
3,966 ms elapsed with 822 ms of thread CPU. No instrumented backend
mutex waits were recorded for those workers. The two requests overlapped.
The fixture's 12 prefixes produce uneven shard sizes. One initial scan
visited 60,000 rows on a single owner. Distinguish that CPU cost from
time off CPU during outliers. Neither these clocks nor host load identify
the cause of blocking. Keep the original distribution in the regression.

#### Optimized main baseline before the alignment breakdown

Run 1754 measured `d4181e75b7` on a local Raft fixture. Build with
`zig build antfly --release=fast -Dstatement-terminal-trace=false -Dstatement-timeline=fresh -Dstrip=true -j1`.
Use the stateful fixture flags above, `ANTFLY_COMPARISON_ARM=fresh`,
`ANTFLY_COMPARISON_SIZE=release` and a writable JSON path in
`ANTFLY_COMPARISON_REPORT`. Run
`python -m pytest -qs e2e/antfly/test_hourly_comparison.py::test_hourly_comparison`
without the diagnostic or retirement flags. No compiler overlap was detected.

| Operation | Samples | p99 ms | Target ms |
| --- | ---: | ---: | ---: |
| Native admission | 5,289 | 216.9 | <20 |
| Materialized histogram | 4,839 | 226.1 | <50 |
| Forced scan | 450 | 519.0 | <200 |
| Confirmed batch | 1,200 | 279.9 | <250 |

All 5,289 reads had complete profiles and exact results (33.92/s).
There was one internal recovery read unavailable event. 3,860 reads
required alignment, with 181,976 reader reacquisitions. The slowest
admission took 332 ms, including 299 ms of alignment backoff. Its final
physical replay lag was zero. This single run misses all four targets
and does not establish the reason for incompatible logical windows.
The comparison driver requires complete timings and checks the targets
separately from the fixture's correctness checks.

#### Diagnostic coverage on main

- [ ] Isolate the write tail on the 120,000-row, 16-shard fixture.
  Use one optimized binary built with `--release=fast -Dstrip=true -j1`,
  `-Dstatement-timeline=fresh` and `-Dstatement-terminal-trace=false`.
  Keep the release fixture above, four readers,
  `ANTFLY_READER_PERIOD_MS=100`, `ANTFLY_COMPARISON_DEBT=1`,
  `ANTFLY_HOURLY_DIAGNOSTICS=1` and `ANTFLY_SLOW_OPERATION_MS=100` fixed.
  Keep a separate JSON report for each run. Repeat the reference at the
  end. Discard timing comparisons with compiler overlap or major load drift.

  | One variable per run | Reference | Alternatives |
  | --- | --- | --- |
  | `ANTFLY_COMPARISON_READERS` | mixed | none, normal |
  | `ANTFLY_COMPARISON_SYNC` | full_index | write |
  | `ANTFLY_COMPARISON_PAUSE_MS` | 0 | 10000 every 200 replacements |

  A frontier sweep starts at most once per quantum. Productive slices
  resume immediately with the same floor. Later notifications coalesce
  for the next pass. `antfly_statement_close_pending_slots` counts dirty
  hash slots, which can cover multiple tables. `antfly_statement_close_active`
  reports worker occupancy at the sample instant. Use cumulative counts
  for work completed between samples. The earlier pacing experiments
  apply only to historical builds. Normal uses four histogram readers and
  allows planner fallback. None retains correctness checks outside the
  timed write loop. Pauses leave readers active.

  Inspect per-size acknowledgement and confirmation distributions, slow
  counts by 200-batch window and matched public write and commit spans.
  Compare the nearest 20 replacements on either side of each pause.
  Use differences of cumulative counters between samples. Coordinator,
  worker and storage durations overlap. Maintenance snapshots may lag
  refresh and log overlap alone cannot attribute a delay. Require
  repeatable changes in both phase cost and supporting counters before
  attributing causality. Keep instrumented runs separate from release gates.


- [x] Diagnostic fixture controls and phase correlation. Run 1799 passed
  195 Zig tests. The hourly suite passed 85 tests with 11 opt-in skips.
  Runs 1803–1808, 1814 and 1815 completed 9,600 replacements. Matching
  write and transaction IDs covered 1,248 of 1,249 slow write windows.
  Delivery was the largest cumulative phase in each arm (37–51% of
  matched slow commit time). Compiler overlap disqualifies all eight
  runs for performance comparisons. Runs 1809 and 1812 hit the disk
  headroom guard and are excluded.
- [ ] Resolve eight HTTP 504s in 1815. All four readers exceeded their
  deadlines during both batch 18 and batch 292. The longest admission
  in the first window spent 3.15 s routing and the second spent 3.99 s
  fencing. Decision and delivery together exceeded five seconds in each
  overlapping commit. There were 54,092 successful reads across the eight
  runs. A green rerun cannot resolve these two incidents.
- [x] Restore optimized worker timing coverage. Runs 1819 and 1823
  showed WAL activity only on replay. A stripped ReleaseFast regression
  linking two static libraries reproduced split thread-local counters.
  Preventing inlining alone failed. Native clients now import one hidden
  storage-engine definition for each collector. Run 1827 measured WAL
  appends on 419/419 native jobs, 419/419 projections and 160/160 replay
  jobs. Repeat with the small fixture and `ANTFLY_SLOW_OPERATION_MS=0`.
  The test requires nonzero append samples for both consensus paths.
  Discard pre-fix cross-library counter comparisons.
- [x] Locate an actual durability stall. In run 1829 (paced, no observed
  compiler overlap), batch 538 took 3.157 s in the coordinator. During
  that window separate apply and projection workers spent 2.618 s and
  2.612 s inside file sync, with WAL lock waits of 2 and 1 microseconds.
  Append timing includes sync. The cached LSM sync metric covers the
  whole synchronous append and can omit other stores. The 1,200 writes
  and 5,382 correct reads passed the fixture. Commit p99 was 557 ms.
- [ ] Determine recurring delivery costs independently of rare sync
  stalls. Runs 1828–1833 had 29,761 correct reads and 7,200 writes.
  In 22 of 552 slow windows a retained apply, projection or replay event
  showed file sync above 100 ms. Only 1829 passed the compiler guard.
  The 1828 and 1830–1833 timings cannot establish pacing impact.
  `delivery_ack_ns` is a subset of `delivery_ns` covering acknowledgment,
  sealing and any inline retirement. Exclude it from top-level sums.

- [x] Runs 1790–1792 repeated both stalled-worker profiles and both
  deadline checks after the log framing change. Run 1793 returned
  754 correct reads and retired 44 decisions with empty failure and
  wait counters. All 15 exporter and profiler tests passed.
- [ ] Confirm phase attribution on an optimized build and measure
  default logging overhead with terminal tracing disabled. Investigate
  the fixed-rate commit regression before activation.

- [x] Run 1788 passed all 195 tests across 144 steps. Run 1789 checked
  public write and coordinator IDs, phase sums, query and scan identity,
  metrics and CLI with a zero log threshold. 658 correct reads and 44
  retired decisions. Run 1786 had assumed every seed write touched every
  shard. Its 16-shard table had four participants per seed transaction.
  One 3.81 s Debug coordinator span spent 2.08 s deciding and 1.41 s
  delivering. Run 1787 exposed two concatenated JSON records. The new
  buffers keep the prefix, bounded record and newline together for
  ordinary stderr output. This does not guarantee atomic writes across
  arbitrary pipes, short writes or external log multiplexers.

- [x] Run 1773 passed 161 Zig tests across 124 build steps, including
  the bounded profile overflow check. Slow records exceeding 4 KiB
  retain timing, trace identity and failure cause with
  `detail_truncated: true`. Run 1774 verified CLI, metrics and log
  correlation with 815 correct reads, 40 replacements, 44 retired
  decisions and no reported waits across four and sixteen shards.
- [x] Runs 1775 and 1776 independently held an ordered Raft commit and
  projection for ten seconds. A sibling completed three writes,
  read barriers and histogram requests during each pause. Matched
  the slow event to a recorder sample by group, end time and duration.
  Verified position, CPU when available and queue and execution
  histograms. The first attempt lacked a metrics listener and could
  not drain the incident. The fixture now enables one for the recorder.
  Run 1777 passed the one- and two-shard deadline cases.
- [x] Run 1780 passed 195 tests across 144 steps including the mounted
  QuePaxa durable position check, replica restart and the 20 KiB bound.
  Runs 1781 and 1782 matched Raft commit and projection events to
  the correct index, timestamp and group, with pre- and post-trigger
  process samples captured for both.
- [x] Run 1784 passed all 33 mounted QuePaxa tests. While the real
  increment waited ten seconds before application, a sibling wrote and
  completed its read barrier. Verified the original group's slow apply
  duration, outcome, position and low thread CPU when available.
- [ ] Demonstrate bounded profiling
  overhead under identical load. These Raft checks exercise a sleeping
  worker, not the cause of the intermittent release timeout.

- [x] At `02928bd926`, the stripped diagnostic build passed 160 tests.
  Four and sixteen shards returned 792 correct reads and retired all
  44 decisions. Both deadline fixtures produced the expected 504.
- [x] The optimized run 1763 completed 1,200 replacements and 24,694
  correct reads (121.24/s) without competing compilers or internal
  timeouts. Admission, materialized, exact and confirmed commit p99 were
  122, 137, 456 and 607 ms respectively. All 201,447 repins were for
  disjoint logical windows. The 1,287 ms admission included 776 ms
  of alignment and 306 ms of capture. These results miss all four
  performance gates. Request volume changed with latency.
- [ ] Compare under fixed offered load. At 100 ms per reader the
  pre-scheduling-change control `9c9af56d4b` failed at batch 47 after
  207 correct reads. A write returned 503 with unknown outcome, a read
  returned 504 and internal apply and read-index waits expired.
  Run 1765 on `02928bd926` returned 6,865 correct reads. Compiler
  overlap invalidated its timing at batches 680 and 690. The earlier
  timeouts remain unresolved.

- [x] At `9c9af56d4b`, both four- and sixteen-shard diagnostic runs
  verified the trace identity from admission through all exact scans,
  and 667 reads completed with 44 decisions retired. The ranked cohort
  and snapshot suites passed 160 tests. Backend accounting passed 688
  tests with 24 skipped. A separate linked descriptor test passed.
- [x] Run 1759b on the same optimized revision recorded 5,251 correct
  reads during 1,200 replacements. Of those reads, 3,915 needed
  alignment. All 192,909 reacquisitions were disjoint windows. None
  were attributed to missing windows, physical replay or a requested
  floor. A competing compiler invalidated the timing comparison.
- [ ] At a fixed 100 ms minimum reader period, run 1778 on `9c9af56d4b`
  completed 4,481 correct reads and 1,200 replacements with no compiler
  overlap. Admission, materialized, exact and confirmed commit p99 were
  214, 221.5, 487.7 and 196.9 ms. Two recovery reads were unavailable.
  Run 1779 on `02928bd926` completed 6,269 correct reads. Another compiler
  overlapped 29 samples, excluding this run from performance comparisons.
  A write measured 1,547 ms wall and 6.2 ms calling thread CPU with zero
  instrumented backend wait. This cannot identify the cause of the delay.
- [ ] Run 1783 completed the fixed-period pair with 1778. No compiler
  overlap. On `02928bd926`, 6,705 correct reads (32.86/s) and 1,200
  replacements. Two unavailable recovery reads. The four p99s were
  200.5, 227.4, 527.2 and 704 ms. A 1,034 ms admission included 723 ms
  of alignment backoff with 154 disjoint repins and no physical lag.
  A 2,190 ms write used 10.4 ms calling thread CPU. Write tail latency
  regressed versus the 196.9 ms control. These are two consistency
  builds with different scheduling and trace plumbing, not upstream
  baselines. Isolate those variables before attributing causation.
- [ ] Verify query-to-scan identity across retries, failure-side admission
  details, client and owner spans, metadata metrics and removal of the
  extra scheduling floor between slices of one sweep.
- [ ] Repeat release timings with no compiler overlap. Keep checks for
  disjoint intervals, incomplete diagnostics and publication correctness
  separate from throughput.

### Fresh distributed cutover

The release targets fresh Raft and QuePaxa clusters. There are no known
deployed distributed tables to convert. Earlier migration runs below are
historical qualification evidence. Online conversion of legacy distributed
tables and rolling upgrades from experimental protocol versions are out of
scope. Preserve existing Lite data and ordinary single-request reads.

- [ ] Persist the requirement for native visibility at distributed table
  creation. A table waiting for its initial owners must never serve through
  legacy routing. Admit the first write only with a complete native cover.
- [ ] Resume interrupted creation and transaction decisions from durable
  state after leader or voter loss. No catalog scan to migrate existing
  tables. Remove migration-only options and compatibility probes after
  separating them from recovery checks.
- [ ] Start clean Raft and QuePaxa clusters with default settings. Verify
  the first single-shard write and multi-shard transaction, split rollback
  and completion, failover and cold reopen. Repeat #2164 during writes.
- [ ] Open an existing Lite database and verify unchanged writes, search,
  permissions and recovery without distributed configuration.

**Main implementation evidence** (release gates remain open)

- Run 1575 passed 161 build steps with 200 test passes under
  `-Dstatement-timeline=fresh -Dstatement-mounted-migration=true`.
  This covers metadata, statement admission, ranked cohorts and mounted
  workers, including isolated QuePaxa prefix validation. Run 1576 exposed
  a duplicate control-loop error case in the full distributed build.
- Run 1578 passed 63 build steps including queue ordering, cold reopen,
  DROP and fresh-only selection. It did not test loss of leadership after
  PREPARE. Review found that retiring a prior frontier removed queued work
  too early. Run 1579 identified a missing storage projection and child
  query policy in the distributed build. Run 1580 passed 112 steps
  with the queue repair and interrupted PREPARE regression.
- Run 1584 passed 124 steps including 63 retained-reader tests and 80
  additional test passes. Run 1587 explicitly requested published reads
  and passed 500 checks over 20 replacements on four Raft shards. The
  implicit request returned 422 because a coordinator admission hint
  leaked into storage capability checks. Run 1590 passed the implicit
  request after correcting that leak. All 550 reads across 20 replacements
  were exact (429 materialized, 121 scans).
- On 16 shards run 1592 hit a preparation 409 at seed offset 10,000.
  Run 1593 completed 722 correct reads over 100 replacements, but compiler
  overlap invalidated timing. Recheck after separating superseded diagnostic
  cache refreshes from real topology conflicts. No mutation retry is allowed.
- Run 1596 completed all 100 replacements, 709 exact reads and both
  sentinel checks after the refresh fix. Compiler overlap again invalidated
  timing. Run 1597 passed all 180 cases across the mounted Raft, QuePaxa,
  ranked and retained suites. Runs 1599 and 1602 passed owner election and
  committed participant loss on fresh local Raft clusters.
- Run 1604 passed live and crash-after-acknowledgement checks. Hold
  follower delivery, prove one durable decision and no seal or retirement,
  then restart and issue one at_least histogram using the original receipt.
  Repeat on QuePaxa and a remote coordinator before declaring parity.
- Run 1600 rejected a restored table that answered through legacy routing
  before initialization. Require a new timeline after all ranges restore
  and rejection of the pre-restore floor. Runs 1605, 1608 and 1611
  exposed a build boundary. The API kernel constructs staged restore
  plans separately from the distributed runtime. Both must use the
  destination policy before the plan is hashed. Run 1617 rebuilt all
  86 steps with the API kernel policy. Run 1618 passed the three-voter
  restore regression. It rejected the original revision token without
  returning data and read the next hourly bucket on all three nodes
  using the restored timeline as a lower bound.
- QuePaxa run 1607 failed during mounted PREPARE. The authenticated
  catalog listener omitted its verification capability. With enforced
  verification advertised, run 1612 passed initialization, committed
  the seed and verified its histogram. The test then lacked retirement
  events. With the same observation fixture as Raft, run 1614 passed
  both disjoint participant loss cases on seven data voters. A decided
  commit recovered. An orphan prepare served 60 exact reads before
  abort, seal and retirement. This tests full delivery and orphan
  recovery, leaving early proposal acknowledgement as a separate gate.
- Run 1619 passed the public API document identity and restore suites
  (132 and 82 tests, zero leaks). Verify the accepted proposal carries
  a revision token and the synchronous pending response omits it.
- Run 1620 reproduced ReadUnavailable while holding the Raft driver
  mutex. Runs 1621 and 1623 passed all five mounted-writer tests with
  a revocable leadership observation. The latter recreates a same-ID
  group at the same term and commit position on a different log. Run
  1622 had assumed the in-memory fixture persisted Ready without a
  storage hook. The corrected fixture explicitly commits on both mounts.
  Qualify repeated leader churn and cold binding under sustained load.
- Fresh creation persists a required-timeline marker. An initialization
  index keyed by metadata group and table ID tracks marked tables from
  CREATE through PREPARE. Activation and DROP remove work atomically.
  The cursor is disposable. A new leader checks for a durable preparation
  before attempting initial installation and revalidates owner identity.
  A pending table may be placed but must reject ordinary data access.
- The fresh comparison arm rejects even one successful legacy query.
  The first query after CREATE readiness must succeed. A pending
  response is resolved by observing metadata, without resending CREATE.

- Run 1624 passed all 102 build steps and 80 cohort tests with the
  remote decision handoff. Run 1625 verified that a Raft frontend
  leading neither group could submit once, acknowledge and crash.
  All three voters served the revision floor after recovery. Run 1626
  passed both seven-voter QuePaxa cases with disjoint placements,
  including a dropped acknowledgement and coordinator replacement.
  Run 1627 stopped at the disk guard. After cache cleanup run 1631
  passed both live and cold-restart floor tests. Run 1632 completed
  599 exact reads over 20 replacements with both sentinels correct.
  These runs used the initial handoff binary before deadline and
  placement refresh refinements.

- Run 1630 passed 102 build steps and 80 cohort tests at `3380f8b185`.
  Run 1635 passed QuePaxa commit, proposal and lost-reply cases.
  Raft runs 1634 and 1636 both returned 503 before the proposal on
  the second frontend's first read after full-index seed. Run 1636
  logged `StorageReadTemporarilyUnavailable` at span acquisition.
  No read had been admitted. Distinguish a pending cached projection
  from a genuinely incomplete activation before retrying any execution.

- Run 1637 completed 1,915 exact reads and both pairs of final checks
  over 100 replacements on 16 shards. Concurrent compilers invalidated
  timing. Run 1633 passed 138 steps and 123 tests without leaks, including
  saturated maintenance, recovery worker exhaustion, duplicate admission,
  release and reacquisition. Run 1638 passed the commit, proposal and
  lost-reply disjoint QuePaxa cases with recovery isolation enabled.

- Run 1639 passed 80 tests with the pending read projection treated
  as a cache miss. Across 1640–1642 four clusters completed, while
  three stopped on the initial write with `transaction_precommit_aborted`.
  The traced failure showed no completed placement or participant
  PREPARE. Cached transaction routing and Raft validation could both
  reject a pending projection without asking the authority.
- Run 1643 passed all 139 steps and 92 tests after closing both write
  paths. Run 1644 passed five consecutive fresh three-voter Raft
  clusters, including the first seed, cross-frontend histogram,
  remote proposal, crash and revision-floor reads. Run 1645 passed
  the synchronous, proposal and lost-reply cases on disjoint QuePaxa
  groups. These are local regressions. Sustained qualification and
  independent release-branch checks remain open.

- Run 1646 completed 1,263 exact reads and 100 replacements on 16
  shards with both pairs of final checks correct. Timing was rejected
  because four external Zig processes were detected at every sample.
  Run 1647 passed live and cold-restart reads at the acknowledged floor.

- At `c0d77fa82c` run 1648 passed four split cases covering rollback,
  copy overtaken with and without election, and a pending decision.
  Run 1650 stopped at the legacy zero-failure setup assertion before
  ingestion. A temporary trace classifier accepted only initial
  pre-activation span rejections in tagged and restart fixtures.
  It was removed after the CREATE readiness repair.
  Run 1651 recorded 20 pre-activation rejections across three clusters,
  then passed 266 restart-fixture reads and 359 and 242 tagged reads
  on four and sixteen shards. No mixed batch was observed.

- Run 1649 built the optimized fresh server at `700aa36937` with
  `zig build antfly --release=fast -Dstatement-timeline=fresh -Dstrip=true -j1`.
  Run 1653 used the isolated Raft comparison fixture with
  `ANTFLY_COMPARISON_ARM=fresh ANTFLY_COMPARISON_SIZE=release`.
  Across 120,000 documents on 16 shards and 1,200 full-index replacements,
  4,804 materialized and 464 forced scans were exact. Both sentinels and
  final checks passed. Two recovery reads reported unavailable internally.
  No measured request failed. Before seeding, placement took 4,032 ms
  after CREATE and returned 13 setup 503s. The comparison failed the
  compiler-overlap guard at all 121 samples. Diagnostic p99 values were
  224 ms materialized, 510 ms exact and 215 ms full-index writes, with
  33.69 correct reads/s and 3,201,104 KiB peak combined RSS. Tracing was
  disabled, so this gives no acquisition p99. Repeat on an isolated host.

### Fresh CREATE and route acceptance

- [ ] A marked table requires both placement and an activated timeline
  before successful CREATE readiness. Preserve the committed-pending
  response on timeout. Keep the exact table visible for administration,
  recovery and DROP while it is pending. Require zero unavailable probes
  after successful creation on both transports and both consensus engines.
- [ ] Preserve the activation requirement, authoritative lineage and
  native execution descriptor over metadata RPCs. A stale pending
  projection gets one authoritative confirmation within the original
  budget. Pending authoritative state cannot serve. Valid positive
  projections retain their local fast path.
- [ ] Verify activation through the durable CREATE queue on both engines.
  Recovery-only servers resume preparations by physical table ID. Prefix
  selection and migration recipes below are historical. For new clusters
  use `-Dstatement-timeline=fresh`.

**Main evidence with fresh activation enabled**

- Run 1655 passed 116 build steps and 99 tests. The first run exposed
  an invalid fixture incarnation. Use lowercase hexadecimal for metadata
  identities. Run 1661 passed both remote route tests. Run 1664 passed
  three metadata tests, including both RPC conversions and placement
  recovery after updating a stale reconciler test to use RestoreReadiness.
- Run 1657 reproduced CREATE repair debt on all eight Raft fixtures.
  Synchronous reconciliation attempted to discover serving groups before
  activation, timing out with CatalogRoutingSnapshotTimeout. Hand marked
  tables to the structural worker while pending. Retain the existing
  deadline and report committed visibility pending if it elapses.
- Run 1659 passed seven cases. On 64 shards a 202 was followed by
  a successful GET of the table definition before activation. The client
  wrongly treated catalog presence as readiness. TableStatus now exposes
  `statement_ready` for marked tables. A false value means installation
  is pending. GET skips runtime probes in that state. An absent field
  preserves the original behavior for unmarked tables. This signal says
  nothing about index freshness or the caller's authorization.
- Run 1663 passed all eight strict Raft fixtures. Every first query
  observed an active timeline on 4, 16, 32 and 64 shards. Restart and
  tagged tests passed 532, 404 and 331 reads respectively. Runs 1665
  and 1666 passed cross-coordinator floors and restart on fresh Raft
  and QuePaxa clusters. Run 1668 passed three remote proposal and
  crash repetitions. Run 1671 passed disjoint commit, proposal and lost
  acknowledgement cases. Run 1672 passed 564 reads across 20 replacements
  with no setup rejections, admission waits or scheduling failures.
- Run 1670 passed 102 OpenAPI steps after regeneration. The joined spec
  had an orphaned PDF description and stale generated receipt types.
  Regeneration repaired both. The Go OpenAPI package tests and Python
  generated-client checks passed. Go and Python round trips preserve
  false readiness, opaque commit floors and per-shard freshness.

**Integrated candidate `f14999f5c6` (upstream `38e1af4a47`)**

Run 1673 passed 116 steps and 99 tests with
`zig build antfly-api-ranked-cohort-test antfly-statement-frontier-worker-test antfly -Dstatement-terminal-trace=true -Dstatement-timeline=fresh -Dstrip=true -j1`.
The API changes are in `bcb52c0aef`, the routing and activation changes
in `9472903cba`, and the test-only restore readiness fix in `6e31258c26`.
The TypeScript declaration matched pinned generation before formatting.
Python lint reported the same 43 diagnostics as the base across the
five touched fixtures. The helper suite passed 59 with three environment
dependent skips.

| Run | Main acceptance evidence |
|---|---|
| 1674 | Four split regressions passed, including rollback, copy overtaken across an election and a pending commit. |
| 1675 | Small and medium passed 232 and 280 reads. All 44 decisions retired with no pending work. |
| 1676–1677 | Blocking commit and projection individually left a sibling workload progressing. |
| 1678 | 120k smoke passed 226 reads. All 44 decisions retired. |
| 1679 | 120k sustained passed 19,954 reads across 1,200 replacements. All 1,224 decisions retired. No failed statements or internal apply or read-index timeouts. |

Runs 1682–1683 rebuilt grepaf and passed all five local Sources
checks with `GREPAF_TEST_BINARY` set, including ranked and distributed
read evidence, per-operation consistency, Calendar visibility revocation
and Microsoft consent revocation. These fixtures do not verify production
connector health or a second employee's authorization.

To reproduce 1679 from `zig` using the stripped debug binary above:

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_E2E_STATEFUL_RAFT=1 \
ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 \
ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation ANTFLY_HOURLY_BATCHES=1200 \
ANTFLY_HOURLY_RETIREMENT=1 ANTFLY_HOURLY_FORCE_SCAN=1 \
python -m pytest -qs e2e/antfly/test_hourly_statement.py::test_hourly_statement_versions -k distributed-120000-16-20
```

The 16-shard workload overlapped up to 14 commits with one scan. Debug
p99 was 383 ms for 19,797 materialized queries, 4,261 ms for 157 forced
scans and 649 ms per full-index batch. Recovery recorded nine unavailable
reads (seven participant-stage and two driver-busy observations). These
diagnostics do not qualify release latency, sustained memory pressure or
isolated-host performance. Repeat the optimized comparison after the
cutover and use the dedicated proposal workload for acknowledgement cost.

### Published admission design

The HTTP default keeps the existing read barrier for legacy tables.
On an active timeline, ordinary ranked and aggregation requests can
instead use a locally completed prefix, including a prefix behind commit.
Validate lineage, mount, term and completion before accepting the pinned
storage window. Plan from the original request before the shard planner
removes a minimum revision. A join companion, graph reader, continuation
or explicit floor keeps its original admission requirements. A planner
that declines the query restores the barrier outside the read activity
and checks the route again before fallback.

A cached pre-activation range cannot prove that the table is still
pending. The outer session refreshes that projection before pinning
readers. Its children cannot refresh independently. Likewise, a cached
pending participant invalidates the entire transaction placement fast
path. Raft decision checks then send the original complete route to
metadata without claiming a verified revision. The authoritative view
must still reject a missing timeline. No mutation or query is replayed.

An owner can advertise support during ranked preparation. Use the same
authenticated capture operation with an acknowledged capability bit.
Missing support retains quorum admission. A response that omits the
requested confirmation cannot prove a published capture. Losing a mount
or term invalidates the proof. Local mutex contention can delay a check
only within the remaining statement budget.

For an independent timeline read, negotiate owner-local pinning during
ranked preparation. The owner authenticates the prepared token, checks
the original connection and acquires a short published fence. It captures
a ranked reader against the prepared query's budget, validates both
leases and releases the fence before encoding the response. A lost
response may retain the bounded reader until cleanup or expiry. It cannot
retain a mutation fence across network delivery. The reply must confirm
the negotiated mode. The coordinator validates the returned proof and
intersects all visibility windows before execution. Authorization and
placement checks at delivery remain mandatory.

Keep the exported fence protocol for physical overlap, companions, graph
bindings and peers lacking owner-local pin support. An ambiguous failure
after dispatch must close the preparation. Never downgrade or replay
that pin against the same token. Test cleanup on budget exhaustion,
connection mismatch, cancellation, incompatible windows and sibling
failure. In the disjoint workload, distinguish owner-local pins from
exported fences using bounded operation counters.

Raft binds the first successful published capture on a mount to the
local leader term. The existing applied-read tracker owns a reference to
that observation. Steady-state captures sample completed application and
check revocation under the tracker lock. Neither a delivered entry nor an
uninstalled snapshot advances this cursor. Step-down invalidates the
observation before changing role. Unmount retires the apply slot before
removing routing identity, including on control-plane removal that retains
physical storage. A cold lookup revalidates the current mount under the
driver lock and seeds only completed storage progress. The observation
is local and cannot authorize a linearizable read.

Recovery reuses the applied-read tracker for a narrower purpose. Under
the driver mutex, certify that the nonzero completed position is within
the committed prefix and belongs to the current leader term. Newer
entries can already be queued. Follow the monotonic completed position
while that mount and leadership observation remain live. A published
reader alone cannot establish the current-term requirement. A new term
needs a new applied entry and mount retirement clears the binding.
A busy cold driver yields a retryable observation before catalog work.

This cursor authorizes only continuing a maintenance job. Participant
reads retain their quorum round and exact validation. Each proposal
rechecks its original decision, ownership and admission gate. QuePaxa
recovery continues to verify its mounted quorum independently.

### Commit acknowledgement

For a fresh multi-shard public proposal, the coordinator applies COMMIT
durably before it can transfer delivery to a bounded recovery worker.
Check the original owner fence, transaction ID, timestamp, coordinator
ordinal and ordered roster. A successful transfer returns HTTP 202 with
`committed_pending` and an opaque `revision_token`. A caller may pass
that token as `minimum_revision_token` in an `at_least` query. The
token identifies the logical commit instant and confers no access.
Publication waits for safe participant visibility, including resolution
of earlier decisions. A queued job is a scheduling hint. Durable records
must suffice to resume the decision after process loss.

A frontend that does not own the coordinator routes one authenticated
handoff to the coordinator group. Only that owner can accept the job.
Bind the receipt to the entire request, including its original fence
and ordered participant set. Use the caller's remaining deadline for
placement refresh, transport, verification and response. Refresh routing
only before dispatch. An ambiguous reply provides no proof of acceptance.
Never send a second handoff. Before foreground completion retires the
decision, use the existing bounded participant reader to recover the
commit instant independently. Verify the original fence, decision ID,
commit version, coordinator ordinal and ordered roster. Return a proven
floor on either a pending or a completed response. If that read also
fails, preserve the known commit result without inventing a floor.
A recovered floor never authorizes skipping foreground delivery.

If a leader cannot validate or schedule the handoff, continue delivery
in the foreground. Require durable follower acknowledgements for that
delivery. A bare proposal cannot prove that a participant applied the
decision. A verified receipt arriving after the handoff deadline still
establishes the minimum revision, but cannot defer delivery. Propagate
request cancellation through peer lookup and consensus waits. Recovery
owns any remaining durable decision after the request exits.
Never abort or replay the mutation after commit.
Preserve stronger guarantees for `write`, `query` and `full_index`.
Stable sessions, restores and externally owned decisions retain their
completion protocols. Qualify decision delivery separately from the
full-index comparison workload, which still waits for index visibility.

### Recovery scheduling

An irrevocable decision permits proposal acknowledgement. A synchronous
write still waits for participant application. Full-index acknowledgement
also waits for the requested coverage. Neither visibility nor coverage
depends on retiring a completed decision. For an eligible same-table
ephemeral operation with a complete participant roster, the foreground
hands the roster to a bounded worker after these barriers. Capacity denial
keeps the work inline. Strict and retained transactions remain synchronous.
Both paths seal the coordinator before retiring followers, then retire
the coordinator last. A lost handoff leaves the durable decision available
for ordinary recovery. An uncertain seal cannot authorize retirement.

Transaction resolution and retirement share one duplicate check per
server. A decision can be executing in only one of the two stages.
Retiring sealed records uses ordinary maintenance workers and at most
half their capacity. Recovery of unresolved records reserves two workers
independently of retirement. Charge both against the runtime's aggregate
thread budget at configuration time and create the executor on demand.
Default reservations total 254 of 256. Custom profiles using the last
two slots must rebalance them. Each accepted job records its executor
for joining. Both executors use the same owner shutdown, cancellation
and cleanup protocol.

Start the resolution deadline at submission. Compare the exact coordinator
group and transaction ID in a bounded 64-slot table. Hold its lock only
for duplicate detection and slot reservation. Unrelated IDs that hash to
the same slot must progress independently. A capacity rejection or expired
job cannot remove the durable work. A later owner
can rediscover it. Under pressure a proposal that cannot hand off must
continue ordinary delivery. This reserve isolates scheduling only.
Qualification must still include contention for storage and peer RPCs.

### Admission and execution targets

- [ ] Ordinary published reads choose a common logical instant from
  completed storage windows. Require no synchronous ReadIndex, quorum,
  transaction cleanup or publication-history lookup on this path.
  Check route, owner incarnation and authorization at delivery. Preserve
  stronger barriers for explicit linearizable operations. A minimum
  revision may wait within its caller's deadline.
- [ ] After a durable shared commit decision, acknowledge the transaction
  with its minimum revision. Resolve prepared participants asynchronously
  under a bounded, independently scheduled recovery budget. Verify a lost
  acknowledgement followed by coordinator replacement and read-your-writes.
- [ ] Exercise per-shard overload with independent consensus, reader,
  foreground write, recovery, replay, flush and compaction budgets.
  Block one shard and require progress on healthy siblings. Use exact
  temporal corrections for inserts, updates and deletes at the pinned cut.
- [ ] On an uncontended host, run the optimized 120,000-document,
  16-shard workload. Target p99 below 20 ms for acquisition, 50 ms for
  materialized histograms, 200 ms for exact histograms and 250 ms for
  cross-shard commits. Record CPU and wall time separately. These are
  targets, not measurements. Reject any mixed batch, wrong bucket,
  unauthorized result, avoidable timeout or avoidable 503.

#### Main qualification after upstream `38e1af4a47`

| Acceptance check | Evidence | Status |
|---|---|---|
| Wave and recovery instrumentation after run 1743 | Run 1744 passed all 156 Zig tests. Run 1745 verified profile wave accounting, CLI plans, structured logs and Prometheus metrics at a zero threshold on four and sixteen shards. 515 reads and 44 retirements without public failures. Offline OTLP conversion checked against 20 real fixture spans. Larger sustained test predates these extra fields | Partial telemetry coverage |
| Full #2164 on `86d8c8789f` | Run 1743 completed 26,283 correct reads during 1,200 replacements in 585.375 s. No public failures. 1,224 decisions retired and 13 commits during one exact scan. Eight internal recovery reads unavailable (six resolution and two coordinator) | Main functional pass, recovery open |
| Load and resources in run 1743 | Peak combined RSS 2,126,944 KiB and allocated disk 898,908 KiB. Eight metadata WAL drops. After retirement data disk fell from 761,592 to 630,560 KiB over 60 s. P99 materialized 460 ms, forced exact 6,636 ms, batch 1,125 ms. Three additional stale-index fallbacks | Resource fixture pass, latency open |
| Merge of `fffcdac7a2` into `86d8c8789f` | Regenerated SDK and tested its oapi package. Run 1742 passed all 124 stripped fresh build steps and 154 tests with no reported leaks | Main component pass |
| Statement tracing and admission counters | Build 1747 exceeded the recorder budget. Run 1749 restored the 20 KiB bound at 128 events. Run 1750b passed 124 steps and 157 tests plus both timeout cases. Run 1752 verified matched admission and execution IDs, CPU metrics, aggregation routes, CLI profiles and redaction on 4 and 16 shards. 511 reads, 44 retirements, no failures. Mach-O still warns about duplicate weak accessors | Partial. Cross-process OTLP correlation tested with synthetic owner records. Full remote and hosted coverage outstanding |
| Sampling | Run 1748 sampled a local Raft data process for six seconds. 57 samples, up to 71 paired threads, no truncation. Eight exporter and sampler tests passed including live Darwin and synthetic Linux counters. 33 hourly helper tests passed | Linux live sampling and request-level off-CPU stack attribution outstanding |
| HTTP availability on main | Run 1746 at `b0bec3221c` passed all 124 steps and 157 Zig tests. The isolated Raft deadline fixture initially lacked owner enrollment. Run 1746b enrolled the owner and verified one event and one counter increment per forced timeout on one and two shards | HTTP 504 verified locally. Full 503 cause coverage outstanding |
| Native execution telemetry before Azure merge | Run 1734 passed 154 Zig tests including the recorder, profile opt-in, metrics and retained reads. Run 1738 rebuilt the CLI for aggregation-only queries. Run 1740 verified CLI profiles, Prometheus worker and scan samples, positive physical row counts and JSON logs at threshold zero. Four and sixteen shards returned 253 and 512 correct reads across 40 replacements. All 44 decisions retired | Main functional checks only |
| Intermittent recovery | Runs 1736 and 1739 still observed one and two unavailable internal recovery reads respectively. Run 1737 aborted and retired a QuePaxa orphan after 59 exact reads via separate fence and pin calls. This does not qualify the single-RPC path or explain the prior 504 | Open |
| Cross-module telemetry | Runs 1729–1730 showed zero query counts despite completed execution. Run 1732 observed both query and ranked counters after sharing collectors. The four-shard and sixteen-shard fixtures verified 246 and 580 reads with 40 total replacements and 44 retirements. No public failures. One unavailable coordinator recovery read | Intermediate main build only |
| Full #2164 before owner-local pinning | Run 1722 on the stripped debug server from `fa1f78b3a5` verified 29,236 reads, 1,200 replacements and 1,224 retirements. Zero public failures. Twenty temporary recovery reads failed across coordinator (4), resolution (15) and retirement (1) | Correctness pass only |
| Tail latency in run 1722 | Materialized p99 849 ms, forced exact p99 16,423 ms and maximum 23,698 ms, batch p99 3,078 ms on a busy host. Cause unproven | Diagnostics required |
| Retirement and cancellation on `fa1f78b3a5` | Run 1717 passed 82 tests including 15 probes for 16 owners. Run 1718 passed 90 tests covering shared routes and Raft safety barriers. Run 1719 built the stripped fresh server in 86 steps | Main component pass |
| QuePaxa coordinator replacement | Run 1720 passed commit, proposal and lost acknowledgement. A read returned HTTP 504 during orphaned prepare. Run 1721 retired the orphan after 49 exact reads, with a maximum retained-read RPC of 3.18 s. Require a cause and regression before qualification | Open |
| Timeout evidence | Three Python checks passed including a missing owner log. Keep the original failure, HTTP category and bounded per-owner admission and recovery counters without printing response bodies | Fixture pass |
| Recovery cursor on `2075393967` | Run 1711 passed all eight Raft barrier tests, including cold recovery behind the commit head, completion under driver contention and invalidation on step-down and remount. Run 1712 passed 86 build steps | Main component pass |
| Decision and split recovery | Runs 1713–1715 passed both lost-receipt and frontend-loss cases, live and restart minimum reads, and all four Raft split races | Main Raft pass |
| Full #2164 on `2075393967` | Run 1716 passed 21,542 reads over 1,200 replacements with no public failures, mixed versions or incorrect buckets. No driver-busy or initial-proof misses. All 1,224 decisions retired | Main debug correctness pass |
| Full #2164 on `1bcae6401b` | Run 1708 verified 27,351 reads and 1,200 replacements. All 1,224 decisions retired, no public failures or mixed buckets | Main debug correctness pass |
| Combined candidate `1bcae6401b` | Run 1701 passed 86 build steps. Run 1702 hit the 20 GiB fixture guard. After reclaiming generated objects, run 1703 passed live and restart minimum reads, with 21 decisions retired and none pending | Main cluster pass |
| Concurrent execution | Run 1704 passed 251 small and 378 medium queries, including 83 forced exact scans, with zero admission waits, mixed histograms or public failures and all 44 decisions retired | Main debug correctness pass |
| Blocked storage work | Runs 1705 and 1706 each held one Raft group for ten seconds during commit and projection respectively. A sibling group acknowledged a full-index write, served a point read and answered a query before release | Main Raft pass |
| Split races | Run 1707 passed signed rollback, a copy overtaken with and without election, and a pending transaction during split | Main Raft pass |
| Minimum-revision acquisition | Run 1698 passed 82 tests. Five owners had a valid earlier intersection. Only the three ending at the requested minimum reopened. Both explicit and default published warmups passed | Main component pass |
| Independent resolution scheduling | Run 1695 verified that distinct transactions with colliding scheduler hashes can both progress, with exact duplicate suppression | Main component pass |
| Canceled and late decision reads | Run 1696 passed 89 tests and 143 build steps. Cancellation removed the registered Raft waiter. A late receipt retained the original floor without deferring delivery | Main component pass |
| Lost handoff response with healthy followers | Run 1697 dropped one successful receipt while background follower delivery was disabled. Raft returned 201, every frontend verified the new hour at the returned minimum and both decisions retired | Main cluster pass |
| Pinned storage cancellation and cold sort admission | Run 1687 passed 192 tests | Main targeted pass |
| Verified commit floor independent of worker acceptance | Run 1690 passed 102 build steps and 82 tests, including failed readback and recovered floor | Main targeted pass |
| Raft proposal, per-write minimum and crash recovery | Run 1700 verified pending handoff across frontend loss. Run 1691 passed both fixtures, 21 live decisions retired, zero pending. The 20 rotations measured 154 ms proposal p99 and 147 ms minimum-read p99 | Small debug fixture |
| QuePaxa disjoint voters | Runs 1692 and 1699 passed proposal and lost reply. One dispatch, independently verified floor, coordinator replacement and reads through all frontends | Main targeted pass |
| Concurrent correctness | Run 1693 passed 238 small and 511 medium reads without waits or failures | Main targeted pass |
| Full #2164 workload | Run 1694 passed 27,801 reads over 1,200 replacements across 16 shards and 120,000 rows. Zero public failures or incorrect buckets. All 1,224 decisions retired. Up to 14 commits during one scan | Main debug correctness pass |
| Idle optimized comparison | Competing compiler processes, high load and insufficient free space for three more fresh builds | Open |

Run 1716 repeated the run 1708 command after moving recovery onto the
completed-term cursor. The four readers completed 47.94 queries/s for
449.332 seconds. There were 21,381 accelerated histograms (372 ms p99),
160 forced scans (3,961 ms p99), and one ordinary request served by the
exact fallback during temporal lag (1,738 ms). Full-index batch p99 was
679 ms. Up to 13 commits overlapped a scan. Three background participant
observations returned unavailable. The stage alone cannot distinguish a
peer route miss from a quorum or observation conflict. No ReadIndex
timeouts or recovery driver misses occurred. This is a correctness result
on a busy host. Relative speed and optimized targets remain unqualified.

Run 1710 caught a busy cold driver being reported as a lost leader when
the apply tracker was absent. Run 1711 corrected the error classification
and added a test with queued work before first recovery. Reproduce under
`zig/` with
`zig build antfly-data-runtime-test -Dtest-filter="published Raft prefix survives driver contention" -Dtest-filter="data raft read safety barrier" -Dstatement-timeline=fresh -Dstatement-terminal-trace=true -Dstrip=true -j1`.

Run 1708 used the same stripped debug build and 16-shard workload
as 1694. Reproduce with `ANTFLY_HOURLY_BATCHES=1200`,
`ANTFLY_HOURLY_RETIREMENT=1`, `ANTFLY_HOURLY_FORCE_SCAN=1`,
`ANTFLY_E2E_STATEFUL_RAFT=1`, `ANTFLY_E2E_DISABLE_PROCESS_REUSE=1`,
`ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation` and the built
`ANTFLY_BIN` from `zig/`. Run
`python -m pytest -qs 'e2e/antfly/test_hourly_statement.py::test_hourly_statement_versions[distributed-120000-16-20]'`.
The four readers completed 44.54 queries/s in 614.135 seconds.
The 27,168 materialized queries measured 475 ms p99, the 183 forced
scans 4,498 ms and the full-index batches 977 ms. Eleven background
recovery reads encountered unavailability (seven busy drivers, three
participant checks and one initial proof). No ReadIndex timeout was
recorded. The host had competing Zig processes and fell below 20 GiB
free. These results cannot qualify optimized latency or relative speed.

Run 1694 used the stripped debug binary built with
`zig build antfly-api-ranked-cohort-test antfly -Dstatement-terminal-trace=true -Dstatement-timeline=fresh -Dstrip=true -j1`.
The four-reader phase lasted 748.391 seconds. The 27,607 materialized
reads measured 746 ms p99, the 194 forced scans 16,961 ms p99, and
full-index writes 3,484 ms p99. 32 internal recovery reads reported
unavailable (14 participant, 11 driver busy, four completed prefix, three
initial proof). Separate host pressure from execution cost before drawing
a performance conclusion. Default activation and backport remain open.

#### Local admission and measurement evidence on main

- Include a requested logical minimum in the interval intersection.
  Windows use an exclusive upper bound. Replace only the windows ending
  at or below the required instant. When all windows end too early,
  release the cohort before waiting. A joined statement that pinned
  secondary readers under overlapping fences must reacquire both sides
  together. The same rule applies when a compatible cut disappears.
- Cold dynamic sort discovery can request a zero-work preflight to open a
  resident handle. Apply the same installed-timeline, local owner and
  completed-prefix requirements as statement admission. Keep remote
  leader selection unchanged. The probe never supplies a query reader.
  Validate the statement independently. Keep the QuePaxa schema-open
  barrier when the catalog descriptor still needs proof of local replay.
- Parallel hydration passes the statement deadline and cancellation
  explicitly to storage permit admission, including temporal corrections,
  numeric reductions, highlights and vector window lookups. A projection
  is optional. A worker cannot rely on inherited thread-local state.
  Run 1687 passed the saturated queue and permit-return regression among
  110 storage tests. Run 1685 passed 129 build steps including 77 ranked
  cohort checks before the cold sort change.
- Run 1687 passed all 116 steps and 192 tests after the sort change.
  Run 1688 completed 1,002 materialized and 262 forced histogram reads,
  both final queries and both sentinel checks. All 21 decisions retired.
  This small debug run missed all four timing targets under contention.
  One full-index batch returned pending after 7.1 seconds and confirmed
  after 9.7 seconds. The largest recorded delivery phase took 6.2 seconds.
- Run 1689 caught a pending response without a revision on proposal 21.
  The server logged a commit and deferred participant acknowledgement.
  The log does not identify why handoff failed. Require a different
  revision after each rotation and use a 97th row to make the previous
  version distinguishable even when all shards are internally consistent.
- The comparison harness records process CPU deltas for the data and
  metadata servers and elapsed wall time. Isolated mode samples between
  readers and writers. Concurrent mode includes the reader drain.
  CPU includes background work. Interpret short intervals with care on
  systems reporting whole seconds. Run 1686 on the stripped debug build
  returned 60 exact materialized results and 20 exact scans before 20
  replacements on four shards. This validates instrumentation only.
- Inspect `p99_observations` with the raw route counts and outcomes.
  Missing acquisition traces remain unknown. Count confirmed writes
  separately from the initial acknowledgement. Exclude fallback scans
  from materialized latency. Require the full workload and host checks
  above before making a performance claim.

Use the same three acceptance tests across every engine and operator.
Keep the existing statement transaction as the single owner of readers.

| Required property | Latest main evidence | Still required |
|---|---|---|
| No mixed revisions | 1716 passed 21,542 reads across 1,200 replacements. Upstream returned seven mixed histograms in 1492. | Repeat under replacement and revocation on both branches. |
| No avoidable search failures | 1716 had zero public failures and three unavailable participant observations. 1502 returned a 504, 1519 a QuePaxa 503 and 1545 four admission failures. Owner isolation and routing passed focused runs 1550–1551. | Attribute these failures and repeat on an isolated host. |
| Bounded readers with writer progress | 1716 retired 1,224 decisions and overlapped up to 13 commits with one scan. Run 1521 measured peak combined RSS of 2.32 GiB. | Qualify extended retention, replacement and QuePaxa activation. |

- [ ] **Main rollout.** Runs 1455, 1458, 1461 and 1464 failed qualification. Require an isolated
  comparison, investigation of write cost and resolution of the
  intermittent split refusal before the default distributed cutover.
- [ ] **Release branch.** Backport only after the main gates pass.
  Repeat the same correctness, performance and resource tests on v0.3.x.
- [ ] **Applications.** After native qualification, verify the five
  authorized sources, including Slack live results, owner isolation and
  provider revocation. See [connector evidence](#connector-qualification).

### Qualification details

- [ ] **Controlled performance comparison before default activation.**
  Require unmodified upstream, the same candidate with its timeline off,
  and the candidate with native visibility at creation. Use one host, one compiler,
  identical workload and fresh data per run. Reject incomplete runs and
  report correctness separately from latency. Investigate any material
  p99 or throughput regression before activation. See the procedure below.
- [ ] **Bounded foreground work, both consensus engines.** Reserve WAL,
  mutable and rotation capacity before admission. On hard pressure signal
  owner-local debt and yield without scoring overlaps or constructing files.
  Preserve synchronous durability for owners without a worker. Exercise
  full queues and delayed storage while an unrelated shard keeps serving.
- [ ] **Maintenance fairness.** With continuous replay and a nonempty
  flush backlog, require scheduled compaction below hard L0 limits, further
  flush progress after a denied turn, no I/O budget override and eventual
  convergence. Verify detached and externally scheduled owners separately.
  Measure batch and exact histogram p99 under the same load as #2164.
- [ ] **Independent Raft progress.** Hold one shard's native apply for
  ten seconds. Require other groups to tick, commit and serve ReadIndex.
  Do not advance applied state, complete a dependent read, retire the
  blocked incarnation or publish a snapshot over the unfinished entry.
  Require bounded group and host queues, ordered recovery and shutdown
  without abandoning borrowed owners. Verify both library and data host.
- [ ] **Production configuration parity.** Verify ordered WAL apply
  without a test environment switch in the candidate rollout. Require
  independent mounted split and handoff qualification before enabling
  default QuePaxa creation. Recovery must remain available for
  prepared tables after a leader change.
- [ ] **Independent QuePaxa progress and timeline parity on main.**
  Park a real checkpoint apply for ten seconds. Require a sibling write
  and quorum read to complete before release, with no premature cursor
  advancement. Verify follower pool fairness and replay after restart.
  Import and live checkpoints must never inspect Raft driver slots.
  Require a durable prefix proof for installation, ordered writes,
  transaction recovery, idle closes, splits and handoff. A replicated
  route alone does not establish a Raft term. Keep QuePaxa ineligible
  for Raft-only activation until these proofs are implemented.
- [ ] **Distributed visibility (#2172).** Persist one timeline in Raft
  metadata. Order ordinary writes, prepares, decisions and idle closes.
  Cold coordinators must discover a safe interval from durable owners
  across failover, unresolved votes, split, restore and recreation.
  Require zero query-driven metadata writes or remembered witnesses.
- [ ] **Statement execution.** Use one native transaction across primary,
  indexes, scopes, hybrid ranking, exact fallback, aggregations, joins,
  highlights and hydration on Lite, LSM, Lake and distributed owners.
  Prove coverage separately from freshness. Check revision floors,
  expiring scoped snapshots and current authority through delivery.
- [ ] **Lifetime.** Keep writers and publication advancing under slow
  reads and replacement. Retain the last compatible generation within
  measured page, segment, file and compaction budgets. Show complete
  reclamation after rerank failure, cancellation and revocation.
- [ ] **Qualification (#2164, #2165).** Run the hourly suite including
  120k rows on 16 shards and four readers under activated writes.
  Require exact UTC buckets, zero mixed batches, avoidable 503s or
  timeouts, eventual convergence and comparable throughput and p99.
  Repeat under owner replacement and investigate slow exact scans.
- [ ] **Applications.** Use one ordinary ranked request on qualified
  Sources deployments. Prove JobsAF recovery and fair scheduling.
  Show accurate freshness in grepaf and Nectar, with provider checks
  before delivery and no private data returned after revocation.
- [ ] **Release.** After qualification merge and release, roll through
  development, upgrade Nectar and verify Engineering and personal Drive,
  Gmail, Calendar and Slack. Run positive, cross-account and revocation
  checks with two consenting users before declaring production ready.

Main split acceptance requires a preserved document namespace, independent
child root, full physical routing epochs, and rejection of old seals after
abort and restart. Exercise the metadata check on an admitted transition
and the actual leader path. Keep the gate open until both pass.

### Main admission and retirement gate

- [x] Run 1332 at `85bcfd8349` passed 206 component checks and 29
  distributed cases before the full workload.
- [ ] **Full workload failed.** At decision 774 a single-voter leader
  reported a committed position of 6,195 and an applied position of
  6,194. The participant acknowledgment timed out after proposal.
  The same transaction then sealed and retired without resubmission.
  The test was interrupted after batch 803. No final resource or
  convergence result is available. Keep the failure despite recovery.
- [ ] Of 24 deferred acknowledgments on one group, 11 reported
  catalog routing timeouts, six read unavailability, five timeouts,
  one leader unavailability and one unknown outcome. Of 771 recovery
  job errors, 767 reported read unavailability. Failures clustered after
  decision 700. The host was under concurrent build and swap pressure.
  Neither scheduling nor storage contention is proven causal.
  In batches 701–800 the sum of write latencies was 910 s vs 101 s
  in 1320. Both runs logged all 100 batches in this interval. The
  maximum was 22,263 ms vs 2,322 ms. At most eight decisions were
  awaiting retirement at once during the interrupted run.
- [x] Run 1334 exercised the busy-driver recovery case. Capture a
  completed prefix before loading routing and descriptor state. A
  contended observation reuses its selected route within the original
  deadline. Each receiver validates the fence around the actual read.
  Confirmation of the coordinator term and mount remains mandatory
  before delivery. This test proves early refusal only.
- [x] Five Python checks distinguish apply and read-index timeouts and
  preserve a failed gate even after activation recaptures the route.
  Count recovery deferrals separately from unknown proposal outcomes.
- [ ] Exercise bounded writer admission on isolated workers for BEGIN,
  PREPARE, decision, seal, retirement, conflict receipts, rows and close.
  Consensus callbacks must return immediately on contention. Keep
  deadlines and the ordered receipt unchanged. On timeout capture
  remaining budget at entry to local apply, elapsed time and a
  nonblocking queue sample. Compare on a quiet host before activation.

### Controlled #2164 comparison

Use a clean detached checkout of the merged upstream revision. From the
candidate root run the following with the E2E Python environment.

```sh
python scripts/ci/zig-statement-compare.py /path/to/upstream /tmp/statement-small --size small
python scripts/ci/zig-statement-compare.py /path/to/upstream /tmp/statement-medium --size medium
python scripts/ci/zig-statement-compare.py /path/to/upstream /tmp/statement-release --size release
```

Use a fresh output directory per invocation. The default reference is
`origin/main`. Use `--base-ref` for a diagnostic control on a past commit.
For diagnostic repeats, `--reuse /tmp/statement-medium` verifies all three
binaries against the recorded hashes, flags and source history. Release
runs always build from source against the current upstream main.
Compile serially with `-Dstrip=true -j1` before measuring. Both candidate
builds allow ordered workers and disable terminal tracing. Use
`-Dstatement-timeline=off -Dstatement-ordered-apply=true` for the off
control and `-Dstatement-timeline=fresh` for the rollout configuration.
Both select the same WAL workers without a runtime test switch. The upstream checkout receives no patches
or candidate build flags. Compare upstream to off for changes outside
activation, then off to fresh for the incremental timeline cost.

The common workload uses the same authenticated local Raft fixture,
table, seed, request bodies, full-index writes, alternating 24/120-row
rotations, three ordinary readers and one forced scan. The medium and
release runs reverse the order after one pass. Require all six measurements.
Release uses 120,000 rows, 16 shards and 1,200 rotations per measurement.
Reserve at least 20 GiB free on the fixture volume before each run and at
each ten-batch sample. Inspect `manifest.json` for
commit and binary identity, route counts, HTTP and histogram failures,
correct reads/s, write and per-path read p99, sampled RSS, allocated disk
and load. A missing baseline, invalid activation, mixed bin or incomplete
report cannot qualify a release. Run without competing builds on a quiet
host. The initial screening limits are pre-run one-minute load at most
half the logical CPUs and variation at most a quarter of that CPU count.
Release runs also check for Zig processes at batch zero and every ten
batches. Any observed overlap invalidates timing, even if all reads pass.
The report retains batch numbers and process counts. Sampling can miss
short jobs. Review load during the runs separately. Compare both orders, flag changes
in query plan or competing activity, and repeat on a dedicated host if
conditions differ. The native proof and retirement checks in the release
ladder remain independently required.

- [ ] Require a materialized temporal query before, during and after
  replacement, with exact final scan agreement. For migrated tables,
  require complete caught-up shard sets at rest, an advancing statement
  time, at least one advancing revision and no regressions. Balanced
  rotations alone cannot distinguish stale answers from current ones.
  After timing, move one row to the next hour and require both query
  shapes to return the changed bins. This sentinel detects a stale cut
  even when the final rotation returns every row to its seed hour.
- [ ] Run a separate `--isolated --size medium` diagnostic with the
  same cluster setup and seed. Finish 100 queries per reader before
  issuing 100 replacements. Keep the measured read and write windows
  separate. Review route-specific p99, failed requests, first response
  versus confirmation and sampling cost. An isolated run cannot satisfy
  concurrent qualification. Reject incomplete or incorrect runs.
  Add `--serial` to run each of the same four streams in turn, measuring
  uncontended latency and distinguishing concurrent reader failures
  from failures on a quiescent system. Release mode rejects both flags.
- [ ] Use `--reader-period-ms 3000 --size medium` for a separate
  fixed-cadence diagnostic. Compare scheduled, completed and missed
  slots alongside writer duration. Missed slots mean actual demand
  differed. Saturated runs remain the release gate.
- [ ] Allow up to five minutes before each release arm for comparable
  host load. Review the recorded memory and swap samples, workload
  completion and both orders of paired latency measurements. A complete
  manifest still requires explicit performance review.

#### Baseline recovery and fixed-rate diagnostic

- [x] Unmodified `2e43c68246` failed to build at the relational scan.
  Isolated run 1361 completed 86/86 build steps after switching the
  scan to the opaque session API. The relational snapshot passed.
  Merged #2249 as `cb0ed1c534`, tree-identical to the tested patch.
  The candidate includes that commit via `c9278c33eb`.
- [x] Run 1367 used the previous 1356 binaries and harness `cf3cea2510`
  at 3 s per reader, 960 rows, four shards and 20 rotations.
  No missed slots. Earlier upstream `15490c0932` returned a mixed
  histogram on one of eight reads. The candidate passed 8/8 with
  activation off and 12/12 with migration. All four migrated groups
  advanced from 1 to 21. Both final routes observed the same revisions.
  Write p99 was 257 ms off and 459 ms migrated. The short sample and
  pre-run loads of 9.65–10.92 preclude release conclusions.
- [ ] Repeat with the buildable current main and fresh candidate binaries.
  Account for upstream correctness separately from candidate write cost.

#### Current-main comparison and retirement

- [ ] Run 1375 built upstream `cb0ed1c534` and both configurations of
  `92e6aa2b84`. Exclude it from performance qualification. On a 14-CPU
  host, pre-run loads ranged from 22 to 91. Main exceeded its 30 s seed
  request timeout. Both reverse candidates encountered the 20 GiB disk
  guard and the last upstream run never started.
- [ ] Forward medium, 12,000 rows and 100 rotations each. Timeline off
  yielded 225 exact reads, four HTTP 504s and one 503. Write p99 was
  2,085 ms. Migration yielded 960 exact reads and zero errors with
  6,560 ms write p99. Both final routes passed. Investigate the failures
  and repeat under equivalent conditions before drawing conclusions.
- [x] Run 1376 passed six admission tests. Fifty standalone repeats
  passed the overlapping retirement and lost-reply regression. The
  coordinator seals before any independent follower retirement, joins
  each bounded window and retires last. Any unresolved reply leaves
  the coordinator recoverable. The ordering holds for commit and abort.
- [ ] Compare before and after retirement fanout. Report per-batch
  response and confirmation time for both rotation sizes. Keep pending
  confirmation work separate from RPC duration and never resubmit a write.

#### Qualification of parallel retirement at `cba899cd21`

- [x] Small and medium ladder runs 1377–1378 passed 208 component
  tests per run. Run 1378 passed five integration checks. The 16-shard,
  12,000-row case completed 32 rotations and 122 reads including 23
  exact scans. Up to three commits overlapped a scan. All 35 decisions
  retired. Activation logged a topology change and no wait timeouts.
- [x] Paired diagnostic 1380 compared migrated `92e6aa2b84` against
  `cba899cd21` at the same 3 s per reader, with tracing disabled and
  ordered apply enabled. All 400 rotations and 220 concurrent reads
  passed. No missed slots or pending acknowledgments. Write p99 changed
  from 722 to 499 ms forward and from 612 to 697 ms in reverse.
  The overlap regression proves parallelism. The tail benefit is unresolved.
- [ ] Run 1381 used fresh stripped builds with the same medium fixture
  and `--reader-period-ms 3000`. Unmodified `cb0ed1c534` failed the
  first rotation with HTTP 503 both times and returned three read 503s
  in reverse. Exclude both upstream attempts from performance attribution.
  Both candidate modes completed all writes and reads with no missed
  slots. All 400 writes returned committed. The measured delay precedes
  acknowledgment. No client confirmation loop ran.

| Order | Timeline | Exact responses | Writer seconds | Write p99 ms | Ordinary p99 ms | Scan p99 ms |
|---|---|---:|---:|---:|---:|---:|
| Forward | off | 40 | 27.09 | 376 | 1214 | 1369 |
| Forward | migrate | 52 | 37.05 | 501 | 1065 | 1257 |
| Reverse | migrate | 76 | 55.75 | 1170 | 1309 | 1638 |
| Reverse | off | 48 | 35.42 | 580 | 1957 | 1594 |

Keep automatic activation disabled. Pre-run load ranged from 13.88 to
20.14 on 14 CPUs. Require isolated-host latency qualification and
investigate the control failures. Preserve the failed controls and
never replay an unconfirmed mutation to collect more samples.

#### Distributed write diagnostics

- [x] Separate submission from confirmation. In 1381 the reverse control
  had already acknowledged committed_pending. Run 1382 on unmodified
  `cb0ed1c534` committed two rotations, then acknowledged the third in
  258 ms as committed_pending. Its confirmation GET and three concurrent
  queries returned HTTP 503. The data process logged ConcurrencyUnavailable
  during reads and maintenance. This identifies the failing operation.
  The specific contested resource remains unproven. Never resubmit the
  mutation after an ambiguous result.
- [x] With terminal tracing compiled in, set `ANTFLY_STATEMENT_PHASES=1`
  for the local comparison fixture. The comparison now limits phase samples to the timed writer window.
  Earlier reports included seeding. Placement and completion timings overlap route. Seal and
  retirements overlap delivery. Do not sum nested timings or percentiles.
- [ ] Trace-only run 1384 returned 52 correct reads over 100 rotations.
  Mean route time excluding seed was 57 ms and delivery averaged 172 ms.
  In 1387 all 103 transactions verified cached placement against current
  metadata. Verification averaged 2.8 ms during rotations while the
  entire route averaged 69 ms. All 76 reads passed. Neither loaded-host
  run qualifies a performance improvement.

- [x] Run 1389 isolated completion admission at 54.5 ms of 57.2 ms
  mean pre-BEGIN time. The data service now qualifies at most eight
  independent owners concurrently. Freeze route fences serially, keep
  each check's scratch private, join the entire window, and interpret
  errors in participant order before BEGIN. Policy provisioning and
  adapters without explicit concurrent I/O remain serial. Run 1392
  passed eight admission tests. Fifty repeats of the six acknowledgement
  tests verified overlap, ordered errors, serial early exit and cleanup.
- [ ] Medium diagnostic 1391 returned 52 correct reads and completed
  100 rotations. Mean preflight fell to 27.0 ms and total setup to
  29.3 ms. Write p99 was 525 ms versus 867 ms in 1389 (60 correct
  reads). Both used 12,000 rows, 16 shards and a 3 s reader period.
  Delivery still averaged 183.6 ms. Repeat the controlled comparison
  under equivalent load before attributing the p99 change.

- [x] Main `ca618fb7dd`, run 1393, `bash scripts/ci/zig-statement-ladder.sh recovery`.
  All 210 component and 15 integration checks passed, including delayed
  commit and projection isolation, both voter configurations and three
  crash cuts without resubmission. Prepare exercised the real five-minute
  expiry. All 61 intervening reads preserved the committed histogram
  until abort and retirement. The 16-shard medium workload returned 79
  exact responses over 32 replacements, retired 35 decisions with no
  pending work and measured 1,318 ms read and 863 ms batch p99. This
  loaded-host sample qualifies functional behavior only.

- [x] Runs 1394 and 1395 exercised all 17 topology cases on the
  unchanged 1393 binary. The first 13 passed, then the split ACK
  verifier assumed the retry must precede a sibling response. The
  recorded sequence showed successful sibling retirement, exact retry,
  then coordinator retirement. Both deterministic seal variants reproduced
  this false failure with three participants. Require an identical retry
  before coordinator retirement, one BEGIN and one accepted retirement
  per roster member, and unchanged participant lists. Both variants
  and all four remaining topology cases passed. Repeat together during
  release qualification.

- [ ] Run 1396 used the same 1393 binary and the final workload
  from the release ladder with tracing disabled. All 7,736 reads
  passed over 1,200 rotations, 120,000 rows and 16 shards. All 1,224
  decisions retired. Peak combined RSS was 2,138,064 KiB. Up to nine
  commits overlapped an exact scan. The 7,391 accelerated reads had
  1,436 ms p99 and 345 forced scans had 6,726 ms p99. Write p99 was
  6,551 ms. No write reached two seconds through batch 800. In the
  next 200 writes 20 did, then 88 in the final 200 (max 13,111 ms).
  Mean sampled host load was 19.7 in the first 200 and 20.0 in the last
  200. Preserve the internal counts of 81 unavailable recovery reads
  and one deferred acknowledgement. Investigate the late slowdown and
  repeat the entire release gate under controlled load.

- [ ] Run 1397, identical binary and workload with phase tracing,
  **failed internal admission** despite 17,939 exact responses and
  1,224 retired decisions. Four ReadIndex timeouts occurred during
  seed after 16 and 19 deliveries. Three reported an unapplied commit.
  At indices 152 and 200 the worker retried RaftApplyWriterUnavailable
  for more than five seconds. The run also logged two apply timeouts,
  two uncertain applies, four deferred acknowledgements and 311
  unavailable recovery reads. Batch p99 was 9,940 ms. Delivery averaged
  3,094 ms over the final 200 rotations, including 1,011 ms sealing
  and 1,167 ms coordinator retirement on recorded samples. Metadata
  revalidation averaged 4 ms. Distinguish this late slowdown from
  the seed stalls. This is a diagnostic under load, not a controlled
  comparison. Require both problems to be addressed before activation.

- [x] Run 1398 passed 75 component tests. A sampled participant can
  rule out a replay, but success on a retry still requires a linearizable
  observation. A new completion rechecks the participant, leader, mount,
  owner and applied index before append. For Raft peer reads require a
  continuous leadership term across ReadIndex and descriptor loading.
  Bind the exact applied prefix immediately before reading storage and
  reject changes through final validation. QuePaxa uses its mounted proof.
- [ ] Build 1399 passed. Run 1400 passed 99 medium reads and 86 reads
  over 20 rotations on 120,000 rows. All 35 and 44 decisions retired.
  Seed-inclusive trace maxima were 6,047 ms for decision and 5,472 ms
  for delivery. A 4.64 s writer gate hold was observed. The trace does
  not prove which resource caused 1397's earlier failed admissions.
  Repeat sustained, failure and topology checks after the change.

- [ ] Run 1401 at `c5f1f2af77` stopped after 838 successful replacements.
  Replacement 839 returned HTTP 409 `transaction_outcome_unknown`.
  Coordinator decision recovery exhausted its budget after two attempts
  (resolve `ReadUnavailable`, status `CommitDecisionUnknown`). Preserve
  ambiguity and never replay the stateless batch. Require a bounded
  same-identity recovery regression and a clean 1,200-replacement run
  before automatic activation. Separate host pressure from storage work
  in the three-way comparison.

- [x] Run 1403 passed nine statement timeline components, including
  exclusive resolution bounds for trailing and all-0xff IDs. Six Python
  comparison checks passed, including competing compiler detection.
- [ ] Measure the effect of bounding participant and intent scans under
  sustained retirement. Upper bounds skip unrelated later tombstones.
  They do not remove earlier tombstones preceding the oldest live debt.

- [x] Run 1404 passed the storage and runtime tests. Its admission audit
  rejected a missing consumer filter. Run 1405 exposed an optional error
  comparison in the test. Run 1406 passed all 11 admission tests with
  the corrected test owner and assertion. A lost retry reply now triggers
  an immediate same-ID probe. Resolve receives a shorter deadline so
  status can use the remainder of the original five seconds. A terminal
  record alone still does not prove the requested visibility barrier.
- [ ] Verify that blocking local operations honor the child deadline.
  Participant observations may wait for driver admission within their
  budget. Frozen apply captures still fail immediately on contention.
  Reproduce 1401 under sustained load before attributing its cause.

- [x] Run 1407 executed 15/15 integration cases on the recovery candidate
  before merging upstream compiler memory settings. Medium #2164 completed
  118 reads during 32 replacements and retired 35 decisions. Both parked
  worker tests and Raft and QuePaxa activation passed. After the prepare
  crash, 61 reads succeeded before abort and retirement. All three crash
  cuts (prepare, commit, seal) recovered without resubmission.
- [x] Run 1408 on merged main built 128/128 steps and passed all 11
  admission tests. The retry passes its child deadline to local routed
  writes in the catalog clock domain. The wire encoding omits it.
- [ ] Repeat on merged main `2412cbd841` with local admission deadline
  propagation and the full 120,000-row workload. Separate timed release
  comparisons still require an idle host.

- [ ] Run 1409 at `5556d8e54c` failed. All 1,200 replacements completed
  and 1,224 decisions retired, but one of 5,395 reads returned HTTP 503
  at batches 739–740. The fence reported `StorageReadTemporarilyUnavailable`.
  One apply timeout, uncertain apply and read-index timeout also occurred.
  No evidence yet ties them to the same request. Materialized, forced scan
  and write p99 were 2,684, 12,841 and 3,274 ms on a busy host.
- [x] Run 1410 passed 75 cohort tests. A storage failure before fence
  acquisition forces fresh admission under the original deadline. After
  pinning, the same error remains terminal. Run 1411 built 86/86 steps.
  Nine Python checks passed for timeout and failure diagnostics.
- [ ] Require a full repeat without 503s or internal timeouts. Keep timing
  comparisons separate from correctness tests on shared hosts.

- [ ] Run 1412 at `93d649be53` failed the 3 GiB RSS limit. All 2,591
  reads passed, all 1,200 replacements completed and all 1,224 decisions
  retired. Materialized, exact and write p99 were 1,684, 5,448 and
  1,109 ms. Lower host load precludes attributing the timing change.
  Combined RSS peaked at 4,267,744 KiB, then measured 3,286,864 KiB
  at 60 seconds idle. Disk peaked at 631,360 KiB with seven WAL drops.
  The memory assertion prevented checking internal timeouts in this run.
  Require both checks regardless of either outcome and measure resident
  memory by region before diagnosing a retained-reader leak.

- [ ] Diagnostic 1413 repeated 1,200 replacements with memory summaries
  and independent assertion reporting. All 2,558 reads passed, all 1,224
  decisions retired and no apply or read-index timeout was recorded.
  Combined RSS still failed at 3,753,344 KiB. Metadata untagged VM grew
  from 36.5 MiB to 358 MiB and remained at 362.9 MiB after 60 s idle.
  Live metadata malloc allocations stayed near 240 MiB.
- [x] Diagnostic 1414 captured VM stacks on the smaller fixture. Relinking
  with a symbol map in 1415 produced a byte-identical stripped binary.
  Stacks traced small LSM run filters, index keys and memtable allocations
  to the WAL store's page allocator in the Raft append and truncate paths.
  Run 1416 switched the long-lived store to the process allocator and
  passed WAL, modeled recovery and QuePaxa WAL tests. Keep the unchanged
  3 GiB RSS gate and compare both processes through idle and resume.

- [x] Run 1417 passed the instrumented full workload. The same workload
  and VM sampling points as 1413 returned 3,149 correct reads, 1,200
  replacements, no public failures or internal timeouts and 1,224 retired
  decisions. One acknowledgement was deferred. Peak combined RSS was
  2,354,528 KiB, disk 697,480 KiB, with eight metadata WAL drops.
  At batch 1,200 metadata untagged mappings fell from 22,103 to 48 and
  data mappings from 28,867 to 1,003. Different swap pressure affects
  RSS. Use a separate run without VM sampling for performance checks.

- [x] Run 1418 passed 110 WAL and four modeled recovery cases including
  the allocator regression. Run 1419 on `08a3c76a8e` repeated 120,000
  rows, 16 shards and 1,200 replacements without VM tracing. 2,812
  materialized and 195 forced scans passed, 1,224 decisions retired,
  no apply or read-index timeout. 22 recovery observations were transiently
  unavailable. RSS peaked at 2,398,912 KiB and fell to 1,196,272 KiB on
  resume. Peak disk was 680,504 KiB. Eight WAL drops. Materialized, scan
  and write p99 were 1,668, 6,437 and 1,365 ms. This workload passes
  independently of the unqualified three-way comparison.

- [ ] Comparison 1420 built unmodified `5c36dad8d1`, off and migrate
  at `88b83e032a`. Upstream rejected the first small replacement with
  503. Both candidate arms completed 20. Medium 1421 in both orders
  found a mixed upstream histogram and upstream failures after 19 and
  13 replacements. Off completed 200 with three 504s. Migrate passed
  448 reads and 200 replacements. Write p99 was 534/718 ms off versus
  693/774 ms migrate. At a three-second reader cadence (1422), upstream
  failed seed or the third write. Off had one 504. Migrate passed 112
  reads and 200 replacements. Write p99 was 630/511 ms off versus
  617/587 ms migrate. Host load exceeded release limits. No successful
  upstream timing baseline or production performance claim.

- [x] Run 1424 on the Zig sources at `88b83e032a` passed 334 component
  tests and 33 fixture cases including all ten split variants, recovery
  after prepare, commit and seal, and both managed isolation faults.
  The 16-shard run returned 2,677 correct reads over 1,200 replacements,
  retired 1,224 decisions and overlapped up to 11 commits with a scan.
  Write, materialized and forced scan p99 were 989, 1,604 and 4,457 ms.
  Peak combined RSS was 2,343,296 KiB. Two activation topology changes
  and 20 deferred recovery reads occurred without public failures or
  internal apply or read-index timeouts. Repeat after rollout changes.
- [ ] Isolated diagnostic 1425 (`e9e40dc5ab`, verified 1420 binaries)
  observed 218 and 233 upstream 503s out of 400 read-only calls per order.
  All six arms completed 100 writes and both post-write sentinel queries.
  Each candidate mode passed 800 reads. Off took 22.44/23.10 s for writes
  and migrate took 32.56/31.39 s. Investigate the additional write cost.
  Load varied, and verification of temporary binary copies overlapped
  the first upstream read window. These results cannot qualify release.

- [x] Run 1427 at `81c346d72f` built with
  `zig build antfly-statement-frontier-worker-test antfly -Dstatement-timeline=migrate -Dstrip=true -j1`.
  All 16 metadata tests passed. The untraced small control returned 332
  correct reads across 20 replacements and both final freshness probes
  without a runtime worker switch.
- [ ] **Sealed decision cleanup.** Preserve synchronous commit, visibility
  and seal. A live provisioned owner can accept a bounded copy of the
  transaction ID, table and ordered groups for ephemeral multi-shard
  writes. Reserve from the recovery budget before returning. Fall back
  synchronously on contention or shutdown. Recovery must rediscover
  unfinished cleanup after a crash. Complete follower retirement before
  coordinator retirement. Split handoff and GC still require retirement.
  Retained IDs, strict propagation, abort, replay, single-shard and pending
  visibility paths keep synchronous delivery.
  - 1426 isolated 100 writes in 33.02 s with 154.55 ms mean delivery.
    After handoff, run 1429 passed all 11 admission tests. Runs 1430 and
    1431 took 31.45 and 27.14 s with 97 and 99 observed handoffs. Run
    1431 returned 400 correct reads and both sentinel checks, retired
    all 103 decisions, and recorded 92.11 ms mean delivery. Timing
    varies with load. Require the full ladder and untraced comparison.

  - Run 1432 at `065dd71ae3` passed 334 component checks and 34 fixture
    cases including the 20/20 handoff test. Across 16 shards with 120,000
    rows and 1,200 replacements, 2,166 materialized and 170 forced exact
    reads passed in 583.399 s. Their p99s were 1,644 and 4,894 ms. Writer
    p99 rose from 989 ms in 1424 to 1,088 ms. Load varied, so compare
    untraced builds before drawing conclusions. Peak disk was 690,008 KiB.
    Eight recovery deferrals and two topology changes occurred without
    apply or read-index timeouts.
  - [ ] Verify shutdown drains ordered work with tracing disabled. Include
    queue time, routing and all acknowledgment windows in one five-second
    retirement budget and recover interrupted decisions from durable state.
    Run 1434 passed 128/128 build steps including 11 admission tests.
    The untraced migration binary passed 278 reads, 20 replacements and
    both changed-bucket checks with no admission errors.
    Run 1438 passed 319 runtime tests including interruption of a real
    owner job between dequeue and ACK. Storage shutdown now closes job
    admission and signals cancellation before closing apply dispatch.
    Assert cancellation before roster validation and a reclaimed slot
    after draining the owner. Repeat the recovery suite on this revision.

- [ ] Run 1436 compared `5c36dad8d1` and `ac9340631a` using
  `scripts/ci/zig-statement-compare.py BASELINE OUTPUT --size release`.
  Each of the six fresh 16-shard clusters held 120,000 documents. One
  unrelated Zig compiler overlapped every run. **Invalid for timing and
  release.** Keep correctness failures visible. No write was resubmitted.

  | Arm in mirrored order | Replacements | Correct timed reads | Failure | Writer seconds | Write p99 ms |
  |---|---:|---:|---|---:|---:|
  | Upstream | 6 | 0 | 8 HTTP 503, batch 7 confirmation 503 | — | — |
  | Off | 1,200 | 1,059 | 31 query timeouts | 412 | 575 |
  | Migrate | 1,200 | 2,010 | None | 526 | 826 |
  | Migrate | 1,200 | 2,051 | None | 525 | 891 |
  | Off | 1,200 | 1,057 | 53 query timeouts | 415 | 578 |
  | Upstream | 3 | 0 | 8 HTTP 503, batch 4 precommit abort | — | — |

  Both candidate modes passed both final changed-bucket checks in
  both orders. Migrate recorded 11 and 3 deferred recovery reads.
  Off recorded 4 and 10 read-index timeouts. Investigate the writer
  cost with matched demand. Require compiler-free preflight and sampling
  during measurement, and separate writer-window completions from
  readers finishing after the last write. Resource samples taken at
  endpoints and every tenth write can miss transient read-only peaks.

- [x] Run 1439 stopped at the QuePaxa linked-owner restart test.
  A one-second sample mapped through the stripped executable's link map
  placed the test in HTTP listener join and its worker in TCP accept.
  The reason the socket wake did not arrive is unknown. Run 1441
  reproduced a missed wake with a bounded accept stub, failing one of
  142 HTTP server tests. Cancel the owned accept task when joining after
  immediate stop. Graceful shutdown retains its drain. Run 1442 passed
  142/142 via `zig build lib-httpx-test -Dtest-filter=server -Dstrip=true -j1`.
  Run 1443 passed all 18 mounted tests including the restart.
- [x] BEGIN and PREPARE retain exclusive admission and the original
  pre-decision clock through contention. Run 1443 passed 12 admission
  tests including cancellation and borrowed deadline expiry while a
  competing owner still holds the group. Both left zero queued waiters.
  No timing improvement is inferred from this cancellation fix.

- [ ] Run 1444 at `5af93b97a8` passed 336 component checks and 32
  fixtures, including prepare, commit and seal recovery. The last split
  test reached rollback and decision retirement, then a data endpoint
  refused a query. The cause remains unknown. Six independent runs
  (1445) passed. Keep pre-teardown process exit codes and local ports
  in failure output and repeat the full suite.
- [x] Run 1446 independently exercised the final 120,000-row profile
  on the same binary. 2,070 materialized and 162 forced scans passed
  in 567.003 s. Their p99s were 1,607 and 5,106 ms, writer p99 951 ms.
  Peak combined RSS was 3,048,944 KiB and disk 705,168 KiB. Eight
  deferred recovery reads, zero apply or read-index timeouts and zero
  pending decisions. This does not close the split failure.

- [ ] Run 1447 at `42c7f6b2c2` built all three arms. An unrelated
  compiler remained active throughout the five-minute preflight, so
  the release comparison stopped before sending traffic. Run 1448 used
  `--size medium --isolated --serial --reuse OUTPUT1447`. In both orders,
  all three binaries passed 400 sequential reads, 100 writes and both
  sentinels per run. The first upstream startup query returned HTTP 404,
  failing that arm. This is a diagnostic only.

  | Arm | Normal p99 ms | Forced p99 ms | Write p99 ms | Writer seconds |
  |---|---|---|---|---|
  | Upstream | 1545 / 1736 | 3069 / 3250 | 310 / 357 | 21.75 / 22.49 |
  | Off | 183 / 185 | 387 / 548 | 348 / 360 | 23.16 / 23.55 |
  | Migrate | 169 / 169 | 381 / 379 | 381 / 469 | 26.16 / 27.00 |

- [x] Before a new split reservation, verify every parent against the
  fenced membership in one metadata read. SSF1 needs the complete
  cover even if only a sibling is mounted. A completed native return
  retains genesis and is eligible again. Existing plans can still roll
  back. Run 1449 passed 14 frontier and 3 placement cases.
#### Mounted split qualification

The 1520 split results cover Raft. QuePaxa orphan recovery exercises
transaction delivery, independently of splitting. Keep mounted split
nomination disabled until the following cases pass together.

- [x] Run 1540 passed 30 frontier and worker cases and 24 QuePaxa
  metadata HTTP tests. Initial split command 126 binds the ordered parent
  cover, placement epochs, root incarnations and voter/learner digests.
  Discovery scans placement prefixes for the affected ranges. Apply
  verifies canonical records, contiguous bounds, the membership fence
  and activation identity in one transaction. The first committed
  parent-bound command advances the durable decoder floor even when stale. Historical V5 records
  before that boundary and in-flight continuations remain readable.
  Raft requires the split-parents V1 capability alongside mounted support.
  QuePaxa requires catalog decoder 285 across the membership.
- [x] Run 1540 rejects a store draining after discovery, a mounted
  sibling and a legacy reservation after a stale parent-bound command.
  A reservation succeeds without the derived range index. Runs 1538
  and 1539 caught an invalid fixture that bypassed committed transition
  collection. The test now uses the standalone apply entry point.
- [x] Main integration at `653860d182` includes upstream `d27f72234f`
  and `f43b53c46b`. Run 1559 passed all 125 steps and 48 test executions
  with zero skips, failures or reported leaks. Run from `zig/` with
  `zig build quepaxa-mounted-table-test quepaxa-hidden-fk-placement-test antfly-statement-admission-test -Dstatement-mounted-migration=true -Dstatement-terminal-trace=true -Dstatement-timeline=migrate -Dstrip=true -j1`.
  The merged catalog requires decoder 317 for activation and 318 for the
  split parent cover. Data floors 104 and 105 follow upstream seed effects
  at 103. Use fresh fixtures. Earlier experimental numbers overlap upstream
  commands and cannot establish rolling upgrade compatibility.
- [x] Main passed mounted decision recovery and orphan expiry after
  coordinator replacement. A lost work-claim reply advanced one slot and
  one native position without moving closed time. Run 1558 exposed an
  outdated archive assertion and a catalog timeout. Compare both archives
  against the compacted position and convert the peer deadline into the
  catalog clock domain before calling legacy routing callbacks.
- [x] Run 1562 rejected expiry authority after a same-term Raft remount.
- [x] Isolate pre-proposal contention from committed Raft apply.
  Runs 1562–63 leaked `RaftApplyWriterUnavailable`. Run 1566 reproduced
  the error before document apply. The cold merge-state probe now
  resamples admission within the original deadline. Run 1568 forced
  both cold probe rejection and deferred apply. Four writes produced
  exactly four applications after at least five apply attempts.
  The original failures lacked instrumentation to identify their stage.
- [x] Runs 1563 and 1564 recovered a wrapped claim after lost reply,
  offline compaction and restart. The decision, assignment and logical
  position survived without consuming another slot. Voters may retain
  payloads for outstanding consensus obligations. Run 1564 passed 89/89
  steps and 35 tests with no skips or reported leaks.
- [x] The mounted voter fixture inspects active parent proofs without a
  write and orders a separate barrier under a fresh grant. It checks
  stale rounds, outstanding votes, unchanged closed time and rejection
  of a reused predecessor. Run 1562 exposed a lost mount generation after
  prefix validation. Admission now uses the validated host proof.
  Run 1565 also passed all 14 frontier and 16 metadata worker tests
  with no skips or reported leaks. These cover the existing Raft split
  protocol. SSF1 and SSD1 still exclude mounted parents.
- [ ] Verify barrier discovery with real metadata and sustained recovery
  during voter replacement. Exercise remote catalog grants and leadership
  changes before permitting split reservations.
- [x] Runs 1569 and 1570 verified SSF2 and SSD2 mixed covers alongside
  SSF1 and SSD1. A mounted freeze signs the voter configuration, index
  and prefix hash. Successors bind the same parent history and their own
  installed position. Reject a different validly signed parent with the
  same progress. Full-width mounted replies fit the shared 1,536-byte
  split limit. The admission suite exercises JSON round trips locally.
- [x] Verify prepare, start, bootstrap, acknowledgement and delta replay
  on mounted voters with a fixture grant. Run 1568 failed at step two
  because the fixture still advertised bootstrap for replay. Run 1570
  rejects stale work, incorrect grants, changed cursors and post-replay
  delta reads. Retrying an accepted step consumes no extra slot.
  Acquire serving residency before quorum observation so the read
  cannot hold a historical owner open during promotion.
- [x] With upstream main at `f43b53c46b`, run 1570 passed 158/158
  build steps and 77 tests without skips or reported leaks. Targets
  were `antfly-statement-admission-test`, `antfly-statement-frontier-test`,
  `antfly-statement-frontier-worker-test`, `raft-mounted-batch-writer-test`
  and `quepaxa-mounted-table-test` with `-Dstatement-mounted-migration=true
  -Dstatement-terminal-trace=true -Dstatement-timeline=migrate -Dstrip=true -j1`.
- [ ] Qualify the ordered successor at `968a8aefa0` after merging
  upstream OCR. Keep upstream retained-literal version 104. Require
  data protocol 105 for the mounted baseline, 106 for work transfers
  and 107 for a mixed successor. These numbers supersede earlier
  experimental assignments. Require fresh voter evidence before
  submission and an exact executed command after compaction. A later
  native route cannot certify the earlier install.
- [x] Run 1574 on merged main `6f02228292` plus metadata and snapshot
  repairs passed 178/178 build steps. Ran `antfly-data-storage-test`,
  `antfly-statement-frontier-test`, `antfly-statement-frontier-worker-test`,
  `raft-mounted-batch-writer-test`, `quepaxa-mounted-table-test`,
  `antfly-statement-admission-test` and `quepaxa-metadata-http-test`
  with the flags recorded in 1570. A three-voter test required complete
  enrollment and recovered the enrolled capability after one voter
  stopped. This measures decoder recovery, not live mixed split recovery.
- [ ] Verify mixed metadata admission across election and cold open.
  Require explicit mounted split support on the protected roster in
  addition to V5 and topology version 319. Retain the decoder requirement
  after compaction in incarnation extension 13. Reject an older snapshot,
  truncated marker or changed roster. Keep all-Raft V5 recovery working.
- [ ] Force cold residency, verify remote grants against real metadata
  and exercise lost chosen replies. Recover the original ordered install
  prefix after compaction and remount. Keep mounted reservations and
  replicated split admission closed until recovery and rollback pass.
- [ ] Pin source pages and deltas through the freeze. Authenticate each
  owner's prefix in the same cover, then verify destination quorum,
  incarnation, import boundary, successor and metadata publication.
  A split reservation alone must never admit a hidden child. Recheck
  eligibility after a later split, voter replacement and native return.
- [ ] Replace the leader at each boundary. Require verified rollback
  before publication and idempotent completion afterward. Reopen both
  ranges and compare reads with the pre-split logical revision.

- [x] Run 1450 at `6e267c6418` passed the release ladder with 350
  component checks and 34 local cluster fixtures. All ten split cases
  passed, including the rollback that failed in 1444. The full profile
  completed 1,859 materialized and 156 forced exact reads in 519.065 s
  with p99s of 1,608 and 4,860 ms. Batch p99 was 847 ms. All 1,224
  decisions retired, six recovery reads deferred and two topology
  changes occurred during activation. Peak combined RSS was 2,899,920
  KiB and disk 692,708 KiB. These are traced correctness results only.

- [ ] Run 1451 compared upstream `5c36dad8d1` and `463323247c`
  with fresh untraced binaries using the release command from 1436.
  Upstream returned a startup 404 and timed out submitting the seed
  batch at offset 110,000 after 30 s. It never reached timed reads.
  Off completed 1,200 replacements with 1,120 correct reads, 31 HTTP
  504s and two 503s. Migrate completed 1,200 with 2,138 correct reads
  and eleven deferred recovery reads. Both passed both final probes.
  Off and migrate had write p99s of 594 and 910 ms, respectively.
  Concurrent compilers appeared in 62 and 107 samples. The reverse
  pass failed its five-minute idle preflight. **Invalid for timing.**
  Run the mirrored comparison on an idle host before activation.

- [x] Run 1453 passed 10 statement apply and 16 live metadata
  worker tests with `zig build antfly-statement-apply-test antfly-statement-frontier-worker-test -Dstatement-timeline=migrate -Dstrip=true -j1`.
  Resolution and visibility seek the checksummed oldest timestamp
  within the ordered vote namespace. The cursor test requires this
  bound and rejects missing, later and mismatched rows. Run 1452
  initially compared a physical tick to the full logical timestamp.
  Direct new split reservations now require the planned parent cover
  and reject stale generation or activation before proposal. Replay
  and rollback are unchanged. Measure the write cost independently.

- [ ] Run 1454 at `f0790deb87` passed 351 component tests but
  failed the handoff fixture disk guard. Remove obsolete diagnostic
  executables before starting. Run 1455 passed the component suite
  and 33 cluster fixtures. The last workload returned 2,024 exact
  materialized results and 169 correct forced scans in 559.110 s.
  Their p99s were 1,613 and 4,557 ms. Batch p99 was 965 ms.
  All decisions retired. **Qualification failed** with 3,303,152 KiB
  peak RSS (limit 3,145,728), five apply timeouts and 15 read-index
  timeouts. The first backlog samples name positions 151 and 166
  on one shard. The diagnostics did not preserve its completion times.
  Neither the cause nor a relationship to the bounded debt seek is
  established. Keep both gates unchanged.

- [x] Correlate up to 16 timed-out apply positions with subsequent
  storage or projection completions by group and index. Keep the
  workload phase of the timeout. Ten Python fixture checks passed.
  Run 1456 loaded 120,000 rows but its short rotation count conflicted
  with resource mode. Run 1457 used 20 rotations without resource mode
  and enabled stall tracing. It passed 30 reads, retired 44 decisions
  and recorded three recovery deferrals. The longest decision (5,218 ms)
  included a 532 ms native commit followed by a 4,623 ms gate hold.
  This does not attribute run 1455's failures or qualify resource use.

- [ ] Run 1458 repeated the 120,000-row fixture with phase logging.
  Eight hosted reads expired while acquiring fences. The slowest fence
  spent 2.960 s acquiring the owner. A write failed after batch 900
  with HTTP 500 on DeadlineExceeded. Its completion preflight lasted
  5,002,590 microseconds. Host load reached 14.57 on 14 CPUs. At
  batch 900 combined RSS was 3,423,808 KiB. Separate descriptor lookup
  from owner admission in the next trace. Establish why these reads
  and the preflight stalled before attributing them to host pressure.
- [x] Run 1459 passed all 12 tests with
  `zig build antfly-statement-admission-test -Dstatement-timeline=migrate -Dstrip=true -j1`.
  Only a read-only completion discovery timeout for an ephemeral
  transaction carries the pre-dispatch unavailable marker. Retained
  identities can have earlier attempts. A deadline after entering
  commitPrepared must preserve the decision path's outcome handling.
  Repeat full qualification including HTTP after the change.

- [ ] Run 1460 built the traced migration binary at 7f154907ee plus
  the descriptor phase probe. Run 1461 used the release-sized
  distributed-120000-16-20 test with 1,200 requested replacements,
  statement phases, forced scan, retirement and resource sampling.
  Set `ANTFLY_HOURLY_MEMORY_TRACE=1` only for diagnosis. It enables a
  separate local metrics listener and samples storage charges every
  50 batches. The release ladder clears it. Peak sampled combined RSS
  through batch 910 was 1,679,664 KiB. This truncated run does not
  establish a retention bound. Host load exceeded 30 on 14 CPUs.
  Across approximately 147k fence samples descriptor lookup dominated
  p99 (41 ms vs 0.25 ms for owner admission and 0.05 ms for proof).
  17 statement expirations and 14 read-index waits timed out. After
  batch 917 a participant BEGIN at group 3971743641207402909 position
  4979 timed out with durable and applied cursors at 4978. The write
  returned 503 and the transaction aborted, sealed and retired. A
  5,095 ms WAL append was logged nearby without a group ID. Correlate
  by group and position before assigning causation. Repeat without
  competing builds before drawing release performance conclusions.

- [x] Run 1462 passed the two owner descriptor admission tests and
  the remote point routing test (117/117 build steps). Four Python
  diagnostics tests passed. Owner admission now propagates the full
  routing budget through descriptor refresh. Overlapping applied
  requests for the same table can share one in-flight transport in
  the same metadata source. Capture a separate full descriptor per
  consumer, including restore bindings. Stop sharing at publication,
  cancellation or catalog invalidation. Quorum barriers stay independent.
  The test joins a second consumer inside a real request stub and checks
  its copy, deadlines, invalidation and independent resource release.
  Run the stripped release ladder for the exact test filters.
- [ ] Measure coalescing under concurrent ingestion. Verify that
  independent admission deadlines remain effective while a WAL append
  stalls and that an already usable statement view remains available.

- [ ] Run 1463 passed 54 Raft publication tests and rebuilt the
  instrumented binary at 7a146b563a plus WAL phase tracing. Run 1464
  repeated 1461's settings and stopped after replacement 1,135 on
  HTTP 409 transaction_outcome_unknown, with ten statement expirations
  and ten internal read-index timeouts. Descriptor p99 measured 28 ms
  vs 41 ms on 1461, with different host loads and run lengths. This
  is diagnostic evidence only. Peak sampled RSS was 1,682,976 KiB.
  Group 182156480395880499 had durable 5946, applied 5945 and a wait
  for 5946. The matching checkpoint took 5,447 ms including 5,155 ms
  in truncate. An earlier read-index wait at group 8588297007082436959
  position 5945 overlapped a 3,594 ms checkpoint (3,437 ms truncate).
  Separate slow appends also spent seconds in commit. The WAL wait
  counter includes commit and should not be added to commit time.
- [x] 1465 passed 191 tests across `wal-test antfly-api-ranked-cohort-test`
  including a five-owner sparse alignment, replaced publication,
  partial failure cleanup and large WAL prefix/suffix truncation
  across reopen. Logical alignment retains compatible readers and
  acquires at most one additional bounded wave. Validate all new
  proofs before swapping that wave. Key-only cursors keep checkpoint
  payloads out of the truncation scan.
- [x] 1466 passed all 436 `lib-raft-test` cases. A due checkpoint now
  yields to an already durable committed prefix with no new unstable
  append or snapshot. The scheduler revisits maintenance after apply.
  Both component runs used `-Dstatement-timeline=migrate -Dstrip=true -j1`.
- [ ] Repeat the combined workload. Check WAL maintenance progress,
  durable-to-applied lag, write uncertainty and all statement outcomes.
  A green component run does not clear 1461 or 1464.

- [x] 1467 rebuilt 2bebd977cd and passed all 54 Raft snapshot
  publication tests. 1468 repeated the 1461 workload on that binary.
  All 4,009 reads passed (3,817 accelerated and 192 forced scans).
  No admission expirations, read-index or apply timeouts. The two
  activation topology changes occurred before measurement. Recovery
  reported 34 unavailable reads. All 1,224 decisions retired. Peak
  sampled RSS was 2,482,272 KiB and disk was 693,756 KiB. Throughput
  was 3.63 reads/s over 1,105.751 s. Write, materialized and scan
  p99 were 2,145, 2,589 and 12,294 ms. Host load reached 29 on
  14 CPUs. Qualification still requires a controlled comparison.
- [x] Run 1469 on 2bebd977cd passed the full pre-merge
  `bash scripts/ci/zig-statement-ladder.sh release` including the split
  rollback and ten-second apply isolation fixtures. On 120,000 rows,
  16 shards and 4 readers, all 2,979 accelerated and 188 forced
  histograms were exact during 1,200 replacements. Throughput was
  4.49 reads/s in 704.680 s. Writer, materialized and forced scan
  p99 were 1,168, 1,747 and 5,731 ms. All 1,224 decisions retired.
  Peak combined RSS and disk were 2,519,184 and 653,212 KiB.
  Recovery reported 13 unavailable reads. Both topology changes
  preceded measurement. This run provides no isolated performance baseline.
- [x] Run 1471 passed all 29 standalone QuePaxa tests including the
  tenant and statement wire tags with `zig build test -Dstrip=true -j1`
  in `zig/lib/quepaxa`. Run 1472 exposed duplicate generated imports,
  a non-atomic poison assignment and removed endpoint selection calls
  after merge 9ed701c54c. Reuse one authority order across all attempts
  for preparation, split delivery, barrier, source and parent requests.
- [ ] Requalify after merging 75ca18cee1 (#2226). Its adaptive WAL
  checkpoint thresholds and separate reclamation change the tested
  storage behavior. Preserve main's tenant writer decoder 282 and
  capability read probe tag 22. Mounted statement activation uses
  decoder 283 and tags 23 and 24. Upgrade all experimental peers
  before enabling the mounted timeline. Earlier development builds
  reused the tenant capability numbers and are not compatible.

- [x] 1473 built the merged executable but replay of a guarded WAL
  failed with RaftReplicaSealed. Run 1474 also reproduced stale voters
  on both file and WAL checkpoint recovery after a membership change.
  Pass the caller's guard through both streaming passes, restore live
  membership after snapshot installation and keep local compaction
  from replacing it. Preserve checkpoint pressure on transient capacity
  misses so idle work gets a fair retry. Run 1475 passed 58 snapshot
  tests and 1476 passed 436 Raft tests. Both suites now run in the
  release ladder. Save failed split cluster logs to diagnose future
  direct API refusals like the one on data node 5 in 1444.

#### Merged-main comparison and admission qualification

- [ ] On 70bdf1df07, 1477 passed 436 Raft, 58 recovery, 143 listener
  and 358 component checks. Small passed 128 reads, then medium
  returned one 504 in 69 reads. Traced 1478 returned two in 131.
  The slowest fence spent 1,397,080 of 1,410,778 µs loading the
  descriptor. One read-index wait saw commit 67 and applied 66.
  These are overlapping symptoms. No single cause has been established.
- [ ] 4fdde01ebe shares an applied point projection among local Raft
  owners during one timeline acquisition. Check each route and scope,
  refresh a stale resident descriptor once and release the projection
  before query execution. Requalify both the descriptor regression
  and the full suite after integrating #2256.
- [ ] Compare unmodified main 0e5d52801b, unmodified v0.3.x 4bd1713edd
  and candidate 9db1f52a43 with automatic migration off and on.
  Harness 37bb5e7676 adds the release checkout and confirmed batch rate.
  All timing below is diagnostic. Other compilers overlapped the medium
  workloads. Do not infer a speedup or change the activation default.

The mixed workload counts only correct reads completed during the writer
window. Each replacement is counted once after confirmation. Report latency
for successful materializations and forced scans separately. An interrupted
run has no comparable rates. Isolated runs issue fixed read traffic before
the writer starts. The one-reader control serializes the four streams.

| 1480 concurrent, 12k rows | Correct / total | Correct reads/s during writes | Confirmed batches/s | Write p99 ms | Materialized p99 ms | Scan p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| main | 0/4, 2/5 | — | — | — | — | — |
| off | 88/90, 98/98 | 2.72, 2.69 | 3.24, 2.86 | 549, 1025 | 4567, 4891 | 2910, 4412 |
| migrate | 321/321, 248/248 | 4.11, 4.80 | 1.30, 1.97 | 2135, 890 | 2076, 3865 | 3654, 3944 |

Both main runs stopped confirming batch 2 after committed_pending and
a GET 503. Five mixed histograms and two query 503s were observed. Off
returned two 504s. Both migrate runs passed quiet and sentinel checks.

| 1481 isolated, 12k rows | Correct / total | Correct reads/s | Confirmed batches/s | Write p99 ms | Materialized p99 ms | Scan p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| v0.3.x | 28/400, 29/400 | — | — | — | — | — |
| main | 116/400, 117/400 | — | — | — | — | — |
| off | 400/400, 400/400 | 10.77, 10.12 | 4.16, 3.98 | 414, 402 | 337, 513 | 540, 679 |
| migrate | 400/400, 400/400 | 11.35, 11.19 | 3.54, 3.11 | 526, 477 | 246, 205 | 417, 404 |

Main returned 567 query 503s. The release branch returned 639 query
503s and 104 connection failures. Its first writer could not connect.
All four passed 1482 with one reader on 960 rows, 4 shards, 80 reads
and 20 writes. Host load ranged from 27 to 43 on 14 CPUs.

- [ ] 1483 serial medium isolated. Both candidate modes passed 800/800
  reads and 200/200 writes each. Migrate measured 4.92 and 3.84 reads/s,
  materialized p99 260 and 298 ms, forced scan p99 621 and 820 ms,
  write p99 696 and 892 ms. Off measured 4.28 and 3.69 reads/s,
  materialized p99 425 and 308 ms, scan p99 449 and 721 ms, write p99
  1108 and 1353 ms. Main returned a seed POST 503. Disk pressure cut
  off its second run and the last release-line run. The release line
  returned 186 query 503s with one outstanding request and no writes.
  Its log showed repeated ConcurrencyUnavailable errors in public
  query execution and background jobs. Count internal attempts apart
  from HTTP failures. Identify the exhausted resource before inferring
  a cause. This evidence applies to synthetic clusters only.
- [ ] Repeat under controlled host conditions. Require complete runs,
  no compiler overlap, correct final cuts and sentinels, zero public
  failures and no mixed buckets. Compare equal successful work, then
  qualify 120k rows and 1,200 rotations. Rebase the comparison after
  #2246. All estimates above predate that change.

- [x] Separate per-route mean latency and completion rates. For 1469,
  three materialized readers finished 2,979 requests in 704.68 s
  (4.23/s combined, about 710 ms per client cycle). One forced scan
  reader finished 188 (0.27/s, about 3.75 s per cycle). One sequential
  writer confirmed 1,200 batches of 24 or 120 rows (1.70 batches/s).
  These closed-loop rates include client overhead and final drain.
  They do not measure saturation or point-operation throughput.
  Comparison reports count verified completions by route in the same
  writer window, excluding drain. Isolated reads use the read phase.
  Mean and p99 latencies cover all completions in each category.
- [x] Repeat the traced 1478 workload after #2246. Separate routing,
  descriptor capture, proof waits and execution.
  The metadata format reserves revision 283
  for upstream entry catalog changes and 284 for QuePaxa activation.
  Use new clusters for this experiment. Earlier experimental peers
  assigned a different meaning to 283.

- [x] 1485 rebuilt the stripped Debug server at 48b8d60446. Both owner
  admission tests passed. 1486 and 1487 each rotated 32 batches across
  16 shards with 12k rows. All 50 and 46 reads were exact and all 35
  decisions retired in each run. Acquisition p99 was 1109/1321 ms,
  execution 345/339 ms, release under 1 ms. Materialized mean latency
  was 767/873 ms and forced scan mean was 1045/1218 ms. The traced
  acquisition phase spent 57/55 percent securing readers and 26/30
  percent establishing visibility, including startup probes. Descriptor
  loading took 93/95 percent of summed per-shard fence time. These
  overlapping shard timers cannot be added to statement durations.
- [ ] Distinguish shared descriptor hits, refreshes and independent
  captures before attributing the remaining cost. Check whether reducing
  descriptor calls moves delays into transaction delivery. All previous local
  rates above used stripped Debug builds on a busy host. Use
  `--optimized` for fast-mode diagnostics. Release comparisons
  automatically build all arms with `--release=fast` to match
  `scripts/release/platforms.json`. Repeat on a quiet host before
  inferring production throughput or enabling automatic activation.

### Hosted admission and idle ranges after #2246

- [x] Forward the storage owner's shared descriptor cut through the hosted
  provisioned source. Verify the facade identity and preserve per-capture
  standby and privacy checks. The old callback stopped at the facade.
  The new regression opens through that facade and rejects a foreign owner.
- [x] Coalesce local Raft apply and successful mounted mutation hints by
  table into a fixed-size atomic mask. The worker drains hints only at
  the start of a sweep. A collision can add extra work. Recovery still
  sweeps all tables periodically even with no hints or after failover.
  Dispatch at most eight close attempts per 100 ms slice, with the same
  ownership and completed-prefix validation. No query submits a close.
  The scheduler carries no visibility authority.
- [x] 1489 passed all 126 build steps including 72 ranked cohort tests,
  four contract tests and two owner admission tests. Runs 1490 and
  1491 repeated 1486/1487 with the same stripped Debug settings,
  12k rows, 16 shards, four readers, 32 batches, phase tracing and
  retirement enabled. All 125/132 reads were exact, all 35 decisions
  retired per run. Acquisition p99 325/297 ms, execution 353/362 ms,
  materialized mean 297/278 ms, batch p99 474/385 ms. The shared
  descriptor path recorded 4,888/4,642 attempts with p99 at most 1 ms.
  Observed 11.94/12.82 reads/s against 4.79/4.20 before the two
  changes. These diagnostics do not isolate host variance or each change.
- [ ] Investigate the 2,014/1,777 alignment repins including startup
  probes and three background recovery read deferrals in 1491.
  Qualify mounted and multi-server traffic where some leaders receive
  no local commit hint. Verify overhead under optimized sustained load.

### Optimized comparison at d3a4dd1333

- [x] Ran 1492 with `--size medium --optimized` and 1493 with
  `--size medium --optimized --isolated --reuse <1492-directory>`.
  Upstream a34bfab879, Zig 0.17.0, arm64 macOS, 16 shards, 12k rows.
  Both orders used fresh clusters. All builds used `--release=fast
  -Dstrip=true -j1`. Competing Zig processes invalidated both timing
  gates. The observations below are diagnostic only.

| Workload | Timeline | Correct reads / attempted | Reads/s | Confirmed batches/s | Write p99 ms |
|---|---|---|---|---|---|
| Mixed | Off | 77/77 | 3.12, 2.03 | 7.25, 7.80 | 229, 257 |
| Mixed | Migrate | 592/592 | 14.26, 13.41 | 4.64, 4.84 | 411, 369 |
| Isolated | Off | 800/800 | 23.17, 23.04 | 9.95, 10.85 | 145, 139 |
| Isolated | Migrate | 800/800 | 28.15, 28.33 | 7.34, 7.25 | 222, 230 |

Mixed throughput excludes requests draining after the last batch.
Both candidate modes confirmed 100 batches per run and passed final
sentinels. Main aborted batch four with a 503 in the first mixed run.
The second returned seven mixed histograms and a 503 while confirming
batch three. Neither provides a speed baseline. Main also returned two
503s across 800 isolated reads and logged 6,643 internal query scheduling
failures. Those are attempts, not additional failed client requests.

- [ ] Measure the write cost at equal offered load on a quiet host.
  Retain the broken controls as correctness evidence. Compare speed
  only on workloads where every arm completed equivalent valid work.

### Main topology and histogram isolation

- [x] 1496 completed 24 topology cases before participant-loss injection
  raced a local recovery. The HTTP proxy could hold a remote resolution
  while the co-located recovery worker completed the same decision.
  At 9a4782d4b8 the trace build can hold that worker before proposal.
  The test requires an outstanding decision across leader loss, then
  releases the hold and requires retirement. Run 1497 built the server.
  Run 1498 passed three participant-loss repetitions and all ten split
  cases including overtaken copies and unresolved commits.
- [x] Isolate local capture from the forced exact path before changing
  scheduling. Run from the repository root on a quiet host with no
  competing builds and enough disk space for the comparison.

```sh
(cd zig && zig build antfly-api-hourly-bench --release=fast -Dstatement-timeline=migrate -Dstrip=true -j1 --summary all) > hourly.log 2>&1 &&
python3 scripts/ci/zig-hourly-phases.py hourly.log
```

Use 120,000 rows with the same timestamp filter and exclusion as the
cluster workload. Discard sample zero in each phase. Compare 20 captures
without execution and ten folds on the last pinned generation. One
owner has all rows. Sixteen owners have disjoint ranges with up to
four folds in flight. Repeat the latter while a writer changes the first
shard to exclude rows. Every fold must still return 5,000 rows in each
of the original 24 hours. Time includes production fanout and partial
decoding. The final count check runs outside the timer. Process CPU
includes maintenance and the writer. Fold CPU sums synchronous worker
time, which can exceed wall time. These clocks overlap.

This isolates storage and in-process scheduling. It excludes network,
Raft, metadata routing and response encoding. Compare with cluster
phase logs separately. Never subtract unrelated percentiles. Report
median and maximum for these small samples and reserve p99 claims for
sustained runs.

Run 1499 reached the 100,000-candidate ceiling on the single owner.
For that case only, the benchmark sets the internal owner window to
120,000 after planning. Public limits remain unchanged. Runs 1500 and
1501 passed with the optimized test target. Values below are medians in
milliseconds, shown in run order.

| Phase | Wall | Process CPU | Fold CPU |
|---|---:|---:|---:|
| Acquire one | 0.010 / 0.009 | 0.010 / 0.009 | — |
| Acquire sixteen | 0.098 / 0.094 | 0.098 / 0.095 | — |
| Single owner | 158.951 / 159.435 | 158.782 / 159.454 | 158.689 / 159.342 |
| Sixteen owners | 38.215 / 35.993 | 146.004 / 140.030 | 145.359 / 139.367 |
| Sixteen with writes | 39.020 / 36.175 | 180.833 / 172.187 | 145.873 / 139.608 |

The writer completed 2,401 and 2,833 individual local replacements
inside the timed folds. The largest mixed sample was 54.809 ms. The
fold consumed about four CPU milliseconds per wall millisecond across
the parallel workers. The workload does not include distributed commit
ordering or an algebraic index. Host load exceeded the release gate.
The phase summary also reports the sample with maximum wall time,
its own process CPU, fold CPU, effective worker cores and commit count.
In 1500 the slowest mixed fold took 54.809 ms, used 147.422 ms of worker
CPU and overlapped 282 commits. In 1501 the corresponding sample took
39.884 ms, used 146.253 ms of worker CPU and overlapped 280 commits.
The slowest single-owner samples used 161.255 and 161.100 ms of worker
CPU over 161.566 and 161.161 ms of wall time. This meets the local
low-hundreds-of-milliseconds target in these samples. The distributed
qualification must measure admission and execution on the same host.

The earlier 21.321 s Debug outlier lacks per-query CPU measurements
and cannot be attributed to a specific wait from these runs.

### Distinguishing distributed admission from storage work

- [x] Run 1537 passed 78 ranked and contract tests. The 56 Python
  checks include interleaved statements, declined probes, exact fallback
  and unavailable worker clocks.
- [ ] Pair the slowest completed statement with its own temporal fold
  measurements on an isolated optimized cluster. Compare admission,
  execution and cleanup separately. The comparison report includes the
  route maximum even without tracing. With tracing enabled the nested
  `folds` record sums wall and worker CPU microseconds across probes
  and exact fallback on that attempt. Missing worker samples suppress
  the CPU total. This measures local fold workers, excluding coordinator
  CPU and remote server CPU. Preserve untraced controls for timing.

**Paired diagnostic at ff5d01b51d.** Run 1541 built the server with
`zig build antfly --release=fast -Dstatement-terminal-trace=true -Dstatement-timeline=migrate -Dstrip=true -j1`.
Use the 1530 fixture below with `ANTFLY_STATEMENT_PHASES=1`. Inspect
`read_phases.completed_by_observed_fold_attempts`. These are observed
calls, including declines. The HTTP response determines the final route.
A statement is timed from acquisition to release. Client maxima also
include transport and request work outside that span.

| Run | Rows | Correct reads | Attempts on slowest statement of each kind | Total ms | Admission ms | Fold wall ms | Observed worker CPU ms |
|---|---:|---:|---|---:|---:|---:|---:|
| 1542 | 12k | 314 | Temporal | 288 | 222 | 28 | 1 |
| 1542 | 12k | 314 | Exact | 304 | 225 | 42 | 21 |
| 1543 | 120k | 3,398 | Temporal | 1,455 | 1,384 | 38 | 4 |
| 1543 | 120k | 3,398 | Exact | 1,275 | 1,002 | 239 | 212 |
| 1544 | 120k | 3,861 | Temporal | 5,440 | 687 | 4,727 | 65 |
| 1544 | 120k | 3,861 | Exact | 5,852 | 686 | 4,890 | 272 |

Read counts are per run. All three failed the compiler-overlap gate.
The two full workloads each confirmed 1,200 replacement batches.
Run 1543's longest acquisition included 652 ms of alignment sleep
and 457 ms of fencing. Run 1544's longest exact fold had all 16 CPU
samples and 3,838 ms from wave dispatch to the last worker start.
This interval includes possible inline execution of earlier slots.
The maximum worker duration was also 3,838 ms. Those intervals can
overlap. The observed CPU does not explain the long wall time.
Distinguish dispatch, inline work, blocking and host scheduling before
changing concurrency or decreasing the 100 ms idle close interval.
No historical Debug sample is attributed to these causes.

- [x] **Owner isolation on main.** The delayed-owner fixture failed
  with `Backpressured` in 1548. Runs 1549 and 1550 passed 79 checks each.
  Serial and parallel capture reuse healthy siblings when one owner
  declines admission before capture. A continuously busy window makes
  12 attempts and records 11 retries. Terminal failures make no retries.
  The histogram fixture requires one bulk route lookup for the captured
  pair and checks exact fallback using the pinned readers.
- [x] **Mixed routing on main.** Run 1551 passed five runtime checks
  including a local QuePaxa voter beside a remote Raft peer. Both bulk
  and scalar selection preserve the local voter while serving and
  exclude it after retirement begins.
- [x] **Integrated main check, 1552 at `86e202a781`.** The topology
  ladder passed all 35 cases with no skips, including ordered storage
  isolation, Raft and mounted activation, crash recovery, owner change,
  restore and ten Raft split cases. The four-shard handoff fixture
  completed 80 reads over 960 rows and 20 batches. On its slowest exact
  statement (31 ms), acquisition took 10 ms and the fold took 11.803 ms
  wall and 18.676 ms of summed worker CPU. No worker used the submitting
  thread and the maximum individual start delay was 150 µs. This verifies
  trace delivery only. It does not qualify full-scale latency or mounted
  split handoff. The Python comparison and statement helpers passed 58
  checks separately.

- [ ] **Explain long worker start delays.** Compare wave age
  (`max_dispatch_us`) with the longest individual submission call
  (`max_submit_us`) and delay from each submission to its worker start
  (`max_start_delay_us`). `same_thread` counts workers on their submitting
  thread and `same_thread_us` sums their elapsed execution. These can
  overlap submission time. A same-thread observation alone cannot prove
  inline dispatch. Compare the paired samples under controlled host load.
  Preserve the distinction between observed worker CPU and total CPU.

- [ ] **Availability failure, 1545.** Four readers began at
  129,046–129,052 ms and all exhausted admission in 5,002–5,009 ms
  without reaching pinned execution. Three normal reads returned 504
  and one forced scan returned 503. The slowest admission made three
  attempts and spent 2,874 ms in the route phase and 868 ms fencing.
  All 1,200 writes confirmed. Batch 766 took 5,301 ms. That build did
  not capture its start offset, so overlap is unverified. Of 3,933 reads
  3,929 succeeded. Host load peaked at 22.18 and 45 samples saw a Zig
  compiler. This remains a failure even if a quiet run succeeds.
  The harness now records write offsets against the reader clock and
  intersects failed reads with confirmed writes, including confirmation
  time. Check admission progress under scheduler and storage contention
  without stretching deadlines or masking responses with retries.

- [x] Run 1546 validated the write offsets and per-attempt timings.
  All 4,006 responses passed with 1,200 confirmed batches. Maximum
  observed exact fold wall time was 1,141 ms with 330 ms of worker
  CPU. This run failed the timing gate at 49 compiler samples. Run
  1547 waited 30 minutes without finding two consecutive minutes at
  load ≤7 and zero observed Zig processes. No workload ran in 1547.
  Keep the availability and isolated comparison gates open.

- [x] Run 1532 passed 78 ranked and boundary checks with no leaks. The
  RPC fixture declines a temporal probe on one pinned owner, observes
  one exact fold without recapture, checks hourly counts 2, 2, 1 and
  denies a repeated delivery after revocation with no returned metadata.
  A 256 KiB partial signature leaves under 64 KiB in the request arena
  before delivery. Temporary parser and fold storage use the arena's
  reclaiming allocator, retaining quota and failure wrappers. Run 1531
  correctly rejected a test pin missing its identity generation.

**Optimized medium comparison, 6a34fe71ac versus e75e514f1d.**
Use `scripts/ci/zig-statement-compare.py BASE DIR --size medium --optimized`
with a clean upstream checkout. Run 1526 built the binaries serially
with `-Dstrip=true -j1 --release=fast`. Competing Zig processes invalidated
its timings. Run 1527 repeated with `--reuse DIR` and a new output directory.
Each arm seeded a fresh 16-shard cluster with 12,000 rows and attempted 100
replacements with three normal readers and one forced scan. Run order was
upstream, off, migrate, migrate, off, upstream. No sampled compiler overlap.
Maximum sampled one-minute load stayed below 7 on 14 CPUs.

| Arm | Correct reads / completed | Batches confirmed | Normal / forced p99 ms | Write p99 ms |
|---|---:|---:|---:|---:|
| Upstream | 9/16 | 15 | incomplete | incomplete |
| Off | 16/19 | 100 | 4738 / 3888 | 166 |
| Migrate | 320/320 | 100 | 278 / 364 | 293 |
| Migrate | 323/323 | 100 | 322 / 376 | 419 |
| Off | 25/27 | 100 | 4914 / 4505 | 160 |
| Upstream | 5/5 | 0 | incomplete | incomplete |

Upstream returned empty-table 404s twice. Seven mixed histograms preceded
a 503 on confirmation of batch 16 (committed pending). The reverse run
hit a precommit abort on its first write. Off returned five read 504s.
Do not infer a throughput ratio from failed controls. Migrate sustained
23.18 and 22.67 correct reads/s, with 7.36 and 7.05 confirmed batches/s.
Off sustained 8.44 and 8.31 batches/s. Write cost remains open.

Run 1528 added `--isolated --serial` for 400 reads then 100 writes per
arm. Both migrate runs passed, averaging 80.0 / 80.7 ms materialized and
90.8 / 89.8 ms forced, with 8.19 / 8.24 confirmed batches/s. The first
off run passed at 107.9 and 117.8 ms and 11.57 batches/s. The reverse
off run and last upstream run overlapped a compiler. Both upstream runs
failed the empty-table check. These runs qualify neither release timing
nor automatic activation.

**Activated full-size diagnostic.** Runs 1529 and 1530 used the migration
executable from 1526 without tracing. Run the single
`test_hourly_comparison.py::test_hourly_comparison` fixture from zig/e2e/antfly
using the comparison harness environment with size `release`, workload
`concurrent`, arm `migrate` and reader period 0. This is a diagnostic on
one existing binary. The release gate requires fresh builds of all arms.
1529 passed 3,498 reads but saw a compiler at batch 120. Exclude its timings.
1530 passed with no sampled competing compiler and peak one-minute load
7.06 on 14 CPUs. Across 120,000 rows and 16 shards, 1,200 replacements
completed at 6.73 batches/s with 220 ms write p99. All 3,416 reads were
correct, including 3,412 before the writer stopped and four drained.
Both final and sentinel checks passed. Overall throughput was 19.15
correct reads/s. Sampled peak RSS was 2,738,080 KiB and disk 799,724 KiB.

| Route | Reads | Mean ms | p99 ms |
|---|---:|---:|---:|
| Materialized | 2,960 | 181.2 | 330 |
| Forced scan | 456 | 391.6 | 606 |

These include distributed coordination with four readers. The isolated
fold timings exclude coordination. This run did not collect per-statement
CPU or a maximum, so it cannot explain the historical 21-second sample.

- [x] Run 1525 passed 239 component tests in 15 suites with zero reported
  leaks, including the shared transfer budget across uncovered histogram
  ranges, sparse alignment and busy-driver recovery. The Python diagnostic
  subset passed 56 checks with five skipped and 21 deselected. Run 1524
  stopped before cluster startup because the host remained busy. The
  optimized measurements below predate these changes. Rebuild before
  attributing any performance effect to them.

- [x] Run 1522 completed 84 optimized trace build steps on a4da22e69a.
  In 1523 all 351 reads passed through 100 replacements on 12,000 rows
  across 16 shards. Competing compilers disqualify the timing comparison.
  Mean acquisition took 99.5 ms and execution 59.1 ms. The 235 ms slowest
  acquisition included 105 ms of visibility work, 51 ms validating and
  42 ms fencing in a single attempt. Mean materialized and exact fold
  wall times were 25.4 and 41.4 ms. The respective synchronous worker CPU
  means were 2.0 and 22.1 ms, rounded up per observation to milliseconds.
  These worker clocks omit remote work and cannot identify scheduler waits.
- [ ] On an isolated optimized cluster repeat the full 120,000-row workload.
  Record the slowest complete statement's own acquisition, handoff,
  execution, post-execution and cleanup alongside failures. These are
  internal statement intervals. HTTP latency and individual fold CPU
  measurements have distinct boundaries. Do not pair independent maxima.

- [x] At 39080f9e4a run 1505 passed 76 cohort and boundary tests,
  run 1507 built the optimized trace server and run 1508 passed 22
  Python harness checks. The trace aggregates worker CPU per reduction
  and records dispatch delay, wall time and partial completion separately.
  Workers run in bounded waves. Dispatch delay includes any inline work
  before the measured worker begins. A failed attempt can be retried
  before an HTTP response, so count HTTP outcomes independently.
- [ ] Establish isolated optimized results after the changes below. The
  two diagnostic controls had competing builds. Full trace 1510 stopped
  when free space dropped below 20 GiB after sampling batch 130.

Before the fixes, the 12,000-row concurrent control (1509) completed
277 correct reads and the isolated control (1512) completed 400. The
following means are in milliseconds. Phase traces round up to whole
milliseconds and cover all participating statements except where a
particular route is named.

| Phase | Concurrent | Isolated |
|---|---:|---:|
| Acquire | 222.1 | 39.2 |
| Fence portion of acquisition | 130.0 | 16.7 |
| Execute including handoff | 99.7 | 87.2 |
| Materialized fold wall / worker CPU | 34.9 / 2.0 | 22.6 / 2.0 |
| Exact fold wall / worker CPU | 41.7 / 22.4 | 40.3 / 23.9 |

The slowest acquisition in 1509 took 2,988 ms, including 2,858 ms in
the outer fence phase. The longest individual measured storage fence
was 10 ms. The outer phase includes repeated attempts, worker scheduling
and policy lookup. This is insufficient to assign causality to the 504.

- [x] c0d7b6cf35 makes final validation the responsibility of the
  statement delivery boundary. Nested reductions retain their native
  per-operation checks. Direct callers validate before receiving any
  metadata. Buffered and streaming encoders validate after preparation.
  The two-owner test counts one final remote validation for materialized
  and fallback histograms and rejects revoked direct results.
- [x] bffceae399 bounds the close worker's initial catalog lookup to
  250 ms and retains dirty work across timeout. An exhausted range
  cursor releases its generation at the dispatch boundary. Run 1511
  passed 79 tests across the cohort and cleanup suites.
- [x] cd5773ab03 shares the authoritative policy observation within
  one table's local descriptor batch. An explicit zero version is
  checked again before delivery so a newly protected table fails closed.
  Run 1513 passed 77 tests, including 16 captures, table mismatch,
  policy change, metadata unavailability and batch release checks.

- [x] Run 1514 built the integrated stripped Debug server at cd5773ab03
  with migration, mounted migration and terminal traces on. Run 1515
  passed the small profile with 168 correct reads. Run 1516 passed the
  12,000-row stress-medium profile with 32 replacements, 196 correct
  materialized reads and 28 correct scans. All 35 decisions retired.
  The writer advanced twice during a scan. An internal topology retry
  completed without a client error. The medium fixture measured acquisition
  p99 of 316 ms, execution p99 of 444 ms and release p99 of 1 ms. These
  timings under load are correctness diagnostics only.
- [x] After merging upstream 6a34fe71ac at cbcb4c0b6e, run 1517
  passed 240 component tests across 15 suites. Run 1518 passed 142
  small reads before medium returned `capacity_unavailable` under
  disk pressure. After reclaiming space, run 1519 passed medium and
  retired all 35 decisions. The tagged test completed 173 reads over
  ten replacements.
- [ ] Classify the 1519 QuePaxa disjoint prepare HTTP 503. That run
  did not record the response category. Disk pressure remains a
  hypothesis. Require continuous valid reads during orphan resolution.
- [x] Run 1520 passed all 15 remaining topology cases. The QuePaxa
  orphan stayed readable through 59 exact reads, aborted and retired.
  Owner replacement, restore, activation, participant loss and all ten
  split cuts passed. This does not explain the previous HTTP 503.
- [x] Run 1521 used the migrated, traced, stripped Debug build of
  cbcb4c0b6e with the c80d013c0b harness. Across 16 shards and 120,000
  rows, all 5,844 reads passed over 1,200 replacements in 685.919 s.
  Three readers used materialization and one forced exact scans. Up to
  11 commits overlapped a scan. All 1,224 decisions retired. Peak sampled
  combined RSS was 2,430,448 KiB and disk usage was 836,276 KiB. WAL
  size decreased nine times. One minute after retirement, combined RSS
  was 1,960,720 KiB and disk usage was 756,796 KiB. A single run cannot
  establish a long-term retention bound.
- [ ] Investigate the 24 background TimelineRecoveryJob ReadUnavailable
  events. In data log order 14 followed commit, eight followed seal and
  two followed retirement before the next terminal marker. This records
  temporal overlap only. The worker log lacks a matching decision ID.
  Activation logged TopologyChanged at visibility and hosted
  attempt boundaries. No client error or read-index timeout was observed.
- [ ] Repeat optimized controls after merging upstream. Count speed
  comparisons only for equivalent correct work on an uncontended host.

| 1521 path | Reads | Mean ms | p99 ms | Max ms | Peak fold wall ms | CPU for that fold ms |
|---|---:|---:|---:|---:|---:|---:|
| Materialized | 5,626 | 364.94 | 866 | 1,504 | 578.571 | 8.607 |
| Exact | 218 | 3,146.92 | 4,398 | 4,549 | 4,371.898 | 3,651.348 |

The fold maxima pair wall and worker CPU from each same reduction.
They are independent of the end-to-end maxima. Acquisition p99 was
651 ms, release p99 was 1 ms and batch p99 was 1,080 ms. The slowest
acquisition used three attempts over 1,272 ms, including 745 ms of
fencing and 274 ms of visibility checks. The slowest measured individual
storage fence took 63 ms. Load exceeded 18 on 14 CPUs. Separate queueing
and admission from worker CPU before tuning predicate execution.
The 8.52 completed reads/s reflect this four-client workload.

To reproduce the trace use the migration arm from the comparison
fixture with `-Dstatement-terminal-trace=true` added to the optimized
build and `ANTFLY_STATEMENT_PHASES=1` in the cluster environment.
Use the same workload and build mode across both sides. Do not compare
these diagnostics directly against untraced throughput.

### Optimized Raft diagnostics with the 1492 migration binary

- [ ] Resolve the normal-query 504 and repeat on an isolated host.
  Both diagnostics used the same d3a4dd1333 optimized server, a fresh
  cluster, 120,000 documents, 16 shards and 1,200 confirmed replacements.
  Run the comparison fixture with the release size and concurrent workload.
  These were single-arm diagnostics. Neither qualifies a comparison.

| Run | Correct / attempted | Materialized mean / p99 ms | Exact mean / p99 ms | Batch p99 ms |
|---|---:|---:|---:|---:|
| 1502 | 3,262 / 3,263 | 314 / 772 | 596 / 1,690 | 810 |
| 1504 | 3,260 / 3,260 | 323 / 957 | 549 / 1,867 | 1,007 |

Run 1502 had one 5,247 ms HTTP 504 on the normal route. Its two
internal read-index timeouts showed 703/704 and 4226/4227 applied
with 58 and 60 ms budgets. Their relationship to the HTTP error is
unknown. Run 1503 passed 19 harness tests. The harness now records
bounded numeric wait samples from the data log during failed reads.
Those samples may include other requests. Run 1504 passed the result,
visibility and sentinel checks but failed the compiler overlap gate.
It cannot clear the failure from 1502.

The local four-worker reduction completed within the target range.
Distributed costs still require an optimized trace separating owner
admission, statement capture, execution, and scheduling during replay.
Local medians and distributed means come from different populations.
Do not infer a coordination duration by subtracting them.

### Sustained main diagnostic at d3a4dd1333

- [x] 1494 rebuilt the instrumented stripped Debug server with migration
  and mounted migration on. Run 1495 used the ladder's final profile
  `distributed-120000-16-20` with 1,200 replacements, 16 shards,
  retirement, forced scan and resource sampling. All 4,336 reads
  passed, including 184 forced scans. All 1,224 decisions retired
  and the writer advanced by up to 12 commits during a scan. Sampled
  peaks in KiB were 1,724,512 combined RSS, 785,204 combined disk and
  32,800 metadata WAL. Eight WAL drops were observed. Combined RSS
  fell from 1,192,720 KiB at retirement to 1,060,112 KiB after 60 s.
- [ ] Timing remains unqualified. The 644.405 s mixed window yielded
  6.73 reads/s, materialized p99 1,536 ms, scan p99 12,178 ms and
  batch p99 1,763 ms. The 21,321 ms maximum scan spanned a host load
  increase from 11.15 at batch 510 to 24.42 at batch 520 on 14 CPUs.
  Correlation does not establish a cause. The server log showed 12
  recovery jobs returning ReadUnavailable and one returning
  RaftApplyWriterUnavailable. No client request failed. Verify the
  recovery phase and slow scan cost under controlled load.

Reproduce from the candidate with clean detached controls. The optional
release control must match the local origin/v0.3.x ref. Only diagnostics
can reuse source- and hash-verified binaries.

```sh
python scripts/ci/zig-statement-compare.py MAIN OUT1 --size medium --base-ref 0e5d52801b
python scripts/ci/zig-statement-compare.py MAIN OUT2 --size medium --isolated --base-ref 0e5d52801b --release-line V03 --reuse OUT1
python scripts/ci/zig-statement-compare.py MAIN OUT3 --size small --isolated --serial --base-ref 0e5d52801b --release-line V03 --reuse OUT2
python scripts/ci/zig-statement-compare.py MAIN OUT4 --size medium --isolated --serial --base-ref 0e5d52801b --release-line V03 --reuse OUT2
```

#### Native reader boundary

- [x] Runs 1362 and 1363 reproduced a document-write failure with and
  without #2249. Passing a test-owned DB through a shallow layout check
  left nested index owners with different compiled layouts. Matching
  only the repair fields failed runs 1365–1366. Keep production layouts
  unchanged and open each compiled fixture in the production client.
- [x] Run 1373 reproduced a separate freshness assumption. Of 15 fresh
  published readers, eight returned no replacement hit at revision 1
  and seven returned the replacement at revision 2. Require agreement
  with the observed revision and issue an independent bounded at_least
  query requiring revision 2. Retain the original rev-1 reader through
  replacement and verify scoring, hydration and cancellation.
- [x] Run 1374 passed all seven opaque session tests. Thirty serial
  repeats of that binary passed 210 checks with zero reported leaks.
  Require the compiled relational, ranked and document probes at release.

#### Diagnostic evidence, December 22

- [x] Run 1350 passed both descriptor tests. Run 1355 passed both
  `test_hourly_split_copy_overtaken` cases on the merged candidate with
  ordered workers and terminal tracing disabled. The original owner and
  the elected replacement both rolled back after the source advanced.
  This covers the failure window in 1348. The earlier log did not
  identify the phase that produced the stale descriptor.
- [ ] Unmodified main `2e43c68246` failed to compile in run 1352.
  Its relational scan accesses the unavailable `session.reader` field
  at `db.zig:54997`. Integrated run 1351 failed at the corresponding
  `db.zig:55856`. Commit `9bcbde0f1b` uses the shared session page and
  schema methods. Both candidate binaries then compiled. Keep the
  current-main comparison open until upstream builds unchanged.
- [ ] Diagnostic control `15490c0932` is the unmodified parent of that
  main commit. It returned HTTP 503 confirming a pending batch in 1353.
  In 1354 and 1356 the empty-table query returned 404, even after a
  successful catalog GET in 1356. In 1357 the initial probe passed,
  followed by HTTP 503 during the first replacement. No successful
  upstream write percentile exists. Never replay a failed mutation.
- [x] Candidate `6f8e40db00`, then harness-only commits `9092f75503`
  and `a90ce61a75`. SHA-256 prefixes for upstream, off and migrate were
  respectively `b140bee07e`, `475cd3aad6`, `a964eb87e4` across all three
  builds. Both candidate configurations completed without read errors.
  These results are diagnostics on a shared host. One-minute pre-run
  load ranged from 8.0 to 11.3 on 14 logical CPUs, above the release
  screening limit. The two medium runs used 100 rotations on 16 shards.

| Run | Timeline | Correct reads/s | Write p99 ms | Ordinary p99 ms | Scan p99 ms |
|---|---|---:|---:|---:|---:|
| 1353 small | off | 24.21 | 290 | 505 | 412 |
| 1353 small | migrate | 67.02 | 431 | 142 | 139 |
| 1354 medium | off | 6.39 | 572 | 2378 | 4583 |
| 1354 medium | migrate | 5.13 | 1006 | 1946 | 2215 |
| 1356 medium | off | 6.81 | 410 | 1543 | 2092 |
| 1356 medium | migrate | 4.96 | 946 | 1304 | 1413 |

- [ ] Exclude diagnostic 1358 from comparisons. The reverse-order
  control hit the storage capacity guard with 15 GiB free (16 GiB
  maximum default floor). All 16,195 control queries returned 503.
  Reclaimed 122 GiB of disposable compilation cache. Retain the
  production floor and check fixture headroom independently.

#### Reverse-order comparison 1360

- [x] Ran the medium fixture at `36c89a7909` with verified binaries
  from 1356. The 1359 rebuild failed on a missing cached SDK file after
  cleanup. Set that build cache aside. No SDK or compiler settings changed.
  Each run had at least 130 GiB free at the sampled points.
- [x] All 904 concurrent candidate reads were exact across 400 rotations.
  Final checks passed in every candidate run. Activation raised write p99
  by 29% and 32% in the paired runs. Ordinary read p99 fell 41% and 37%.
  Throughput fell even with lower read tail latency.
- [ ] Both upstream runs failed, with seven query 503s and two mixed
  histograms in total. Writes stopped at attempts 10 and 4 after HTTP
  503. Exclude these partial latency distributions. The control is an
  earlier main revision and cannot establish current upstream overhead.
- [ ] Investigate the activation penalty. Separate foreground decision,
  seal and retirement time from overlapping recovery and storage work.
  Neither a shared host nor this short workload can establish the cause
  of the 6.93 s write p99 from the longer 1349 run.

| Order | Timeline | Reads | Correct reads/s | Write p99 ms | Ordinary p99 ms | Scan p99 ms |
|---|---|---:|---:|---:|---:|---:|
| Forward | off | 224 | 6.56 | 509 | 2209 | 2530 |
| Forward | migrate | 262 | 5.17 | 658 | 1310 | 1550 |
| Reverse | migrate | 229 | 4.88 | 587 | 1354 | 1556 |
| Reverse | off | 189 | 5.81 | 445 | 2154 | 2749 |

### Coordinator decision qualification

- [ ] Run 1345 at `e83ccfc517` completed the seed but failed batch
  962/1,200 with HTTP 409 transaction_outcome_unknown. Do not resubmit.
  The coordinator could not establish its decision after two resolve
  attempts. The final logs include a protocol preflight timeout. Of
  batches 901–961, 46 took at least five seconds (max 24,441 ms),
  compared with one of the first 600. Seven deferred acknowledgments
  targeted the coordinator in the last live sample. The first deferred
  decision subsequently retired. No final resource or histogram pass
  can be inferred from this interrupted workload.
- [x] Main component tests 1346 and 1347 passed (16 tests each).
  Share one authoritative routing projection within a decision phase.
  Dispatch at most four read-only observations at a time on the API
  lane, with private scratch arenas and ordered validation. Keep the
  receiver's catalog, mount, owner and quorum checks. Never fan out a
  proposal through this reader. A transient local read may refresh
  under the original deadline before comparing owner and participant
  state. Neither proof mismatch nor an ambiguous append is retryable
  through this mechanism. Exercise missing groups, epoch changes, failed
  reads and snapshot release.
- [ ] Main run 1348 at `f4e8b21299` passed 318 components and 25
  integration cases through participant loss. The 960-row and 12k-row
  workloads took 9.41 and 49 seconds in the test body. Medium read/write
  p99 was 2,088/2,403 ms. The same-leader split timed out before the
  rollback injection. Bootstrap reported 232 stale descriptors without
  a phase. Require both split variants and a full clean pass. Verify
  reconciliation borrows the exact transition namespace even with a
  stale catalog projection, preserving ordinary descriptor rejection.
- [x] Run 1349 on the same `f4e8b21299` binary independently passed
  `distributed-120000-16-20` with 1,200 replacements and resource checks.
  13,832 materialized reads and 559 forced scans passed. Zero failures,
  no internal apply or read-index timeout, 1,224 retired, zero pending.
  Peak combined RSS 1,773,408 KiB and disk 616,052 KiB. The idle and
  resumed checks passed. This run excludes the pending split changes.
- [ ] Investigate the 163 unavailable background recovery reads and late
  write variance. Run 1349 achieved 7.16 reads/s, p99 1,416 ms materialized,
  6,353 ms scan and 6,930 ms write. Five of batches 901–961 took at least
  five seconds versus 46 in 1345. Host load varied, so causation remains
  open. Require a clean cumulative release run on the integrated revision.

### Managed isolation and testing ladder

Run `scripts/ci/zig-statement-ladder.sh release` with a dedicated
Python environment in `ANTFLY_TEST_PYTHON`. Use the same stripped,
single-job binary throughout. Do not edit a running shell script.
Run 1338 at `04b586371d` passed 207 component and 30 local integration
cases before a script edit interrupted the release handoff. It did
not exercise the final 120k workload.

Run 1343 at `094ac7e37d` passed 317 component tests but failed the
projection hold prerequisite. The request succeeded before the fixture
observed a parked projection. Select the fault by the decoded participant
commit effect that invalidates the projection, independent of envelope
serialization. Preserve the ten-second hold and assert sibling progress
before release. The hook is limited to traced builds and explicit opt-in.

Run 1344 passed all 317 component checks and both ten-second isolation
tests. The 960-row small stage passed in 21.52s (259 reads), 12k medium
in 41.54s (163 reads), and indexed restart in 15.87s (220 reads).
These are per-fixture pytest times including setup, excluding compilation.
The medium read and batch p99 were 1,257 and 839 ms.

Run 1344 at `e83ccfc517` passed 26 integration cases before the split
fixture missed its intended fault. One coordinator seal received HTTP
503 then 200, with one BEGIN per group. An ordinal call counter treated
the second seal as a retirement. A synthetic replay failed before the
fixture fix. Require at most that single rejected seal, an identical
successful retry, exactly one injected full-roster rejection, and the
same transaction and roster throughout. Both synthetic cases passed.
Run 1345 resumed on the same executable and passed the remaining four
split cases including the injected failure. This is a cumulative result.
The transient internal seal rejection remains unexplained.

### Abort delivery and merge qualification

- [x] Main component regression. At merge `8d432fbae1` (upstream
  `b9362b1856`), run 1339 reproduced an ordinary intent conflict while
  a follower still had unresolved abort delivery. Run 1340 passed the
  extended `antfly-statement-admission-test` after requiring proof of
  follower resolution before returning a replaceable prepare conflict.
  The fixture covers policy denial, topology change, intent and version
  conflict, unknown vote outcome, missing group and shutdown. Participant
  cleanup may precede retirement. Losing a decision reply still requires
  durable readback.
- [ ] Confirm full workload behavior. This guard prevents replacement
  races. It does not explain the original 14-second PREPARE.
- [x] Main dense replacement and public request envelope regressions.
  Run 1340 passed 108 of 110 `antfly-cold-split-test` cases, including
  pinned ordinal cancellation and two-tenant isolation. Replacement
  returned IndexRebuilding and the single-dense envelope assertion failed.
  Both targets used `-Dstatement-timeline=migrate`,
  `-Dstatement-terminal-trace=true -Dstrip=true -j1`.

  Run 1341 traced an ANN at revision 2 alongside exact vectors at
  revision 1. After shadow activation, reconcile that index through the
  online publisher outside apply and catalog exclusion. It revalidates
  the installed tip and may defer work under concurrent maintenance.
  The stopped-replay fixture separately proved a valid prior pair after
  a delete. Assert its hit and revisions (1 of 2) and time out a bounded
  minimum of 2. Keep authority-bearing delivery separate. Run 1342
  passed all 110 tests with no skipped cases or reported leaks, including
  replacement through reopen. Require these cases at the release stage.

Run 1335 at `d5335de057` passed
`scripts/ci/zig-statement-ladder.sh isolation` with 207 component
checks and no skips or leaks. All five recovery and contention cases
are mandatory. The small profile returned 238 exact reads in 19.88 s
including setup and teardown. Medium returned 189 in 45.06 s. Both
reported zero internal waits and retired all 44 decisions combined.
The two ten-second pauses isolated native commits and raw projections.
Indexed restart produced 291 reads. The separate Raft and QuePaxa
coordinator checks passed. The Sources module passed
`GOWORK=off GOMAXPROCS=1 go test -p 1 -short -count=1 .` locally.
No production health conclusion follows from these fixtures.

Run 1336 used the same executable as 1335 with the release profile.
Seeding failed after 100,000 rows, before concurrent search. On one
group the commit at 184 eventually finished after an ambiguous timeout.
PREPARE at 194 took 14,178 ms and reported success after its caller had
exhausted 4,929 ms of local apply budget. The queue showed a running
worker, free capacity and no pending Raft persistence. Abort delivery
timed out. Subsequent PREPAREs reported intent conflicts and the public
request failed with 409. Do not infer that a timeout undid the vote.

Run 1337 with `ANTFLY_BENCH_WRITE_STALL_TRACE=1`,
`ANTFLY_STATEMENT_PHASES=1`, 20 rotations and the same 120k seed passed.
The 184 exact reads included four forced scans. All 44 decisions retired.
Seven background recovery reads returned unavailable. The maximum
traced native apply was 944 ms, so this did not reproduce or resolve
the long PREPARE. Instrument vote probe, intent construction, admission,
validation, staging and durability separately. Keep tracing disabled for
the release measurement. A primary-only vote can use the same bounded
worker publication admission as a primary-only decision while retaining
the writer lease. Mixed writes still require both domains.

### Main release workload at `379c719e22`

Run 1320 used the same stripped executable as run 1319 after all 27
distributed cases passed. Run `scripts/ci/zig-statement-ladder.sh release`
to build and repeat the complete sequence. The final profile is
`distributed-120000-16-20` with 1,200 replacements and resource sampling.
All 7,347 reads returned the exact batch and hourly histogram. One
activation route change was recaptured. No public failures or internal
waits were observed. Eight commits overlapped one slow scan. All 1,224
decisions retired. The test took 1,310.63 seconds including setup and idle.

| Metric | Run 1271 | Run 1320 |
|---|---:|---:|
| Reads/s | 6.71 | 6.56 |
| Materialized p99 (ms) | 1,356 | 1,410 |
| Forced scan p99 (ms) | 4,281 | 4,803 |
| Batch p99 (ms) | 2,050 | 2,369 |
| Median one-minute host load (121 samples, 14 CPUs) | 10.92 | 12.55 |
| Peak combined RSS (KiB) | 1,599,264 | 1,475,328 |
| Combined RSS at batch 1,200 (KiB) | 601,792 | 1,453,568 |
| Combined RSS on resume (KiB) | 353,232 | 1,188,928 |
| Peak combined disk (KiB) | 613,404 | 605,072 |

Both runs shed similar resident memory between the last batch and
resume (248,560 and 264,640 KiB). The difference was already present
at the last batch. The workloads ran under different host loads.

- [ ] Explain higher resume RSS and slower scan and batch tails under
  controlled load. Peak RSS alone cannot establish reclamation. Compare
  live owner resources with allocator and resident memory after idle.

### Disjoint placement and remote admission through `379c719e22`

- [x] Incremental voter placement, `424e9855bb`. Run 1278 assigned both
  groups to the same voters. The new test failed in 1279 and all 18
  planner tests passed in 1280 after counting established assignments
  outside the current planning pass.
- [x] Main disjoint activation. Run 1283 passed once. Runs 1284 and 1285
  exposed activation 503s. In 1285 a catalog-acknowledged topology
  rejection during initial capture was reported as a lost reader.
  Require fresh route acquisition only during admission. An ambiguous
  response or loss of a retained cursor must still fail closed.
  The capture change alone passed 133 tests in run 1286 and both
  colocated clusters in 1289, but failed disjoint admission in 1287.
  Six disjoint restarts then passed before run 1296 rejected batch zero
  during preparation (409). Run 1302 rejected four read admissions
  (503). Both traces showed an unversioned active fence, a pre-activation
  owner cache (revision 45 or 41), matching authority and matching range.
  Zero carries no ordering evidence. Preserve available revisions and
  confirm unknown order against the exact live route without substituting
  it into the statement.
  With `05bff1c9b7`, run 1305 passed 135 test executions across three
  targets. Runs 1306–1317 passed twelve consecutive fresh 3+6 QuePaxa
  clusters (14.55–20.47 seconds each). All 60 single-submission batches
  committed and all 372 measured reads matched, including 12 first reads
  after restart. Each run required all observed decisions to retire.
  These are local results. They do not identify a production cause.
- [x] Main cold Raft admission. Run 1318 at `3a6e81434c` passed small
  (265 reads in a 21.62 s test, 419 ms read p99, 9 decisions retired)
  and medium (179 reads in 47.08 s, 1,346 ms read p99, 35 retired).
  Both ten-second isolation cases, activation probes and indexed restart
  passed. The first cold read after stopping all three Raft voters failed
  with 503. A catalog-acknowledged NotLeader at admission became
  RetainedReadRestartRequired. Require the same bounded leader discovery
  as local admission. A lost response or issued cursor remains terminal.
  At `379c719e22` only an acknowledged, exact admission rejection can
  report remote leadership loss to the existing bounded discovery loop.
  Run 1319 passed the cold read on both engines.
- [x] Main cumulative topology gate. Run 1319 at `379c719e22` passed
  206 component test executions and all 27 distributed cases using
  `scripts/ci/zig-statement-ladder.sh topology` with `-Dstrip=true -j1`.
  Small completed 217 reads in a 19.33 s test and medium 96 in 35.81 s.
  The two runs retired all 9 and 35 decisions respectively. Recovery
  at prepare, commit and seal took 329.37, 23.81 and 24.53 s without
  resubmission. Disjoint activation, owner change, restore, catalog
  activation, participant loss and all ten split variants passed.
  Earlier evidence follows. On `5d331ba0e5`, 11 split
  tests passed in run 1277 and five failover and participant tests in
  1282. These precede the new placement and capture changes.

### Abort delivery and restart qualification at `5d331ba0e5`

- [x] Run 1270 covered the two leader-unavailable errors, a lost
  response, an expired deadline, an already resolved follower and
  persistent unavailability during topology change or row-policy denial.
  Commit and abort use the same rediscovery eligibility rules. A durable
  abort with unresolved follower intents blocks a topology replan.
  No terminal policy error is replaced by a retryable routing error.
- [x] Run 1271, `scripts/ci/zig-statement-ladder.sh release` with
  `-Dstrip=true -j1`. All 186 component executions and 13 distributed
  cases passed. Small took 20.70 s and medium 38.05 s. Both ten-second
  isolation cases passed. Raft and QuePaxa each passed the six-voter
  restart with no internal waits or failed statements on any data voter.
  Coordinator loss after prepare, commit and seal recovered in 330.79,
  23.87 and 21.88 s respectively without resubmission.
- [x] Runs 1272–1276 repeated the six-voter Raft case on five fresh
  clusters. All 25 single-attempt batches and 80 reads passed, including
  each first cold read. No HTTP retries were used.
- [x] #2164, four readers and 1,200 replacements across 16 shards
  with 120,000 documents. All 7,123 reads were exact. One activation
  topology change was recaptured. No internal waits or public failures.
  Seven commits overlapped one forced scan. All 1,224 decisions retired.
  Combined RSS peaked at 1,599,264 KiB and measured 353,232 KiB at
  resume after one minute idle. Combined disk peaked at 613,404 KiB.
  Throughput reached 6.71 reads/s. Materialized p99 was 1,356 ms
  (6,789 reads), forced p99 4,281 ms (334 reads) and batch p99 2,050 ms.

### Main release workload at `5dab0f9a65` and abort regression

- [x] Run 1264, `scripts/ci/zig-statement-ladder.sh release` with
  `-Dstrip=true -j1`. All 180 component executions and 13 distributed
  cases passed, including cold reads on both consensus engines. Interrupts
  after prepare, commit and seal recovered without resubmission in
  329.53, 27.59 and 21.57 seconds. The prepared case served 61 reads.
- [x] #2164 on 120,000 documents, 16 shards, 1,200 replacements and
  four readers. All 7,060 reads were exact, with zero internal waits
  and no failed statements. Eight commits overlapped one exact scan.
  All 1,224 decisions retired. Combined RSS peaked at 1,639,536 KiB
  and measured 514,864 KiB on resume. Combined disk peaked at 553,636 KiB.
- [ ] Compare at fixed write rate on an idle host. Relative to 1241,
  materialized p99 was 1,382 vs 1,397 ms and forced p99 4,666 vs
  4,794 ms. Batch p99 was 3,488 vs 3,892 ms. The same write count
  finished in 1,113 vs 1,564 seconds (1.08 vs 0.77 batches/s), while
  reads fell from 7.12 to 6.34/s. Median sampled host load differed
  (10.35 vs 14.78). Neither run isolates a reader regression.
- [x] Run 1265 failed the first Raft batch with HTTP 409. A topology
  change interrupted prepare. The coordinator aborted but one follower
  returned LeaderUnavailable and its unresolved intent conflicted with
  the next attempt. The deterministic reproduction failed in 1267 and
  passed in 1268. Require one bounded rediscovery for a known unavailable
  abort participant after a durable decision. Never replay an ambiguous
  delivery or replan over an unresolved abort. Check every voter log and
  rerun the ladder on the corrected revision before release. Run 1271
  passed these checks.

### Mounted activation and revision floors on main

- [x] At `56f8977259`, owner acquisition and prefix conflict delays use
  separate backoffs within one deadline. Both quorum observations receive
  the original cancellation token.
- [x] QuePaxa runs 1250–1259. Require five single-attempt writes across three ranges, each returning
  HTTP 201 with nine committed inserts. Check exact hourly counts and logical
  revision floors through all three coordinators. Restart the catalog voters
  in turn and kill all three data voters together. The first cold read must
  honor the last token before any subsequent mutation. Physical sequences
  from different replicas are diagnostic only.
- [ ] Runs 1243–1247 passed. Run 1248 returned HTTP 400 on the second
  coordinator with the first token. A pre-activation catalog cache can
  resolve every shard yet lack the token's timeline. Confirm a mismatched
  cached route once against authoritative metadata under the original
  deadline. Keep matching routes local and reject foreign tokens against
  the final pinned span. Require deterministic cache coverage and repeat
  the mounted test without HTTP retries.
  Run 1249 passed 133 targeted executions. All ten subsequent fresh
  clusters passed, including 50 writes and 160 reads. This establishes
  behavior under the regression, not the exact catalog state of run 1248.
- [x] Shared routing for hosted and provisioned preflight and execution.
  Run 1260 passed 180 component executions and eight distributed cases.
  A nested session cannot upgrade its parent in place. Both small and
  medium retired all decisions with zero internal waits and zero failed
  reads (189 reads in the 19.61 s case and 99 in the 35.73 s case).
  A separate activation probe observed a topology change and recovered.
  QuePaxa passed the restart case on this build. Runs 1261–1263 passed
  the same case on Raft. Require both cases in every isolation run.

### Main release workload at `fd1028fac8`

- [x] Run 1241, `scripts/ci/zig-statement-ladder.sh release`. The build
  used migration and terminal tracing with `-Dstrip=true -j1`. All 180
  component executions and 12 distributed cases passed. After killing
  the coordinator at prepare, 61 reads completed before abort and
  retirement. Prepare, commit and seal recovered without resubmission
  in 332.53, 24.38 and 22.90 s respectively.
- [x] On 16 shards with four readers, 120,000 documents and 1,200
  replacements, 11,137 reads returned exact results with no statement
  failures or internal waits. Materialized p99 was 1,397 ms (10,677
  reads), forced scan p99 4,794 ms (460 reads), batch p99 3,892 ms.
  Throughput was 7.12 reads/s. Seven commits overlapped one scan.
  All 1,224 decisions retired and the first resumed read passed after
  a minute idle. Combined resident memory peaked at 1,404,480 KiB
  and fell to 394,912 KiB at resume. Combined disk peaked at 593,808 KiB.
- [ ] This workload predates separate cold-owner backoff, propagation
  of cancellation to both quorum observations and single-attempt
  mounted batches. Repeat on the final revision and v0.3.x. The
  release workload alone does not authorize default activation.

### December 22 physical admission and placement

- [x] Main `221cc4dc31`, run 1166. The three QuePaxa placement tests
  passed. Under a rollback-only metadata transaction, legacy log entries
  still ignore mounted preparations. A changed voter roster and a stale
  predecessor cannot replace an intent. An exact successor preserves one
  active transition and advances the generation only once.
- [x] Main `f74f692643` and `1e5dbe087c`, runs 1170–1172.
  Versioned mounted preparation and activation commands enforce the
  metadata decoder floor even on a stale compare-and-set. Data voters
  require a fresh mounted timeline capability proof and persist a
  downgrade barrier before serving the new timeline. The placement,
  frontier, metadata worker and mounted tests passed, including old
  decoder rejection, snapshot recovery and lost responses.
- [ ] Keep default activation off until three catalog and three data
  voters serve one revision across coordinator changes, and split,
  successor membership, restore and handoff preserve visibility.
- [x] Main mounted catalog migration at `481713c0c8`. Runs 1175 and 1177 served 298 and
  301 legacy reads respectively without establishing a timeline in
  90 seconds. All three discovery RPCs in 1177 returned internal 503
  before preparation. Do not count ordinary legacy HTTP 200 responses
  as successful migration. Runs 1183 and 1184 activated a fresh table
  and served all four versions across three coordinators. Run 1185
  also served the same cut after stopping all three data processes
  before any restart, then accepted a fifth write. The earlier isolation
  runs predate this gate.
- [x] Main mixed catalog and data restarts at `28b48f5075`. Run 1186 failed on the first
  cold read. Run 1189 traced a local admission failure to
  `StorageReadTemporarilyUnavailable`. Seven passing runs after correcting
  local admission preceded run 1198. That failure was an acknowledged
  remote `UnknownGroup` at admission, flattened to a terminal retained
  reader error. Require a new route fence and use the original statement
  deadline. Never retry a lost reply, denial or advanced cursor.
  Runs 1202–1210 passed after preserving the RPC error. Run 1211
  found a repeated physical revision on different coordinators. This
  did not establish whether the results were mixed because that assertion
  ran before checking the histogram. Compare every batch on all three
  coordinators, require strictly increasing logical time on replacement
  and verify key coverage against the actual shard boundaries. A single
  coordinator can still route to different replicas.
- [ ] Resolve the isolated HTTP 400 from run 1220 and the uncertain
  post-restart BEGIN from run 1228. The latter logged
  `StorageReadTemporarilyUnavailable`. Do not infer non-dispatch
  from that status. Revalidate on cold owner contention only where
  code can prove the request has not reached the proposer. Require
  exact result counts and no resubmission of an uncertain batch.
- [x] Main `28b48f5075`, run 1229. The serial migration build passed
  144 build steps and 151 test executions across mounted, ranked and
  retained-reader suites, with zero skips or leaks. Runs 1230–1239
  passed ten fresh clusters in 12.03–21.14 s each. Each cluster ran five
  writes and 16 measured reads with exact hourly counts, including a
  cold read before any new write. No measured query retries. Run 1234
  observed the same fifth batch at physical vectors (5,5,5) and (6,5,5).
  The portable floor is the logical read time. Physical progress checks
  compare the same observer. The earlier HTTP 400 did not recur, and
  the pre-dispatch origin of run 1228 remains unproven.
- [x] Cold shard ownership on main `4eb61bf94e`. Run 1179 traced all
  three discovery failures to `ShardWorkChanged`. Run 1180 passed all
  18 mounted tests with no skips or leaks. Before a first write, ordinary
  observation leaves the range unassigned. Catalog discovery can recover
  the assignment under the original deadline, then signs a fresh quorum
  prefix. Verify the exact index and hash after the claim. This component
  result does not establish multi-process activation.
- [x] Main `28b48f5075`, run 1240, `scripts/ci/zig-statement-ladder.sh isolation`.
  All 180 component executions passed with no skips or leaks. Small
  passed 222 reads in 11.92 s, medium 95 reads in 36.10 s. Parked
  commit and projection passed in 27.86 and 22.95 s. Both activation
  probes, restart and the six-voter mounted case passed. Times exclude
  compilation. This gate does not cover disjoint placements.
- [x] Main `719511ab8a`, run 1167, `scripts/ci/zig-statement-ladder.sh isolation`.
  For a physical interval, reject an already moved primary before each
  authority attempt and check again after certification. An authenticated
  quorum at 9 supersedes the physical cut at 8 even when apply is still
  at 8. A prefix read still waits for completion at 9. Neither a progress
  hint nor a successful early check is read authority.
  All 119 components passed with no skips or leaks. Small passed in
  20.16 s (225 correct reads, 55 forced) and medium in 40.36 s
  (152 correct, 25 forced). All 9 and 35 decisions retired respectively.
  No internal waits or statement failures were reported. The two parked
  worker tests passed in 28.31 and 22.98 s, the continuous and paced
  activation tests in 5.63 and 5.85 s and the cold restart in 15.34 s.
  These results cover the avoidable wait. Run 1162's cause remains open.
- [x] Run 1168 verified the SHA-256 of the 1167 executable,
  `73c4dde81a66ecb2a333084406b6154ec3291a075bd18547c3d4a1305d698cb8`,
  and continued with the three interrupted-coordinator cases. Prepare,
  commit and seal recovered without client resubmission in 335.95,
  22.68 and 23.65 s. The prepared case completed 61 checks before
  abort and retirement. All three ended with no pending decisions.
- [x] Run 1169 verified the same binary digest and completed the final
  release workload in 1,893.71 s. Four readers checked 12,246 exact
  histograms during 1,200 atomic replacements of the 120,000-row,
  16-shard dataset. The measurement window lasted 1,702.319 s
  (7.19 reads/s). Up to eight commits completed during a forced scan.
  All 1,224 decisions retired. No mixed versions, incorrect buckets,
  statement failures or internal waits were reported.
  Combined RSS peaked at 1,450,304 KiB and allocated disk at 607,048 KiB.
  After ten WAL size drops and the idle/resume check, RSS and disk
  measured 498,656 and 582,588 KiB respectively.

  | Run | Materialized p99 | Forced scan p99 | Overall read p99 | Batch p99 | Slowest batch |
  |---|---:|---:|---:|---:|---:|
  | 1165 | 1,324 ms | 5,020 ms | 3,793 ms | 7,019 ms | 10,083 ms |
  | 1169 | 1,315 ms | 4,572 ms | 3,596 ms | 6,054 ms | 11,338 ms |

  Run 1169 used 11,741 materialized reads and 505 forced scans.
  One-minute host load reached 30.74 on 14 CPUs. Both runs qualify
  correctness under pressure. Neither controls for external work.
  Keep tail latency open until a quiet comparison isolates the cost.

### December 22 independent-window qualification

- [x] Main `e07105fe58`, run 1164, `scripts/ci/zig-statement-ladder.sh recovery`.
  All 115 components and all ten local workloads passed. No component
  skipped or reported a leak. The Python harness also passed 22 unit tests.
  Small took 20.37 s (263 reads, 65 forced scans, 9 retired decisions).
  Medium took 47.20 s (208 reads, 33 forced scans, 35 retired decisions).
  Both reported zero internal waits or statement errors and no pending
  decisions. The medium workload sustained 7.50 reads/s, p99 1,301 ms
  for reads and 1,053 ms for batches. Two commits overlapped a forced scan.
- [x] The isolated commit and projection pauses passed in 18.11 and
  23.23 s. Continuous and paced empty-table probes passed in 5.47 and
  5.78 s, including one rejected stale topology followed by a fresh cut.
  Restart passed in 17.95 s. Crash after prepare, commit and seal passed
  without resubmission in 335.66, 29.74 and 30.50 s respectively. During
  the real expiry interval 61 prepared reads preceded abort and retirement.
  These runs do not establish the cause of run 1162's activation timeout.
- [x] Run 1165 passed the release workload on the same executable, SHA-256
  `ca6d0bc56f5bd56d46329e09f20b3a35a257ec95d94992721deef7120458d687`.
  Over 1,200 replacements across 16 shards and 120,000 rows, four
  readers completed 15,171 exact histogram checks in 2,088.397 s
  (7.26/s). The 14,577 materialized reads had p99 1,324 ms and the
  594 forced scans had p99 5,020 ms. Up to seven commits completed
  during a scan. All 1,224 decisions retired with zero pending, no
  internal waits or statement failures. Co-sampled RSS and allocated
  disk peaked at 1,806,032 and 689,912 KiB. Eleven metadata WAL drops
  occurred. After 60 s idle and a resumed query, combined RSS and disk
  were 593,264 and 589,260 KiB.
- [ ] Repeat on an idle host. Overall read p99 was 3,793 ms, batch
  p99 was 7,019 ms and a single batch took 10,083 ms. At batch 730
  the one-minute load was 23.43 on 14 CPUs. A nearby sample showed
  six concurrent external Zig processes and 7,567 MiB of swap in use.
  This is a pressure result. It cannot isolate the impact of parallel
  acquisition. Keep automatic activation disabled pending the remaining gates.

### December 21 recovery and restore gates

- [x] Main `7fde191c15` incorporates `origin/main` through `aa4810bd65`.
  Clean serial run 1161 (`scripts/ci/zig-statement-ladder.sh medium`)
  passed 114 component tests without skips or reported leaks. Small took
  23.47 s and medium took 62.00 s excluding the build. The temporary
  Zig cache was cleared after the run. Binary SHA-256 for follow-up
  workloads is `821a2c46cb56c869707a09faf1d32fd81edc190e7025f69740875db03776d591`.

  | Profile | Reads (materialized / forced) | Reads/s | Read p99 | Batch p99 | Retired / pending |
  |---|---:|---:|---:|---:|---:|
  | 960 rows, four shards | 218 / 72 | 46.27 | 282 ms | 1,081 ms | 9 / 0 |
  | 12,000 rows, sixteen shards | 222 / 44 | 7.31 | 1,396 ms | 2,679 ms | 35 / 0 |

- [ ] Resolve the empty-table activation timeout. Run 1162 reused the
  1161 executable. Both storage isolation cases and the cold restart
  passed. The prepare and commit interruptions recovered without client
  resubmission. Before the seal injection, the empty four-shard histogram
  returned HTTP 504 at 5,001 ms. There was one admission attempt, 18
  failed fence captures and a final validation timeout. The trace does
  not isolate the slowest operation. A separate traced seal run passed
  in 38.04 s without resubmission. Keep the original failure open.
  Ten consecutive tight-loop activations with tracing and ten paced
  controls without tracing passed on the same binary. Two paced runs
  recaptured after topology changes. No internal waits were recorded.
  Reproduce with `activation_paced-0-4-0` using the same isolated
  environment as the ladder. Keep the unpaced case as a separate control.

- [x] Main `863ea35f4d`, run 1160, `scripts/ci/zig-statement-ladder.sh component`
  passed 113 tests with zero skips or leaks. The durable cursor case
  persists a snapshot at 10 with the installed cursor at 5, reopens,
  installs through 10, drops the completion callback and reopens again.
  The stale hint permits a fresh proof without completing any waiter.
  The ladder now requires this case and the mounted recovery test by name.
- [x] Main run 1161 lost the coordinator after both groups prepared, before a decision.
  A replacement voter scanned an expired reservation, ordered the abort,
  rediscovered it from storage and retired both participants. Both original
  rows stayed visible. All 18 mounted cases passed. Both coordinator-loss
  cases use a linked scanner and a manually dispatched job queue.
- [ ] Interrupt a two-group QuePaxa decision before participant completion.
  Isolate the original voter, invalidate its replacement's first proof by
  remounting and require a durable owner scan to wake a fresh dispatcher.
  Both rows must be visible at one logical time and both decisions retired.
  Run 1157 stopped during cold observation with `RaftApplyWriterUnavailable`.
  A retry may reacquire the whole read proof within the original deadline.
  It must never replay an ambiguous proposal. Run 1158 then exposed
  a nonresident owner after replay. Run 1159 passed all 17 mounted tests
  with zero skips and leaks after joining residency outside the peer
  mutex and recapturing the complete quorum proof. The two groups shared
  a three-voter placement. The linked scanner supplied the decision and
  the fixture released the copied hint into a replacement dispatcher's
  durable job lane. The forwarded writer rejected headerless cleanup
  and coordinator deletion, accepted eligible follower purge and allowed
  the recovery driver to remove the coordinator last.
- [ ] Require all three native scoped artifact restore variants to seal
  after projection replay. Run 1157 passed 89 of 92 server database tests.
  ANN publication observed zero explicit vectors while the shared artifact
  plane already contained one. Run 1158 with the restore change in
  `3c092c074b` passed all 92 server tests, including each failing case,
  with no leaks reported. Ordinary writes still wait for publication.
  Hidden staging pages wait for replay and the final restore seal checks
  complete vector coverage before publication. Repeat on the backport.
- [x] Main remote completion across disjoint QuePaxa groups at
  `379c719e22`. Runs 1321–1326 passed in 9.79–13.15 s each. A seventh
  frontend with no local participant submitted the batch. Block follower
  resolution after durable commit, observe 202, kill the submitter and
  all three coordinator voters, then recover the original decision before
  restarting the submitter. All seven data nodes returned the replacement
  hour above the seed revision. Run 1327 passed both related Raft cases.
  This additional gate ran separately after 1319 and is now part of
  `topology`.
- [x] Main remote prepare expiry. On disjoint voter sets the loopback
  proxy stopped the decision before coordinator delivery. The submitter
  lost its connection and all coordinator voters restarted from storage.
  Run 1329 observed 59 exact reads of the seed hour while the prepare
  expired. Run 1331 at `85bcfd8349` observed 60, with abort, seal and
  retirement of the prepared identity and no commit. Every frontend
  served the seed after recovery. Placement changes and rollback remain
  independent activation gates.
- [x] Run 1328 saw a legacy response on a second coordinator after
  activation, before fault injection. A logical window with an eventual
  legacy route now forces the owning statement to refresh its routing
  session before evaluation. A confirmed pre-activation catalog may
  still serve the installation interval. Run 1330 passed 135 targeted
  executions and 1331 passed all three disjoint cases. Repeat cold runs
  to distinguish this mechanism from other causes of missing diagnostics.

### December 20 independent Raft progress

Run 839 established a 7.384 s driver hold during a 7.383 s participant
commit. Run 843 at 7c8cdff992 (before worker dispatch) passed all 600
rotations with 2,340 exact reads and no public errors. The run took
576.445 measured seconds. Read p99 was 6.765 s overall, 1.652 s on
2,248 materialized reads, with 90 forced scans and two natural fallbacks.
Batch p99 was 2.167 s. Up to 13 commits overlapped a scan. All 624
decisions retired, peak combined RSS was 2,094,416 KiB and disk 484,404
KiB. The slowest sampled apply spent 826 of 827 ms in the owner.
Fifteen internal ReadIndex timeouts clustered at three applied positions.
Nine observations had a committed entry waiting for apply and six could
not acquire the driver lock. The shorter maximum by itself does not show
that contention is resolved. The data runtime passed 318 tests (841).

Use the existing per-group apply head for ordering. The driver owns
routing, topology, raw projection, applied-index publication and read
delivery. A bounded worker may own the decoded participant operation
and its route while the head is pending. Collect by group, term and
index before advancing. A running or uncollected operation fences group
reuse. Leave durability acknowledgments unchanged. Never retry storage
after submission based solely on a reader deadline.

The library fixture in `zig build lib-raft-test -Dstrip=true -j1`
passed with all 433 tests (844) and 434 after saturation coverage (846). It blocked one group for ten seconds,
completed ten writes and ten reads with ticks on the other, rejected
retirement and then drained both blocked writes and the held read.
The managed isolation result is recorded below. Recovery and migration
builds select bounded workers for WAL owners at build time. File-image
owners keep their synchronous apply contract.

### Driver progress and qualification on main

A storage job publishes its result before notifying the registered Raft
progress driver through the host's lifetime-fenced WAL wake callback.
A notification schedules collection. Only the driver can acknowledge
the matching group, term and index after collecting the result. An
unsuccessful attempt still needs a wake. Synchronous controls do not
consume ordered storage slots.

Run 870 passed all 14 mounted QuePaxa tests. Run 871 passed all 434
Raft library tests including the wake count for successful and failed
storage jobs and the blocked head diagnostics. Both suites used
`-Dstrip=true -j1` with zero skips and zero reported leaks. The managed
Raft host and the sustained workload remain separate gates.

For the next traced #2164 run, correlate read-index failures with the
persistence age, oldest queued index, apply attempts, worker progress
and withheld read count. A pending quorum read may simply be queued
behind an unfinished apply. Require zero internal timeouts before
closing the contention investigation. These counters alone cannot
establish the cause of the nine timeouts in run 869.

The equivalent QuePaxa test uses the peer checkpoint and completion
receipt. Require a competing command between prefix capture and
submission to invalidate admission, and a lost reply after durable
completion to recover the original outcome exactly once. Reopen with
a fresh coordinator, resolve pending participants and validate a
closed frontier on an idle peer. Repeat across split and handoff
with the predecessor sealed. Reject stale incarnation and prefix
proofs even when the successor reuses a numeric slot.

#### Failed sustained gate after wake delivery

Run 873 used the stripped serial migration server built at c9f3e25fb0
with terminal tracing and ordered storage enabled. Use the distributed
120000-16-20 case with 600 rotations, four readers, forced scans,
resource sampling and decision retirement. All 2,567 reads were exact
in 593.678 s (4.32/s). Materialized p99 was 1,647 ms for 2,463 reads,
90 forced scans reached 10,925 ms and 14 natural fallbacks reached
4,090 ms. Read p99 overall was 6,923 ms and batch p99 was 1,897 ms.
Up to nine commits overlapped a scan on the combined candidate. All 624 decisions retired. Combined
RSS peaked at 2,013,744 KiB and finished at 1,245,216 KiB. Allocated
disk peaked at 518,952 KiB and metadata WAL size fell four times.

The test failed on 12 internal read-index timeouts during seeding.
Every sample had one committed entry awaiting application, three
queued read states, free worker capacity and no pending Raft persistence.
At index 235 one commit took 6,713 ms and the apply waiter reported an
uncertain outcome. At index 108 a retained head reached 6,696 driver
attempts in 12,291 ms. On another group an idle close at index 374
reached 5,780 attempts in 11,130 ms. Driver attempts include dispatch
and collection. These are not counts of actual storage mutations.
The longest observed driver hold was 1,270 ms. A wake alone did not
resolve storage contention. Correlate per-stage admission refusals and
apply lock holds using `ANTFLY_BENCH_WRITE_STALL_TRACE=1` on a diagnostic
run. Repeat without that logging for performance comparisons.

#### December 20 traced ingestion

Run 885 used the run 880 binary, 120,000 seed rows, 16 shards, 20
replacement batches and forced scans with write stall tracing enabled.
The short workload passed its public assertions and **failed** the
release criterion with nine internal read-index timeouts and one
uncertain write. At index 92, lock 203 had ten sampled close admission
refusals during a single 9,118 ms shared checkpoint hold. Progress
publication took 9,118 ms, WAL preparation 2.54 ms and projection
metadata 0.064 ms. Separately, group 7794889913069947525 at index
281 took 6,643 ms for commit. The LSM hard immutable admission phase
lasted 6,292 ms before the next storage phase. The latter measurement
does not prove the same breakdown inside the checkpoint.

Ordinary logical flush windows can remain partial even when resident
allocations reach the memory budget. Have the maintenance worker
recheck current pressure and offer a partial window once its retained
bytes reach the normal mutable flush threshold. Keep smaller tails,
bulk windows and the hard admission guard. Run 886 passed all four
`lsm-backend-test -Dtest-filter='lsm backend aggregate soft pressure'`
cases with `-Dstrip=true -j1`. A worker wake alone does not prove
ingestion can stay ahead of hard pressure.

Run 888 on build 887 produced 67 successful reads, nine internal
read-index timeouts and no uncertain writes. The longest progress hold
was 8,599 ms. Run 890 on build 889 gave 64 successful reads and nine
internal timeouts. In the 9,189 ms checkpoint beginning at
765509281127000 ns, 9,183 ms passed between entering the write batch
open and starting the merge. The initial sample was soft pressure
at 762 MiB of a 768 MiB slice. Opens also took over two seconds at
normal pressure. Keep the shared-lease admission investigation separate
from foreground hard flush latency. Correlate the operation timestamps
and shard index, since a lock number alone can recur across modules.

For an optional checkpoint, request nonblocking writer admission before
the first progress mutation. A refused open preserves the pending
watermarks including concurrent higher notes. Only successful publication
can advance the status cadence. Forced drains and the existing coalescer
deadline still admit waiting. Never replay an uncertain commit.

Run 892b passed four apply-fence tests using
`zig build vopr-runtime-regression-test -Dstrip=true -j1 --summary all -- --test-filter "db apply fences wait through their borrowed runtime"`.
The busy-gate test holds the writer slot during an optional checkpoint,
observes the retained pending watermark and acquires the exclusive apply
lock before releasing the writer. A forced drain then persists the
watermark. This verifies refusal before mutation only. Run 892 had an
invalid argument separator and did not execute the test.

Run 894 failed the strict #2164 gate on build 893. The 120,000-row
Raft workload used 16 shards, four readers and 600 batch replacements.
All 1,364 reads were exact (1,287 accelerated, nine stale-index
fallbacks and 68 forced scans). Up to 16 commits progressed during a
scan. All 624 decisions retired. Combined peak RSS was 2,094,416 KiB
and disk usage peaked at 554,072 KiB. The timed portion took 369.116 s
at 3.70 reads/s. Read and batch p99 were 5,919 and 1,012 ms respectively.
Treat the latency and throughput variance as unresolved.

Nine internal read-index timeouts and two uncertain apply outcomes
remain disqualifying. At index 97 the worker was idle after 4,254
admission attempts in 6,194 ms. The same group later stalled at 218.
A different group completed commit 267 in 6,507 ms after an uncertain
proposal. The nonblocking progress change alone is insufficient.
Distinguish reader occupancy, queued writers, immutable build time,
backend reacquisition and manifest durability in the next trace.
This run does not establish QuePaxa activation or performance.

Run 896 passed all four apply lock tests with zero leaks using
`zig build vopr-runtime-regression-test -Dstrip=true -j1 --summary all -- --test-filter "apply rw lock"`.
Run 895 included only the three preexisting VOPR tests. The added
deterministic case verifies that tracking a rejected exclusive attempt
admits another reader, clears diagnostic state at the last release and
leaves the wake epoch unchanged. The new trace phases still need a
server workload to attribute the delays from run 894.

#### Apply contention follow-up

Run 898 used the stripped, traced migration build 897 (86/86 steps,
local checkpoint `61739215e6`). With 120,000 rows, 16 shards and 20
replacements it returned 55 exact reads, nine internal read-index
timeouts and one uncertain outcome. Passing the short test establishes
neither availability nor release readiness.

* The checkpoint on apply lock 162 failed fast at 770290563436000 ns.
  At 770291598029000 ns it joined after the coalescer deadline. Opening
  its writer took 7,666 ms at normal memory pressure. The last reader
  released after 7,674 ms of deferred close admission. Another optional
  progress open took 8,164 ms. Keep writer admission nonblocking even
  when the flush joins the shared apply fence. Forced durability and
  lifecycle barriers still wait.
* On another group at index 274, the 6,533 ms commit spent 6,138 ms
  between immutable build and backend reacquisition. The log shows the
  pre-WAL hard-pressure path. Recheck pressure after cache reclamation.
  Schedule resident partial windows on both the primary detached queue
  and dedicated maintenance workers. Keep hard admission and local caps.
* Keep pending watermarks owned by the coalescer while a serialized
  flush holds copied names. Acknowledge only entries unchanged since
  capture. A busy writer cannot require a fallible requeue or advance
  the successful flush time. Invalidation must never transfer a retired
  generation's progress to its replacement.

Run 899 passed six selected tests and the FD admission link test with
`zig build lsm-backend-test -Dtest-filter='lsm backend aggregate' -Dstrip=true -j1`.
The detached queue test verifies duplicate scheduling, visibility before
and after publication and eventual removal of the partial window.
Repeat the traced seed and strict 600-replacement gate before accepting
the changes. The duration of the underlying writer remains unexplained.

Run 900 passed all five apply-fence cases on the checkpoint change
(`8b379305f5`). The regression covers allocation failure during capture
and writer contention beyond the optional flush deadline. Reproduce with
`zig build vopr-runtime-regression-test -Dstrip=true -j1 --summary all -- --test-filter "db apply fences wait through their borrowed runtime"`.

Merge `094ab70f61` incorporates upstream `69297e6023`. Exact term filters,
exclusions and lazy sorting use the query reader pinned before partial
replay. Run 901 omitted the new case. Run 902 exposed a fixture that
used an analyzed field for exact filtering. With the keyword subfield
and explicit test selection (`11fd4c50dd`), run 903 passed all 29 cases
without skips or leaks under `zig build statement-admission-test -Dstrip=true -j1`.
The replay test observes both documents during the unpublished deletion
and one after publication.

#### Idle close admission during replay

- [x] Build the merged migration candidate with mounted QuePaxa
  (`quepaxa-mounted-table-test antfly`, run 904, 109 steps, 14 mounted
  tests). This covers mounted reads, not activated QuePaxa transactions.
- [x] Reproduce the stall with the traced 120,000-row seed, 16 shards,
  four readers and 20 replacements. Run 905 returned 96 correct reads,
  p99 15,494 ms, and 12 internal read-index timeouts. Run 907 with
  writer diagnostics on build 906 failed with HTTP 504 after 50,000
  seeded rows. A private batch held the same gate for 9,027 ms across
  12 sampled admission misses. The generic batch caller alone cannot
  identify the projection responsible.
- [x] Verify early rejection, abort and successful release with
  `zig build lsm-backend-test -Dtest-filter='ordered batch admission' -Dstrip=true -j1`
  (909). Run 908 passed all 29 statement tests before the WAL guard.
- [x] Repeat with the WAL guard. Run 910 passed 29 statement tests.
  Run 911 completed 76 correct reads but three read-index timeouts
  and one uncertain proposal all involved the same completion at
  position 93. The gate trace measured 10,183 ms in one writer.
  Isolating idle closes alone did not solve this.
- [x] Run 912 passed 29 statement tests including independent metadata
  admission during a private projection and continued exclusion of
  general writes. It built the server with the migration gate enabled.
- [x] Diagnose remaining stalls. Run 913 completed with three internal
  timeouts and one uncertain completion. Temporary caller labels in 915
  identified the slow batch as algebraic replay. The client timed out
  during seeding. The labels were removed. Run 918 returned 60 exact
  reads but three internal timeouts persisted. Traced batch 776663415983000
  spent 6,071 ms building an immutable window *after* WAL append while
  metadata was waiting for the publication fence.
- [x] Bound synchronous pressure relief to the oldest WAL prefix per
  iteration before and after WAL admission. Recheck pressure after
  every retirement. Keep full windows for ordinary maintenance. Run 919
  passed six aggregate tests and the FD link check under
  `zig build lsm-backend-test -Dtest-filter='lsm backend aggregate' -Dstrip=true -j1`.
  With two pending generations and a local cap of one, one generation
  was flushed and both rows remained readable.
- [x] Run 920 built 137 steps and passed 8 transaction, 29 admission and
  14 mounted QuePaxa tests with zero skips or leaks. Run 921 completed
  20 replacements, 63 materialized and two exact scan reads, no internal
  waits or public failures. The longest traced foreground window build
  took 399 ms. Materialized p99 was 1,221 ms. Maximum scan was 8,817 ms.
- [x] Main run 922 on `6d08edaf25` passed the strict 600-replacement
  gate with zero internal waits or public failures. There were 1,294
  materialized reads, eight stale-index fallbacks and 65 forced scans.
  Over 349.179 seconds the mixed workload served 3.91 reads/s. P99
  was 1,509 ms materialized, 5,533 ms overall and 824 ms per batch.
  Combined peak RSS was 2,168,928 KiB and disk was 489,420 KiB.
  RSS fell to 1,427,072 KiB after all 624 decisions retired.
- [x] Merge `c94b89c7a6` includes upstream `dface0d6bf`. Preserve
  upstream deadline codes 1240–1242 and embedded codes 1158–1161.
  The new runtime range is 1243–1264 and embedded range 1162–1168.
  Run 923 passed the 8 apply, 29 admission and 14 mounted tests.
  A stale numeric test in two targets failed. Run 924 passed both
  `runtime-error-identities-test` and
  `antfly-api-pk-restore-error-identity-test` after correcting the
  storage capacity assertion and testing inference capacity separately.
- [x] Repeat the strict gate after the merge. Run 925 on the server
  from 923 passed all 600 rotations. There were 1,455 exact reads
  (1,380 materialized, 66 forced scans, nine stale-index fallbacks),
  zero internal waits or public errors and 624 retired decisions with
  none pending. Up to 14 commits completed during a forced scan.
  The mixed workload served 3.90 reads/s over 372.890 s. P99 was
  1,507 ms materialized, 5,909 ms overall and 1,169 ms per batch.
  Peak combined RSS was 2,343,472 KiB, falling to 1,341,680 KiB
  after retirement. Peak combined disk was 502,684 KiB. The slowest
  forced scan took 9,308 ms. Continue tracking latency and memory.
- [ ] Carry the merged numeric identifiers to v0.3.x at backport.

LSM uses separate gates for preparing algebraic projection batches
and ordered metadata (including closes, completion and retirement).
A general write takes both, projection first. Otherwise an ordinary
writer waiting for a slow projection could block ordered metadata.
Other stores retain single-gate admission. Exclusive apply still
serializes the receipt and timeline head from probe through publication.

The LSM publication fence admits ordinary commits together. Ordered
metadata reserves exclusive publication without waiting before opening
its batch. This spans pressure relief, which can temporarily drop the
backend mutex after bulk ingest has inspected the mutable WAL range.
The metadata still commits through the same atomic durable path.

#### Foreground publication and maintenance isolation

Raft and QuePaxa share the LSM owner. Consensus orders mutations. The
storage owner admits the prepared successor against shared resident
capacity before appending its WAL record. Reconcile the same charge on
publication or failure. A post-append error still follows the existing
durability and recovery rules. Never retry an ambiguous publication as
an admission refusal.

Each detached flush turn owns one contiguous WAL prefix within its I/O
budget. Only the oldest indivisible generation can use the configured
oversize exception. Retire debt in FIFO order, yield after progress and
preserve unfinished work across turns. A strict denial must not create
a self-resubmission loop. Primary and derived owners alternate priority.
Within the catalog, alternate highest pressure with a rotating first
choice. Skip unavailable owners without retaining catalog pointers.

The raw projection and the native mutation both use ordered storage
admission. Only the consensus owner redelivers a refused entry. Reserve
the projection group for the full committed batch, including prefixes
required by split controls. Protect cache slots and summary publication
under the stripe mutex. Release it during the durable write and re-fetch
the summary afterward because a sibling can resize the map. Retirement
waits for the group reservation. A cold lookup with every slot pinned
must report the existing retryable writer status across the storage ABI.
The checkpoint advances only after the required outputs are durable.

The shared Raft driver dispatches ordinary projection, receipt lookup
and independent native execution to ordered workers. QuePaxa performs
delivery under its per-peer checkpoint. Neither path should start a
second write loop inside the document store. An ordered cold miss reserves one physical cache
slot and a map insertion before releasing the stripe. The outgoing
and incoming groups remain unavailable while the worker closes the old
store and opens the new one. On return it looks up reservations by ID
because other groups may have resized the map. Budget rejection permits
at most one additional eviction before yielding to consensus. Ordered pressure relief closes at most one extra store outside the
stripe per batch.

Single-transaction control reads share the store lifetime pins used by
snapshot export. Reserve a missing path and its slot before unlocking
for open and eviction. Check placement again before taking the reader
pin. Release the stripe before reading the committed prefix and drop
the pin after the storage transaction ends. This lets an unrelated
group commit during a cold observation. Replacement waits for pins on
its own group. Multi-step transitions retain their stronger fence.
Reserve retirement fences when admitting stores and preparations.
The last reader and placement retirement can then close a store outside
the stripe without allocating. Charge its slot and reject reopen until
close completes. Pinned control lookups trim at most one unpinned
victim per call. General cache misses outside these paths and ordinary
non-ordered pressure trimming still require measurement under cache churn.

For a WAL-backed ordered write with a maintenance owner, a foreground
soft-compaction preference applies only to ordinary writers. Both
preflight and the last serialized WAL check delegate hard pressure.
Enforce the byte cap on the actual prepared root even when the store
has only one count-triggered slot. An indivisible oversize candidate
fails before publication. A full slot yields to the worker.

Retain the request through rotation. If a file build fails, retain the
immutable prefix and its WAL coverage. Use the owner registry for a
delayed retry on detached runtimes and advertise the deadline to
external schedulers. A transient failure must not require another write.
An exhausted strict budget must wait for capacity instead of repeatedly
submitting work. Custom lanes without a runtime probe need their host
to drive maintenance.

Implementation and qualification are tracked separately.

- [x] Prove aggregate capacity cannot be spent twice by overlapping
  writers and a failed WAL append returns the unpublished charge.
- [x] Deny a flush turn, restore one generation of capacity and verify
  exact visibility, charged bytes, eventual draining and no busy loop.
- [x] Run 932, `zig build lsm-backend-test -Dstrip=true -j1`,
  passed 646 cases with 24 skipped and no leaks. The FD link check
  also passed. The parked worker test rejects 16 ordered attempts
  before WAL append, then admits one retry. A second test forces
  segment rollover and delegates the checkpoint to a maintenance
  waker. The split test verifies both halves while the worker budget
  is exhausted. Both split paths use the existing complete checkpoint cut.
- [x] Run 935 passed 11 aggregate cases on `b6bc0451ba` including
  projected WAL rollover at the current segment cap with both detached
  and externally scheduled maintenance.
- [x] Run 936e passed all 67 steps of
  `zig build antfly-storage-db-test -Dstrip=true -j1 -- --allow-empty-test-filter --test-filter "lsm maintenance" --test-filter "foreign key validation"`.
  Five maintenance tests ran, including shutdown during capture,
  busy-index fallback and alternating simultaneous primary and text
  cleanup. The dense LSM cleanup case skipped. Run 936c exposed a stale
  shutdown assertion watching the logical lock instead of the physical
  lock used by maintenance. The updated assertion requires cancellation
  to finish while the physical capture is still held.
- [x] Run 940 passed all 67 storage build steps. All six maintenance
  tests ran, including cleanup on a forced LSM dense owner. The fixture
  now fails if it unexpectedly selects a different backend. Count-only
  date histograms no longer retain a second per-hour list of hits.
- [x] Run 941b on the LSM change in `4dd806dd32` passed 648 tests
  with 24 skips and zero leaks, plus the separate FD link check.
  Under simulated manifest exhaustion an ordered write yielded without
  a WAL append or credit reservation. Worker coverage cleared the debt
  and a fresh attempt committed. A request exceeding total capacity
  failed without scheduling work.
- [x] Refuse both flush and maintenance submissions twice, then recover
  without another write. The owner registry retries submission once
  per probe turn and drains callbacks on close. The retry callback
  takes the storage mutex only if available and performs no storage I/O.
  Run 941b exercised both classes with a deterministic manual probe.
  Custom detached lanes without a runtime need their own wake source.
- [x] Requalify participant replacement. Run 926 on build 923 passed
  30/31 integration cases. The seed retried after a topology change.
  Three owner logs contained a retired abort and a retired commit.
  The test discarded abort records but counted both retirements.
  The corrected predicate passed the three original logs and synthetic
  cases including an orphan retirement and a contradictory decision.
  Run 938 on build 937 passed all three cases, including participant
  leader loss with unresolved debt and a split with an outstanding commit.
- [x] Run 942 passed 67 steps including paired inclusion and exclusion
  filters on one projected row. Exact range comparisons on integers above
  2^53 matched separate evaluation. This reduces repeated parsing on the
  scan path. It does not establish incremental temporal index coverage.
- [x] Run 943 verified mutable memory pressure at `a50c27050f`. Four
  attempts while the worker was parked produced no new WAL records.
  One flush released capacity and a new attempt committed once.
- [x] Run 944 at `dfe92aab61` passed 650 LSM tests with 24 skips and
  zero leaks, plus the FD link check. With an entry-count threshold of
  one, the original row remained visible while the next writer yielded
  before WAL append. The worker performed rotation and file construction.
  The handoff requires a WAL-backed owner and respects explicitly
  configured foreground compaction.
- [x] Run 946 on `bc14fb66d8` passed 652 LSM tests with 24 skips,
  no leaks and the separate FD link check. A request arriving between
  the last idle poll and worker exit schedules exactly one successor.
  Soft pressure lets the ordered write complete and delegates the
  flush. A strict budget rejects an indivisible oversized batch before
  WAL and cuts a full generation before a subsequent write would make
  it unflushable. The size bound conservatively sums both generations,
  so overlapping keys may cause an early cut.
- [x] Run 954 on the changes in `ed6f07b305` passed 656 LSM tests
  with 24 skips, no leaks and the FD link check. Run 951 reproduced
  two failures before the fix. Deferred writes now charge the actual
  candidate before WAL admission, including replacement keys. Ordered
  soft WAL pressure and bulk hints leave SST construction to the worker.
  Hard L0 pressure yields before append. Both partial and full flush
  windows hand off compaction without a subsequent write. Writer
  release leaves dirty manifest retirement to maintenance.
- [x] Runs 955 and 956 verified pinned count retraction, final-document
  addition, journal coalescing and refusal of missing coverage. Run 956
  passed 110 time-series tests. The optimization is limited to static
  temporal counts with a clean matching checkpoint. Decline to the
  same statement scan beyond 64 records, 1,024 keys or 4 MiB of journal
  and final document payload. These are work limits, not peak heap limits.
- [x] Run 957 verified the hourly partial against a later index write.
  Run 960 reproduced an inline publication skipping a paused worker.
  Require the worker to have applied the previous revision before
  inline publication. Run 961 passed 112 tests with no leaks, including
  the paused-worker case and both hourly counts after catch-up.
- [x] Builds 958 and 962 passed 137 steps each including 14 mounted
  QuePaxa, eight ordered apply and 29 admission tests. Run 963 passed
  all three participant loss and outstanding split cases.
- [x] Trace 964 measured ten delta exports. All 2,607 ordinary reads
  used the materialized route. The 100 forced scans overlapped up to
  13 commits. All buckets and batch versions matched. All 624 decisions
  retired. Forced p99 was 14,018 ms and materialized p99 was 1,630 ms
  with full write tracing on. This run failed the internal deadline gate.
- [x] Trace 964 had three internal read deadlines and two uncertain
  outcomes on one owner. At index 210, 23 attempts overlapped a
  7.098 s projection lease. Run 965 reproduced prepare rejection with
  a parked projection. Run 966 passed all eight ordered apply and 656
  LSM tests (24 skipped) plus the FD check with independent preparation.
  Plain intents take the primary domain and reserve publication only at
  commit. A mixed batch still claims both domains. Contention before
  publication leaves no WAL attempt and abort releases the writer.
- [x] Build 967 passed 137 steps. Run 968 repeated 964 with unchanged
  deadlines and tracing on a local Raft cluster. Four readers observed
  2,608 exact results across 600 replacements on 16 shards and 120,000
  rows. No internal waits, uncertain outcomes or public failures occurred.
  All 624 decisions retired. Up to 11 commits completed during one scan.
  Peak combined RSS was 1,184,688 KiB and disk use was 470,788 KiB.
  Materialized p99 was 1,655 ms across 2,510 queries and forced scan
  p99 was 15,281 ms across 98 queries. Batch p99 was 1,745 ms.
  Ignore the malformed scan phase maximum. Run 970 passed 14 harness
  checks after rejecting interleaved trace fragments. HTTP timings and
  internal wait counts use independent measurements.
- [x] Run 969 passed the three participant replacement and outstanding
  split tests. Run 971 explicitly enabled the parked worker test skipped
  by 970. The sibling completed a write and read during the pause.
- [x] Run 972 passed 30 admission tests including canonical cursor reuse
  across 131 pinned rows during update and deletion. Build 973 passed
  137 steps. Typed and noncanonical rows still use pinned hydration.
- [ ] Run 974 failed availability. Of 2,451 requests, 2,324 materialized
  and 123 forced scans completed with exact results. Four hit HTTP 504
  at the fence, three around batch 67 (5,820 ms), one near batch 359.
  No read-index timeout was recorded. All 624 decisions retired and up
  to eight commits completed during a scan. Materialized p99 was 1,750 ms,
  forced scan p99 7,361 ms and batch p99 2,171 ms. Peak RSS 1,676,512 KiB.
  Trace capture failures and incompatible visibility intervals separately.
  Do not infer causation from the scan time improvement.
- [x] Run 975 passed 14 QuePaxa mounted-table tests. Checkpoint replay
  binds placement to the validated replica and rejects mismatched group,
  incarnation or configuration. This does not certify leadership.
- [x] Run 1046 passed 15 mounted QuePaxa cases. Rejected stale mounts
  and prefix hashes did not append a barrier. Reobserving after a lost
  response did not append a second one.
- [x] Run 1048 at the QuePaxa changes in `306ab9f3be` passed all 98
  build steps. The 15 mounted cases include sampling the projected
  decoder floor between quorum reads and rejecting a mismatched
  observation. Eight ordered apply and 30 admission tests also passed.
- [x] Run 1053 reproduced reuse of a stale mount after cold restart.
  At `f40bc3a0d4`, run 1057 passed all 15 mounted tests and three
  additional isolated repeats of the restart case. The new mount rejects
  the old handle even at an identical prefix. Recovery reads the decoder
  floor without another barrier and validates the drain after a second
  restart. Legacy work and writes stop at the durable drain. This case
  exercises a single voter with a fixture-issued drain.
- [x] Run 1059 at `66f9690281` passed all 16 mounted cases. After
  isolating the original voter, a surviving member verified the exact
  fixture-issued drain index and hash through quorum reads. Ordinary
  protocol admission still required every voter. The recovered drain
  could not advance the protocol or append work. Five isolated repeats passed.
- [x] Main build 1130 passed 98 steps, 16 mounted QuePaxa cases, eight
  ordered apply and 30 admission tests. The surviving voter held its
  mount through a quorum observation of the durable drain and verified
  the uninstalled native range. Its signed prefix bound the preparation,
  voter configuration, position, hash and physical owner. An ordinary
  observation and an altered hash both failed. The replacement preserved
  the logical cut. Installation still required all decoder capabilities.
  Repeated receipt recovery did not append another entry.
- [x] Mounted recovery after partial installation. Build 1133 at
  `c78bb66dc4` passed 16 mounted and 13 metadata cases. A voter with
  an installed range proved the raw route and native baseline under a
  stable quorum prefix. It could prove eligibility for rebind but could
  only issue an installation receipt for the selected owner.
- [x] Atomic rebind construction. Build 1134 at `b49adaad20` passed 44
  tests. Require an observation for each range against a single full
  preparation digest, including unchanged siblings. Change the physical
  selection in one epoch, preserving the logical cut. Reject incomplete
  sets, mixed challenges, invalid signatures and configuration changes.
- [x] Mounted delivery. Build 1135 at `cb0e27bfcd` passed 17 tests.
  A missing mount rejected the prepared voter. Lost replies recovered
  the same signed receipt without appending again.
- [x] Placement and receipt validation. Builds 1136–1137 ending at
  `a0df3dfc1e` exercised the enrollment, version, ordered roster, routed
  application, configuration epoch and native return checks. Build 1137
  passed 31 tests. The validator derives the expected identity from one
  catalog transaction. Reject an outstanding membership transition.
  The active successor branch still needs a dedicated replacement test.
- [x] Build 1138 passed 147 steps including 16 mounted cases and
  one runtime protocol preflight. Mounted inspection distinguishes
  legacy, drained and installed ranges. Require the accepted preparation
  before draining and recheck the mount before returning evidence.
- [x] Main builds 1139 and 1140 exercised protocol-specific decision
  refresh. Read the mounted participant and proof in one quorum snapshot.
  Reject a different mount, configuration, incarnation or same-slot hash.
  A newer slot requires validation of the retained prefix before reusing
  votes. A failed validation leaves the prior sample intact. The unit test
  injects the history response. End-to-end mounted recovery remains open.
- [x] Build 1145 passed 47 mounted, enrollment, metadata and worker
  cases. Discovery checks the responding replica against one enrollment
  and placement transaction. A different work owner can sign a replacement
  before the first drain without consuming a slot. Require a new selection
  and a fresh drain. Preserve Raft-only split and rollback eligibility.
  Both proposal and apply still gate mounted timeline activation.
- [x] Build 1147 passed all 87 mounted, cohort and API tests. On three
  voters the successor rejected mutation before publication, refused a
  stale mount and prefix, then applied one identified row and one idle
  close. A retry with a later clock returned the original slot. Different
  rows with the same identity failed without appending. This covers the
  direct mounted entry point at `1de1152a6f`.
- [x] Build 1152 passed all 16 mounted tests with no skips or leaks.
  The three-voter runtime fixture checks cancellation before dispatch,
  one slot per distinct write, and no duplicate slot for an identified
  retry. Only a rejected prefix permits reproposal. Release structural
  admission after selection, before applying the chosen slot. Retry
  local writer contention at that slot. Report an unknown outcome when
  dispatch might have succeeded.
- [x] Run idle maintenance against the mounted quorum without a Raft
  leader. Sample a fixed clock at the previous write, then twice at the
  next second. Only the first sweep at the new boundary advances the log.
  Build 1149 initially assumed a fresh write always needed an immediate
  heartbeat. The write itself closes through its assigned time.
- [x] On the same three voters, reject an unlabelled BEGIN without
  appending. Prepare an ordinary mutation and check the old row remains
  visible. Commit and stop before completion. A fresh dispatcher reads
  the durable decision, validates its original prefix with a new quorum,
  seals and retires in exactly two slots, then reads the new row.
  The test replaces the coordinator in process on the same storage mount.
- [x] Build 1154 passed the full component ladder (112 tests, zero
  skipped, failed or leaked) after adding the missing metadata projection
  to the separate storage client. Round-trip the signed proof through the
  projection request and verify it again. Storage checks enrollment and
  signer together. This does not exercise remote activation or supersede
  the earlier Raft workload results.
- [ ] Qualify multi-group recovery on mounted voters with a remote
  participant, remount or compaction during delivery, pending expiry,
  and terminal purge. Require stale jobs to stop and the next scan to
  recover from storage. Exercise the background scheduler separately.
- [ ] Connect discovery and the replicated preparation CAS end to end.
  Preserve the Raft-only split and rollback guards. Qualify pre-drain
  owner loss, partial installation and coordinator loss through activation
  on a real metadata voter. Require ordered mutation, transaction recovery
  and idle close parity before enabling automatic QuePaxa activation.
- [x] Build 977 passed all 137 steps. Run 978 without verbose storage
  tracing passed all 3,289 reads (3,163 accelerated and 126 forced)
  over 600 batches. No internal waits, up to nine commits during a scan,
  624 retired decisions, peak RSS 1,521,808 KiB. Materialized p99 was
  1,656 ms, forced p99 9,545 ms and batch p99 2,582 ms.
- [ ] Traced repeat 979 failed around batch 202 with one HTTP 503,
  three 504s, a read-index timeout before submission and an uncertain
  apply. Of 3,459 reads, 3,311 materialized and 144 exact scans succeeded.
  All decisions retired. Apply drain held the driver for 3,481 ms while
  durable writes took seconds. The earlier pass cannot clear this gate.
- [x] Build 980 passed 137 steps including 30 admission, eight apply
  and 14 mounted QuePaxa tests. On qualifying Raft WAL owners the
  ordered pool now stages ordinary statement projections before native
  application. A slot fences retirement through collection. Route
  transitions, mixed batches, snapshots and source controls retain
  their existing execution paths. QuePaxa uses its own peer checkpoint.
- [x] Runs 981 and 982 independently parked raw projection and native
  commit for ten seconds. An unrelated table completed a write and a
  consistent read before release. All delayed rows were verified after
  release. Run 983 passed all three participant loss and split tests.
- [x] Traced run 984 on build 980 passed 3,308 reads over 600 rotations
  on 16 shards and 120,000 rows. All 624 decisions retired, with zero
  internal waits or public errors. Seven commits completed during one
  scan. The 3,162 materialized reads had p99 1,738 ms and the 146 forced
  scans had p99 8,434 ms. Batch p99 was 3,750 ms. Peak combined RSS was
  1,092,688 KiB and disk use was 425,516 KiB.
- [x] Run 987 reproduced cache stripe serialization inside durable
  projection. Run 988 passed 135 storage tests after releasing the stripe
  during the durable write for existing groups. Build 989 passed 137 steps.
  The ordered worker now verifies the durable route and decodes entries
  before collection. Route transitions remain serialized.
- [x] Runs 990 and 991 on 989 separately parked projection and native
  application for ten seconds. The sibling read and write finished before
  release. Run 992 passed both participant losses and the outstanding split.
- [x] Run 994 passed 135 storage tests and four local checks including
  first insertion and cache rehash under a blocked write. Hold the group
  reservation across all durable prefixes of a Ready. A full owner cache
  must yield to ordered replay without acknowledging an unapplied entry.
- [x] Run 996 reproduced a synchronous flush after a durable lane
  refusal under aggregate hard pressure. Run 997 passed 657 LSM tests
  with 24 skips. An armed retry or active builder owns the work. The
  foreground performed zero flushes and the worker drained the pending
  generation after one poll with no further writes. Keep pre-WAL admission
  and local caps independent of this post-admission handoff.
- [x] Runs 998 and 999 exercised ordered projection and receipt replay.
  Holding a publication reservation on entry two left the durable prefix
  at one. Redelivery and reopen preserved all 40 entries. A one-slot
  owner cache with a pinned sibling returned the retryable ABI status
  without publishing a summary or leaking the incoming reservation.
  Run 999 passed all 151 steps including 136 storage, 14 mounted QuePaxa,
  eight ordered apply, 30 admission and four local tests.
- [x] Run 1000 failed to inject a pause. The storage kernel archive
  lacked the fixture flag. No isolation claim from that run. Runs 1001
  and 1002 passed native isolation, participant loss and split recovery.
- [x] Build 1003 passed 141 steps with 657 LSM tests (24 skips), 136
  storage, 14 mounted QuePaxa, four local and one FD check. Ordered
  admission honors explicit hard L0 limits before WAL even when ordinary
  writers can compact and continue. After worker compaction a new write
  succeeded. Derived limits retain the existing opt-in rejection policy.
- [x] Runs 1004 and 1005 separately paused durable projection inside
  the storage archive and native commit for ten seconds. In each case
  the sibling completed a write and consistent read before release.
  Run 1006 passed both participant-loss cases and the outstanding split.
- [ ] Run 1007 on `dd2c76ddbb` failed after seeding 120,000 rows.
  Transaction prepare returned HTTP 500, `SplitSourceProjectionNotReady`.
  The group reservation excluded normal reads even during plain append.
  Require a complete repeat with the original deadlines.
- [x] Build 1008 passed 123 steps including 136 storage, 14 mounted
  QuePaxa and four local tests. A reservation distinguishes append from
  replacement. Read the installed route and its watermark together using
  one storage transaction. Work assignment, protocol and exact receipt
  reads may observe the committed prefix. Mutations and transitions
  still need exclusive ownership. A parked writer test reads the old
  receipt and rejects a concurrent transition. The reopened route test
  verifies the append and replacement cases independently.
- [x] Runs 1009 through 1011 passed projection and native isolation,
  participant loss and split recovery on `46d25d9c27`.
- [ ] Run 1012 failed during seed with an unconfirmed BEGIN and HTTP
  409. The underlying error was again `SplitSourceProjectionNotReady`.
  Route lookup alone was insufficient. Ordinary proposal admission also
  reads merge state. The failed stateless request was not replayed.
- [x] Build 1013 passed 123 steps including 136 storage, 14 QuePaxa
  and four local tests. During append, membership reads now bind the
  watermark, drain, route, head, reservation and receiver to one native
  transaction. Split observation binds state, terminal, acknowledgment
  and delta to one transaction, including legacy acknowledgment decoding.
  The parked writer test reads the previous membership watermark during
  both initial and subsequent writes. Handoffs and replacements stay fenced.
- [x] Run 1014 at `c6d9fa1a99` passed the strict traced workload on
  120,000 rows and 16 shards. Four readers completed 2,383 exact reads
  across 600 replacements, with no public failures or internal waits.
  All 624 decisions retired. Materialized p99 was 1,639 ms (2,264 reads),
  forced scan p99 6,709 ms (119 reads, maximum 9,924 ms), batch p99
  1,900 ms. Up to eight commits finished during a scan. Combined RSS
  peaked at 1,807,792 KiB and ended at 469,328 KiB. Peak disk use was
  493,484 KiB. The longest intact slow native and projection traces were
  1,290 ms and 210 ms. Discard the impossible release maximum caused by
  interleaved stderr. End-to-end times use the HTTP client clock.
- [x] Runs 1015 through 1017 passed both ten-second isolation checks,
  both participant-loss checks and the outstanding split. All 15 local
  harness checks passed after bounding phase timing by the measured
  test duration. This filter affects diagnostic output only.
- [x] Run 1018 repeated 1014 with the same binary, original deadlines
  and corrected phase diagnostics. All 2,663 reads were exact with no
  public failures or internal waits. All 624 decisions retired. Up to
  seven commits overlapped one scan. Materialized p99 was 1,893 ms
  (2,530 reads), forced scan p99 8,476 ms (133 reads) and batch p99
  3,045 ms. Peak combined RSS was 1,663,648 KiB, ending at 600,704 KiB.
  Peak disk use was 423,976 KiB. Maximum intact slow native and projection
  traces were 1,374 ms and 201 ms. One 393 ms Raft turn recorded 393 ms
  in scanning and zero in apply and persistence. Forced scan tail latency
  remains open. These local Raft runs do not qualify QuePaxa at this scale.
- [x] Run 1022 passed 658 LSM tests with 24 skips, no leaks and the
  FD link check. Repeated 32 rounds of withdrawing the detached flush
  budget after WAL admission. Each round kept one generation readable,
  rejected four further attempts before WAL, recorded one denial without
  busy retry and drained on a new maintenance turn after capacity returned.
  Independent flush and maintenance slots did not overflow. This tests
  explicit rescheduling. Separate owner probe tests cover automatic wakeup.
  Discard 1019 through 1021 as qualification evidence. The initial fixture
  conflated cleanup and flush jobs and did not prove actual budget denial.
- [x] Run 1023 moved those 32 cycles onto a temporary filesystem.
  The first resumed worker paused inside the file write callback. The
  backend mutex remained available. A native read returned the committed
  value and an extra ordered write yielded before WAL append. The worker
  completed the real write after release. All 658 LSM tests and the FD
  check passed, with 24 skips and no leaks. The pause is injected, not a
  benchmark of slow disks.
- [x] Runs 1025 and 1026 at `ca137ee24a` passed 26 QuePaxa protocol
  tests and 14 mounted tests. Each voter reports the decoder, timeline
  profile and install format in a single nonce-bound response. Two equal
  quorum observations bracket the native baseline scan, including the
  applied prefix, ordered membership and local work identity. A changed
  prefix invalidates the observation. This read-only preflight does not
  authorize installation. Revalidate the placement, mount generation,
  work token and prefix at submission and observe the durable install
  before acknowledging it to metadata.
- [x] Run 1027 omitted the cold-open test. Runs 1028 and 1029 selected
  it by name (70/137). With a two-slot cache, a parked replacement
  excluded both affected paths while a colliding group wrote and read.
  Run 1029 denied both opens after eviction, verified no cached store,
  pending reservation or false summary remained, reopened the victim and
  committed the original entry on redelivery. All 137 storage, four local
  and 14 mounted QuePaxa tests passed without skips or leaks.
- [x] Build 1030 at `e4c0ae6439` passed 137 steps. Run 1031 repeated
  the 120,000 row workload with 16 shards and 600 replacements. All
  3,595 reads matched, internal waits were empty and 624 decisions
  retired. Up to ten commits overlapped one scan. Materialized p99 was
  1,763 ms (3,468 reads), forced p99 14,915 ms (127 reads) and batch p99
  3,816 ms. Peak combined RSS was 1,257,792 KiB, ending at 463,072 KiB.
  Peak disk use was 482,884 KiB. Compilation of a separate library test
  overlapped part of this run. Do not infer isolated latency from it.
- [x] One 300 ms turn in 1031 spent 299 ms collecting a result. Run
  1032 independently reproduced a driver wait when the worker's wake
  callback was parked. This does not identify the cause of that turn.
  At `a24527d223` the worker copies the host proxy before publishing
  completion and stops accessing the slot at publication. Collection
  consumes the result without waiting for notification. Pool shutdown
  joins notifications before host teardown. Run 1033 passed all 435 Raft
  tests including sibling progress with the first notification parked.
- [ ] Build 1034 passed 137 steps at `a24527d223`. Runs 1035 and
  1036 failed on initial disk admission. Neither qualifies concurrent
  reads. In 1036 a background read also timed out at applied index 75.
  Commit 76 repeatedly deferred at the same serialized writer gate held
  for 7,076 ms by projection work. It subsequently committed. Keep the
  disk floor and read deadlines unchanged.
- [ ] Run 1037 started with 33 GiB free. Three readers failed fence
  acquisition on one shard at batch 418 (HTTP 504). The other 3,542
  reads were exact and all 624 decisions retired. Internal wait counters
  were empty. No causal attribution to the 1036 commit delay.
- [x] At `c443aaeb2c` ordinary timeline resolution classifies final
  physical inserts and deletes. Only primary, identity, replay, transaction
  and document watermark families qualify. Unknown effects, callback
  participants and graph evidence keep exclusive ownership. Projection
  batches with missing document values also take both domains. Other
  projections pin identity lookups in a native transaction and restrict
  writes to their own accounting families. Publication is still atomic.
  Run 1038 passed eight statement cases with a parked projection, mixed
  key rejection and durable resolution. Runs 1039 and 1040 exposed a
  missing identity lookup in the initial guard. Run 1041 passed all 52
  replay cases plus one local check after pinning identity. Build 1042
  passed all 137 steps with the combined changes.
- [x] Runs 1043 and 1044 at `c443aaeb2c` passed the traced 16-shard
  workload with 120,000 rows, 600 replacements each and unchanged
  deadlines. Both had zero failed requests, incorrect buckets, mixed
  versions and internal waits. Each retired 624 decisions with none
  pending and up to nine commits during a scan. Run 1043 returned
  1,700 reads with materialized, forced scan and batch p99 of 1,479,
  5,816 and 1,356 ms. Peak combined RSS was 2,025,408 KiB at retirement,
  with disk peaking at 447,736 KiB. Run 1044 returned 2,066 reads with
  p99 of 1,510, 5,821 and 1,606 ms respectively. Peak combined RSS was
  1,735,488 KiB and disk peaked at 472,284 KiB. These runs do not
  conclusively attribute the earlier admission timeouts.
- [x] Run 1045 doubled the workload to 1,200 replacements in one
  process with the same binary and deadlines. All 3,595 reads matched.
  No public errors or internal waits. All 1,224 decisions retired.
  Materialized p99 was 1,712 ms (3,379 reads), forced scan p99 5,534 ms
  (216 reads), batch p99 1,426 ms. Ten commits overlapped a scan.
  Combined RSS peaked at 2,113,632 KiB, fell to 607,680 KiB at retirement
  and 337,696 KiB after 60 seconds idle. The resumed materialized query
  met the original revision floor with unchanged shard document versions.
  Peak combined disk use was 644,320 KiB with nine metadata WAL drops.
  Process RSS measures neither precise reader ownership nor leaked bytes.
  These are local Raft results. They do not qualify distributed QuePaxa,
  v0.3.x or production.
- [x] Build 1051 at `758cf950ee` passed 155 steps with
  `-Dstatement-timeline=migrate -Dstatement-terminal-trace=true -Dstrip=true -j1`.
  Results were 660 LSM, one FD link, eight ordered apply, 30 admission
  and 15 mounted QuePaxa tests, 24 skips, no reported leaks. Both
  external and detached worker flushes yield before compaction.
- [x] Run 1052 used that binary on the local Raft #2164 fixture.
  Four readers checked 120,000 rows across 16 shards during 600
  replacements. All 1,586 reads matched batch versions and buckets.
  No public failures or internal waits. All 624 decisions retired.
  The seed trace included three slow prepare refusals. The longest
  traced native completion took 652 ms. Up to ten commits overlapped
  a scan. Materialized p99 was 1,462 ms (1,490 reads), forced scan
  p99 5,285 ms (96 reads), batch p99 1,060 ms. Throughput was 4.21
  reads/s. Peak combined RSS was 1,957,536 KiB and peak combined disk
  was 503,400 KiB. RSS at retirement was 1,795,280 KiB. This shorter
  run did not measure idle reclamation or qualify distributed QuePaxa.
- [x] Run 1060 at `6c481fdecb` passed 661 LSM tests with 24 skips
  and no failures or leaks. Failed idle and threshold rotations retain
  work across backoff. Failed manifest relief restores the larger of the
  consumed and concurrent requests. Ten serial repeats each of four
  maintenance cases passed, including a blocked rotation sharing a
  lane with another owner. This exercises injected allocation and I/O
  failures, without simulating full cluster saturation.
- [x] Run 1061 omitted the cold observation regression. Run 1062 at
  `1596f68ff9` added it to the explicit storage test selection and
  passed 138 data tests plus four local tests. Ten additional serial
  runs of each isolation case passed. With a cold protocol lookup
  parked, the same path rejected a second open and a write. A sibling
  in the same stripe committed and read its watermark. All reader,
  preparation and opening reservations drained before the next write.
- [x] Run 1063 at `1596f68ff9` passed all 98 steps including 16
  QuePaxa, eight ordered apply and 30 statement admission tests.
- [x] Run 1064 at `6afac8dfed` passed 138 storage and four local tests.
  A reduced target evicted one store on a control read. A deliberately
  parked last-reader close fenced a readmitted path while a sibling
  committed and observed its next watermark. Ten repeats of all four
  isolation and allocation-failure cases passed without leaks. Combined
  qualification follows below.
- [x] Run 1065 at `a77949f701` passed 137 build steps with
  `zig build antfly-statement-apply-test statement-admission-test quepaxa-mounted-table-test antfly -Dstatement-timeline=migrate -Dstatement-terminal-trace=true -Dstrip=true -j1`
  from `zig/`. All 8 ordered apply, 16 mounted and 30 admission tests
  passed. Both local managed isolation runs passed with this binary.
  Run `test_hourly_statement.py::test_ordered_storage_managed_isolation`
  with the migration fixture below and `ANTFLY_TEST_ORDERED_APPLY=1`.
  Set just one of `ANTFLY_TEST_PARK_ORDERED_COMMIT=1` and
  `ANTFLY_TEST_PARK_ORDERED_PROJECTION=1` per run. A disjoint table
  completed writes, read-index checks and hourly aggregations during
  each ten-second pause.
- [x] Run 1066 used the same ordered apply setting without pauses on
  the local Raft #2164 case. Across 600 replacements on 120,000 rows
  and 16 shards, all 2,890 reads matched with no public failures or
  internal waits. All 624 decisions retired. Up to nine commits
  overlapped a scan. Peak combined RSS was 977,456 KiB and combined
  disk was 449,536 KiB. Throughput was 4.15 reads/s.
- [ ] Tail latency remains open. Materialized p99 was 1,919 ms
  (2,766 reads), forced p99 10,549 ms (124 reads), batch p99 2,868 ms.
  Traced native and projection maxima were 977 and 254 ms. Near batch
  400 the one-minute host load was 36 on 14 logical CPUs with other
  builds running. These samples cannot attribute the variance.
- [x] Run 1067 repeated 1066 without changing the binary or deadlines.
  All 2,486 reads matched and all 624 decisions retired. Zero internal
  waits and zero failed requests. Up to seven overlapping commits,
  throughput 3.84 reads/s, peak combined RSS 939,536 KiB and combined
  disk 459,576 KiB. Materialized p99 was 3,192 ms (2,350 reads), forced
  p99 11,192 ms (136 reads), batch p99 5,019 ms. Traced native and
  projection maxima were 2,568 and 1,675 ms.
- [ ] Treat late batch latency as an unresolved performance regression.
  Batches taking at least 2 s per consecutive 100 replacements were
  0/0/0/0/0/0 in 1052, 0/0/2/14/10/10 in 1066, and 0/2/4/5/9/19
  in 1067. Keep automatic activation off. Compare the previous binary
  under matched load and correlate per-group queue time, flush and
  compaction debt with slow transaction phases before assigning cause.
- [x] Run 1069 caught a malformed fixture incarnation. After using a
  valid hex incarnation, run 1070 at `fa5de63566` passed 84 build steps,
  13 metadata and 16 mounted tests. The three-voter fixture checked an
  accepted drain, stale prefix rejection and handoff. Installation and
  activation remain separate gates.
- [x] Runs 1071, 1073 and 1074 failed three-voter installation with
  `InvalidTimelineOwner`. Run 1075 traced this to the native range probe.
  The fixture needed both a versioned point projection and the actual
  range digest. The mounted installer now checks the range before
  proposing. Run 1076 lost its log. Run 1077 at `2d8216c6c1` passed
  all 16 mounted tests with no reported leaks.
- [x] Run 1078 at `883cc48e0f` passed 13 metadata and 16 mounted tests
  with `zig build antfly-statement-frontier-test quepaxa-mounted-table-test
  -Dstatement-timeline=migrate -Dstatement-terminal-trace=true -Dstrip=true -j1`.
  After the drain and owner change, installation required all voters to
  be available. Repeated recovery read a quorum prefix around the route
  and native receipt checks, produced the same acknowledgment without
  appending, and rejected a foreign signing root. This proves local
  recovery with a fixture signer. Metadata admission still rejects
  QuePaxa until enrollment and quorum validation are wired end to end.
- [x] Run 1072 at `be497ed40c` passed `zig build lsm-backend-test -Dstrip=true -j1`
  with 663 passes, 24 skips, one FD check and zero reported leaks. Both
  new tests also passed ten serial repetitions each. Under sustained
  derived replay, a detached owner compacted with flushes still queued
  and continued flushing across 48 writes. An external maintenance step
  rejected compaction at a strict one-byte budget and resumed when funded.
  These checks exercise shared storage, without qualifying either cluster.
  The initial policy reserves one scheduled opportunity after eight
  completed pressured windows or soft traffic deferrals per owner.
  Admission, planning, open and shutdown gates still apply. No completion
  deadline is implied. Hard L0 refusal marks relief for worker selection
  before WAL admission, avoiding foreground overlap scoring.
- [x] Run 1079 failed the due-only wakeup check under continuous replay.
  Run 1080 with an absolute wake deadline exposed a hard-pressure merge
  despite a one-byte I/O budget. Run 1081 fixed that bypass and caught
  a standalone owner that could no longer relieve a hard limit in one
  call. Run 1082 at `ea5c65bdb4` passed 663 LSM tests plus the FD
  check, with 24 skips and no reported leaks. Worker or budget backed
  maintenance uses scheduled hard L0 admission. The test restores a
  1 MiB budget and requires compaction to resume. Standalone stores
  without workers or budgets retain synchronous relief. Hard WAL
  retention is a separate durability path and remains to be qualified.
- [x] Build 1083 at `ea5c65bdb4` passed 137 steps including 30
  admission, eight ordered apply and 16 mounted tests. Run 1084 used
  the same 16-shard Raft #2164 workload and flags as 1066. Four readers
  checked 120,000 rows across 600 replacements. All 1,839 reads matched
  versions and buckets. No public failures or internal waits. All 624
  decisions retired. Up to nine commits overlapped one exact scan.
  Throughput was 4.18 reads/s over 439.691 s. Batch p99 was 1,838 ms.
  The 1,738 accelerated reads had p99 1,685 ms. The 101 forced scans
  had p99 6,899 ms, maximum 8,640 ms. Peak combined RSS was 2,301,392
  KiB and disk 500,800 KiB. At retirement RSS was 1,420,048 KiB.
  Scan p99 decreased from 1066–1067 but remains above 1052. Peak RSS
  exceeded 1052. Neither trend proves causation. Repeat under saturation.
- [x] Run 1090 caught trailing fractional zeros on whole-second
  timestamps in the two-owner comparison. Share the RFC3339 bucket
  formatter. Run 1091 passed all 146 build steps and 144 tests with
  strip enabled and one compiler job, including pinned replay corrections,
  cancellation, budget limits, negative dates and missing fields.
- [x] Run 1092 used the same 120,000 rows, 16 shards, four readers and
  600 rotations as 1084. All 2,132 reads passed, with no internal wait
  diagnostics. All 624 decisions retired. Up to eight commits completed
  during one forced scan. Pushdown used width four across 127 traced
  reductions including control requests. Throughput reached 4.63 reads/s
  over 460.886 s. Peak combined RSS was 1,610,752 KiB and combined disk
  455,092 KiB. One paired comparison cannot establish a latency bound.

  | p99 in ms | 1084 | 1092 |
  |---|---:|---:|
  | Acquisition | 1410 | 1334 |
  | Materialized histogram (2017 reads in 1092) | 1685 | 1520 |
  | Forced exact scan (115 reads in 1092) | 6899 | 5592 |
  | Batch | 1838 | 1308 |

  The 2148 traced acquisitions include controls. Phase p99 in ms was
  route 1, admission 149, fence 896, pin 53, validation 206, visibility
  324 and replay 1. The slowest single acquisition took 1747 ms in one
  attempt, including 1095 ms fencing, 251 ms validating and 323 ms in
  visibility. Fencing includes routing checks, read preparation, owner
  acquisition and proof capture. This measurement cannot isolate quorum
  waits or storage cost. Keep those substeps separate in follow-up
  profiling. The tail remains measured in seconds.
- [x] Reuse the statement's retained temporal operation for exact
  additive histograms. Each owner checks scoped predicates on pinned
  primary rows and streams matching timestamps into signed buckets.
  Retain only aggregate cells, total hits and ordered boundary keys.
  A bounded window drains before any pin can be released. Merge partials
  only after validating disjoint key intervals. Overlap, unsupported
  ordering or exhausted transfer credit use the original same-pin
  duplicate-checked reduction. Mixed coverage keeps its per-owner
  acceleration path. Journal corrections resolve up to 32 changed
  keys per primary lookup on the same native transaction.
- [x] Run 1093 with ANTFLY_HOURLY_PENDING=1 and write stall tracing
  observed two nonempty corrections of up to ten keys. All 169 reads
  across 60 rotations passed with no internal waits. All 84 decisions
  retired. Of these reads, 161 were materialized and eight forced exact.
  Keep the seed and final rotation fully indexed. Require observed
  nonempty journal corrections during intermediate primary writes,
  identical histogram semantics and replay convergence. Incomplete
  journals or exhausted budgets must decline to the exact pinned path.
- [x] Run 1085 reproduced three flushes during ordered WAL relief
  under a one-byte I/O budget. Run 1086 fixed projected admission
  overflow. Run 1087 reproduced one unauthorized flush during soft
  checkpoint pressure. Run 1088 at `526d65b34e` passed 664 LSM tests
  plus the FD check, 24 skips and no reported leaks. All four scheduling
  and budget cases passed ten additional serial runs each. While credit
  is exhausted, the worker retains WAL debt. After credit returns the
  three queued generations publish in separate turns and the rejected
  append succeeds exactly once. Standalone synchronous durability and
  bulk session policy remain separate from worker scheduling.
- [x] Parallel timeline admission must retain route order even when
  completions arrive out of order. Admit, fence, pin and validate in
  independent windows of at most four tasks. Drain all tasks before
  propagating failure. Verify cancellation, sibling cleanup, mismatched
  lineages, disjoint intervals and repair of only incompatible ranges.
  Physical cuts and cross-table companions still require overlapping
  fences. The common instant remains a storage proof.
- [ ] Compare 1092 against concurrent capture using identical #2164 flags.
  Attribute worker time to the slowest task per window, report scheduling
  residual separately and preserve individual routed fence profiles.
  Stage p99 values cannot be summed. Require all 624 decisions retired
  and exact forced and accelerated responses under sustained load.
- [x] Project visible authorized rows into bounded typed timestamp batches.
  Compare compound inclusion, exclusion, missing dates and repeated
  histogram paths with the ordinary row reducer. Unsupported shapes
  must use pinned fallback. A dimension absent from the materialization
  cannot authorize a filtered count. Check old and new group membership
  on every correction, including moves across two axes and sparse rows.
- [x] Exercise the shared scalar projection on pinned numeric aggregates.
  The reader selects each field once per row and stores up to 64 values
  per column for up to 32 requests. The numeric reducer drains in input
  order before switching to ordinary array handling. Scalar roots and
  dotted fields keep the stored-field traversal. Both paths operate on
  bytes from the same pinned reader. No decoded row outlives scratch.
  Hold the temporal correction budget through the final bucket fold.
  Budget denial must decline acceleration without ignoring pending rows.
- [x] Run 1096 completed 116 build steps and 188 tests including
  sibling unwind, disjoint intervals, typed projection and group changes.
  These paths use the existing ordinal visibility mask. The hourly
  fixture's index lacks the other field and its scalar representation
  cannot prove JSON string equality. Keep that predicate on projected
  primary rows. There is no general scalar bitmap planner in this change.
- [ ] Performance qualification remains open. Runs 1097 and 1098 used
  the same binary with four readers, 120,000 documents, 16 shards and
  600 rotations. All responses matched and all 624 decisions retired
  in each run. Both allowed up to seven commits during one scan.

  | Main experiment | Correct reads | Reads/s | Materialized p99 ms | Forced p99 ms | Batch p99 ms | Peak RSS KiB |
  |---|---:|---:|---:|---:|---:|---:|
  | 1097 with fence trace | 5865 | 5.70 | 1527 | 15484 | 7390 | 1205600 |
  | 1098 without trace | 2782 | 6.06 | 1371 | 5445 | 1363 | 1486272 |

  Run 1097 acquisition p99 was 1234 ms. The slowest routed fence took
  517388 us and owner acquisition consumed 517089 us. Of 209378 routed
  fence attempts, 145381 succeeded, 9376 were busy and 54621 failed
  internally. Sampled failures occurred during frozen proof capture.
  No internal read-index timeout was logged. Swap usage reached 6461 MiB
  on the shared host. Load fell during 1098. Neither run isolates the
  effects of contention, parallelism or instrumentation. Repeat on an
  idle host before making a release claim.
- [ ] Qualify advisory Raft progress and bounded owner reuse. The
  existing applied tracker publishes delivered and completed positions
  separately. Only completion can wake a ReadIndex waiter. A known gap
  can skip owner acquisition. An unavailable proof with no known gap
  permits one fresh capture on the same live shared lease, after dropping
  the native fence and rechecking admission. Require fresh authority
  and proof on every success. Mounted QuePaxa keeps its own certificate.
  Measure avoided acquisitions, successful reuse and both latency tails.
  Run 1099 built the progress variant and passed 76 tests. Run 1100
  failed its initial indexed read with 504 after 319 internal fence
  failures. Run 1101 failed with 409 during seed writes. One participant
  stayed applied at 303 with commit 304 repeatedly yielding
  `RaftApplyWriterUnavailable`. ReadIndex timed out and transaction
  recovery could not establish the outcome. Do not replay this batch.
  Separate contention during apply admission from late LSM publication
  before assigning cause. Verify recovery of stale negative progress
  hints and collect successful fence timing without holding a native
  fence across stderr writes. Host load exceeded 36 during diagnosis.

#### Contention qualification ladder

From the repository root run `scripts/ci/zig-statement-ladder.sh` to
build the migration candidate and run through medium. Pass `component`
or `small` to stop earlier. Select `isolation` to add a parked commit,
a parked projection, tight and paced activation probes, a cold read of a
previously unseen frontier and a mounted QuePaxa migration. The latter
uses three catalog voters plus three data voters. Require one active
three-shard statement, four complete batch writes, every range
advancing, exact hour counts and a minimum revision honored by a
different coordinator. Roll the catalog voters, stop all data voters
before reopening any, then require the same logical floor and exact counts
on the first read and a fifth replacement that advances every range.
Physical sequence numbers can differ across replicas. Require every commit
and abort to retire. A skipped case fails qualification.
Select `recovery` to also interrupt the coordinator at prepare, commit
and seal in separate fixtures. Select `topology` to add two disjoint
RF3 QuePaxa groups on six data voters, a separate seventh-frontend
completion fault, owner replacement, restore,
catalog activation, lost participant replies and ten Raft split cases.
Only `release` adds the 1,200-rotation
120,000-row gate with a minute of idle sampling and a resumed read.
The runner builds serially with `-Dstrip=true -j1`,
uses fresh local Raft and QuePaxa processes, clears external URLs and stress
overrides, and checks one executed JUnit case per profile under
`zig/.zig-cache/statement-ladder.*`. Set `ANTFLY_TEST_PYTHON` to the
absolute path of a prepared e2e interpreter to use it instead of uv.
Durations exclude compilation and are targets, not deadline extensions.

Run the next stage only after the preceding one passes on the same build.
A public success with an internal read-index timeout, ambiguous apply or
callback failure fails qualification. Keep commit evidence from a failed
attempt and never resubmit an ambiguous stateless batch.

| Gate | Acceptance | Evidence |
|---|---|---|
| Component | Seconds after compilation. Driver mutex held during proof capture, completed position sampled independently, installed cursor advances without callback, overlapping readers drain, late publication preserves staged writes before WAL, lost replies recover one decision | 1139 and 1140 passed 112 tests with zero skips or leaks. Warm run took 52.13 s including mounted QuePaxa tests. Removing the cold coordinator case from the log failed the gate. |
| Small | Under 60 s. 960 rows, 4 shards, 8 rotations, indexed and forced reads | 1141 and 1142 passed in 20.30 and 10.17 s with 218 and 191 reads. Each retired all 9 decisions. |
| Medium | 1–3 min. 12,000 rows, 16 shards, 32 rotations, same assertions | 1141 and 1142 passed in 35.15 and 34.49 s with 93 and 85 reads. Each retired all 35 decisions. Both logged a topology change during activation and no internal waits. |
| Isolation | Unrelated writes, quorum reads and histograms finish during separate ten-second commit and projection pauses. A fresh coordinator reads an unseen frontier after a single-shard update. | 1143 passed commit in 28.09 s, projection in 22.81 s and restart in 14.57 s. Materialized and exact scans agreed on the cold revision. |
| Recovery | Three independent four-shard runs including real five-minute prepare expiry. Require the chosen crash boundary, correct versions after restart and retirement without resubmission. | 1142 at `e3a26a38e8` recovered after prepare, commit and seal in 331.12, 20.95 and 23.53 s respectively. |
| Topology | No masked activation errors, remote reads on both groups, restart, single submission, complete decision retirement and split recovery | Main 1319 passed all 15 additional cases after the 12 isolation and recovery workloads. |
| Release | 120,000 rows, 16 shards, 1,200 rotations, exact hours, no mixed batches or internal deadline misses, bounded resources, recovery and retirement | 1142 passed in 1,175.93 s including idle and resume. All 6,644 reads matched. All 1,224 decisions retired. |

Run 1155 at `da2c9217d7` repeated the 112 component tests and the
two distributed Raft stress stages. Small passed in 16.26 s with 222
reads (55 forced), 131 ms read p99 and 9 decisions retired. Medium
passed in 35.60 s with 105 reads (19 forced), 1,410 ms read p99 and
35 decisions retired. All hourly buckets and batch versions matched.
Neither stage reported reader failures, internal waits or pending
decisions. Medium logged one `TopologyChanged` each in activation
delivery and hosted attempt. The release workload below predates
this change. Mounted QuePaxa has component coverage only.

Run 1142 at `e3a26a38e8` had zero failed reads or internal waits.
The four readers returned 6,335 materialized histograms and 309 forced
scans at 6.69 reads/s. Up to nine commits completed during a scan.
P99 was 1,435 ms materialized, 4,256 ms forced and 1,932 ms per batch.
Combined RSS peaked at 2,411,520 KiB, fell to 736,384 KiB after 60 s
idle and reached 751,168 KiB after a materialized read of the same
final versions. Combined disk peaked at 528,048 KiB. Metadata WAL
size dropped nine times. This is a bounded Raft run on main with
timeline migration enabled. Attribution of the earlier 1111 failure,
longer retention and production latency remain open.

Run 1128 used the same 1124 server at `5c32784971` as the small, medium
and recovery fixtures. Phase and write-stall tracing were off. All 2,187
materialized and 123 forced histogram reads matched. No internal deadline
or public failure occurred. One topology change was observed during
activation only. The four readers completed 5.66 reads/s during rotation.
Materialized, forced and batch p99 were 1,352, 4,762 and 1,247 ms.
At most eight commits overlapped a forced scan. All 624 decisions retired.
Combined RSS peaked at 2,810,816 KiB, below the 3 GiB ceiling. Allocated
disk peaked at 463,072 KiB with four metadata WAL drops. Data RSS was
1,621 MiB after seed, peaked at 2,185 MiB near batch 360 and reached
1,858 MiB at retirement. RSS includes mapped pages. This sample cannot
establish idle reclamation. The later diagnostic change at `eedbea9f92`
reports overlapping log events even for subsecond failures and passed
19 Python checks. It was absent from 1128.

**Release blocked on 4cb6480c45.** The untraced run 1111 finished
600 rotations. Of 4,042 concurrent requests, 3,876 materialized and
165 forced reads matched exactly. One materialized-path request near
rotation 283 returned `distributed_query_unavailable` after 93 ms.
The background recovery warning was unrelated to request correlation.
The fixture asserted on the public failure before checking internal waits.
Capture both on future runs, including pre-normalization error labels.
No conclusion about this 503 follows from a subsequent successful run.

All 624 decisions retired. Peak combined RSS was 1,185,280 KiB and
allocated disk peaked at 400,832 KiB with four metadata WAL drops.
At most six commits finished during a scan. Throughput was 6.72/s
including the failed request. Indexed, forced and write p99 were
1,388, 6,173 and 2,463 ms. Host load varied during the run.

Failure-only diagnostic build 1112 passed 143 steps and 79 tests.
Run 1113 interrupted the disposable coordinator after commit. All 246
tagged reads matched and recovery retired all 12 decisions without
resubmission. Run 1114 held a worker for ten seconds while independent
work progressed. Runs 1115 and 1116 passed in 10.27 and 35.29 seconds
without phase tracing. Set `ANTFLY_HOURLY_STRESS_READERS` to 4–16 on
the small or medium profile to increase contention while retaining one
forced scan. The release gate always uses four readers.

Run 1117 repeated the untraced 600 rotations. All 2,461 materialized
and 132 forced reads were correct. No failed phases or internal waits
were reported and all 624 decisions retired. Eight commits overlapped
one slow scan. Indexed, forced and write p99 were 1,376, 4,763 and
1,584 ms at 5.64 reads/s. Peak RSS and disk were 1,709,808 and
439,648 KiB with four WAL drops. Other compilers were present.
Keep 1111 open pending a correlated failure and regression.

Run 1118 passed 476 reads with 12 readers in 48.68 seconds. Set
`ANTFLY_HOURLY_STRESS_REPEAT` to 1–20 to multiply small or medium
rotations independently of seed size. With 12 readers and repeat 10,
run 1119 completed 320 rotations in 336 seconds and retired 323/323
decisions. All 5,560 indexed and 387 exact reads matched. One fence
reported `TopologyChanged` and the hosted query recovered. No internal waits were recorded. This does not establish
the cause of the public 503 in 1111.

Run 1120 exercised the default runner at cb48aeaffa. All 79 component
tests passed. Small completed 200 reads in a 9.95 s fixture and retired
9 decisions. Medium completed 75 reads in a 35.68 s fixture and retired
35 decisions. Three commits overlapped one exact scan. Both reported
empty failure and wait counters with zero pending decisions.

Run 1121 isolated timeline activation with no seed or rotation. Sixteen
legacy probes and one active probe passed in a 7 s fixture. The process
reported the same fence and hosted-attempt `TopologyChanged` pair as
1119. Installing a timeline changes the topology epoch even with constant
shard membership. The old whole-log counters cannot place 1119's pair in
the rotation window. Split diagnostics at activation completion, the first
reader launch and the final reader join. Count deadline and uncertain
apply failures across the whole process. Run the activation probe with
`test_hourly_statement_versions[activation-0-16-0]` under the same local
migrate settings as the ladder. This result explains a possible source of
recovered errors only. The mid-rotation 503 in 1111 remains unassigned.

Runs 1122 and 1123 reproduced two distinct admission failures. A busy
leader could mask a terminal sibling error. A missing applied descriptor
could escape pre-lease acquisition as a terminal failure. At `dda1c1f7ea`
cancellation and terminal errors take precedence after draining siblings.
A temporarily unavailable owner yields to the existing capture budget.
Ordinary lookups still reject absence and a changed epoch requires fresh
routing. Neither case has been correlated with the 503 in run 1111.

After merging `aa4810bd65` into `5c32784971`, build 1124 passed 143 steps
and 117 tests including admission, pre-WAL rotation, bulk fallback with
one WAL append and shutdown with an active flush. The isolated descriptor
regression passed in 1125 (71 steps). Runs 1126–1127 retired all 44
decisions. The medium run recorded a topology change during activation
only. Three commits completed during a single forced scan.

The recovery extension used the same 1124 server. The three disposable
clusters returned 756 correct tagged reads before interruption. During
the unresolved prepare, 61 further reads retained the prior batch until
expiry, abort and retirement. After commit and seal the recovered version
matched both histogram paths and all 12 decisions retired. No ambiguous
write was resubmitted. The component target now includes the native
docstore timeline suite and omits the server executable when run alone.

Worker build 1107 passed 143 steps and 79 tests. A first attempt
(1106) exposed a simulated clock race. Exercise the wake and expiry
transitions explicitly and verify the reader gate reopens in both cases.
Run 1110 independently passed the VOPR adapter target in both runners.
The recovery test replaces a coordinator using durable probe fixtures.
A real leader replacement remains a separate integration requirement.

| Profile | Read p99 ms, indexed / forced | Batch p99 ms | Lease reuse | Skipped acquisitions | Failed proof attempts |
|---|---|---|---|---|---|
| 1108 small | 152 / 141 | 433 | 41 | 44 | 61 |
| 1109 medium | 1245 / 1266 | 631 | 322 | 22 | 243 |

Both profiles recorded zero internal read-index timeouts and uncertain
applies. Earlier 1104 and 1105 passed in 17.24 and 62.30 seconds on
a busier host. These samples cannot isolate the effect of writer admission.

Run 1102 built 143 steps and passed 76 tests. Run 1103 on that binary
skipped 64 owner acquisitions and reused 513 leases. Its successful
trace output still ran under the native fence. Capture elapsed time
before returning a fence and emit only after release for later comparisons.
Run the existing isolated migrate fixture with
`test_hourly_statement_versions[stress-small]` then
`test_hourly_statement_versions[stress-medium]`, without a rotation override.
Set `ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation` and
`ANTFLY_HOURLY_RETIREMENT=1`. Enable `ANTFLY_STATEMENT_PHASES=1` and
`ANTFLY_BENCH_WRITE_STALL_TRACE=1` for diagnosis. Compare with both
unset on an idle host.

Only a dispatched storage worker may register bounded writer intent for
a prepared participant commit. Consensus callers retain immediate yield.
The worker rechecks the runtime gate under exclusive apply and follows
the same receipt, intent revision and schema checks. At late LSM admission
the worker keeps the primary writer domain and staged overlay while
waiting for prior publishers to drain. This window precedes commitTracked.
After entering WAL publication, ordinary outcome recovery applies.
The scheduling flag is local and excluded from replicated evidence.
The initial 10 ms apply and 2 ms publication budgets need stress validation.

- [ ] Comparison 1068 used the prior run 1051 binary and the same
  workload, ordered apply gate and deadlines. Seven query 504s occurred
  around batches 87, 100 and 112. The next write failed with 503 and
  an uncertain BEGIN outcome. The read-index timeout sample reported
  available capacity, idle progress, zero tasks and persistence ready.
  A separate group completed a close in 4,961 ms. A metadata head
  mismatch during seed lacked an operation name. None of these samples
  proves causality. This failed baseline cannot establish a latency ratio
  or qualify the candidate for automatic activation.
- [ ] Qualify cache churn and multi-owner overload at cluster scale.
  Run 984 sampled one 104 ms raw projection above the logging threshold.
  It did not reproduce the multi-second I/O delay, so the earlier failures
  remain relevant. Keep both public and internal deadline gates.
- [x] Run 976 passed 657 LSM tests plus the native FD test, 24 skips
  and no reported leaks. Ordered rotation reserves the queue slots and
  one header before WAL append. Injected allocation failure leaves no
  WAL record, immutable generation or publication attempt.
- [x] Run 1047 passed 659 LSM tests and the FD link check with 24
  skips and no reported leaks. A forced rotation allocation failure
  left one durable record readable. An idle owner retried the rotation
  without another append.
- [x] Runs 1049 and 1050 added a failed file build after failed
  rotation. Eight additional writes during each delay were refused.
  Exactly one WAL record and one flush survived both failures.
  Both soft compaction policies enforce the byte cap. The last WAL
  admission guard yielded without checkpointing. Run 1050 passed
  660 LSM cases and the FD check with 24 skips and no reported leaks.
  With one queue slot and one probe per pass, a second owner recovered
  a refused submission within two passes while the first remained
  delayed. Both values were readable. This deterministic test uses a
  manual runtime and does not establish tail latency under overload.
- [ ] Audit other local capacity reservations. Eliminate foreground
  flush and compaction loops for worker-backed stores. Keep synchronous
  durability for stores without a background owner.
- [ ] Verify replay, flush and compaction progress with saturated
  queues, idle owners, slow storage and delayed readers. Include owner
  replacement, cancellation, shutdown and both consensus drivers.
- [x] Build 937 at `e2039af7a0` passed 137 steps, including 29
  admission, eight ordered apply and 14 mounted QuePaxa tests. This
  does not qualify distributed QuePaxa timeline activation.
- [x] Run 939 repeated the strict #2164 gate on 937 with the same
  120,000 rows, 16 shards, four readers and 600 replacements as 925.
  All 2,820 reads were exact. Zero public failures and zero internal
  waits. All 624 decisions retired, zero outstanding. Up to 10 commits
  overlapped a forced scan. Combined peak RSS was 1,257,536 KiB and
  peak disk was 474,400 KiB.
- [x] Build 947 on `bc14fb66d8` passed 137 steps, including all 29
  admission, 14 mounted QuePaxa and eight ordered apply tests. Run 948
  passed three local participant and split recovery cases. The admission
  suite includes replay resumption after storage capacity exhaustion.
- [x] Run 949 on 947 repeated the strict Raft #2164 workload with
  migration enabled, 16 shards, 120,000 rows, four readers and 600
  replacements. All 1,701 reads returned exact versions and histograms.
  No public failures, read-index timeouts or uncertain applies occurred.
  Twenty slow completions yielded with `RaftApplyWriterUnavailable`.
  All 624 decisions retired. Up to 12 commits overlapped a forced scan.
  Observed combined peak RSS was 1,705,792 KiB and disk was 472,872 KiB.
- [ ] Recheck run 949 on isolated hardware. It sustained 4.01 reads/s
  for 424.536 seconds. P99 was 1,470 ms for 1,612 materialized reads,
  3,638 ms for nine stale-index scans, 8,407 ms for 80 forced scans,
  5,517 ms overall and 1,171 ms for batches. Peak RSS increased 36%
  versus 939. The different workloads completed different numbers of
  reads. Do not attribute the timing changes to the code alone.
- [ ] Resolve tail latency before promotion. Run 939 sustained 4.06
  reads/s over 693.817 seconds. P99 was 1,650 ms for 2,715 materialized
  reads, 6,094 ms for 19 stale-index scans, 20,382 ms for 86 forced
  scans, 8,168 ms overall and 2,657 ms for batches. Run 925 batch p99
  was 1,169 ms. Six unrelated Zig processes were active during a load
  sample. Repeat both builds on a quiet machine before assigning cause.
  Separate forced scans from stale-index fallback. Incremental temporal
  coverage requires contiguous, versioned contributions for updates
  and deletes. Otherwise scan the same pinned primary revision.

#### Ordered shutdown and managed-host checks

Shutdown owns the same driver mutex as a regular turn. Once closing
starts, collect only completed heads through the existing checkpoint
and acknowledgment path. Keep an unfinished suffix unacknowledged for
recovery, including a second entry in the same Ready. A timed-out
shutdown must keep the native owners alive. A separate apply queue
owns its own completion protocol.

Run `e2e/antfly/test_hourly_statement.py::test_ordered_storage_managed_isolation`
against a local traced migration build with the standard isolated Raft
fixture, ordered apply enabled and `ANTFLY_TEST_PARK_ORDERED_COMMIT=1`.
The worker parks the first participant commit in the isolated process.
Verify its group against the four physical shard IDs observed for
`hourly_parked` and require disjoint sibling placements. Public table
names are unavailable at apply time. Require three sibling writes,
point reads and profiled four-shard statements before its release and exact primary
values after delivery. The library fixture additionally checks that the
stalled shard cannot acknowledge its read or retire early. These tests
do not substitute for #2164. Qualified 600-rotation tests now enforce
zero internal read-index timeouts and zero unknown proposal outcomes
through retirement. Run 874 passed 434 Raft library tests, including
collection with no further driver turns. A pending suffix within a
single Ready still needs dedicated coverage.

Run 883 passed on the stripped migration build from run 880. During a
ten-second hold the sibling completed three full-index writes, read
barriers and profiled statements. After release all ten input rows
were readable without resubmitting the batch. Runs 881 and 882 exposed
a distinction in the fault fixture. Holding the coordinator past its
decision probe deadline can produce HTTP 409 with non-retryable
`transaction_outcome_unknown`. Only the deliberate hold allows that
specific response and requires recovery. A successful applied response
before release still fails. The ordinary workload retains the zero
unknown-outcome requirement.

### December 20 QuePaxa isolation on main

Qualify each consensus protocol independently on main. The release
requires the following evidence for each protocol.

- [ ] Stall one shard for ten seconds during native delivery. A sibling
  must advance consensus, commit and serve a barrier read during the
  hold. The blocked shard must never report an unapplied write as applied.
- [ ] Replace the submitting process after a lost acknowledgment.
  Resolve the same decision exactly once from durable state and reject
  stale admissions after a placement change.
- [ ] Run #2164 on activated tables through coordinator replacement.
  Require exact hourly buckets, zero mixed versions, zero avoidable
  failures and complete decision retirement. Record protocol and
  activation evidence alongside results.

QuePaxa owns one application cursor per peer. The checkpoint, native
effects and completion receipt advance together under the peer mutex.
A read requires the quorum prefix and the durable application cursor.
The shared storage delegate must distinguish the calling driver. Only
the Raft driver can consult its ordered worker queue and ephemeral
retirement list. QuePaxa recovery, import and live delivery use the
synchronous checkpoint interface and retain their own order.

The shared follower executor polls voters independently. Multiple
voters can wait for one shard's checkpoint mutex. Limit each shard to
half the worker count rounded down, with a minimum of one. Reconsider
waiting polls on every completion, including failure and seal. A single
worker cannot provide isolation. Test with two workers and three voters
per shard, then exercise a blocked native apply with two mounted shards.

The catalog execution tag identifies replicated placement, not its
protocol. Check the placement bootstrap mode both when choosing a
timeline voter and when applying the metadata transition. QuePaxa
needs a prefix-based proof before native timeline activation. Keep
the existing checkpoint-based reads distinct from that unqualified
capability. The current v0.3.x tree has no QuePaxa implementation.

For timeline support, use the existing peer operations. Capture the
configuration, application identity, incarnation, prefix hash, completed
slot and native visibility probe together via `Peer.readSnapshot`.
Submit the stamped command via `submitAtPrefix` at that prefix. A
competing slot invalidates the admission and requires fresh validation.
After uncertain delivery, look up the exact request and completion
receipt before proposing any successor. Derive the closed frontier
from applied decisions and unresolved participants. Neither the slot
number nor a quorum probe alone proves transaction visibility.
`quepaxa/apply.zig` maps the configuration to the entry term solely
for ordered replay. It cannot prove exclusive leadership. Require a
verified handoff cut and compatible native roots for each successor.

The QuePaxa admission implementation captures the complete WAL
configuration and applied prefix in `readSnapshot`. Only the receiving
voter's local node may differ. Validate history and start the proposal
under one peer mutex, release it for network rounds and check the
durable semantic result under the mutex again. A lagging replacement
must catch up through a new quorum read before resolving an uncertain
outcome. Missing history, a changed configuration and a different
winner have distinct consequences. A stale authorization never moves
to a later slot. The claim and recovery paths exercise this interface.
Distributed statement installation and transaction delivery remain
gated until they consume the same proof and validate their native roots.

Run 874 passed all 25 QuePaxa shard HTTP tests with
`zig build lib-raft-test quepaxa-shard-http-test -Dstrip=true -j1`.
A new voter recovered the original success and conflict after the
submitter stopped, with no extra log entry or duplicate effect.
Stale application, incarnation and prefix checks rejected proposals
before dispatch. These checks exercise the peer, independently of
the mounted work claim and distributed statement activation.

Run 884 included the prefix changes in `8984bb0253`. The command
`zig build quepaxa-mounted-table-test antfly-data-runtime-test -Dstrip=true -j1`
completed 112 build steps. The mounted suite passed 14 tests, including
reopen after a lost claim response and rejection after reassignment.
The data runtime suites passed 3, 53 and 262 tests respectively.
All four suites reported zero skips and zero leaks. Distributed
transaction activation for QuePaxa remains unqualified.

Run 893 passed the 14 mounted tests and the migration build (109/109
steps). In `0b736ede01`, participant status on a mounted group uses
`Peer.readSnapshot` to capture the native progress and participant
under one resident descriptor lease. The applied slot, replay epoch,
application, namespace and metadata incarnation must agree. Release the
lease before further quorum I/O and recheck the route, mount generation
and prefix. The test fixture uses ordered membership and the metadata
incarnation like production replica genesis. Runs 889 and 891 failed
before reaching the missing-baseline assertion with an unscoped and
then invalidly scoped fixture. Run 893 verifies that a legacy checkpoint
does not establish timeline authority, including after reopening the WAL.
A positive activated statement and signed install across a handoff are
still required. Keep the metadata gates closed.

Run 856 on the candidate through 653f610150 with the working-tree span
validation change passed all 14 tests with zero skips or leaks using
`zig build quepaxa-mounted-table-test -Dstrip=true -j1`. The linked test
parked checkpoint delivery for ten seconds. The other shard completed a
write and read barrier during the stall. After release the test checked
the cursor, duplicate delivery and restart. The two-worker scheduler
fixture also passed. The suite exercises split and merge recovery using
the existing QuePaxa protocol. It does not test distributed timeline
activation. Keep the latter gate open.

Run 852 exposed an escaped callback table. Use compile-time storage
for driver callbacks. Run 853 reached the main thread stack guard and
passed the isolated test with a 32 MiB stack. Run 854 used a worker
stack and exposed a separate invalid free in online merge. The C ABI
releases detached response buffers with the C allocator, including
when the owner uses a host bridge. Run 856 verified the publication
path with the corrected allocator and the normal shell stack.

### December 20 combined worker qualification

Run 848 on the traced worker prototype passed 30/31 cases. The 16-
and 4-shard indexed, distributed fallback and restart cases completed
482 exact reads and retired 52 decisions. The displaced join returned
503 during its first read. The available trace does not establish
whether the injected response was reached. Qualify the older cached
activation case separately and repeat the real admission fault.

At bc4b8f37bb, `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`
passed 4 local and 66 linked tests with no skips or leaks (857).
The pinned activation fixture confirms an older positive route using
the original fence and rejects stale authority. Run 855 also exposed a
malformed two-owner partition. Check the authoritative full-table cover
before pinning. Only a valid cover can wait for owner range installation.

The traced server at bc4b8f37bb built in run 862. The displaced join
passed in isolation (863) and in the full four-case join suite (864).
Both traces recorded admission responses 503, 200, 200, 200. This
qualifies the injected failure, not every cause of a transient 503.

Run 865 used this binary with ordered participant dispatch, 120,000
rows, 16 shards, four readers and 600 replacements. All 1,878 reads
were exact in 464.923 measured seconds, including 1,789 materialized
reads, 80 forced scans and nine stale-index fallbacks. Eleven commits
overlapped one scan. Read p99 was 6.517 s overall and 2.014 s for
materialized reads. Batch p99 was 1.756 s. All 624 decisions retired.
Peak combined RSS was 2,060,064 KiB and disk 550,752 KiB. RSS fell to
1,104,400 KiB at retirement. No public errors occurred. Nine internal
ReadIndex timeouts saw apply behind and two found a busy driver.
A 1.956 s hold included a 1.380 s synchronous close. A 2.504 s hold
had no corresponding long individual owner sample. Several separate
async WAL appends took about 2.87 s. These observations warrant
isolating ordinary frontier closes from the driver. Split controls
that wrap a close must preserve topology ordering.

At e11822eddd the ranked cohort target passed all 70 checks (866),
including ordinary versus rollback-wrapped closes. The serial stripped
server built with migration and terminal tracing (867). Run 868 hit
the host disk safety floor before measured reads. It also recorded a
7.9 s worker commit at the exact index blocking a strong read. After
removing obsolete executables, the same server and unchanged safety
floor passed run 869. With the same workload as 865, all 1,597 reads
were exact in 382.145 measured seconds, including 1,519 materialized
reads, 72 forced scans and six stale-index fallbacks. Up to 11 commits
overlapped a scan. All 624 decisions retired. Read p99 was 5.574 s,
materialized p99 1.561 s and batch p99 1.047 s. Peak combined disk was
562,684 KiB. Peak combined RSS increased to 3,074,704 KiB and finished
at 1,510,000 KiB. The longest sampled driver hold was 712 ms. Seven
internal timeouts saw apply behind and two saw a busy lock. These two
runs cannot establish causality or a retention bound. Keep the driver
gate disabled pending attribution of queue, WAL, worker and collection
latency per log position, repeated memory measurements and real host
isolation under a blocked apply.

### December 20 admission and reader budgets on main

- **Join candidate 52efd27392.** Merged origin/main c01c259ac4 at
  2c3974fe19. Keep its fully initialized Raft admission fixtures and
  isolation of speculative warmup from catch-up. Preserve deadline and
  DNS failure coverage. The prior server passed one injected rejection
  (832), so this alone cannot diagnose the intermittent 503. A native
  fixture checks exact binding acquisitions and releases (1, 2, 4) for
  ordinary failure, one displacement and continuous displacement,
  respectively. Retain the request deadline and refuse replay after
  acquiring the companion reader. Release both sides before projection
  preference waits. All 14 focused checks passed (836). The server built
  with `zig build antfly -Dstatement-timeline=migrate -Dstatement-terminal-trace=true -Dstrip=true -j1`.
  Run 838 passed 31/31 in 717.37 s, including four pinned join cases,
  authority withdrawal during remote delivery, graph replacement, Lake
  hybrid reads, failed reranking, splits, elections, lost replies,
  restore and restart. The two tagged and one fallback runs had 324
  successful reads with no counted internal waits. This is one run.
  Sustained run 839 used the same binary with 120,000 rows, 16 shards,
  four readers, 600 replacements and forced scans. All 2,366 reads
  were exact in 606.003 measured seconds (3.90/s), with no public
  failures. Materialized p99 was 1.746 s (2,273), forced scan maximum
  11.083 s (87), natural fallback maximum 3.121 s (6), overall read p99
  7.889 s and batch p99 1.889 s. Up to nine commits overlapped a scan on the combined candidate.
  All 624 decisions retired. Peak combined RSS was 1,731,536 KiB, final
  1,638,688 KiB. Allocated disk peaked at 480,504 KiB. Metadata WAL
  shrank five times. Seven internal ReadIndex timeouts (four busy Raft
  samples and three behind on apply) and one unknown proposal outcome
  remain open. One 7.384 s Raft hold spent 7.383 s applying a commit.
  This does not identify the storage subphase responsible for the stall.
  The LSM batch-open change postdates run 839. Its focused suite passed
  639 tests, skipped 24 and reported no leaks (840).

- **Transport candidate d9d7efb955.** The std.http POSIX connector
  shares the original deadline across local address retries before any
  request is sent. Policy and control snapshot callbacks classify read
  transport failures before crossing the runtime boundary. The common
  and availability targets passed 128 tests, one skipped.
  Run 829 covered 120,000 rows, 16 shards, four readers and 600 rotations
  in 591.384 s. All 2,214 reads were exact (2,126 accelerated, 84 forced
  scans and four natural fallbacks), with no public failures. Read p99
  was 7.439 s overall and 2.763 s accelerated, forced scan max 23.526 s,
  batch p99 3.554 s. Up to 12 commits overlapped a scan. All 624 decisions
  retired. RSS peaked at 1,999,136 KiB and finished at 1,487,360 KiB.
  Internal ReadIndex timeouts remain under investigation. Combined run
  830 saw a 503 on the first self-join before concurrent replacement.
  Rejecting a stale owner must release the entire join binding before
  re-admission, without replaying execution or changing a parent fence.
- **LSM experiment 923ac4f0a7.** A shortened trace (821) stopped at
  the 600-rotation sampling guard after seeding. Repeat 823 with sampling
  disabled isolated 4.508 s inside mutable write admission on a 4.764 s
  commit. Delegate soft-pressure publication only with a durable bounded
  queue and an existing worker. Keep hard admission and local backpressure.
  LSM tests passed 638 with 24 skipped. Full traced run 826 failed with
  9 HTTP 503s, 6 HTTP 504s and 3 HTTP 500s. All 2,240 successful reads
  were exact and all 624 decisions retired. RSS peaked at 2,040,304 KiB.
  Local address failures crossed the privacy callback as unknown errors.
  Idle closes took up to 5.609 s under Raft. These observations do not
  prove port exhaustion or establish why the close stalled.
- **Candidate 9c883d1d73.** The stripped serial server build with
  statement timeline migration and terminal tracing passed 30/30 cases
  (819), including joins, split, lost replies, participant loss, restore
  and rerank capacity. Run 820 seeded 120,000 rows across 16 shards and
  completed 600 rotations with four concurrent readers in 657.354 s of
  measured workload. All 2,627 reads were exact (2,525 materialized,
  95 forced scans and seven natural fallbacks). No public request failed.
  Read p99 was 7.499 s overall and 1.760 s materialized, forced scan max
  10.356 s, batch p99 2.419 s. Up to nine commits overlapped a scan on the combined candidate.
  All 624 decisions retired with none pending. Combined RSS peaked at
  1,936,304 KiB and finished at 1,616,720 KiB. During seed, commit apply
  at index 221 took 9.651 s during a 9.652 s Raft turn with no
  measured persistence delay. The apply wait timed out before commit
  completed. This remains a tail latency failure despite successful
  recovery. The trace does not establish its underlying storage cause.
- **Post-split admission at 03f74de355 and 9c883d1d73.** At 606c9fc340
  four of 30 cases failed the first post-split query. A rejected positive
  route could be reused on every attempt. Retry against authoritative
  routing and let a receiver confirm a newer fence against the same
  authority, without changing the submitted fence. The lost successor
  reply case still failed twice. Trace 815 located the remaining mismatch
  in the physical range digest at requireRankedRanges. Check all readers
  during bounded admission, release the cohort and joined snapshot on
  mismatch, and reacquire before evaluation. Missing proofs and wrong
  group IDs remain terminal. All four split cases passed together on
  the next build, along with 11 focused availability tests.
- **Runtime qualification at 606c9fc340.** The serial stripped data
  runtime and distributed query availability targets passed 326 tests.
  Startup failed 15/20 times when the test inspected speculative opens
  after recovery. Check zero speculative owners before recovery, then
  count the first lookup relative to status refresh and require fresh
  two-document promotion. The revised test passed 20/20. The storage
  route test also checks owned decoding against the linked wire record.
  The split gate ignores prior transactions' acknowledgments and still
  rejects replayed or replacement BEGINs. Query callbacks classify local
  address failures before crossing the runtime boundary. Longer private
  connection reuse remains an experiment pending sustained verification.
- **Repeat at 0cf4cf8fe6.** Trace the coordinator in the distributed
  server after successful return from the linked storage owner. Keep
  the trace out of production admission and deduplicate events by ID.
  On 120,000 rows and 16 shards the 600 rotations took 500.959 s.
  All 1,812 materialized, 88 forced and three automatic fallback reads
  were exact. Read p99 was 1.724 s materialized and 6.056 s overall,
  forced scan maximum 9.437 s, batch p99 1.567 s. All 624 decisions
  retired with zero pending. RSS fell from 1,958,544 KiB peak to
  1,423,888 KiB after retirement. Ten commits overlapped one scan.
  The previous attempt failed near rotation 350 with 11 failed queries
  and a lookup failure. AddressUnavailable crossed the compiled read
  boundary as RuntimeBoundaryFailure. During the passing repeat all
  four metadata sockets changed between 20 s samples while the five
  workload sockets persisted. Socket turnover alone cannot prove the
  cause of local address exhaustion.
- **Combined suite at 0cf4cf8fe6.** 28 of 29 cases passed. In split_ack
  the intercepted BEGIN identity or roster differed from the failed ACK.
  All three replicas logged the same four completed transactions. Five
  isolated repeats with request ordering diagnostics each saw one ID
  and only the failed roster ACK repeated. This does not explain the
  combined failure. Keep the original identity and fan-out assertions.
- **Ordered writer admission at be820ec2bc.** BEGIN, timeline votes,
  decisions, retirement and purge use the existing writer gate. Only
  contention before staging can defer opening the batch. The existing
  durability wait and receipt remain mandatory. The synthetic gate tests
  exercise refused BEGIN, commit and retirement with subsequent delivery.
  All eight transaction and 28 admission tests passed with zero reported
  leaks using `zig build antfly-statement-apply-test statement-admission-test -Dstrip=true -j1`.
  At eaacd5e475 the optional trace was moved to the storage owner,
  whose separate build lacked the trace flag. The 600-rotation run
  therefore failed with zero terminal events. All 1,648 reads were exact
  (1,560 materialized, 81 forced scans, seven automatic fallbacks).
  Materialized p99 was 1.669 s, overall p99 5.744 s and write p99
  1.268 s. Nine commits overlapped a scan and RSS peaked at 2,378,272
  KiB. The longest recorded statement apply was 551 ms. These numbers
  do not establish retirement or quantify the effect of admission alone.
- **Retirement evidence failed at e238069dbf.** The repeat completed
  600 rotations over 16 shards in 385.363 s. All 1,343 materialized
  reads and 72 forced scans were exact. No request failed. Materialized
  p99 was 1.529 s, overall p99 5.734 s and batch p99 909 ms. Up to 13
  commits overlapped a scan. Combined RSS peaked at 2,624,752 KiB and
  ended at 1,416,944 KiB. The terminal check failed after 90 s with
  620 unique commit events. All 624 IDs had prepare, seal and retirement
  events. The four missing commits occurred during seed writes reporting
  EnrichmentRetryInProgress at the visibility barrier. The response-ready
  trace skipped those requests. Require an independent run tracing the
  applied coordinator entry with the original exact-count assertion.
  A seed commit held Raft for 6.391 s. Its underlying wait is unconfirmed.
- **Capacity refusal at e238069dbf.** The first materialized query after
  the 120,000-row seed returned HTTP 503 with `capacity_unavailable`.
  The host reported about 14 GiB free on a 927 GiB volume, below the
  default 16 GiB safety floor. The run failed before rotation zero.
  Removing superseded benchmark executables restored 20 GiB free.
  The same binary then passed initial admission with unchanged limits.
  This is separate from the earlier read-index timeouts.
- **Primary writer admission at e238069dbf.** With only the storage
  writer gate held, ordered close and conflict publication now return
  RaftApplyWriterUnavailable before recording anything. The same entry
  can be redelivered. The receipt and durability checks are unchanged.
  All 28 admission tests passed. Repeat sustained qualification.
- **Phase evidence at 21715afef8.** A 120,000-row trace with
  ANTFLY_BENCH_WRITE_STALL_TRACE=1 recorded 7,960 ms from
  primary_batch_open to primary_batch_stage in a 7,971 ms idle close.
  This localizes the delay to opening the primary batch. It does not
  distinguish all nested mutexes. The subsequent 20 rotations had 52
  exact reads with 11 commits overlapping one scan.
- **Election recovery at 21715afef8.** All 29 cases passed together,
  including 209 tagged reads, 40 fallback reads, 97 Lake hybrid reads,
  joins, freeze election, rollback and participant loss. At b4061188dd
  the same suite passed 28 cases and failed the second post-election
  write with AddressUnavailable at BEGIN. f982189738 allows bounded
  retries only while establishing a fresh POSIX socket. The HTTPX
  target uses Zig's native runner for its corpus tests at 1698fe3f13.
  671 passed and eight skipped. All 79 targeted checks passed.

- **First complete repeat after participant admission changes, b4061188dd.**
  Trace build with migration enabled, 120,000 rows, 16 shards, 600
  rotations and four readers. All 1,418 materialized queries, 77 forced
  scans and three automatic fallbacks were exact in 404.888 s (3.70
  reads/s). Read p99 was 1.624 s materialized and 5.626 s overall.
  Write p99 was 1.086 s. Ten commits overlapped a scan. All 624 decisions
  retired. Peak combined RSS was 1,996,848 KiB and disk 533,060 KiB.
  Metadata WAL peaked at 32,792 KiB and shrank four times. Extended
  runs request connection reuse and still check every pending primary.
  Another build was active during setup. The slowest observed seed
  apply was an 8.556 s idle close. Do not infer that transaction admission
  alone fixed the timeouts. The transport and workload timing also changed.

- **Availability still failed at 9ce7164914.** The 16-shard run had
  three HTTP 504s at rotation 514 after a 4.142 s Raft hold (4.126 s in
  statement apply). Another 8.747 s hold occurred during seeding.
  The fixture stopped after 531 completed rotations with Darwin errno
  49 during a primary check. The server also reported AddressUnavailable.
  This does not establish the cause of the earlier timeouts.
- **Bounded WAL deferral at 51018a564a.** An oversized optional prefix
  rewrite must permit watermark persistence and another append while
  replay debt fits the task budget. Once debt reaches that budget,
  normal pressure reporting resumes. The new test failed before the fix.
  It now recovers the tail on restart, rejects an oversized required
  snapshot and verifies a fitting compaction across another restart.
  All 54 snapshot and 432 Raft tests passed. Mixed-version compaction
  and repeated sustained runs remain open.
- **Ordered admission at 6afe89e603.** All 28 admission tests passed.
  A held shared reader forces ordinary replicated BEGIN, timeline
  PREPARE, ABORT, conflict, completion, purge and close to yield before
  recording a receipt. Durable work after lock acquisition can still
  delay the shared driver. Qualify under sustained traffic.

- **Admission gate open at experimental e1461ce010.** In 422.739 s,
  600 rotations on 16 shards and 120,000 rows yielded 1,438 exact
  materialized reads, 78 forced scans and one natural fallback. A 503
  and two 504s coincided with a 5.601 s write. All three exhausted
  their admission budget with 32–44 fence capture errors per request.
  No interval alignment retries were recorded. Materialized p99 was
  1.625 s, combined read p99 5.756 s and write p99 1.222 s. Peak disk
  was 495,208 KiB with four metadata WAL drops. Transient scan scratch
  now uses a reclaiming allocator. The RSS comparison is observational.
  The ranked cohort tests passed (65 plus 4).
- **Separate seed stall.** A 9.2 s statement apply held the data Raft
  owner during seeding. At 9ce7164914 a contended idle close yields
  before recording a receipt. The admission suite passed, including
  retry and duplicate delivery after contention. This does not establish
  the cause of the later failures at batch 543.
- **Combined rerun at 7c6798d4d6.** Signed rollback passed. Of 29
  cases, two had local connection errors (Darwin errno 49) and passed
  in isolation. Freeze election failed during setup when a committed
  table creation returned 202. At 955f8bcf5c setup observes the table
  within its original deadline without repeating the mutation. All 17
  reconciliation tests passed. Repeat the live election case.


- **Split gate open.** At 958e54407f, 16 combined cases passed before
  signed rollback timed out waiting for the freeze interception. Data
  node 6 exited its control round with DeadlineExceeded immediately
  after the store report worker deferred the same error. The remaining
  13 cases, including that rollback, passed separately. The deterministic
  borrowed-clock worker test reproduced the exit. At 4c3275b711 both
  the worker and bootstrap classification tests passed. Metadata RPC
  expiry triggers bounded bootstrap backoff without classifying an
  ambiguous mutation as rejected. Recheck the combined suite.
- **Resource gate failed at experimental 958e54407f.** One 120,000-row
  #2164 run on 16 shards completed 600 rotations and 1,568 correct
  reads in 419.914 s. All 1,489 materialized and 79 forced scan requests
  succeeded. Read p99 was 1.607 s materialized and 5.539 s combined.
  Write p99 was 1.186 s. Ten commits overlapped a scan. All 624 decisions
  retired. Peak allocated disk was 491,968 KiB with four metadata WAL
  drops. At batch 190 data RSS was 2,869,792 KiB and metadata RSS was
  553,168 KiB. Their sum exceeded the 3,145,728 KiB ceiling by 277,232
  KiB. Retirement RSS fell to 1,772,000 KiB. Investigate the transient
  high water mark and the 8.703 s owner lock hold during seed apply.
  Keep the gate unchanged and repeat on a fresh cluster.

- **Experimental WAL branch based on f4b917fc22.** The three-voter
  regression holds the second append for 12.3 simulated seconds.
  The original runtime withheld a quorum-confirmed local read of the
  first applied entry. The fix permits that exact durable prefix while
  keeping replication acknowledgments behind persistence. It requires
  current leadership, term, membership and incarnation. A synthetic
  rejection echoing the context initially released one read. Rejects
  now contribute no votes. Ordinary stale-term rejects carry no context.
  Forwarded reads wait for normal delivery and leadership loss prevents
  early release. The serial stripped run passed 431 Raft and 53 snapshot
  publication tests with zero skips or allocator leaks.
- **Snapshot publication fairness.** With one owner paused after a build,
  the second group stayed at first index 1 through its five-second
  deadline. Requeueing the newest target and releasing the unborrowed
  result let group 67 compact to first index 2 during the pause. Group
  66 resumed at first index 6. Admitted asynchronous writes keep their
  borrowed payload through completion. All 432 Raft and 53 snapshot
  publication tests passed on the local branch.
- **Retention evidence on the same branch.** Recovery scans the WAL for
  the last checkpoint and streams its suffix. The small-allocator case
  places a 128 KiB obsolete record before the checkpoint and supplies
  16 KiB of replica scratch space. Guard and seal errors remain fatal.
  Eligible data groups also schedule snapshots at 128 MiB of applied
  payload, aiming to retain at most half that payload at dispatch.
  This is a scheduling threshold. It cannot bound queued writes during
  slow snapshot creation or enable compaction on mixed-version groups.
  Keep the oversized-checkpoint and sustained resource gates open.

- **Read safety.** The broad filter `data raft` also selected metadata
  tests and failed the ownership audit. Selecting the three specific
  filters below reproduced a crash in the frozen-proof test. Its
  partially initialized server lacked the optional QuePaxa router field.
  Explicitly selecting Raft fixed the fixture. All seven checks passed
  without skips or leaks. The default suite now includes the busy
  frozen proof and persisted-but-uninstalled snapshot cases.

  ```sh
  zig build antfly-data-runtime-test -Dstrip=true -j1 \
    -Dtest-filter='data raft read safety' \
    -Dtest-filter='data descriptor factory separates bootstrap voters' \
    -Dtest-filter='data raft immutable image prefix'
  ```

- **Local experiment, separate from the PR defaults.** Use the existing
  asynchronous Raft storage path on WAL-backed data owners. The binary
  used `2f786653fd` plus the data descriptor and budget change, before
  checkpoint preflight. It passed all 29 integration cases and a 600-batch
  run with 1,621 correct responses in 424.666 s (3.82 reads/s). There
  were 1,540 materialized reads, one automatic fallback and 80 deliberate
  scans. Combined read p99 was 5.586 s and write p99 was 1.257 s.
  Up to 12 commits overlapped a scan. All 624 decisions retired.
  Peak co-sampled RSS reached 3,085,232 KiB of the 3,145,728 KiB gate.
  Peak disk was 482,240 KiB. The metadata WAL dropped four times.
  One successful sample cannot resolve the intermittent failure.

  Before promoting this change, cover a large retained log exceeding the
  single checkpoint budget, confirm bounded memory on repeated runs and
  verify same-group reads under stalled persistence. The shared owner
  mutex was still held for 8.579 s in the apply phase during seeding.
  Recheck with the preflight change and exercise concurrent large writes.

- **Release blocker on the independent repeat of `ebc34467e3`.** On
  fresh processes with the same arguments, all 600 writes completed
  in 520.537 s. Of 1,662 requests, 1,655 returned correct buckets.
  Three reads timed out at rotation 507 with repeated fence misses.
  At 582 all four failed. ReadIndex diagnostics showed zero submissions
  before expiry, with the owner mutex busy. The corresponding Raft
  turn held the shared mutex for 7.115 s, including 7.113 s persisting
  one group. There was no basis for blaming quorum latency. These
  are local observations, independent of the production 503 reports.
  Read throughput was 3.19/s with read and batch p99 of 6.528 and
  4.607 s. Ten commits overlapped one scan, all 624 decisions retired,
  co-sampled RSS and disk peaked at 2,070,272 and 453,620 KiB, and
  metadata WAL dropped four times. The availability gate failed.
- **WAL pressure (`4a25d943d9`).** Encode the checkpoint header, compute
  the exact retained suffix size and check the asynchronous task budget
  before copying payloads. A 4 KiB scratch allocator rejected a 64 KiB
  payload at one byte below budget. The exact budget preserved identical
  bytes. The 51 snapshot checks and both slow-persistence tests passed.
  One held append saturating the queue allowed another established leader
  to complete ReadIndex without applying the undurable write. This test
  proves independence between groups only. Keep broad data WAL activation
  pending oversized checkpoint and same-group qualification.
- **Recovery fixture (`14644ad66e`).** A stale single-install test driver
  prevented compiling cold recovery. The batch fixture interrupts after
  one receipt, checks the successor recollects both and rejects stale
  proposals. The admission, apply, frontier, timeline, retained snapshot,
  capture retry and publication owner run passed all 148 build steps.

- **Candidate `ebc34467e3`.** On main, 69 cohort and query checks
  passed with no leaks, including leadership loss after recapture.
  All 13 Python harness checks passed. The stripped migration build
  completed 86 steps. Three rounds on fresh local clusters passed
  all nine activation probes. The 64-shard range remains wide.

  | Shards | Round 1 (s) | Round 2 (s) | Round 3 (s) |
  |---|---:|---:|---:|
  | 16 | 5.102 | 6.125 | 4.114 |
  | 32 | 6.209 | 10.357 | 4.398 |
  | 64 | 18.889 | 26.200 | 33.178 |

  Use `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`
  followed by `zig build antfly -Dstatement-timeline=migrate
  -Dstatement-terminal-trace=true -Dstrip=true -j1` from `zig/`.
  Run the hourly suite with `-k 'activation-0-'` on isolated Raft
  processes. Keep activation disabled by default until qualification.

  The same binary passed 29 integration cases in 659.23 s. The tagged
  workloads checked 57 reads on 16 shards and 156 on four, with no
  mixed batches. Another 47 reads exercised the fallback workload.
  Coverage includes reachable predicates, failed rerank cleanup, joins,
  pinned joins, Lake replacement, split rollback and reply loss, leader
  replacement, restore, participant loss and indexed restart.

  The 120k-row distributed run on 16 shards completed 600 rotations
  in 413.984 s with four readers and no failed requests or incorrect
  histograms. Of 1,366 reads, 1,288 used materialization (p99 1.873 s),
  one fell back on stale temporal coverage (1.893 s) and 77 were forced
  scans (p99 7.831 s). Combined read throughput was 3.30/s, p99 5.805 s.
  Batch p99 was 1.180 s. Up to 12 commits overlapped a single scan.
  All 624 decisions retired. Co-sampled RSS and disk peaked at 2,288,752
  and 494,380 KiB. Metadata WAL peaked at 32,804 KiB with four drops.
  During seeding a data Raft turn held the mutex for 7.695 s in the
  apply flush including maintenance. This timing does not establish the
  cause of earlier timeouts. Repeat under contention before activation.

  ```sh
  export ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_E2E_STATEFUL_RAFT=1
  export ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 ANTFLY_STATEMENT_PHASES=1
  export ANTFLY_HOURLY_ACTIVATION_SCAN=migrate ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation
  export ANTFLY_HOURLY_BATCHES=600 ANTFLY_HOURLY_RESOURCES=1
  export ANTFLY_HOURLY_FORCE_SCAN=1 ANTFLY_HOURLY_RETIREMENT=1
  python -m pytest -qs 'e2e/antfly/test_hourly_statement.py::test_hourly_statement_versions[distributed-120000-16-20]'
  ```

- **Availability remains open.** With the placement and idle-worker
  changes, 16 and 32 shards started in 3.072 and 5.540 seconds. On
  64 shards a read timed out during admission after 5.319 seconds.
  Metadata recorded a 4.979 second append. These are separate processes.
  A busy Raft mutex at expiry samples only the last attempt. A registered
  waiter can still be awaiting its first submission.
  In the 120k run all 600 writes completed. The three ordinary readers
  reported 1,696 requests with nine timeouts. A tenth timeout stopped
  the forced scan reader at rotation 463. Its early assertion skipped
  retirement checks, so this run cannot establish reclamation. Keep all
  four readers running after request failures, count only successful
  scans toward writer progress and fail the workload after retirement.
- **Retry boundary.** A local owner that rechecks routing and certifies
  the frozen prefix can retry a missed fence under its original admission.
  It must still validate leadership and the pin. Pin or validation failure
  requires readmission. Remote preparation is consumable. Reuse no remote
  preparation across attempts. Check both successful recapture and loss
  of leadership after a miss, including release of all previous pins.

- **Sustained failure on `63212d220e`.** On a fresh cluster seeding
  reached 120k rows. The test reported 29 HTTP 504 reads and completed
  303 rotations before a prepare failed with `ReadUnavailable` (HTTP
  500). No final convergence or reclamation result is available. The
  failing traces include disjoint logical intervals with zero index lag,
  busy Raft locks during read-index waits and a 5.289 s metadata append
  of 84 bytes. These observations alone do not identify a common cause.
  Preserve this failure when comparing subsequent attempts.
- **Readiness and recovery (bb274ac7df plus worker changes).** Use one placement
  predicate across data and metadata servers. Require a current leader
  for Raft and voter reports for QuePaxa. Preserve the ten-second HTTP
  create observation budget. Do not silently skip unplaced ranges.
  Check all remote receipts before attempting placement repair. Bound
  per-range idle closes independently of the shared catalog capture.
  A transient prepare refusal requires a proven abort before signaling
  safe retry. The following focused checks passed (1, 5 and 14 tests).

  ```sh
  zig build public-api-parity-test -Dstrip=true -j1 \
    -Dtest-filter='api http server table create waits for every placed leader'
  zig build antfly-api-aborted-prepare-unavailability-test \
    antfly-statement-frontier-worker-test -Dstrip=true -j1
  ```

- **Cold activation at `63212d220e`.** A first matrix passed at 16 and
  32 shards. The 64-shard request expired after 12 route misses and one
  capture failure. An isolated 64-shard start also timed out during
  initial placement. In both cases logs showed that create had reported
  visibility while structural reconciliation was still running. Load
  averages exceeded 30 during this investigation. No test ignored a
  failed request. Three subsequent isolated 64-shard starts passed in
  15.149, 31.393 and 21.268 seconds. Three full rounds then passed.

  | Shards | Round 1 (s) | Round 2 (s) | Round 3 (s) |
  |---|---:|---:|---:|
  | 16 | 4.170 | 4.178 | 4.180 |
  | 32 | 9.465 | 5.427 | 5.453 |
  | 64 | 18.579 | 20.295 | 10.245 |

  Qualification still requires a ready leader on every placed range
  and confirmation under load. The first sustained attempt stopped at
  85k rows before measurement. The client reported Darwin errno 49 and
  servers recorded AddressUnavailable. Port exhaustion remains unproven.

- **Physical cut during migration.** On local Raft owners that can certify
  their position, pin under each short primary fence. After the final pin
  require an unchanged applied position under the original leadership
  and mount, plus a quiet unchanged primary mutation epoch on every owner.
  These intervals overlap at the final capture. An advancing prefix alone
  cannot prove a physical cut. Replace only a moving pin and invalidate
  every earlier validation. Charge each failed pass against a
  budget of N extra validations. At most 2N validations and one spare
  reader are required per attempt. Keep the original deadline. Continuous
  movement allows one simultaneous fence attempt before a fresh round. Logical timeline admission,
  graph readers, joins and remote participants retain their existing rules.
  A first experiment that abandoned all pins on the first change passed
  16 and 32 shards but still returned 504 at 64. Require repeatable cold
  starts at all three widths before accepting this change.
- **Focused checks passed.** The 69 ranked cohort tests passed with
  zero reported leaks under `zig build antfly-api-ranked-cohort-test
  -Dstrip=true -j1`. The new cases require a full recheck after a
  replacement, reject a changed sequence domain and release all owners
  on cancellation, loss of leadership and failed simultaneous capture.
  The 13 Python workload checks passed independently.
- **Enrollment still failed with serial delivery.** After limiting the
  simultaneous fallback to one turn, 16 and 32 shards activated in
  6.181 and 12.014 seconds. At 64 shards, all 43 observed changes were
  Raft position advances. Three attempts rejected partial installation
  before a 504. No proof established a common logical cut. The next
  candidate batches remote installation in groups of four, keeping the
  same plan, ordered acknowledgments and single metadata transition.
  Do not publish after a missing receipt or a leadership change.

- **Activated #2164 pass at `bbb602c8af`.** Four readers ran alongside
  600 overwrites on 120k rows across 16 shards. All 1,571 histograms
  matched, including 1,478 materialized results, 91 exact control scans
  and two stale-index fallbacks. Zero HTTP errors or mixed buckets.
  Final replay converged. Ten commits overlapped one slow scan and all
  624 decisions retired. In 543.185 s, throughput reached 2.89 reads/s
  with materialized p99 3.188 s, forced scan p99 7.733 s, overall p99
  6.693 s and batch p99 1.713 s. Peak sampled combined RSS was
  1,917,728 KiB, disk 523,420 KiB and metadata WAL 32,800 KiB with
  four WAL drops. This single run does not clear the separate startup
  failures, prove an indefinite retention bound or isolate speedup
  from machine load.

- **Startup gate failed on the same binary.** The 16-shard start passed
  in 4.130 s. The 32-shard probe exhausted its deadline across 22 attempts
  (six routing, eight fence, eight validation). The 64-shard probe failed
  across seven attempts (six fence, one validation). Both returned 504
  before logical alignment. The retained-prefix change does not apply to
  those unbound physical cuts. Keep the migration opt-in.
- **29/29 local integration cases passed** with the same migration binary
  in 601.98 s. Tagged writes produced 57 reads across 16 shards and 156
  across four. All 54 fallback reads passed. The suite covered indexed
  restart, graph replacement, failed reranking, joins and revocation
  during delivery, 95 concurrent Lake hybrid reads during replacement,
  split recovery and rollback, restore, participant loss and failover.
  Run the same pytest command and environment below, substituting the
  tagged (4 and 16), distributed_fallback (16) and restart_indexed (4)
  cases and the `test_hourly_reachable`, `test_native_rerank_budget`,
  `test_joins`, `test_pinned_joins`, `test_hourly_split`,
  `test_hourly_failover` and `test_hourly_participant_loss` modules,
  plus `test_lake_sql.py::test_native_remote_incremental_generations_keep_public_identity_and_file_artifacts`.
- **Keep quorum waits outside the write fence.** When the catalog binds
  a timeline, a local routed immutable reader can use its retained
  authority once the capture fence is released. Validate the original
  incarnation, mount, term and completed prefix under the admission
  deadline, then recheck the native reader. Later committed entries
  cannot change a pinned image. Interval intersection still determines
  whether the readers share a logical instant. Legacy physical cuts,
  companion relations, graph captures, remote owners and readers without
  this capability still require their existing frozen proofs. The focused
  cohort suite passed 67 checks including second-owner leadership loss
  after release. Confirm availability and writer progress independently.
- Before that change, the server with `b47e608d43` and fence counters
  completed all 600 rotations, 1,585 materialized histograms, 99 forced
  scans and three stale-index fallbacks. Three requests timed out.
  Of 646 retries, 313 were failed captures, 178 failed validation
  and 155 realignment requests. The last sampled physical lag was zero
  for each. In 723.974 s the workload reached 2.33 reads/s. Materialized
  p99 was 3.193 s, scan p99 19.485 s and batch p99 2.289 s. Sixteen
  commits overlapped one scan. All 624 decisions retired. The fixed
  collector included retirement and passed the sample budgets at
  1,956,624 KiB combined RSS, 535,228 KiB disk, 32,796 KiB metadata
  WAL and four WAL drops. These samples do not bound all future growth.

- **Startup remains blocked.** The first 64-shard run at `0abbd901bf`
  failed ten acquisitions in routing and twelve at the initial fence.
  No attempt reached validation or timeline alignment. A diagnostic
  rebuild isolated 48 busy owner acquisitions, 42 on one group, and
  25 unavailable captures. No database capture lock rejected a request
  in that trace. Neither batching routes nor preparing all owners
  before freezing fixed the timeout. Both experiments were removed.
- At `b47e608d43` the registry now permits a shared statement borrow
  of a warm group while an unrelated group opens. The focused regression
  held the second open paused, rejected capture under the first group's
  exclusive inspection and admitted it after downgrade. Run
  `zig build antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="query joins cold owner recovery while a warm" -Dstrip=true -j1`.
  The 16-shard start passed. At 32 shards six attempts failed routing,
  eight failed capture and nine failed validation. At 64 shards seven
  failed routing and six failed capture. Both wider starts hit HTTP 504.
  The registry regression proves a specific contention fix. It does
  not establish availability while Raft owners are enrolling.

- At `d2f0464742`, 66 cohort checks passed with local read admission
  reused only inside a single request. Each replacement still needs a
  fresh owner fence and proof. The migration build passed 86/86 steps.
  Startup took 9.357 s at 16 shards and 6.485 s at 32. At 64 shards a
  probe exhausted five seconds after 29 attempts. Eight failed fence
  passes and a final ReadIndex timeout are confirmed. The previous log
  did not classify the other failures. Keep activation disabled.
- **Sustained admission still failed** on the same binary with no
  concurrent build from this worktree. There were 1,299 correct accelerated
  histograms, 88 correct forced scans, one correct stale-index fallback
  and one 504. The admission trace recorded 214 retries across three
  attempts, with no physical lag on the last observed owner. The combined
  counter cannot distinguish capture failures from interval alignment.
  In 547.508 s the run reached 2.54 reads/s. Materialized p99 was 3.966 s,
  forced scan p99 10.045 s and batch p99 1.736 s. Nine commits overlapped
  one scan. Replay converged and all 624 decisions retired.
- A test variable collision discarded the sample list before the final
  retirement sample. Rechecking 61 logged samples independently showed
  peak combined RSS 2,375,008 KiB, disk 526,604 KiB and metadata WAL
  32,804 KiB with four drops. Data apply WAL growth still needs a longer
  run. Repeat with the fixed sample collector before accepting the gate.
- Reproduce cold enrollment with a disposable local cluster from `zig/`.
  Use a dedicated binary and unset external stateful endpoints.

  ```sh
  zig build antfly -Dstrip=true -j1 -Dstatement-timeline=migrate -Dstatement-terminal-trace=true
  unset ANTFLY_STATEFUL_URL ANTFLY_STATEFUL_API_ROOT
  export ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_E2E_STATEFUL_RAFT=1
  export ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 ANTFLY_HOURLY_ACTIVATION_SCAN=migrate
  export ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation ANTFLY_STATEMENT_PHASES=1
  python -m pytest -qs e2e/antfly/test_hourly_statement.py -k 'activation-0-'
  ANTFLY_HOURLY_BATCHES=600 ANTFLY_HOURLY_FORCE_SCAN=1 \
    ANTFLY_HOURLY_RESOURCES=1 ANTFLY_HOURLY_RETIREMENT=1 \
    python -m pytest -qs 'e2e/antfly/test_hourly_statement.py::test_hourly_statement_versions[distributed-120000-16-20]'
  ```

- [ ] **Availability failed under contention.** At `8de22e0591`, all 600
  rotations completed on 120k rows and 16 shards. The 1,956 reads included
  1,847 correct materialized responses, 101 correct forced scans, one
  correct stale-index fallback and seven HTTP 504 responses. The last
  read and its exact control agreed. All seven timeouts occurred in
  admission after 111–204 attempts to recapture or align individual
  windows. The last sampled owners had no physical revision lag.
  Do not extend the deadline or discard these failures on a passing rerun.
- With concurrent compilation the measured interval was 1,009.396 s
  (1.94 reads/s). Materialized p99 was 4.383 s, forced scan p99 was
  17.431 s and batch p99 was 4.142 s. Nine commits overlapped one scan.
  Compare a quiet control separately. All 624 decisions retired in the
  terminal trace. The 61 samples through batch 600 peaked at 361,728
  and 1,989,792 KiB RSS for metadata and data, and 35,124 and 537,636 KiB
  on disk. Metadata WAL peaked at 32,804 KiB with five drops. The failed
  availability assertion preceded the final resource check. The harness
  now emits that evidence before asserting availability.
- [x] `9787c6f977` passed 66 ranked cohort checks. Two real databases
  progressed through legacy, partial installation, complete unbound
  coverage and bound logical reads. A malformed supplied proof remains
  terminal even when another range is still installing. Local owners
  can repeat an unsuccessful fence pass before pinning, releasing every
  earlier fence first and validating every new proof. The 16 and 32
  shard probes passed. The 64-shard case still reached HTTP 504 after
  25 attempts and nine exhausted fence passes.

### December 19 admission and reader budgets on main

- [x] Before the final owner check changed, the migration binary from
  `806ba140ec` passed 12 independent runs of
  `test_pinned_joins.py::test_hourly_pinned_ranked_join[distinct]`.
  Use a fresh replicated cluster per process. The earlier unknown seed
  outcome logged a topology error without identifying the stage.
  These passes establish repeatability on this host only.
- [x] `8c9ef6fecb` passed 208 checks in
  `zig build antfly-api-transactions-test -Dstrip=true -j1`.
  A stale BEGIN at fence lookup or final preproposal admission is a
  certified refusal. Keep unknown outcomes after possible dispatch.
  Only fresh IDs qualify for a retry after a certified refusal.
- [x] `efc8fdc0ee` passed 37 checks with
  `zig build lite-native-test -Dtest-filter="lite reclamation counts" -Dtest-filter="lite raw value leases" -Dstrip=true -j1`.
  Count growth in checkpoint pages since the oldest local pin once per
  active Lite file. Advance the charge with that pin and transfer to
  whole-file accounting on replacement. This conservative pressure
  measurement includes new live data. It cannot identify every obsolete
  page in a reused extent or attribute storage to another process.
- [ ] The 29-case run at `efc8fdc0ee` passed 28 cases. The 120k-row case
  failed before seeding. Three HTTP 503 responses on the empty table
  corresponded to three server-side `CatalogGenerationChanged` errors.
  Eight independent 16-shard activation-only starts on the same binary
  passed. Keep this incident open pending identification of the failing
  stage. A subsequent successful probe cannot erase an earlier failure.
- [x] `8de22e0591` passed 65 checks with
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`.
  A partial installation on a legacy route releases all pins before
  bounded reacquisition. Missing logical proof under an authoritative
  lineage still fails closed. This covers a cause of the observed error
  without establishing which call site failed in the combined run.
- [ ] Run `test_hourly_statement_versions[activation-0-16-0]` and the 32
  and 64 variants with the same isolated migration settings. At
  `efc8fdc0ee` the 32-shard case hit a 504 on its second start after
  42 attempts and 14 fence conflicts. The first 64-shard start hit a
  504 after 38 attempts and 11 conflicts. Both exhausted the five-second
  admission budget. Require every probe to succeed without replaying a
  delivered response or extending the deadline.
- [ ] Repeat the combined migration suite on this candidate. For the
  120k-row case set `ANTFLY_HOURLY_BATCHES=600`,
  `ANTFLY_HOURLY_FORCE_SCAN=1`, `ANTFLY_HOURLY_RETIREMENT=1` and
  `ANTFLY_HOURLY_RESOURCES=1`. Sample both processes and both replica
  directories before writes, every ten commits and after retirement.
  Require summed process RSS peaks within 3 GiB, summed allocated file
  peaks within 1 GiB, metadata WAL within 64 MiB and a WAL drop during
  the run. These are local test budgets. Samples exclude open unlinked
  files and may miss short spikes. Compare latency separately on an
  unsampled control.

### Main implementation and verification status

| Capability | Implementation | Qualification required |
|---|---|---|
| Activation and recovery | Durable freeze roster, participant recovery, ordered backup controls and automatic catalog selection implemented on main. | Cursor wrap, owner replacement and restore passed focused checks. Legacy discovery passed restart tests. Independent follower redispatch passed the acknowledgment suite. Verify automatic migration, delayed backup rejection and replacement before default activation. |
| Query coverage | Routed graph and ranked readers share the owner fence. Ordered primary membership, Boolean complements, vote thresholds and multi-text hybrid backgrounds await qualification. Per-list scopes and named bindings are implemented. Owner checks for seeds, intermediate vertices and edge producers passed traversal tests. See the separate join criteria below. | Compile and test owner RPC, mixed local and remote traversal, revocation, stale graph coverage, hybrid backgrounds and Lake replacement. |
| Native joins | Main captures ranked and document inputs under overlapping owner fences. Nested edges reuse table readers. Forced equality shuffle carries statement rows to transient workers. | Both replicated workloads and all three existing join tests passed before and after #2191. Failed capture cleanup passed the owner cohort suite. Authenticated right-table withdrawal passed between requests and during delivery. Repeat policy publication changes separately. |
| Availability | Preserve acknowledged pre-execution Backpressured and stale ranked acquisition fences across RPC. Release the failed pin before bounded reacquisition. | All ten split cases passed in the combined run. Recheck the uncertain BEGIN under repeated enrollment. Never replay a delivered page or a mutation. |
| Lifetime | Repository deadlines and lock cancellation implemented. Renewal uses request-local deadlines and sticky loss. Page and retired-file pressure now feed admission. Verify physical accounting. | Prove reclamation, stable budgets, and progress under slow and canceled requests. |
| Public semantics | Logical minimum and retained-reader paths exist. Audit remaining engine coverage and expiration. | Cross-table token rejection, current authorization and accurate coverage and freshness at delivery. |
| Release | Normal builds still disable activation. | Complete main, then backport, independently qualify v0.3.x and cut the RC. |

#### Join acceptance on main

A table-local logical time cannot order two independent tables. For a
native join, reserve all inputs before ranking. Fork native primary readers for each distinct right table during the overlap of
the driving owners' fences. A self edge forks those same fences. Require
the driving text readers to cover their fenced primary revisions and
validate the owners before releasing the fences. A lagging publication
cannot be joined to newer primary rows. Scanning, nested predicates,
projection and worker merges run after release. Unrelated table clocks
are never compared. A driving-table token alone cannot serve as a
reusable snapshot of a whole join.

Run `zig/e2e/antfly/test_pinned_joins.py` with a migration-enabled
server and `ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation`. Require
every concurrent result to contain a single committed version, and
every post-commit read to return the replacement. Check that filters
apply before the right limit, hidden keys stay hidden, an empty right
partition never triggers a new lookup and failed acquisition releases
all pins. External provider reads are outside the native transaction.

At `36435b4f17` the self and distinct workloads each passed eight
write races and eight post-commit reads on three shards. The same test
checks a hidden join key, a numeric key on an unranked primary page,
filtered outer shuffle, a nested left edge and a nested inner edge that
must remove one row. The original shuffle, unmatched-right and restart
suite passed on that binary. A separate check returned 200 on all 12
combinations of three gateways, two nested targets and filter on/off.
Before sequential renewal the two remote gateways returned 503 for the
nested return to the driving table. Joined clients share request memory,
so renewal now uses one deadline and no concurrent arena access.

After merging main at `5d93b40b7c`, the five end-to-end tests passed
together in 82.43 seconds on a fresh cluster. The owner cohort suite
passed all 60 tests including the overlap and failure cleanup cases.
The synchronous build settings were `-Dstatement-timeline=migrate
-Dstrip=true -j1`. The runtime error suite verified transport of the
local-worker signal used by shuffle after restart.

Track write admission separately. The first merged trial returned a 503
during initial customer row preparation and `202 committed_pending`
on the first concurrent seller replacement. The commit was durable but
its visibility barrier reported `LeaderUnavailable`. Another fixture
seed before the merge returned 409 with uncertain delivery. A successful
rerun does not close these transaction recovery failures.

After merging `cf8aa9df59`, main distinguishes a successful replay of
the original resolve from a status-only proof of durable commit. After
a transient routing failure, a committed status permits one bounded
retry of the identical decision and sync level. Require a successful
barrier response to clear visibility debt. A failed enrichment still
requires repair. Preimage capture separately retries only temporary
storage read contention within one batch budget, before mutation.

Main verification after the merge used `-Dstrip=true -j1`. The transaction
commit and native trigger targets passed 17 and five tests respectively.
The subsequent recovery run passed all five aborted-prepare and coordinator
tests, six source-admission tests and 53 retained snapshot tests. No leaks
or skips were reported. This includes cancellation before and after owner
renewal, replay at the effective write barrier, and classifying catalog
rejection before BEGIN. Only a definite rejection is safe to route again.
The original 409 log shows a topology change without its admission stage.

At `fde102e5ca`, the three focused public join tests passed. The
fixture now uses the same account incarnation and metadata as sign-in.
Policy removal, a new row filter and grant revocation each prevent
delivery. Recheck with a real remote owner. The 64 MiB native join
budget includes the parsed response, right scan, merged hits and
encoding. The final caller-owned response is copied out separately.
The encoding limit test returned all budgeted bytes on success and
failure. Empty right shuffle input still uses the original statement.

Automatic migration at `bdf9c883b3` reproduced a process crash in both
pinned join cases. The self edge and nested return to the left table
forked a fence whose RPC executor still pointed to the temporary ranked
adapter. The crash report and matching object code located the null
unwrap in `executeDistributedInternalRequest`. At `c07c77742f` every
driving group borrows the statement-owned adapter before admission.
A build with that change and the pending HTTP policy mapping passed
all five join cases in 67.31 s. Both Parquet cases at `bdf9c883b3`
passed the extended cold hybrid checks from `49b9ee9815`, including
55 observations on each concurrent reader.

The metadata worker suite passed 14 tests with `d8a33fb5bd`. A new
leader now advances one catalog binding even when the recovery page
contains only completed receipts. A pending preparation takes priority.
A split that checks multiple voters budgets additional elapsed attempts
per range, while maintaining the per-attempt limit and checking the term.

The `bdf9c883b3` migration run passed 20 of 22 cases. The only two
failures were the joined-reader crashes above. All ten split scenarios,
three failover or catalog cases and participant loss passed. The first
cold read failed with `GroupLeaderUnavailable` after table visibility but
before the first peer routes converged. No additional 503 occurred in
the 240 measured reads. Setup is separate and remains a release gate.

Reproduce with `zig build antfly -Dstatement-timeline=migrate
-Dstatement-terminal-trace=true -Dstrip=true -j1` in `zig/`. Set
`ANTFLY_E2E_STATEFUL_RAFT=1`, `ANTFLY_E2E_DISABLE_PROCESS_REUSE=1`,
`ANTFLY_HOURLY_ACTIVATION_SCAN=migrate`, `ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation`,
`ANTFLY_HOURLY_BATCHES=120`, `ANTFLY_HOURLY_FORCE_SCAN=1` and
`ANTFLY_HOURLY_RETIREMENT=1`. Run the `distributed-120000-16-20`
case in `e2e/antfly/test_hourly_statement.py`. Four readers completed
2.65 queries/s over 90.513 s. The 223 materialized reads had 2,899 ms
p99, two automatic fallbacks took at most 2,894 ms and 15 forced scans
took at most 7,162 ms. Overall read and batch p99 were 6,685 and 1,299 ms.
Eleven samples eight seconds apart peaked at 1,632,592 KiB data RSS,
351,552 KiB metadata RSS and 289,572 KiB fixture disk. Data RSS fell to
1,194,064 KiB by the final sample. The fixture was then removed, so these
samples cannot establish steady-state storage reclamation.

At `9245a22bc6`, owner discovery can reacquire a missing leader
within the existing five-second admission budget before capture. All
65 ranked cohort and four public join tests passed. Run
`antfly-api-ranked-cohort-test` and `public-api-parity-test` with the
native join, distributed join ownership and pinned shuffle filters.
The tagged 4- and 16-shard workloads completed 148 and 55 concurrent
reads respectively with no torn versions. The small fallback case
could serve every read from a materialization. Its revised regression
requires an exact reader and observed 38 materialized reads, one stale
index fallback and 12 forced scans with up to three simultaneous commits.
These cold starts and the original small fallback probe saw no 503.

Run `test_native_rerank_budget.py` against the same binary. Single and
buffered multiline requests each held the only available generation
across four acknowledged full-index writes, eight times on the same
server. The injected reranker failure released the binding each time.
An immediate successful query then acquired that slot, and a further
write did not change the visible rows when resuming its cursor.

**Sustained main runs and a low-space failure.** Use the combined
migration settings with `ANTFLY_HOURLY_BATCHES=600` and the single
`distributed-120000-16-20` case. Each successful run used one server,
16 shards, 24 seed transactions and four concurrent readers. Both had
exact histograms, zero measured failures, 11 commits during a forced
scan and 624 decisions retired with none pending.

| Code | Reads (forced) | Elapsed | Materialized / overall read p99 | Batch p99 | Sampled data RSS / disk peak (KiB) |
|---|---:|---:|---:|---:|---:|
| `269f27d360` | 1,123 (76) | 448.038 s | 2.693 / 6.479 s | 1.227 s | 2,456,768 / 621,992 |
| `d95d95e4c2` | 1,227 (79) | 499.162 s | 3.286 / 6.954 s | 1.466 s | 1,706,464 / 583,272 |

Before checkpointing, the metadata apply log grew from 102,492 to
138,376 KiB during a late sample window. Repeated writes to one head
can stay below the key-count threshold. A 96-overwrite test failed
on the old policy. Enabling the existing dirty-byte trigger preserved
the pinned original and the latest value after reopen. The 12 frontier
and 14 worker tests passed. The second successful run sampled 81 times
at eight-second intervals. The metadata log peaked at 32,788 KiB,
dropped four times and ended at 18,460 KiB. This is an adaptive soft
trigger. Larger dirty working sets can require more space. Compilers
were active on this host, so repeat latency comparisons in isolation.

A separate attempt at `d95d95e4c2` **failed** during seed reconciliation.
Full-text workers exhausted their retries on `CapacityUnavailable`.
The storage boundary reported `StorageKernelFailure`, committed writes
returned pending, and a primary scan returned 504 after 5.01 s. A
read-index timeout reported a busy Raft lock. Disk availability measured
after failure was below the 16 GiB safety floor. The metadata WAL was
only 8,212 KiB. Do not attribute the lock delay to checkpointing or
assume the passing rerun with more space resolves it.

The prolonged denial regression reproduced `AsyncWorkerFailed` before
`ecf69fe0d5`. Afterwards both visibility waits returned capacity denial,
replay resumed after capacity returned without a new notification, and
the persistent ambiguous-write test still stopped at its retry limit.
Run `zig build statement-admission-test -Dstrip=true -j1` (28 passed).
The compiled boundary now round trips capacity denial as status 1164.
Both `antfly-api-pk-restore-error-identity-test` cases passed. The integrated
pressure-and-recovery result follows below.

**Main at 437349434d, December 19.** The executable includes all code
through 806ba140ec. One serial stripped build passed 86 steps and the
cluster pressure case passed again in 31.31 s. The 28-case run passed in
835.16 s, including all split and replacement cases. The new in-flight
grant test ran separately and passed in 22.41 s. The #2164 run observed
207 materialized and 13 exact reads, with zero incorrect histograms,
mixed versions or failed reads. During 120 rotations over 120,000 rows,
17 commits overlapped one scan and 144 of 144 decisions retired.
Materialized p99 was 2.365 s and write p99 was 956 ms. The slowest of
13 scans took 11.515 s. These samples establish progress, not a latency
bound. Keep the intermittent seed failure open until its admission
stage is established. Full main qualification and release remain open.

**Merged main at 524761ca59, December 19.** The migration build includes
origin/main through a87b2b452f. All 28 cluster cases passed in 880.58 s.
The 16-shard #2164 run executed 120 rotations over 120,000 rows with
four readers. All 300 accelerated and 17 exact histograms matched.
Materialized p99 was 2.624 s and scan p99 was 9.578 s. The write p99
was 1.985 s. Nine commits overlapped a single scan. All 144 decisions
retired. A concurrent cold build makes this unsuitable as a performance
baseline.

Separate adverse cases on that binary are tracked independently.

- A single-range postings spill under an elevated reserve returned 409
  despite the index reporting CapacityUnavailable. Require a pending
  committed receipt and searchable original rows after freeing scratch.
  The updated admission target passed all 28 cases without leaks. Its
  waiter must leave before the worker exceeds 30 attempts and that worker
  must still recover without another notification.
  The rebuilt migration server passed the integrated pressure test in
  24.89 s. The owner returned 202, reported a positive shortfall, indexed
  all 5,000 rows and served both expected hits after scratch release.
  There was no restart or second write. Run test_statement_pressure.py
  with ANTFLY_STATEMENT_PRESSURE=1, ANTFLY_E2E_STATEFUL_RAFT=1,
  ANTFLY_E2E_DISABLE_PROCESS_REUSE=1 and ANTFLY_HOURLY_TIMELINE_TABLE
  set to hourly_activation. Use a quiet local volume with over 20 GiB
  available. The fixture raises its own reserve and uses 1 GiB scratch.
- An authenticated metadata leader returned 500 on the primary side of
  a ranked join. Require a joined result, deny the same request after
  withdrawing the right grant and allow a subsequent left-only query.
  After allowing the metadata-only coordinator to acquire remote fences,
  the distinct-table test passed on three replicated owners. The same
  account read both joined rows, received the exact masked 400 response
  after revocation, retained left-only access and saw the original hits
  after regrant. A second regression holds a successful page from a
  confirmed right-table shard before the coordinator receives it. Revoking
  that table grant before releasing the page returned 403 without hits or
  seller identifiers. The left-only read retained a complete three-shard
  proof and regrant restored the original joined hits. This checks the
  database grant, independently of external provider revocation.
- One independent setup attempt returned transaction_outcome_unknown on
  the seller seed. The expected rows were absent after 60 seconds.
  Logs identified TopologyChanged during producer BEGIN. They do not
  establish whether Raft had accepted the proposal. Preserve the original
  failure and never resubmit an ambiguous mutation. The revised admission
  path classifies stale catalog rejection only at validation before BEGIN
  submission. Ordinary writes keep the original error. The decision path
  still requires its separate proof. A replaced catalog now exercises all
  three outcomes. The transaction target passed 59 and 149 checks with
  zero leaks or skips after supplying the route validator and the real
  user incarnation to the two test fixtures.
- At 22ae252622 the separate authenticated revocation run passed again
  with an additional assertion requiring native logical time, revision
  token and three distinct shard observations for the surviving left read.

**Revised main candidate, December 19, 2026.** The binary with code
through `269f27d360` passed all 28 local cases in 856.15 s. Repeat the
combined run below with `test_native_rerank_budget.py` added and the
stricter setup and overlap assertions from `912f7e4f99`. Use the migration
build explicitly. The default is still off.

- Both tagged workloads passed (47 and 150 reads). The 960-row fallback
  case had 38 materialized reads and 12 forced scans. All 43 decisions
  retired. No activation probe reported a 503.
- The 120,000-row workload on 16 shards completed 120 batch rotations
  and 233 reads in 89.006 s. All four readers reported zero failures.
  There were 217 materialized reads, 15 forced scans and one automatic
  fallback. Histograms were exact. Up to ten commits completed during
  one scan and all 144 decisions retired. Materialized p99 was 3.309 s,
  overall read p99 was 6.606 s and write p99 was 1.110 s. The longest
  forced scan lasted 8.066 s. This does not resolve release-branch latency.
- Both one-slot rerank cases, five join cases, ranked graph replacement,
  two Lake cases (50 observations per concurrent reader), ten split cases,
  owner replacement, restore, catalog migration and participant loss passed.
- Across 28 samples at eight-second intervals during seeding and rotation,
  metadata and data RSS peaked at 350,848 and 1,793,056 KiB respectively.
  Fixture disk usage peaked at 468,448 KiB. Use storage ledger assertions
  to qualify long-lived retention independently of process RSS.

**Storage admission on the same main candidate.** In `zig/`, run
`zig build statement-admission-test -Dstrip=true -j1`. All 25 filtered
cases passed. The same compiled local suite with its exact suite filters
and `--require-no-skips` passed 50 further serial runs (1,250 cases,
zero skips, failures or reported leaks). This covers Lite and LSM
multi-vector readers, replacement between ranking and hydration,
cancellation, and repayment of the obsolete-file charge after the
last LSM pin. Each run starts a new process. Keep sustained retention
in one process and release-branch qualification open.

**Main cleanup regressions through `269f27d360`.** A joined statement
owns a single set of primary fences. Before any remote fence close,
release local fences on both sides, including failed partial forks.
The same remote cleanup budget covers both sides. Each participant
stores its fence through validation, so retries can reuse the storage.
A late successful snapshot fork must close its handle before returning
cancellation. Shutdown interrupts migration, split and parent recovery.
A replacement worker completes the original durable prepare after a
stop races a signed install response.

Run the following in `zig/` with `-Dstrip=true -j1` on every invocation.

- `antfly-statement-frontier-worker-test` passed 14 tests, including
  interruption and restart. `antfly-api-retained-snapshot-test` passed
  54 tests including late cancellation.
- `antfly-api-ranked-cohort-test` and `antfly-api-statement-capture-retry-test`
  passed 66 tests after the participant storage change. The companion
  close callback observed zero held local fences on success and failure.
- `public-api-parity-test` with filters `native join binds the retained right reader`,
  `distributed join pinned shuffle` and `distributed join ownership and transport`
  passed five cases. Budget exhaustion leaves the original owned label
  intact until parent cleanup, which returns the allocation ledger to zero.
  The grant revocation case uses a fixture. Live remote revocation remains open.

**Combined main run, December 19, 2026.** The migration binary from
`9245a22bc6` passed 26 cases in 832.89 s with the settings above.
This run predates the forced small fallback change and the subsequent
join cleanup changes. Both tagged rotations (55 reads on 16 shards,
148 on four) passed, as did ranked traversal, all five joins, both
Lake cases (51 and 52 concurrent observations), ten split scenarios,
owner replacement, restore, catalog migration and participant loss.
No cold activation probe reported a 503.

On 16 shards with 120,000 rows and 120 concurrent batch rotations,
four clients completed 244 correct reads in 88.425 s. Of these, 228
used materialized buckets, 15 forced exact scans and one automatically
fell back to a scan. All 144 decisions retired. Read p99 was 2.704 s
on the materialized route and 6.420 s overall. Write p99 was 1.095 s.
The longest scan spanned 6.420–14.882 s, including nine complete
logged writes. A concurrent compiler was active. Do not use this run
as an isolated throughput baseline.

Thirty samples taken eight seconds apart during seeding and rotation
showed peak RSS of 315,184 KiB for metadata and 1,873,744 KiB for data.
Peak fixture disk usage was 452,432 KiB. These are sampled process and
directory totals. They do not establish bounds on retained generations,
obsolete files or compaction debt.

- [x] Repeat cold seed, concurrent join and split workloads including
  lost replies on main. No client resubmission of ambiguous seeds.
- [ ] Record every 409, 202 and 503 by phase on the release candidate.
- [ ] Verify signed policy admission for every retained right input
  and revoke the grant or policy before delivery. No joined response
  may escape. Lease renewal alone cannot establish permission.
- [x] Run automatic migration on main with `-Dstatement-terminal-trace=true`
  and `ANTFLY_HOURLY_RETIREMENT=1`. Verify coordinator retirement after
  follower acknowledgement without changing automatic table selection.

The next main change treats the authenticated owner predicate as
independent of graph membership. Owners resolve seeds, producers and
intermediate vertices in batches against the pinned primary transaction.
They reject result execution before binding an authorized scope and
intersect the original permission mask with rewritten predicates. A
failed renewal cannot revive an expired reader. Only an acknowledged
topology change during acquisition permits restarting the cohort.

Focused verification passed all 25 storage admission tests after the
independent permission test exposed a capability check that rejected
the owner predicate. The preceding run passed the 52 retained-reader,
five traversal and admission, 292 query contract and four ordered
acknowledgment tests. Requalify the combined server under automatic
migration, including exclusion of the only two-hop intermediary.

December 19 follow-up on main at `5f238d0fd3` (qualification build,
explicit activation). Of 16 local Raft cases, 14 passed in 457 seconds.
All ten split cases passed, including both former pending acknowledgments,
copy rollback during writes, successor response loss, metadata elections
and outstanding commit recovery. Ranked graph replacement passed. The
one- and three-shard ID-ordered membership cases both returned 500.
Their public member requests selected artifact storage. Require both to
use pinned primary readers, retain the rejection of grouped unit requests
and repeat the suite on automatic migration. This run does not qualify
the subsequent owner ACL or migration changes.

The same qualification binary repeated #2164 under concurrent build
load. All 369 reads on 16 shards and 120,000 rows during 120 batches
passed the version and histogram checks. All 144 transactions retired.
Up to 11 commits advanced during a scan. The 350 accelerated reads had
3,233 ms p99, the 19 forced scans 12,618 ms p99 and writes 3,175 ms p99.
Throughput was 2.31 reads/s. Nine setup probes returned HTTP 503 and two
used legacy reads during the 5.502 seconds before activation. This run
establishes correctness after activation only. Compare identical loads
without concurrent compilation before attributing the latency change.

On December 19 the activated build before the graph and remote pressure
changes passed 129/129 build steps and 16 focused tests. With 120 batches
and forced scans, #2164 passed all 247 concurrent reads over 120,000 rows
on 16 shards. No mixed versions, incorrect buckets or post-activation
errors occurred. The 232 materialized queries had 3,106 ms p99 and the
15 forced scans had 6,892 ms p99. Combined p99 was 6,731 ms at 2.79 reads/s.
Batch p99 was 989 ms. Up to 11 commits completed during one scan. All
144 transactions retired. Five setup probes returned 503 and one was
legacy before activation. This run cannot establish replacement safety.

The earlier binary passed loss of a participant leader after commit,
Lake hybrid replacement and both overtaken split copies. The subsequent
ordered-backup build passed 129/129 steps and 18 tests. The loopback
hourly failover, split, reachable and membership suites passed 10/16.
A focused restore rerun accepted the fresh token, rejected the old token
before dispatch and served a new write on all nodes. The fixture now
accepts the precise pre-dispatch 400 as well as typed query rejection.

Open failures on that build include two committed-pending splits
(follower delivery and coordinator acknowledgment), two ordered graph
pages that requested artifact storage, and ranked graph capture after
activation. The corrected graph fixture reached the storage callback,
which rejected an incompatible timeline. Require warmed text and dense
cuts to cross activation without reusing a pre-baseline transaction,
all graph versions to agree with their rows, and every split to complete
with one BEGIN per participant and eventual retirement.

### Migration and recovery on main

The distributed runtime separates protocol readiness from new migrations.
The build option `-Dstatement-timeline=recover` enables decoding, idle
closes and durable recovery. Deploy decoder support to all participants
before using `-Dstatement-timeline=migrate`. This option adds background
discovery of published tables. Neither option is enabled by default.
Check the full authenticated owner cover before preparing a new timeline.
A single QuePaxa range requires explicit `-Dstatement-mounted-migration=true`
in a disposable migration build until split transfer supports that cover.
Continue recovery of durable mounted plans regardless of nomination policy.
The release ladder opts in for mounted fault tests. The performance
comparison uses the ordinary migration build without that option.
Use a disposable cluster with `ANTFLY_HOURLY_ACTIVATION_SCAN=migrate`
to verify automatic enrollment of a control table outside the test prefix.

Each maintenance turn checks pending work before walking the catalog.
A bounded cursor owns database, namespace and table names and IDs across
the storage owner boundary. A cursor is a scheduling hint. A fresh leader
can discard it. The leader resolves the qualified name again and checks
the observed table ID, definition and transition fence before preparation.
Skip temporary namespaces, in-flight restores, schema and engine transitions,
SQL-backed tables and unsupported storage engines. The restore completion
fingerprint alone does not exclude an otherwise ready range.

Profile 13 adds ordered backup controls. Reprobe applying replicas and
validate their configuration fingerprint at append. The ordinary batch
version floor cannot certify support for these controls.

### Activated qualification procedure

Use a disposable local cluster per case. In `zig`, build with
`zig build antfly -Dstatement-qualification-table=hourly_activation -Dstrip=true -j1`.
This opt-in build starts the ordinary migration driver for one exact table
on the metadata leader. The default standalone fixture disables Raft.
Set `ANTFLY_BIN` to the absolute path of the built antfly binary,
`ANTFLY_E2E_STATEFUL_RAFT=1`, `ANTFLY_E2E_DISABLE_PROCESS_REUSE=1` and
`ANTFLY_HOURLY_TIMELINE_TABLE=hourly_activation`. Run
`uv run --frozen --project e2e/antfly python -m pytest -qs e2e/antfly/test_hourly_statement.py -k 'tagged or restart_indexed or distributed'`.
Require a non-skipped run. Observe a common logical time in the query
profile before seeding, on every read and after restart. Compare advancement
separately from the opaque revision token. Legacy shard counters alone
cannot qualify this gate.

For automatic selection in an isolated cluster, build with
`zig build antfly '-Dstatement-qualification-table=hourly_*' -Dstrip=true -j1`.
Set `ANTFLY_HOURLY_ACTIVATION_SCAN=1` and run
`test_hourly_failover.py -k catalog_activation`. Keep this selector
out of ordinary builds.

- [x] Main combined run verified scanner wrap after insertion behind its
  cursor. Only
  published default-namespace bindings in scope may activate in prefix mode. A sibling
  must reject another table's minimum revision. Recheck identity before
  enrollment and prioritize recovery of pending preparations.
- [x] The main frontier storage suite at `d95d95e4c2` scanned same-name
  siblings in different databases and schemas, skipped a temporary
  namespace and wrapped. The separate replicated catalog case at
  `efc8fdc0ee` required immediate reads on three serving tables after
  enrollment and a rejected foreign token. It exercised default.public.
- [ ] Exercise those namespace boundaries through real owner installation.
- [x] `efc8fdc0ee` passed `test_hourly_owner_replacement` with a separate
  `-Dstatement-timeline=recover` binary at `ANTFLY_HOURLY_RECOVER_BIN`.
  Restart the lost data and metadata leaders on that build. Require
  preserved floors, an advancing batch and exact counts on every node.
  This exercises two policies on one decoder version. Mixed protocol
  rolling upgrades still require a separate check.
- [x] Main combined run passed `test_hourly_participant_loss.py` with activated settings.
  After COMMIT, remove the participant leader during resolution. Require
  retirement of that decision on the surviving quorum without resubmission
  and exact histograms after restart. Check coordinator-only delivery debt.
- [x] Main at `efc8fdc0ee` passed both variants of
  `test_lake_sql.py::test_native_remote_incremental_generations_keep_public_identity_and_file_artifacts`
  with PyArrow. For a same-key Parquet replacement the one-row hybrid
  page must reduce to 2 before replacement and 4 after. Unavailable
  external objects must produce no results. Replay the new pinned token.
- [x] Main at `efc8fdc0ee` passed all five SQL cases. During concurrent
  snapshot renewal, a late success must observe
  an overlapping loss. Verify a single retirement and no subsequent
  renewals with `zig build antfly-api-sql-transaction-characteristics-unit-test -Dstrip=true -j1`.

Run `test_hourly_failover.py` with the same binary and environment.
Require a pre-election floor to work on the surviving majority, a new
batch to advance logical time there, and the restarted node to honor
that newer floor. Check each hourly histogram and every participant.
Replace the metadata leader in the same cluster and require another
successful at-least read, a new committed batch and a later logical
instant. Repeat the read after the metadata process returns. Use no
client retries after election. Keep online split and restore lineage
validation as separate gates.


### Main qualification checkpoints

- [ ] Restore an activated three-owner table under the original public
  name. Require fresh physical identities, exact restored buckets, rejection
  of the previous revision token, a new distributed write and reads above
  the new floor from every node. Run `test_hourly_failover.py -k restore_forks`
  with the activated settings.
- [x] Main rejected a staged restore with a valid digest but a foreign
  timeline at atomic cutover. The previous generation remained intact.
  One test passed with zero skips or leaks and 61/61 build steps using
  `zig build antfly-metadata-test -Dtest-filter='relational integrity restore staging overwrite' -Dstrip=true -j1`.
- [ ] For a routed text/vector query, keep significant-term foreground
  and background counts fixed across a delete and an overwrite. Check
  stored and recomputed vectors, page order and a filtered background.
  Run `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`.
- [ ] Charge Lake manifest discovery and linked fallback to the original
  read deadline. Reject cancellation even on an uncontended lock. Verify
  immediate reacquisition and no outstanding leases under
  `zig build antfly-api-native-query-repository-test antfly-storage-native-query-maintenance-test -Dstrip=true -j1`.
- [ ] Require a 200 or 201 full-index write on all three distributed
  overwrites after a split. In the December 19 run based on `0182b56bca`
  with the byte-watermark change, six of eight split cases passed.
  The third overwrite returned 202 after a committed decision. The
  completion path reported `GroupLeaderUnavailable`. The log assigns
  the same failure to multiple slots and cannot identify the failing
  participant. Exercise one lost leader during certification or retirement
  and require bounded redelivery of only the same control message.
  Never retry a mutation. Persistent loss must retain recovery debt.
- [ ] Recover both branches of a frozen split on a surviving majority.
  The overtaken copy rolled back successfully without an election.
  With an election, the replacement logged 76 decoder admission failures
  probing the dead voter and could not retire the parents in 90 seconds.
  Persist decoder evidence before freeze. Verify rollback with an
  intervening write and forward completion without one.
- [ ] Requalify the complete suite after the fixes. The initial run
  passed individual inserts, signed movement, loss of all four first
  installation replies, post-decision election and blocked resolution
  in addition to the overtaken copy with stable leadership.

- [x] Qualify the activated hourly workload at `843df2d732` (December 19).
  Use the activated procedure above with `ANTFLY_STATEMENT_PHASES=1`,
  `ANTFLY_HOURLY_RETIREMENT=1`, `ANTFLY_HOURLY_FORCE_SCAN=1` and
  `ANTFLY_HOURLY_BATCHES=120`. Select `-k distributed-120000`. During
  2.191 s of activation five probes returned 503 and one returned a
  legacy response. After activation all 243 reads passed across four
  readers, 16 shards and 120 batches, including 14 exact scans spanning
  up to 12 commits. The mixed phase took 89.113 s at 2.73 reads/s,
  with read and batch p99 of 7232 and 1524 ms. All 144 decisions retired.
  The owner replacement test passed in 27.81 s including setup.
- [x] On the same binary select `-k 'tagged or restart_indexed or distributed_fallback'`.
  Both whole-table version cases passed with 182 reads on four shards
  and 71 on 16 shards. No mixed batch versions were observed. Indexed
  restart passed with 121 reads and distributed fallback with 88.
  No retirements remained pending in any case.
- [x] Run `test_hourly_split.py` on the same binary. All five cold
  clusters passed together in 138.19 s, including the blocked participant
  and the metadata election after decision. The earlier individual-seed
  timeout below remains unexplained. This pass does not close that gate.

- [x] On `e6d7692eae`, run the activated hourly procedure with
  `ANTFLY_STATEMENT_PHASES=1 ANTFLY_HOURLY_RETIREMENT=1` and `-k tagged`.
  Set `ANTFLY_HOURLY_CRASH_DECISION` to `prepare`, `commit` and `seal`
  separately. All six 960-row cases passed on four and 16 shards.
  The four readers completed 616 reads during the ten-batch workloads.
  After PREPARE, another 61 and 59 reads succeeded during unresolved
  votes before expiry, abort and retirement. All recoveries completed
  without client resubmission. With crash injection unset, both
  `-k 'restart_indexed or distributed_fallback'` cases passed with
  117 and 36 reads respectively and zero pending retirements.
  These runs predate profile 10. They do not exercise online splits.
- [x] Restore original raw bounds on ordered source retirement. At
  `39a2e17a8f`, `zig build antfly-data-storage-test -Dstrip=true -j1`
  passed 137 checks. Admission and runtime protocol preflight passed 15.
- [x] Check main profile 10 cancellation at `43be7ba2c3`. Both compiled
  owner tests passed. The frontier, worker and
  runtime preflight suites passed 26 tests. The worker lost a reply,
  released the delivery buffer and rebuilt the round from the active
  row. The 137 storage tests covered a PREPARE snapshot before START,
  stale ACK cleanup, delayed PREPARE after cancellation and restore.
- [x] Repeated the activated procedure at `a17e440375` with
  `ANTFLY_HOURLY_BATCHES=120 ANTFLY_HOURLY_FORCE_SCAN=1`,
  `ANTFLY_STATEMENT_PHASES=1 ANTFLY_HOURLY_RETIREMENT=1` and
  `-k distributed-120000`. On 16 shards all 352 reads passed, including
  17 scans spanning up to 10 commits. All 144 retirements completed.
  Six startup probes returned 503 before activation at 3.299 s.
  The owner replacement test passed in 23.39 s. No live splits ran.
- [ ] Repeat in isolation. Mixed reads took 168.236 s (2.09/s), with
  p99 reads at 15,167 ms and batches at 4,174 ms. These exceed the
  earlier run. Another compilation and database suite overlapped this
  sample, so the cause and performance gate remain open.
- [x] Main profile 11 source controls at `a17e440375`. The 137 storage
  checks covered combined suffix replay, sparse ACK holes and follower
  repair after START without widening routing. The nine worker tests
  covered stale grants and binary keys. The server built in 86 steps.
- [x] Main `d3474a6ea8` rejected unverified handoffs on an installed
  timeline and accepted a repaired, empty right half. The storage,
  statement admission and frontier worker suites passed 152 checks.
  Tests rejected stale signatures, edited cursors and wrong proof roles.
- [x] Main local `antfly-statement-apply-test` reproduced a false
  `TimelineDrainRequired` after full delivery, before follower compaction.
  With same-owner retirement checks all eight tests passed. The same
  transaction before COMPLETE still blocks handoff.
- [x] Main profile 12 storage, frontier, worker and admission suites
  passed 161 checks, including unseeded follower prepare and conflicting
  bounds. Run `antfly-data-storage-test antfly-statement-frontier-test
  antfly-statement-frontier-worker-test antfly-statement-admission-test`.
  Two additional `antfly-data-runtime-test -Dtest-filter="data runtime split replay"`
  cases passed for destination protocol admission and filtering mutations
  while preserving empty cursor barriers. Use `-Dstrip=true -j1` for both.
- [x] Verify the signed predecessor on reopened source replay. Main
  reached replay with the source returning HTTP 200 and the hidden
  destination returning HTTP 503. After enforcing the destination
  checkpoint protocol, the split passed copy collection but failed
  source replay with `InvalidTimelineBaseline`. The ordinary probe
  omitted the seal. Two compiled-owner tests passed with the parent ABI,
  including full receipt equality after reopen. All eight transaction
  tests passed with both full and compact retirement records.
- [x] Run the two normal split cases of `test_hourly_split.py` with the activated binary and environment
  above. Require both distributed and individual seeds to preserve all 51
  rows across the three-to-four group change, then check three overwrites
  from alternating coordinators. Require exact indexed and compound
  histograms and no retries. Initial failures were a PREPARE stall with
  retained decisions and a data process exiting with `InvalidTimelineOwner`
  in the individual control. On December 19 both passed on the local
  six-process cluster (12.91 s and 16.83 s excluding setup/teardown).
  The metadata control loop regression passed for both legacy and active
  timelines. Keep interrupted publication, rollback and failover separate.
- [x] Repeat #2164 on main with the signed split driver compiled in.
  The December 19 run on the profile 12 binary (before the ranked RPC
  error changes) had seven pre-activation HTTP 503s in 3.402 s. After
  activation all 259 reads passed, including 16 scans spanning up to
  11 commits. The 120 batches took 91.352 s with four readers, 2.84
  reads/s and read/batch p99 of 6473/1443 ms. All 144 decisions retired,
  none pending. The separate owner replacement run passed in 24.14 s.
  This does not bound the earlier latency variance or qualify split races.
- [ ] Repeat the normal split on cold clusters. The combined run failed
  on the individual seed immediately after publication with HTTP 500
  (`RetainedReadRestartRequired`). Require the first query to succeed
  without a client retry. Preserve operation, status and route
  acknowledgement in failure diagnostics. On the next cold cluster the
  owner returned an acknowledged HTTP 503 `TopologyChanged` on
  `ranked_pin`. A separate initial activation probe failed on
  `ranked_temporal`. Only the first refusal precedes execution.
  The first corrected binary passed both normal split cases, signed
  rollback, 108 derived coverage checks and 49 retained-reader checks.
  Run `zig build antfly-api-derived-coverage-test antfly-api-retained-snapshot-test antfly -Dstatement-qualification-table=hourly_activation -Dstrip=true -j1`.
  Repeat on the barrier build and check for post-activation refusals.
- [x] Crash the metadata leader after a committed split decision and
  before successor delivery. Require redelivery of the identical decision
  and all four receipts before publication, with exact migrated counts.
  The first run recovered the decision but timed out at publication.
  The replacement leader required a live decoder probe of the dead voter
  (`TableTopologyProtocolUpgradeRequired`). On December 19 the first
  V5 qualification binary passed this fault in 23.32 s with the voter
  still unavailable. Two unit tests on that build failed. After fixing
  the stale request ordering and header expectation both metadata suites
  passed (9 storage and 10 worker tests). The combined main binary
  passed in 30.39 s and the paired-operation binary in 26.34 s.
- [x] Block a participant commit after the coordinator decision. Require
  signed rollback before copying, retirement of the blocked transaction
  after healing, exact hourly counts and a new distributed overwrite.
  The first live fault reached all three barriers but received only two
  retirement receipts in 60 s. The source had not entered PREPARE.
  Projecting the missing bounds alone reproduced the timeout. The
  admission check also had to accept the validated range seed and
  cancellation together. The main binary then passed in 12.48 s and
  passed again on a cold cluster. All 138 data storage checks passed,
  including conflicting bounds and delayed PREPARE rejection.
- [ ] Resolve the individual-insert split timeout. Four of five cases
  passed on the paired-operation binary. In the fifth the transition
  disappeared from all three snapshots without a confirmed four-shard
  topology in 180 s. The preserved Raft log shows a freeze at entry
  187, placement refreshes at 190–192, rollback at 223 and retirement
  at 242. A serving replica's version advanced from 2 to 3 and eventually
  17 while the document count stayed at one and applied index at five.
  Physical storage grew from 18,790 to 94,216 bytes. The log confirms
  rollback and version churn but does not encode the initiating cause.
  The first overtaken-copy fault also rolled back after multiple version
  changes on the source. Require stable placements for byte-only changes,
  preservation of the logical floor after losing reports, exact placement
  changes on real moves and repeated cold runs of both faults.
  Run `zig build antfly-metadata-test -Dtest-filter='metadata reconciler' -Dstrip=true -j1`
  and `test_hourly_split.py -k 'individual or overtaken'` with the
  activated settings above.
- [ ] Reject a downgraded voter on cold open and prevent a same-roster
  numeric activation or Raft snapshot from erasing named split support.
  On December 19 the main qualification build passed 129/129 steps
  and 157 tests across `antfly-data-storage-test`,
  `antfly-statement-frontier-test` and
  `antfly-statement-frontier-worker-test` with the activated server.
  This includes delayed numeric activation, snapshot downgrade rejection,
  legacy frontier boot and timeline decoder validation. Exercise replacement
  with a stale local projection separately.
- [x] Force replacement of the signed copy owner during freeze. Require
  movement and retirement proofs, no successor delivery, the original
  three intervals and successful reads before and after a new overwrite.
  A paused signer caused an election observation timeout. The isolated
  main crash and restart case passed in 32.58 s including setup and
  teardown. This covers signed rollback during freeze only.
- [x] Resolve an activated table by physical identity after leadership
  changes without relying on the migration selector. Main `0182b56bca`
  passed all ten `zig build antfly-statement-frontier-worker-test -Dstrip=true -j1`
  checks. A conflicting name and a stale second admission were rejected.
  This tests metadata workers with simulated owner replies.
- [ ] Replace the metadata leader after a right-side update overtakes the
  copy but before the source can seal. With the old leader still offline,
  require the replacement to reissue the freeze, observe a signed advance,
  retire every parent and retain the original three groups. Check both the
  indexed and scanned histograms after restart and after a new overwrite.
  Use `test_hourly_split.py -k 'overtaken and election'`.
- [ ] Lose the first successful successor reply on each range in
  `test_hourly_split.py -k successor_reply_loss`. Require repeated
  successful delivery of one decision to all four groups, exact hourly
  counts before any overwrite and three subsequent distributed updates.
- [ ] Verify the source and hidden destination attest the same sequence
  and attempt before freeze. Race a right-side mutation against sealing.
  Require ordered rollback, resumed writes and no partial handoff.
  Exercise failed drain and retry before enabling automatic admission.
- [ ] Qualify rollback before freeze. Require cold owner discovery,
  refusal of stale terms and remounted signers, replay after cancellation
  before PREPARE and a restorable snapshot before START. Exercise an
  actual leader change with an active split before enabling the driver.
- [x] Verify pending split recovery under the main V4 metadata decoder.
  At `a14e747ccd` the metadata, live voter and compiled storage owner
  suites passed 8, 8 and 2 tests respectively. At `79bfd6e962`, 25
  storage, worker and runtime checks passed including snapshot install
  across a skipped decision and rollback regression. At `84d7c1b761`
  the storage suite also round-tripped a legacy pending split after a
  V4 no-op. Use `zig build antfly-statement-frontier-test antfly-statement-frontier-worker-test antfly-data-runtime-test -Dtest-filter='protocol preflight' -Dstrip=true -j1`.
  For the compiled adapter run `zig build history-resolution-routed-test -Dstorage-owner-source-test-filter='compiled timeline owner' -Dstrip=true -j1`.
- [x] Check main `e6d7692eae` against #2164 with enlistment checks.
  Run the activated procedure with `-k distributed-120000` and
  `ANTFLY_HOURLY_FORCE_SCAN=1 ANTFLY_HOURLY_BATCHES=120 ANTFLY_STATEMENT_PHASES=1 ANTFLY_HOURLY_RETIREMENT=1`.
  Four readers, 16 shards, 120,000 rows. All 256 reads passed including
  15 forced scans, with up to ten commits during a scan. All 144
  transactions retired. No histogram errors or post-activation failures.
  Six 503 probes during the 3.161 s activation. Throughput 2.96 reads/s,
  read p99 6395 ms, write p99 1028 ms across 86.362 s. Sampling the data
  process and its replica directory every four seconds (63 samples)
  measured peak RSS of 1,542,688 KiB and disk usage of 458,452 KiB.
  These process totals do not isolate retained generation costs.
  `test_hourly_failover.py` passed in 23.81 s. The nine metadata worker
  tests covered a binary split key and blocked enlistment until rollback.
  Keep the separate backport timeout and online split gates open.
- [x] Integrate upstream HBC (#2149). In the merge at `98b5e6d276`,
  `zig build statement-admission-test -Dstrip=true -j1` passed 20/20.
  A pending vote limits the old image to the half-open interval ending
  at its vote. Only an abort permits the same rows through the later
  close. Append-only ANN tuning leaves timeline queries on paired readers.
  During the merge `zig build antfly-checkpoint-layout-test -Dstrip=true -j1`
  passed 96 with no leaks after fixing the filtered append regression.
  The Linux-only opt-in directory stream benchmark skipped on macOS.
- [x] Bind retirement to the actual replacement voter and root. At
  `dad69d7288` the V4 command above plus `antfly-statement-admission-test`
  passed 32 checks, including rejection of transplanted acknowledgments
  and recovery after installing a cold metadata snapshot.
- [ ] Before copying the source, invalidate pre-transition BEGIN checks
  on all parents. Test races against PREPARE, COMMIT and retained ACKs.
  If debt cannot drain, restore write admission through ordered rollback
  before waiting on cleanup. Verify exact raw projection before narrowing.
- [ ] Interrupt an online split after one parent seals, elect new metadata
  and data leaders independently, and check exact copy identity, recovery
  from durable state, ordered rollback and eventual write availability.
  Require a live test before enabling ordinary split admission.
- [x] On main at `932e36213e` with the stricter activation probe,
  run the procedure above with `ANTFLY_HOURLY_RETIREMENT=1` on December 19.
  All five hourly cases passed with 411 concurrent reads, no mixed batches,
  no histogram errors and 96 retired transactions (zero pending). Before
  activation there were 19 HTTP 503 probes across the five cases. Admission
  took up to 3.223 s. After activation no read returned 503. The 120,000-row
  case reached 3.63 reads/s and 2.887 s read p99 with four readers on 16
  shards. Owner replacement passed separately in 25.74 s. Twenty rotations
  in the large case do not resolve the earlier sustained timeout.
- [x] Reopen a pending split and reject signed parents after rollback.
  Eight metadata checks and 137 data storage checks passed on December 18
  after `87c7a10cec` with `zig build antfly-statement-frontier-test antfly-data-storage-test -Dstrip=true -j1`.
- [x] Repeat scoped search after restore with a pinned replay gap and
  query a managed vector immediately after full-index acknowledgment.
  `zig build antfly-api-table-writes-lifecycle-test -Dstrip=true -j1`
  passed 63 local, 103 implementation and 79 lifecycle tests without
  leaks at `ea007e03be`, including deletion of the final vector. Sustained
  contention remains part of qualification.
- [x] Verify compiled owner successor installation, exact replay and
  rejection of changed proof after restart. At `0784de770b` the compiled
  owner rejected an unresolved transaction and a changed parent.
  Run `zig build history-resolution-routed-test -Dstorage-owner-source-test-filter='compiled timeline owner' -Dstrip=true -j1`.
- [x] Verify durable split decision, cold install, changed signature,
  omitted decision and mixed-voter rejection. At `bff2720e13` the
  metadata suite passed eight tests and the worker suite passed six.
  Run `zig build antfly-statement-frontier-test antfly-statement-frontier-worker-test -Dstrip=true -j1`.
- [x] Verify owner attestations, atomic publication, cold installation,
  a lagging replica consuming its decision, and rejection of a rollback.
  At `aedb4f916b` the same metadata and worker commands passed 8 and 6
  tests. The synthetic two-step case also checked a skipped intermediate
  cover, truncated lineage and altered physical routes. These are metadata
  tests. They do not simulate two live splits.
- [x] Dispatch the entire follower batch to ordered execution on a route
  change. Seven protocol tests passed with
  `zig build antfly-data-runtime-test -Dtest-filter="protocol preflight" -Dstrip=true -j1`.
  This covers dispatch for install and successor envelopes only.
- [x] Verify retained source replacement against a frozen raw projection
  and a separate native checkpoint. Reject a changed proof and duplicate
  staging. Withhold acknowledgment until native apply reaches the matching
  receipt. The restored-owner case passed in
  `zig build antfly-data-storage-test -Dstrip=true -j1` (137 tests).
  This calls the storage operations directly.
- [x] Recover a delivery key and decision together after metadata restart.
  Main `ca670c072a` passed eight metadata and six worker checks with
  `zig build antfly-statement-frontier-test antfly-statement-frontier-worker-test -Dstrip=true -j1`.
  Rejected unknown groups, changed decisions and consumed deliveries.
- [x] On December 19 the main storage suite passed 137 checks, including
  decoding a successor through the Raft projection and applying the
  decoded installation to a restored receipt store. The eight runtime
  preflight checks rejected profile 6 and an ordinary permit. These
  tests use the storage and protocol commands above.
- [x] Verify the compiled owner preflight aborts without consuming the
  seal. Main passed the compiled remount test and eight metadata worker
  checks, including receiver binding, binary keys and unauthenticated
  requests. Run the compiled owner and worker commands above.
- [x] Main `32dd5c305a` passed 137 storage checks and eight protocol
  checks. A lagging raw replica validated the route transition, rejected
  a missing edge and refused a different frozen control. These checks
  use the data storage and runtime commands above.
- [x] The compiled owner suite verified native narrowing, unchanged
  neighbors, dry-run preservation of the frozen parent, exact replay
  after remount and rejection of a changed copy. Ten serial repeats of
  both tests passed with no leaks. The first run encountered transient
  writer contention. Only the fixture waits for that specific condition,
  up to 1,000 one-millisecond sleeps. Production preflight stays nonblocking.
- [x] All 137 data storage checks passed after restoring the leading
  Raft discriminator. The raw store checks cleanup and retention of
  the final acknowledgment. The daughter test checks its own nonzero
  ordered checkpoint and rejects a skipped predecessor.
- [x] Exercise prepare through pending cutover and rollback via encoded
  metadata commands. Verify stale digest, generation and phase rejection
  and both outcomes of the decision versus rollback race. The eight
  metadata and eight worker checks use the frontier commands above.
- [x] Main passed eight runtime preflight checks with
  `zig build antfly-data-runtime-test -Dtest-filter="protocol preflight" -Dstrip=true -j1`.
  This compiles the projected verifier and rejects peers advertising
  profile 7. It does not exercise a live multi-owner installation.
- [x] Main requalified the focused worker suite with zero skips. Earlier
  counts included a silent return after legacy replay. The qualification
  runner now enables activation and requires no skips. The eight checks
  cover repeated admission, bootstrap, rejection of stale authority,
  unsigned rollback refusal and signed terminal rollback on a live voter.
  Run `zig build antfly-statement-frontier-worker-test -Dstrip=true -j1`.
  This uses simulated data-owner signatures. It does not qualify delivery.
- [x] Main `1144c6aaa8` passed 137 storage and two compiled owner checks.
  Reopening after follower replay preserved the effect term, index and seal.
- [x] Main passed the eight runtime preflight checks with the timeline
  decoder enabled and eight storage frontier checks with no skips. The
  latter reject a legacy finish after the new floor, an incomplete or
  duplicate set of owners and a signature from another generation.
  Run the data runtime and statement frontier commands above.
- [ ] Pause a freeze after its metadata read. Roll back on another leader.
  Require every prior group to release or consume a fresh close and reject
  the delayed freeze. Repeat with the freeze winning before rollback.
  Verify recovery after loss of a reply, placement change and restart.
- [x] Main passed 137 storage and two compiled owner checks with
  `zig build antfly-data-storage-test history-resolution-routed-test -Dstorage-owner-source-test-filter="compiled timeline owner" -Dstrip=true -j1`.
  Freeze and release preflight share follower decoding and reject a
  changed copy or an invalid predecessor before proposal.
- [ ] Exercise local and remote delivery against fresh leaders. Include
  a copied daughter, a shortened source and an unchanged neighbor.
  Verify preflight, replay and lost replies at each real Raft owner.
- [ ] Deliver successor installs through data Raft. Replay freeze and install
  together on a follower with a native owner and interrupt at each boundary.
  Validate the old route, seal and copy before replacing the drain, route
  and head together. Recheck the native receipt before acknowledging.
- [ ] Drive freeze, decision, installation and atomic publication through
  real leaders. Interrupt each phase and verify a fresh coordinator
  needs no local witness. Block release until this and the gates above pass.

## Release evidence and remaining cases

- December 18, main after `87c7a10cec`. Ran
  `zig build antfly-data-storage-test -Dstrip=true -j1` (137 passed)
  and `zig build antfly-data-runtime-test -Dtest-filter="protocol preflight" -Dstrip=true -j1`
  (6 passed). The split projection restored a right-hand row with a
  left-hand routing boundary. Missing parents, wrong attempts, changed
  receipts and a mismatched copy sequence failed verification. A replica
  advertising only profile 5 blocked admission. No live split was issued.
- December 18, main `87c7a10cec`. Passed 208 tests with zero leaks.
  Run `zig build antfly-statement-apply-test antfly-data-storage-test antfly-api-ranked-cohort-test history-resolution-routed-test -Dstorage-owner-source-test-filter='compiled timeline owner' -Dstrip=true -j1`.
  Covered stale predecessor terms, inherited unapplied controls, combined
  close and freeze replay after reopening, mismatched lineage, missing
  and lagging split acknowledgments, unchanged neighboring ranges and
  replay after a later prepared transaction on the compiled storage owner.
  Still require leader-driven proposals, atomic successor publication and
  a live failover exercise during split. Keep activation disabled.
- December 18, main `33c8a44b07` and `770431d828`. The 70 statement
  apply and cohort checks and 137 data storage checks passed without
  leaks, respectively. The native freeze survives remount. Release
  requires the same plan and copy identity. The split projection requires
  a persisted sequence, an exact destination acknowledgment and a
  matching source receipt. These checks cover local transitions only.
  The metadata leader still needs to order the table-wide transition.
  Run `zig build antfly-statement-apply-test antfly-api-ranked-cohort-test antfly-data-storage-test -Dstrip=true -j1` in `zig`.
- December 18, main `ffa26e8ccb`. The same 70 apply and cohort tests
  passed without leaks. A split destination rejects incomplete bootstrap,
  wrong attempt and wrong final delta sequence before installing the head.
  Cleanup preserves exact replay and rejects a changed copy. Still require
  a replicated source seal and atomic metadata cutover before activation.
- December 18, main `84b6dbdbb9`. Repeated the 70 storage and query
  checks below with the handoff embedded in the checksummed STL4 head.
  Truncation and parent corruption failed closed. Repeated the 8 frontier
  checks after routing direct QuePaxa publication through the range guard.
  The cold-restart case verifies the guard, not a live QuePaxa split.
- December 18, main `e87d4ac809`. All 8 tests passed without leaks in
  `zig build antfly-statement-frontier-test -Dstrip=true -j1`. Reject
  cold activation snapshots with a hole, overlap, stale generation or
  mismatched route membership even when the range digest matches.
- December 18, main `97b675e510`. Before the fix, replaying a split
  with a changed parent index and identical clock succeeded. Afterward
  `zig build antfly-statement-apply-test antfly-api-ranked-cohort-test -Dstrip=true -j1`
  passed 8 storage and 62 query/contract tests without leaks. Check
  exact parent identity on retry and read-only recovery, including
  retained merge after reopen. Online cutover remains blocked until
  the drained source seal, final copied sequence and all installed
  successor receipts are committed under one transition attempt.
- December 18, main `9b210aa75b` (runtime `4531501e02`). Run the
  activated fixture with `-k distributed-120000`,
  `ANTFLY_HOURLY_FORCE_SCAN=1 ANTFLY_HOURLY_RETIREMENT=1 ANTFLY_HOURLY_BATCHES=400 ANTFLY_STATEMENT_PHASES=1`.
  All 922 reads passed, including 54 forced exact scans and 868 reads
  from the other three readers. Up to ten commits completed during
  one scan. All 424 transactions retired with zero pending. Mixed
  throughput 2.58 reads/s, read p99 7266 ms, batch p99 1823 ms,
  max exact scan 13116 ms. The additional scan workload changes
  the latency distribution. Do not compare this directly to an
  accelerated-only run. The earlier primary verification HTTP 504
  did not recur. The cause remains unconfirmed.


- December 18, main after `2405faecf0`. The maintenance path was using
  query-style try-locks during preflight, owner capture, placement
  verification and installation. A single busy round could discard a
  migration attempt or report an absent placement. Maintenance now
  waits within its existing deadline. Frozen queries still never wait
  for these locks. Run `zig build antfly-data-runtime-test -Dtest-filter="protocol preflight" -Dtest-filter="data raft apply defers refresh contention" -Dstrip=true -j1`
  (7 passed). Both rerank tests passed. Five sequential fresh 3+3
  clusters passed the paired election test on this binary. Seconds
  from replicated topology to a proved read were 0.618, 0.596, 1.723,
  1.686 and 1.707. Earlier strict runs took 22.270 and 50.554 s. This
  establishes an improvement in this sample, without proving a unique
  cause of the earlier 90 s miss. The separate scan 504 is open.


- December 18, main after `b57f293cd8`. A 503 TopologyChanged with a
  catalog acknowledgment during admit now enters the existing bounded
  route refresh path. No owner handle exists at that point. Rejections
  without an acknowledgment or after execution do not authorize replay.
  Run `zig build antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test antfly-api-owner-authorization-test -Dstrip=true -j1`.
  All 112 tests passed with zero reported leaks. On a qualification
  build, set `ANTFLY_STATEMENT_PHASES=1` to distinguish failure during
  scan admission, routing and row retrieval without logging key bounds.
  The 120k / 16-shard / 400-rotation run on this binary passed all 910
  reads at 3.02 reads/s, read p99 3000 ms, batch p99 1582 ms. All 424
  transactions retired with none pending. No scan failure recurred.
  One fresh cluster returned 503 through the 90-second activation
  deadline before testing elections. Three subsequent traced clusters
  each passed both elections, including seven refused pins and one
  topology change in total. No query 500 appeared in those logs.
  Two more clusters with strict startup checks activated in 22.270 s
  and 50.554 s, then passed both elections. The test now rejects startup
  HTTP 500s immediately and reports bounded error categories on failure.
  Keep the activation deadline failure open independently of elections.


- December 18, main after `b47ab949ac`. Extended the election scenario
  to replace the metadata leader and require advancement under the
  surviving majority. Three of four paired runs failed with HTTP 500.
  The diagnostic rerun captured an acknowledged 503 ReadUnavailable
  during ranked_pin becoming RetainedReadRestartRequired. Reclassify
  only explicit pre-execution refusals, destroy the failed handle and
  reacquire the entire cohort within the original deadline. Never
  retry ambiguous RPCs, scoring, temporal folding or validation at
  delivery. Five paired runs then passed, including six busy pin
  responses in four traced runs. Startup probes still encountered
  TopologyChanged during admit. This remains a distinct open case.
  The ranked cohort suite passed 62 tests. The retained snapshot and
  owner authorization suites passed 50 tests after correcting the
  filter name to include canonical error handling. Two rerank cleanup
  cases and seven Python workload controls passed.


- December 18, main `b47ab949ac`. The activated main binary passed
  `-k 'tagged or restart_indexed or distributed_fallback'` with
  `ANTFLY_HOURLY_RETIREMENT=1` (4 cases, 347 concurrent reads).
  With the same flags, `ANTFLY_HOURLY_BATCHES=400` and
  `-k distributed-120000`, the first attempt returned HTTP 504 on a
  primary /documents scan verifying a committed-pending seed batch
  after 110k rows. **Open**. The timed rerun passed 943 concurrent
  histogram reads, 400 rotations, 424 retired transactions, zero
  pending. Mixed throughput was 3.32 reads/s, read p99 3013 ms,
  batch p99 1111 ms. No measured primary scan exceeded 250 ms in
  that rerun. This does not resolve the earlier scan failure.


- December 18, main `84eb4db2a4`. The three-store fixture returned HTTP
  400 on the first at-least read after losing the leader. Its physical
  token depended on replica-local identities. With the table timeline
  floor in this change the same fixture passed in 66.70 seconds. Three
  metadata and three data processes elected a replacement, served the
  first batch at or above its floor, advanced the time with another
  batch, and served the new floor from the reopened node. The serial
  ranked cohort suite passed 62 tests and the server passed both
  rerank failure cleanup cases. This tests owner replacement on main.
  It does not establish online split or forked restore safety.


- December 18, main based on `de4482505e` with prepare tracing. Run the
  same 16-shard tagged crash fixture below with
  `ANTFLY_HOURLY_CRASH_DECISION=prepare`. The test confirmed a lost
  connection after the 12th prepare with only 11 commits. Following
  replacement, 57 alternating materialized and exact reads saw the prior
  batch while the vote remained unresolved. Recovery aborted, sealed and
  retired that exact transaction under the real five-minute cutoff. Both
  paths agreed after resolution. The writer did not resubmit. The same
  binary passed both commit and seal crashes with 12 retirements each.

- December 18, main `c749d6b19d` binary and crash fixture. With
  `ANTFLY_HOURLY_RETIREMENT=1` run `-k tagged-960-16` separately with
  `ANTFLY_HOURLY_CRASH_DECISION=commit` and `=seal`. Both runs passed.
  After 11 complete decisions, the test interrupts the 12th after its
  coordinator commit or seal. It kills the local data and metadata
  processes, verifies the exact boundary and lost client connection,
  then starts fresh processes on the same disks. Both runs observed all
  12 retirements without resubmission. Materialized and exact reads saw
  the new tag at the same cut. This covers process replacement on one
  host. Multi-node failover remains open.

- December 18, main `dcaef4a96b` plus the qualification trace. Set
  `ANTFLY_HOURLY_RETIREMENT=1` with the activated fixture. Select
  `-k 'restart_indexed or tagged-960-16 or distributed_fallback'` to
  check 9, 11 and 21 coordinator decisions respectively. All retired.
  Repeat with `-k distributed-120000`, 120 rotations and forced scans.
  All 144 commits (24 seed and 120 writes) matched a final coordinator
  acknowledgment after participant retirement. All 278 reads passed,
  including 17 exact scans overlapping up to nine commits. Read p99 was
  6201 ms and batch p99 1484 ms. Twenty-four unavailable recovery reads
  did not prevent retirement in this run. Six Python controls passed.
  Count only confirmed coordinator events, never proposals or seals.
  Qualification uses disposable single-table processes and correlates
  digests of storage binding and transaction ID. This proves delivery
  through retirement, not eventual physical purge or crash recovery
  between prepare and delivery.

- December 18, main with bounded coordinator observation. Same 120-write
  forced-scan procedure below. All 245 reads passed in 90.052 s (2.72/s,
  read p99 6243 ms and batch p99 1094 ms). Sixteen exact scans overlapped
  up to nine commits. All 343 acquisitions released. The 62 cohort and
  two rerank tests passed. No catalog timeout was sampled, but there were
  186 busy deferrals and 26 unavailable recovery reads. Three other
  unavailable reads included owner installation. This is not evidence of
  recovery convergence. Verify durable retirement after quiescence, with
  fault injection and a fresh coordinator, before releasing.

- Main `94e8bbaf7f` plus repair admission and operation labels, before
  coordinator recapture. Use the activated procedure above with
  `ANTFLY_HOURLY_FORCE_SCAN=1 ANTFLY_HOURLY_BATCHES=120 ANTFLY_STATEMENT_PHASES=1`
  and select `-k distributed-120000`. All 241 reads passed in 84.233 s
  (2.86/s, read p99 6378 ms, batch p99 1142 ms). Fifteen exact scans
  overlapped up to nine commits. All 256 acquisitions released. The log
  sampled 206 busy deferrals, no catalog timeouts and 34 background
  `TimelineRecoveryJob.run` read failures. A busy result keeps the
  scheduled group pending. Do not count it as completed repair.

- December 18, main based on `edfd6d38df` with periodic dispatch and
  recovery admission changes. Activated 120k rows on 16 shards with
  `ANTFLY_HOURLY_BATCHES=400 ANTFLY_STATEMENT_PHASES=1`. All 400 writes
  completed. Four readers verified 1323 responses in 429.851 s (3.08/s)
  with zero failures, read p99 3161 ms and batch p99 1999 ms. The trace
  included setup and final checks. All 1347 acquisitions released, 1339
  executed and 178 shard scans finished. Both failed rerank tests and
  five Python oracle tests passed. No sampled worker capacity failures.
  There were 38 background catalog timeouts and 79 maintenance read
  failures. Investigate these and rising write latency separately.
  This repeat alone cannot explain the original 180 s reader timeout.
  Same binary passed restart (128 reads), tagged batches on four and
  sixteen shards (147 and 44 reads) and forced missing-index fallback
  (50 reads). Serial `antfly-server-db-test` and
  `antfly-api-ranked-cohort-test` passed 92 and 60 cases respectively
  with `-Dstrip=true -j1`, including worker pressure and retirement.

- December 18, main qualification before the control-loop changes.
  The pinned batched lookup build from the work leading to `cab4a9fd10`
  completed 60 rotations and 141 reads on 120k rows with read p99 2204 ms.
  With `ANTFLY_HOURLY_FORCE_SCAN=1` and 60 rotations, reader four forces
  exact execution. All 139 reads passed, including eight exact scans.
  Up to 12 commits finished during one scan. Read p99 was 6478 ms and
  batch p99 1079 ms. All 241 acquisition attempts released their cohort.
  These short runs do not resolve the earlier timeout.
- The same build with `ANTFLY_HOURLY_BATCHES=400` and ordinary route
  selection reset the connection after 129 writes. The data control
  loop reported fatal `ConcurrencyUnavailable` after maintenance
  admission failures. All 348 traced executions released their readers.
  The logs do not identify the particular failed submission. The
  repeat above passed after deferring periodic submissions under saturation,
  skipping retained terminal probes and bounding recovery concurrency.
  Never retry a submitted batch to hide a transport failure.

- December 18, after changing seed verification only. The v0.3.x
  `73852518a5` 120k case passed 20 rotations with 47 reads, p99 3920 ms.
  Main `0108ec1157` passed restart, tagged and fallback (110, 48 and
  52 reads) but reproduced a 180 s reader timeout on the same 120k
  workload. Three readers completed 38 searches and all 20 batches
  completed in 16.7 s. The last observed slow response from reader 3
  was a materialized histogram during batch 13. The outstanding route
  is unknown. Keep this failure distinct from the pre-seed deadline.
  Run `ANTFLY_STATEMENT_PHASES=1 ANTFLY_HOURLY_BATCHES=60` with the
  activated fixture to report unfinished phases on timeout.

- December 18, storage checkpoint `0108ec1157` / `73852518a5`.
  `zig build antfly-statement-apply-test -Dstrip=true -j1` passed
  8/8 on each tree, including divergent parent clocks, a stale local
  receipt, unresolved debt and reopen. This tests storage independently
  of metadata cutover. The v0.3.x activated build passed two rerank
  regressions and the restart, tagged and fallback workloads with
  153, 52 and 58 reads respectively (p99 222, 1783 and 3763 ms).
  The first 120k attempt exceeded the pending seed verification deadline
  at key 114539. The primary value matched. This happened before the
  concurrent workload and cannot explain the earlier reader timeout.
  For pending seeds use bounded primary scans and verify gaps or stale
  values by key within the same 60 s bound. Keep small rotations and
  every histogram, revision and publication check unchanged.

- December 18, main working tree based on `2844775656`, after the
  nonblocking timeline probe correction and single-key write fix.
  Both rerank cases passed. The activated 960-row double restart passed
  (114 reads, p99 197 ms). The 16-shard tagged and exact fallback runs
  passed (48 and 38 reads, p99 2103 and 2096 ms). No mixed hours or
  failed reads in these three cases. This binary predates remote probe
  classification and range successor changes. These short runs do not
  resolve the earlier v0.3.x timeout or qualify production.
- [ ] **Range handoff.** Require one authenticated, fully drained parent
  for splits or both parents for merges. Verify exact destination bounds,
  no old-owner reads after cutover, cold replay, divergent parent clocks,
  interrupted installation and safe retry. Keep topology changes blocked
  until Raft verifies the complete replacement cover and installed owners.

- December 18, after batched idle closes and recovery continuity.
  Main passed 45 tagged reads (p99 3961 ms) and 61 fallback reads
  (p99 1260 ms) on 16 shards. On v0.3.x 193 tagged reads succeeded
  and two returned 503 during a 16440 ms batch. Fallback failed on
  BEGIN with `MissingTimelineBaseline` then `AbortDecisionNotDurable`.
  The owner incorrectly translated an absent nonblocking sample into
  missing durable state. Exercise both outcomes under a held apply lock
  and on an uninitialized owner. Check retained proof contention with
  the original reader and deadline. Both branches passed both rerank
  cases. The first main double restart test failed on the intervening
  single-key write. The public seed response callback reached replicated
  effect validation. Verify byte identity after removing it from the
  wire copy. These failures remain qualification gates.

- December 18, Colony `47c7c486f` passed the disposable PostgreSQL
  importjobs suite, including Drive quota recovery across a manifest
  exclusion warning. Nectar `e5022d9` passed 37 shared source tests and
  TypeScript checking. Production discovery still lists five sources.
  Engineering returned two hits, Slack was unavailable in combined
  search and an explicit keyword-only query returned 503
  `all_sources_failed`. Capability discovery alone cannot explain this.
  All three personal Google sources remain stale without ranked methods.

- December 18, controlled HTTP admission. Run
  `zig build antfly-common-test -Dtest-filter='std http executor' -Dstrip=true -j1`.
  Main passed 21 and v0.3.x passed 20, including bounded unsent mutation
  admission and pooled client cancellation. This isolates transport
  lifecycle. Repeat the cluster workload to qualify worker pressure.

- [ ] After tagged cross-shard rotations, check a previously unseen cut.
  The activated `restart_indexed` fixture writes one new key after the
  first restart, restarts again before querying, presents the earlier
  token and requires exactly one advancing document revision. Both the
  materialized and the exact scan must count the new hour at the same cut.

- December 18, after the OCR merges at main `2844775656` and v0.3.x
  `a5bab620a3`, the first qualification of staged PREPARE and independent
  window alignment passed both rerank cases per branch. Four-shard restart
  and tagged rotations passed on main (102 and 137 reads, p99 323 and
  2856 ms) and v0.3.x (55 and 87 reads, p99 416 and 1037 ms). On 16
  shards main timed out before the first rotation of both tagged and
  fallback cases, in replay and visibility admission. The replay log
  reported 10841 ms including unwind. On v0.3.x tagged completed 25 reads
  at p99 4888 ms, but fallback reported worker exhaustion on a write.
  A fresh fallback run missed activation and another finished 20 rotations
  with two HTTP 503s. These are open failures. Worker contention and idle
  close cadence are separate hypotheses. Repeat both 16-shard cases before
  scaling to 120k rows.

- December 18, after merging OCR recovery on both branches, the focused
  `antfly-data-runtime-test` run passed 8 tests on main and 6 on v0.3.x.
  Use `-Dstrip=true -j1` and filters `protocol preflight`,
  `data raft apply defers refresh contention`, `OCR recovery catalog`,
  plus `data raft ordered history distributed txn coordinator groups`
  on main. The tests cover metadata authority, owner changes during
  vote collection, decoder negotiation and ambiguous BEGIN handling.
  This run precedes moving PREPARE encoding outside the Raft mutex.
  The hourly test now exercises tagged batches over 16 shards as well
  as four. All four Python oracle tests passed on both branches.

- December 18, main `d447e88988` and v0.3.x `ee660e45a1`.
  `zig build antfly-data-storage-test -Dstrip=true -j1` passed 137
  and 128 checks respectively. `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`
  passed 53 and 52. The decision regression places one range close
  below and another above the common vote. While resolution is partial
  no common instant is available. Once both apply, the lower close
  advances atomically and the higher one stays put.
  The v0.3.x qualification binary passed both rerank cleanup cases and
  `restart_indexed-960-4-8` (8 reads, 4 readers, 2.543 s read p99,
  326 ms batch p99). The next fresh cluster failed before a tagged
  rotation. BEGIN reported `TopologyChanged` and abort reported
  `InvalidTimelineDecision`, resulting in HTTP 503. The coordinator
  could use cached diagnostic catalog data across activation while
  the owner checked an authoritative epoch. Retest without this path
  before drawing a causal conclusion. No ambiguous batch was retried.

  Main passed the two rerank cases, 47 reads during 8 restart-case
  rotations (839 ms read p99), and 66 tagged reads during 10 rotations
  (1555 ms read p99). The 16-shard exact fallback failed all 8 reads
  across 20 batches. Admission repeatedly lost one range during capture
  or validation and restarted all 16, sometimes over 60 times in five
  seconds. Require the same test to pass with per-range reacquisition,
  interval alignment and the original five-second admission limit.

- December 18, isolated four-shard qualification before commit-time
  close. Both branches admitted a seed write, with intermittent failures.
  Main passed two of three fresh restart runs with 960 rows, 8 batches,
  4 readers, 10 and 9 successful reads and p99 3581 and 4953 ms. The
  other run returned 409 with an uncertain transaction outcome. No
  batch was resubmitted. A v0.3.x read expired after 94 acquisitions
  without a common visibility interval. Recheck both after publishing
  the decision floor in the resolving apply. Keep sparse ranges,
  uncertainty recovery, replacement and latency open. Tagged reads
  must have strictly ordered, disjoint logical times across batches,
  independent of request completion order.

- December 18, isolated activation checkpoint after `f7c54da535` and
  `cb0d9e5a7a`. Both builds returned a logical read time in the empty
  four-shard restart fixture. This requires resolving the public table
  to its physical ID, authenticating the disposable metadata admin and
  enrolling the fixture store root. Production activation remains off.
  The first seeded write failed on both branches. Main rejected the
  completion probe's route. On v0.3.x the installed fence rejected a
  subsequent batch protocol barrier. Raising the decoder floor before
  drain cleared that rejection, but three further v0.3.x runs failed
  with `ReadUnavailable` in BEGIN or PREPARE. Keep the full workload,
  restart and sustained writer progress gates open.
- Both branches passed eight `antfly-statement-frontier-test` checks
  and 52 `antfly-api-ranked-cohort-test` checks with the local grouped
  acknowledgement and raw fanout guards. A direct remount failed on
  repetition nine at writer admission. After bounding writer admission
  to two seconds in the direct fixture, both compiled owner tests passed
  once plus 25 repeats each. The persisted rejection must still return
  `IntentConflict` twice. Both stripped binaries passed the two native
  rerank failure cases. These results precede the admission resampling
  change.

- December 18, main `429192a140` completed 86 build steps and both
  failed-reranking cases. The isolated Raft restart case failed the
  90-second admission check before seeding. A 200 response lacked
  `statement_read_time`. The fixture supplied a public name while the
  storage catalog used a random physical name. Repeat after resolving
  the exact catalog binding. Include delayed 16-participant recovery,
  stale range removal after activation and cold restore with changed
  bounds. Keep successor handoff and real coordinator replacement open.
- Colony `71d1f46ac` passed focused cloud, organization and worker tests
  and the isolated PostgreSQL import suite after merging named-key
  controls. The draft text-profile migration is now 176. Deployment,
  provider access and source recovery remain unverified.

- December 18, drain-aware decoder checkpoint. Across both branches,
  `antfly-data-storage-test` passed (137 main, 128 v0.3.x), including
  protocol ordering in one Ready, a forwarded BEGIN, snapshot transfer
  and replay after remount. The compiled-owner remount passed once per
  branch after the replay probe change. Keep repeat runs open. Main
  passed 49 ranked cohort checks, including precise profiled time.
  Neither the focused suites nor the qualification build flag alone
  proves a real distributed activation.

- December 18, main passed both single and buffered NDJSON cases in
  `test_native_rerank_budget.py` with the stripped server. The first
  v0.3.x build failed compilation in snapshot admission and transaction
  dispatch. Repeat after fixes. Main also passed four metadata worker
  and six admission checks. These do not establish cluster activation.

- December 18, pre-drain working trees. Both passed 49 cohort, 4
  metadata, 7 apply and 1 recovery tests. Main passed 136 storage and
  1 compiled-owner checks. v0.3.x passed 127 storage, 6 admission and 3
  runtime checks but the compiled-owner remount case returned StorageBusy.
  Repeat the remount case under refresh contention, including replay
  after later rows. Qualify both drain snapshot and forwarded BEGIN tests.
- December 18, read-only Nectar verification. Cloud listed four indexed
  configurations and two active Slack connections. grepaf discovered five
  sources. Only Engineering declared default text retrieval. Personal
  Drive, Gmail and Calendar were stale. A delegated Slack-only query
  returned HTTP 503. A combined query returned two hits, an OK outcome
  for Engineering and unavailable for Slack. No provider failure category
  was returned. Treat the cause as unresolved. Management declarations
  omit worker-provisioned personal indexes. Check the authorized catalog
  after a successful import before diagnosing missing indexes.
- Colony e01fa009a passed focused local Slack, private publication and
  permission tests. Optional Slack capability failures can degrade to
  keyword retrieval. Authentication, permission and context failures
  remain terminal. Recheck live search and revocation after rollout.

- December 18, before the initial-discovery change, v0.3.x passed
  6 admission, 4 metadata, 7 apply, 1 recovery, 127 storage, 1 compiled
  owner and 49 cohort checks. Main also passed 49 cohort checks. After
  the signer change main passed 4 metadata, 7 apply and 1 recovery
  checks. Rerun admission and runtime after fixing a shadowed test
  variable and an edit during compilation.
- December 18, both branches passed four metadata worker, six admission
  and four metadata store checks. Main passed four runtime checks and
  v0.3.x three. A real metadata voter and simulated signed owner rejected
  a stale generation, recovered a lost reply and avoided reinstallation
  on retry in `antfly-statement-frontier-worker-test`. Repeat with real
  data hosts, leader changes and a mixed-version peer before release.

- December 18, reproduced the buffered NDJSON leak on both pre-change
  local binaries. With one retained slot, a successful ordered first line
  followed by a reranker failure left a generation binding on disk.
  The single-line control passed on each. Require both cases to pass
  after rebuilding, including admission and resume at the next revision.
- December 18, main working tree before remote installation. Passed
  4 metadata, 7 apply, 1 recovery, 136 storage and 1 provisioned-owner
  checks. The latter exercised remount and rejected obsolete apply.
  The new two-range test initially requested proposal-only delivery and
  correctly observed incomplete propagation. Check durable completion
  at write level and preserve the distinction in the production API.

- December 18, integrated candidate awaiting qualification. Verify that
  an unbound two-range transaction takes the ordered path and that a
  forwarded abort after a lost BEGIN preserves its coordinator. Reject
  a changed activation cut on a lost reply, including across metadata
  snapshot installation. Run `zig build antfly-statement-admission-test
  antfly-statement-frontier-test antfly-api-ranked-cohort-test
  antfly-statement-apply-test statement-recovery-test -Dstrip=true -j1`.
  Exercise single and buffered multiline failed reranks with
  `test_native_rerank_budget.py`. Local tests alone cannot qualify
  remote activation, replacement or #2164.

- December 18, activation work in progress. Main `4c1d7f1e27` passed
  the compiled owner, 47 cohort checks and four focused runtime checks.
  The corresponding v0.3.x runtime needed a branch-specific owner fix.
  The subsequent v0.3.x working tree passed four metadata and 47 cohort
  checks, including lost follower acknowledgement after cleanup. Repeat
  after the route epoch, retry and deadline changes. Rerun apply and
  storage on fixed sources after a test name collision and an edit during
  compilation. Neither result counts as qualification.
- Activation requires a full prepare, install, metadata CAS and first
  ordinary write on a real cluster. Repeat across remote leadership
  change and compaction. Verify missing-BEGIN abort delivery, automatic
  recovery and ordered reclamation before enabling either decoder.

- December 18, leader readback and retirement. The storage suites passed
  127 checks on v0.3.x and 136 on main before the conflict receipt changes.
  The participant readback fixture exercises authenticated request binding,
  missing votes, changed votes, invalid rosters, sealed outcomes and
  follower retirement. The v0.3.x run exposed a missing resolution index
  before the first acknowledgment. The corrected reader accepts an empty
  set and rejects orphaned entries. Both branches passed 47 focused
  cohort checks. The compiled owner on v0.3.x also passed conflict replay
  and baseline receipt recovery after a fixed-source rebuild. An earlier
  run during ABI edits returned InvalidArgument. Still require replicated
  installation, automatic recovery after lost retirement receipts,
  compacted-prefix verification and live qualification.
- December 18, phase-two delivery. From `zig/`, run
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all`.
  Both branches passed 4 + 42 checks on the initial COMMIT and ABORT
  envelope change. The two-owner fixture rejected missing and reordered
  votes, replayed decisions at unequal Raft positions, and reconstructed
  delivery from the stored outcome. Repeated all 46 checks per branch
  after adding abort-before-BEGIN, late BEGIN rejection and completion
  recovery across follower cleanup. Main initially returned a producer
  identity error for a delayed BEGIN. Persisting the ordinary producer
  on the synthesized terminal record restored the expected decision
  conflict. Still require authenticated live proposals, topology repair,
  automatic leader recovery and the activated #2164 run on both branches.

- From `zig/`, run `zig build antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="compiled timeline owner" -Dstrip=true -j1`.
  A close-only mount without a control worker returned StorageBusy on
  transition to PREPARE. With the normal worker enabled both branches
  replayed BEGIN and PREPARE twice through the compiled ABI, remounted
  at receipt 5 and retained assignment 13 with close 11. No private
  payload appeared as a projected row.
- Colony da17ab9ec. An older running retry failed the PostgreSQL
  acquisition regression before the fairness fix. All 25 scheduling and
  recovery cases passed twice after it. Six Slack search tests passed
  including bounded capability discovery, cancellation and permission
  errors. Nectar e5d3dd4 passed all 51 hosted tests including per-source
  throttling. These are local checks. Live provider checks remain open.

- 576658e2c2 / f2199742fc passed the 53 checks below after binding the
  outcome to the local ordinal. Recovery rejects a different coordinator,
  roster, omitted route or wrong follower before resolution and on retry.
  A later confirmation cannot silently advance the wrong follower.
- With the existing main `zig/zig-out/bin/grepaf` as `GREPAF_TEST_BINARY`,
  `go test -run '^TestGrepafDistributedPublishedRead$' .` in
  `go/pkg/sources` passed with local HTTP fixtures, including revocation
  during retrieval. This does not exercise a live provider.

- 75d75c5596 / da7ac33e7c tested private BEGIN and PREPARE replay, roster mismatch, corrupt participant
  payload, duplicate receipt, restart and abort finalization. From `zig/`
  run `zig build antfly-api-ranked-cohort-test antfly-statement-apply-test statement-recovery-test -Dstrip=true -j1`.
  Both branches passed 53 checks without skips or leaks. This exercises
  native owners and command encoding. Live proposal routing, durable
  decision dispatch and split projection remain activation gates.
- b76e3acf2f / 52a8c61b26 passed all 46 ranked cohort checks per branch.

- Ranked fences and durable roster ordinals. From `zig/`, run
  `zig build antfly-api-retained-snapshot-test opaque-read-session-abi-integration-test -Dstrip=true -j1`.
  Main passed 41 retained and 7 compiled cases. v0.3.x passed 44 and 7.
  No cases skipped or leaked. The protocol remains disabled.

- Metadata queue retirement e6c8defcbf / 7f09c76d7d passed all 49 checks
  per branch including legacy replay, an unchanged table predecessor
  and the disabled protocol across ordinary metadata rounds.
- At 2f371d7f19 / 42e4443a7b two embedded owners at independent Raft positions use the native
  replicated intent pipeline. Before the fence change, v0.3.x returned
  Backpressured for a stamped reservation without evaluating its interval.
  With the change, the ranked cohort suite on both branches checks the
  old sum of 38 across outstanding prepares, no admissible mixed cut
  after the first commit, and two rows summing to 26 at logical time 40
  after recovering the coordinator decision. The earlier ordinary scan
  stays blocked. Run `zig build antfly-api-ranked-cohort-test -Dstrip=true
  -j1`. These tests call native owners directly. Network dispatch,
  activation, replacement during recovery and #2164 remain open.

- Removed the unused metadata candidate queue on both branches. Test
  explicit legacy replay and stability of the table predecessor across
  service rounds with `zig build antfly-statement-frontier-worker-test
  antfly-api-ranked-cohort-test -Dstrip=true -j1`. This does not certify
  the activated write path or eliminate the legacy read fallback.

- Starting at main `0eada8d679` and v0.3.x `2451924531`, routed row
  admission passed the preflight and contention filters below (four
  main and three v0.3.x executions). Independent range capture passed
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` on both
  branches (47 executions each). No skips or reported leaks. Each
  acquisition begins with zero fences held. Losing the second owner
  releases both readers. Legacy owners retain their overlap checks.
  The runtime tests compile the write path with activation disabled.
  They cannot qualify activated writes or cold-owner recovery.

- The four-case hourly rerun with the same command below passed on
  main `0eada8d679`. All 395 concurrent reads succeeded (5.40/s, read
  p99 4371 ms, batch p99 520 ms). One stale-index scan took 11344 ms.
  v0.3.x `2451924531` passed the three smaller cases. One of 466
  requests in the 120k case timed out after 254 busy captures, with 253
  fence conflicts, one pin conflict and zero writer offers (8.22/s,
  read p99 3789 ms, batch p99 393 ms). The one-retry handoff cannot
  help a ticket that never receives an offer. Do not mark this qualified
  on a subsequent clean sample alone. Neither run activated timelines.

- On top of main `3df2670e5f` and v0.3.x `4b2b0f6808`,
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` passed
  47 executions per branch with no reported leaks. The deterministic
  case offers two overlapping writer windows during a failed acquisition,
  withdraws one, allows a single fresh attempt and then rotates the head.
  A late withdrawal cannot consume the successor’s window. Cancellation
  leaves no writer registered. No query deadline or visibility rule changed.

- With the native decision and idle admission changes on top of
  `042cf83bbd` and `25cbc7f54a`, run
  `zig build antfly-data-storage-test antfly-api-ranked-cohort-test antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="compiled timeline owner" -Dstrip=true -j1`.
  Main passed 183 and v0.3.x passed 174 executions, with no reported
  leaks. This covers commit, abort, conflicting retry, reopen, the
  installed proposal permit and suppression of an idle close behind
  outstanding log entries. The protocol preflight and refresh contention
  filters below passed four and three executions respectively. A cold
  owner currently waits for a foreground mount. Qualify independent
  progress after eviction before enabling the maintenance worker.

- Main `042cf83bbd` and v0.3.x `25cbc7f54a` passed all five HTTP
  lifecycle and rerank regressions per branch. From `zig/` build
  `zig build antfly -Dstrip=true -j1`, set `ANTFLY_BIN` to the absolute
  path to `zig-out/bin/antfly`, then run
  `python -m pytest -q e2e/antfly/test_native_retention_lifecycle.py e2e/antfly/test_native_rerank_budget.py`
  in the e2e environment. This includes a failed rerank followed by a
  fresh request at the same capacity limit.
- Run `ANTFLY_HOURLY_BATCHES=400 python -m pytest -q -s e2e/antfly/test_hourly_statement.py -k 'distributed-120000 or tagged or restart_indexed or distributed_fallback'`
  with the same binaries. Main passed all four cases. Under the 120k-row
  workload with 16 shards and four readers, 363 reads completed without
  errors in 67.684 s (5.36/s, read p99 3639 ms, batch p99 330 ms).
  The tagged case checked cross-shard versions separately. The previous
  main sample had read p99 1763 ms. Other compilations ran concurrently,
  so repeat under controlled load before attributing this difference.
  These runs exercise the existing serving path. Neither qualifies the
  disabled logical timeline. On v0.3.x restart, tagged and fallback
  passed. The 120k case failed with one HTTP 504 in 564 attempts (561
  materialized and two exact successes, 7.97/s, read p99 2494 ms and
  batch p99 561 ms). The first reader exhausted 5000 ms at batch 15.
  Of 173 busy attempts, 171 failed acquiring fences and two pinning.
  Four offers and 2933 queued polls do not establish that any offered
  window reached a fresh attempt. No mixed result or HTTP 503 appeared.

- Starting from main `707abde60c` and v0.3.x `3d3c4d16d9`, verified
  installation admission, the ordered projection and replica remount
  using `zig build antfly-data-storage-test antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="compiled timeline owner" -Dstrip=true -j1`
  in `zig/`. Main passed 137 test executions and v0.3.x passed 128,
  including repeated filtered cases, with zero reported leaks. The
  local secondary used a distinct physical root. This does not exercise
  a live coordinator driving a production transition. The accompanying
  `zig build antfly-data-runtime-test -Dtest-filter="protocol preflight" -Dtest-filter="data raft apply defers refresh contention" -Dstrip=true -j1`
  passed four main and three v0.3.x executions without reported leaks.

- Starting from main `ebf37d1bd8` and v0.3.x `b4866b92b3`, the new
  namespace cleanup and membership tests passed in a run of 232 and
  219 executions respectively with no reported leaks. Run
  `zig build antfly-data-storage-test antfly-api-native-query-repository-test -Dstrip=true -j1`
  from `zig/`. A failed first page leaves a locked namespace charged,
  releases the other namespace at quota one and rejects late publication.
  This does not prove reclamation after the busy lease expires.
  The reducer tests covered both proposal orders and retained entries.
  Production installation remains disabled.
- Colony `f584c7e35` passed mocked Slack live search, permission,
  federation and failure metrics tests. From `go/pkg/colony/organizations`
  run `GOWORK=off go test -p 1 -count=1 -run '^TestSlack(Search|Live|Rejected|Citation|Federation|Private|Failure)' .`.
  These tests do not exercise a real Slack grant.

- Open. December 17 read-only check with the Cloud CLI and grepaf.
  Engineering was authoritative. Its ranked results reported
  `unretained` with no freshness. Personal Drive and Gmail remained
  partial and Calendar failed. All three were stale in discovery.
  The live Slack account was connected but its ranked outcome was
  unavailable. Require a successful outcome for each provider separately.
  Two hits in a partial combined response do not qualify Slack.
- Verified locally at Colony `0e13361c5`. Two PostgreSQL runs passed 46
  top-level test executions. After 100 failed deliveries, the same tick
  still persisted 100 queue entries. A waiting exclusive delivery made newer
  direct jobs yield. At Colony `fee31f4f3` two runs passed 50 top-level
  executions. With 400 blocked candidates, the healthy 401st job was
  skipped twice before the fix and delivered on tick two after rotation.
  With a disposable PostgreSQL database in `POSTGRES_TEST_URL`, run
  `go test -count=2 -run TestScheduleTick ./pkg/colony/importjobs`
  from Colony's Go module. Production fairness remains open.
- Verified locally before activation. The protocol and owner transition
  cases passed five executions on main and four on v0.3.x, with no leaks
  reported. Check peer decoder changes, descriptor contention and retry
  before mutation with `zig build antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="owner descriptor changes close" antfly-data-runtime-test -Dtest-filter="protocol preflight" -Dtest-filter="data raft apply defers refresh contention" -Dstrip=true -j1`.
  The bounds run repeated the 180 and 171 executions below.
- The subsequent `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`
  run passed 45 executions per branch. It distinguishes transaction debt
  from replay and mutation contention, rotates readers on conflict and
  rejects a changed placement during route preparation. This does not
  establish sustained progress in the four-reader workload.
- Main `79e056d81b9` and v0.3.x `6cdaee99aa6` passed all five HTTP
  retention and rerank cases per branch. Build with
  `zig build antfly -Dstrip=true -j1` and point `ANTFLY_BIN` at the
  result. Run pytest on `test_native_retention_lifecycle.py` and
  `test_native_rerank_budget.py` in `zig/e2e/antfly`.
- **Failed qualification on the same binaries, before activation.**
  From that directory run `ANTFLY_HOURLY_BATCHES=400 python -m pytest -q -s test_hourly_statement.py -k 'distributed-120000 or tagged or restart_indexed or distributed_fallback'`.
  Restart, tagged batch and exact fallback passed on both. With 120k rows,
  16 shards and four readers, main completed 456 reads at 6.47/s with
  read and batch p99 of 1763 and 339 ms. On v0.3.x, 483 materialized
  and 11 exact reads passed. Seven of 501 attempts timed out (HTTP 504),
  with read and batch p99 of 5026 and 3256 ms. Four timed out near
  batch 185 (6132 ms), three near batch 339 (6874 ms). One admission
  reported 1153 fence conflicts. Two exhausted their budget in the queue
  without an attempt. No mixed successful result was observed. Other work
  ran on this host. These measurements cannot isolate a branch regression.
  Require sustained progress through those stalls without relaxing the
  deadline or dropping the transaction visibility check.

- Verified. Reopen a projected suffix and reject the wrong term or body.
  Require the staged native head and recovered route to agree on the
  mounted domain, group, lineage and receipt interval. Reject missing
  evidence and a stale snapshot cursor. The snapshot fixture and real
  database head tests are separate. A full live transfer remains open.
  From `zig/`, main passed 180 and v0.3.x passed 171 executions with
  no skips or reported leaks using
  `zig build antfly-api-ranked-cohort-test antfly-data-storage-test antfly-storage-owner-source-test -Dstorage-owner-source-test-filter="compiled timeline owner" -Dstrip=true -j1`.
  Both Go Sources modules passed the published read, distributed grepaf
  and Calendar grant revocation regressions.
- Open. Wire ordered installation to a fully negotiated source of
  placement authority. Conditional writes and transforms must have
  durable outcome projection before activation. Test interrupted
  native replay and delivery after permanent rejection.

- Verified. Exercise one leader admission check for ordered rows and idle
  closes. Reject an absent current-term barrier, a remount and an
  incompatible dependency lineage. Decode the route independently of
  the row and reject earlier positions, foreign groups and corruption.
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` passed
  43 executions per branch with no reported leaks.
- Verified. Restore the group control from a native-format snapshot with
  a fixture primary. Reject an earlier watermark, wrong group and
  conflicting installation. Fold a write, delete and idle close through
  the raw projection and require one split delta boundary at the row.
  `zig build antfly-data-storage-test -Dstrip=true -j1` passed 136
  main and 127 v0.3.x executions, zero reported leaks.
- Open. Exercise native transfer and suffix replay with a real replacement
  owner. Verify raw split deltas and native receipts agree across a crash
  between them and reject a conflicting committed entry after reopen.

- Verified. In the native cohort regression, install a matching logical cut on
  another physical replica. Reject swapped bounds and roots. Require
  placement rebind before the successor can sign. Reject the stale digest.
  Both branches passed the ranked cohort and metadata targets with
  `-Dstrip=true -j1`. This exercises installation and acknowledgment
  directly. Live leader transfer remains a separate gate.

- Verified. On both branches, open a compiled owner, reject a swapped domain,
  replay an ordered baseline and row twice, reject a different group,
  close the range, reopen and verify exact time and receipt. Reject mixed
  row and protocol-barrier envelopes before legacy dispatch.
  Both branches passed 44 executions with
  `zig build antfly-storage-owner-source-test antfly-api-ranked-cohort-test -Dstorage-owner-source-test-filter="compiled timeline owner" -Dstrip=true -j1`.
  Running the resulting storage-owner-source-tests executable with
  `--suite-filter "compiled timeline owner"` 100 times per branch
  produced 200 passes and zero reported leaks. Foreign lineage retries
  must return IncompatibleTimeline, including on duplicate positions.
  Regenerate with `python3 tools/generate_engine_errors.py` from zig
  when adding engine failures. A stale name table lost the rejection
  reason at the private callback boundary on both branches.
- Open. Verify live search through the same authorized service catalog as
  discovery. A combined production probe returned two shared Drive
  hits with unretained consistency and no freshness data. Slack was
  connected but unavailable. Require successful live results, private
  Google readiness and a second-principal revocation test before rollout.
- Verified. Derive primary history from the latest installed row time, the
  durable close and the earliest unresolved vote. Cold two-owner tests
  require [1, 3) and [1, 6) before resolution and reject the mixed cut.
  Verify conservative STL1 and STL2 upgrade with checksums. Both branches
  passed 51 focused executions, including timeline, recovery and cohort
  tests. This proof alone does not activate clocked serving.

- Verified. Mount two independent database roots under one store signing key.
  Reject swapped owners, sign only the durable baseline and reproduce
  the ACK on retry. Both branches passed 46 focused tests each.
- Verified. Repeat the unchanged #2164 serving-path suite with phase diagnostics.
  At 81096926cc and 662b8fd5a6 respectively, main and v0.3.x each
  passed the five HTTP retention cases plus tagged, fallback, restart
  and 120k-row distributed hourly tests. Four readers and 400 batches
  over 16 shards yielded 388 and 466 validated searches with zero errors.
  Read p99 was 903 and 2857 ms, batch p99 was 201 and 212 ms. These
  binaries predate the base merges and compiled timeline integration.
- Open. Investigate the three 6.16–6.44 second pinned fallback scans on
  v0.3.x. Repeat on merged candidates under controlled load. One clean
  run cannot exclude the intermittent timeouts below.
- Open. Repeat the unchanged 400-batch hourly workload after admission
  changes. Serving build feeb1b7545 passed with 464 reads. Main
  6ac0baeba0 had 376 materialized reads and one HTTP 504 on admission
  after 5,006 ms with two busy captures and 3,202 queue polls. Keep
  this separate from mixed-version failures and activated-path tests.
  A temporary parallel queue experiment on 3939af772f and 5755290cc5
  passed main after an initial seed timeout. On v0.3.x it produced 544
  materialized reads, 31 pinned scans and one HTTP 504 at 900 busy
  captures with zero queue polls. Discarded the queue change. Keep the
  five-second deadline. Record the owner and phase of failed captures
  before attributing remaining stalls to contention or transaction debt.

- Verified. Replay prepare and activation on both branches. Restore a pending
  intent on another metadata owner, reject stale signers, malformed
  coverage, incomplete receipts and a changed baseline. Rebind only by
  predecessor and preserve the original epoch. Never activate on a probe.
  The focused suites passed 151 test executions on main and 129 on
  v0.3.x. These exercise metadata apply with test signing keys. Live
  proposal dispatch and automatic owner installation remain gated.
- Verified. Recheck rerank cleanup on both stripped servers after the first-page
  fencing change. Run both native retention HTTP modules together. A
  capacity rejection before reservation must leave no marker, and a late
  publisher must fail before charging either linked or chunk inventory.
  Both pre-fix servers leaked a marker on the first rejected admission.
  Both rebuilt servers passed all five HTTP cases, including three
  consecutive rejections and resumption of the original cursor.

- Open. Admit a fresh coordinator solely from durable owner progress. Keep
  timeline advertisement off until replicated prepare, owner drain,
  activation CAS, all writer paths, idle closes, split and restore pass
  together. A successful legacy hourly run cannot close this gate.
- Verified. Exercise routed source groups with two changed owners, projected
  evidence and both significant terms and a hidden sum input. Require
  the original version throughout and zero leaked readers on both branches.
- Verified. Release both native leaf reservations on a fully drained union and
  count. Preserve both on a delivered cursor through subsequent writes.
  Both previous binaries retained both slots after a two-hit RRF
  union with limit ten and no continuation. Reproduce with
  `test_native_retention_lifecycle.py -k composed_cursor`. Both stripped
  servers passed after per-leaf ownership transfer. The same runs passed
  87 Zig cases on main and 69 on v0.3.x before the activation edits.
- Open. Before release, repeat #2164 on the activated writer path during
  coordinator replacement and qualify authorization revocation with two
  identities. Then verify the five live sources and native diagnostics.


[Issue #2172](https://github.com/antflydb/antfly/issues/2172) governs
both #2166 and #2167. Visibility selects row versions and atomic batch
membership. Coverage establishes which of those versions a reader can
answer for. Freshness measures the distance from committed writes.
A coverage gap never changes visibility.

Follow the [commit and replay design](statement-visibility.md). It
supersedes proposals to replicate an archive of observed cuts.

**Storage checkpoint.** On the merged bases for #2166 and #2167,
`zig build antfly-statement-apply-test statement-metadata-test antfly-api-ranked-cohort-test statement-admission-test -Dstrip=true -j1`
passed 102 test executions on main and 83 on v0.3.x including overlapping
suites, with zero skips or reported leaks. This covers catalog admission,
restore rejection and pre-vote aborts. Live timeline activation and
sustained qualification remain open.

**Recovery checkpoint.** Run
`zig build antfly-statement-apply-test statement-recovery-test antfly-api-ranked-cohort-test statement-admission-test -Dstrip=true -j1`.
Main passed 64 executions and v0.3.x passed 63, with zero skips or
reported leaks. The tests cover independent document and logical clocks, stale or absent
lineage, idle leader admission, mismatched recovery evidence and refusal
of version-only resolution. The Raft sender, elected recovery adapter and
qualification of the gated background close scheduler still block activation.

- Verified. **Equal-revision admission.** Hold text and namespace-vector readers
  across an idle close. New readers must observe the later close while the
  original proof stays unchanged. At identical vote and replay positions
  a resolved abort may restore coverage. A committed row change must
  never certify the earlier reader. Validate both branches with
  `statement-admission-test` and `antfly-api-ranked-cohort-test`.
  Together with `antfly-statement-apply-test` and `statement-recovery-test`,
  68 executions passed on main and 67 on v0.3.x without skips or leaks.
  The cold coordinator regression exposed a missing transaction ID in
  the v0.3.x legacy prepare guard. Both branches now reject unclocked
  prepare under the durable activation head before staging any intents.
- Open. **Snapshot authority.** Reject an activated table from a different
  incarnation on cold install. Under the install lock reject missing or
  changed activation on a surviving ID. Prove cold install, upgrade and
  drop/recreation through the Raft snapshot API on each branch.
  A real snapshot install, attempted rollback, cold reopen and retry at
  the same rejected log position passed. The test seeds an active owner
  record directly. Proving drop and recreation through live activation
  remains outstanding.
- Open. **Ordered transport.** Reject stale ranges, unsupported formats,
  malformed clocks and wrong physical owners without moving the receipt.
  Exercise both linked and embedded dispatch after leader replacement.

- Open. **Commit ordering.** Fast writes and distributed decisions share
  a visibility timeline. Prove delayed resolution, clock rollback,
  stale proposals, restore and splits cannot reopen a closed instant.
- Open. **Owner progress.** Close idle ranges without reads. Show zero
  ordinary query metadata writes and cold recovery without proof history.
- Open. **Readable history.** Intersect exact pins and proven intervals.
  Reject holes. Preserve a common readable instant during replacement.
- Open. **Cold acquisition.** After dropping coordinator state, prove the
  same atomic cut from durable participant evidence with asymmetric
  lag. Repeat after owner replacement and unresolved decisions. Abort
  on changed ownership before admission or lose the whole statement.
  Never compare unrelated local sequence numbers.
- Open. **Coverage.** Each operator uses a complete reader, an exact scan
  of pinned rows, or a bounded delta with removals and supersessions.
  Compare text corpus statistics, vector candidates, temporal buckets
  and scalar predicates with an exact oracle during replacement.
- Open. **Revision identity.** Round-trip opaque read and write floors
  across coordinators without retaining resources. Reject different
  database lineages and expired snapshots. Recheck authorization on
  every reuse and release every pin on remote failure.

- Open. **Native execution.** All ranked shapes use a single compatible
  primary, schema and index cut through scoring, reduction, highlighting
  and hydration. No apply lease survives acquisition. Include scoped,
  hybrid, replacement, Lite, LSM and Lake.
- Open. **Aggregation-only (#2164, #2165).** Reuse the native statement
  for exact totals, scans, materialized temporal partials and reduction.
  Require exact UTC hourly keys and counts, not just conserved mass.
  Run `zig/e2e/antfly/test_hourly_statement.py` with four readers,
  alternating 24/120-row writes, one and four shards and the bounded
  120k-row 16-shard day. No mixed batches, spurious 503s or bounded
  query rejections. Preserve #2165 backfill readiness and replacement
  coverage. Test both orders of mixed supported and unsupported fields.
- Open. **Distributed frontier.** Exact fenced primary vectors survive
  query-shape changes and lag. No mixed transfers, stale owner reuse,
  partial pins or query-count eviction. Exercise remote transport.
- Open. **Delivery.** Cancellation, deadline, revocation and user isolation
  hold through final delivery. Minimum revision and retained snapshots
  expose accurate independent freshness.
- Open. **Sustained qualification.** Concurrent writes, deletes, replacement
  and slow reads converge with zero mixed results or spurious 503s.
  Measure retention, reclamation, compaction, throughput and p99.
- Open. **Product integration.** One public search request per modern
  Sources query. Verify Colony policy, JobsAF recovery, grepaf and
  Nectar across Engineering, private Drive, Calendar, Gmail and Slack
  with positive and negative controls.


The checklist above is authoritative for both branches. A release
requires all gates on the same candidate, including the complete hourly
suite, competing transaction recovery, and browser checks for two
employees. Repeat the v0.3.x Cypher catalog retirement case under load
and investigate any recurrence of `RaftApplyWriterUnavailable`.

## December 17 qualification of the serving path

- [x] After forced rerank rejection, admit a different revision without
  waiting for expiration. The one-slot regression and both rejected-sort
  cases passed on both stripped servers. Metadata install rejected a
  surviving table's timeline rollback and accepted the valid retry.
- [x] Run #2164 with four readers and 400 concurrent batch rotations
  against 120,000 rows across 16 shards. The four-case selection also
  includes tagged atomic batches, indexed restart and exact fallback.
  Both servers passed all four cases with no mixed histograms or
  spurious 503s. Commands below run from each Zig root.

| Server source before base merge | Reads | Reads/s | Read p99 | Batch p99 |
| --- | ---: | ---: | ---: | ---: |
| main 189d22954b | 392 | 7.16 | 1496 ms | 244 ms |
| v0.3.x 893d76fe5d | 466 | 8.96 | 2299 ms | 218 ms |

```sh
zig build statement-metadata-test antfly -Dstrip=true -j1
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_HOURLY_BATCHES=400 \
  uv run --project e2e/antfly --frozen python -m pytest -q -s \
  e2e/antfly/test_hourly_statement.py \
  -k 'distributed-120000 or tagged or restart_indexed or distributed_fallback'
```

The release run included a 6655 ms exact scan during stale temporal
coverage. This sample cannot establish a latency regression or explain
the earlier timeout. Binaries preceded the OCR merges. The release
worktree already included the new fixture at test time. Repeat on final
merged candidates with active timelines, leader replacement and matched
read-only controls. Keep the production gate open.

## Commit-time visibility checkpoint

- [x] Reject disjoint windows at equal physical targets before reducing
  a sum. Reject an empty window on either side, mixed legacy evidence
  and invalid lineage after an empty window. Reacquire after the idle
  close. Both branches passed the 38 cohort tests.
- [x] A migrated owner declines a peer without window negotiation.
  A minimum from an earlier cohort waits for its requested revision
  and cannot hide a lineage mismatch. The combined
  `zig build antfly-api-ranked-cohort-test statement-admission-test antfly-api-owner-authorization-test -Dstrip=true -j1`
  passed 52 on main and 51 on v0.3.x with zero skips or leaks.
- [x] **Hybrid coverage during replay.** After merging bases
  `8331c255f0` and `05c5e8e558`, the combined suite above passed 53 on
  main and 52 on v0.3.x. Adding four Lite and LSM multi-list cases to
  `zig build statement-admission-test -Dstrip=true -j1` gave 18 and 17
  passes. With revision 1 pinned and revision 2 committed, the exclusive
  distance gate must remove the second list's vote before reduction.
  The expected sum changes from 12 to 5 with and without text.
- [x] **Cohort cutover checks.** With the required lineage supplied by
  the caller, reject all-legacy, unanimously wrong and mixed owner
  replies before legacy admission. Release every pin. The corrected
  `zig build statement-metadata-test antfly-api-ranked-cohort-test statement-admission-test -Dstrip=true -j1`
  ran 92 test executions on main and 74 on v0.3.x, including runner
  overlap. Both passed without skips or leaks. This checkpoint preceded
  compact lookup and recovery hardening.
- [ ] **Transaction recovery.** Reopen after partial prepare and after
  commit before notification. Prove the exact roster and instant reach
  phase two. Reject lost or mismatched evidence and concurrent conflicting
  decisions. Retire metadata only after durable acknowledgments.
- [ ] **Table activation evidence.** Preserve legacy encodings and epochs.
  Persist a validated table lineage through metadata recovery and compact
  routing. Reject proof omission, unanimous wrong lineage, mixed owners
  and tokens from earlier histories. Verify release of pins and fences.
- [ ] **Direct admission.** Require a closed instant on the selected
  primary for direct text, vector and hybrid execution. Exercise a
  pending assignment, an older eligible pin and cancellation at a floor.
- [ ] Prevent a complete route from silently reverting to legacy after
  migration. Bind activation to durable topology and test replacement
  of every owner with a peer lacking interval support.

- [x] **Ordinary ordered apply.** Exercise the actual ordered batch
  entry point on a migrated root. Require gaps in log positions,
  a regressing proposal clock, an increment replayed exactly once,
  an overtaken idle close, rejection of damaged receipts and recovery
  after closing and reopening storage. The original v0.3.x regression
  reported `InvalidTimelinePosition` after the receipt advanced alone.
  With the ordered apply change on bases `700e3f59fe` and `66f0c590cd`,
  `zig build statement-admission-test -Dstrip=true -j1` passed 13 on
  main and 12 on v0.3.x without skips or leaks. This tests storage
  recovery on a seeded baseline. It does not exercise Raft election.
- [ ] **Live activation.** Negotiate the command version and common
  dependency field across voters. Exercise idle leader rotation,
  replicated decision delivery and restoration with an unresolved
  participant. Reject unsupported writer paths before proposal. Prove
  no query-driven metadata writes on a new coordinator.

- [x] Ordered single-range row changes and deletes persist their logical
  assignment with the receipt. A write below a close leaves both unchanged.
  An older read retains its row after update and delete. Verified with
  `zig build statement-admission-test -Dstrip=true -j1` on main
  `edd1fa52ff` (10 passed) and v0.3.x `ed2935be4b` (9 passed).
- [x] Cold selection from two supplied owner windows succeeds without
  a history cache or replay budget. Reject owner replacement, mismatched
  lineage, unapplied closes and disjoint intervals. Negotiate the RPC
  field. Only unmigrated owners may omit it for legacy peers. `zig build antfly-api-ranked-cohort-test
  statement-admission-test -Dstrip=true -j1` passed 47 tests on main and
  46 on v0.3.x, zero skips or leaks. Includes native assignment recovery,
  idempotent replay, cross-incarnation rejection and a pending close.
- [x] The local aggregation-only path selects the same logical instant
  twice from two drained native stores without a history cache. Range
  receipts end at 4 and 71. The common time is tick 7. Both runs release
  their fences before returning. The ranked cohort target passed 38 tests
  per branch, including this case. This exercises offline baseline and
  close records, without a live Raft rollout.
- [x] Follow ordered updates on one owner and idle closes on another.
  Advance both after pinning tick 12. The sum stays 17, then a fresh
  cohort at tick 21 returns 38. Each reduction returns one match and
  zero hits. The local two-owner test ran in
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` on
  both branches with 38 passes each, no skips or leaks.
- [x] At main `aad5c5de94` all 18 selected HTTP cases passed, including
  distributed minimum revisions. The 120,000-row case ran 60 writes and
  28 reads with p99 of 296 ms and 3,015 ms respectively. The 11 selected
  Lake, retention and finalization cases passed on both merge builds.
- [x] After merging #2171 and #2175, exercise authorization before
  projection on logical rows and virtual pages, single-revision primary
  and derived fields, and remote owner acknowledgement. On the merged
  bases `99da63758e` and `41a5187011` with these test filters,
  `zig build antfly-api-ranked-cohort-test statement-admission-test antfly-api-owner-authorization-test -Dstrip=true -j1`
  passed 52 tests on main and 51 on v0.3.x without skips or leaks.
  Revocation during delivery and cross-user reuse remain separate gates.
- [ ] Explain the intermittent release timeout under concurrent load.
  On v0.3.x `18bfe75df9` the 120,000-row, 16-shard case completed all
  writes. One reader took 125.943 s and another exceeded 180 s. The
  suite passed 17 of 18. Swap activity was high after the run. Causation
  is unproven. A standalone repeat with the same binary, timeout and
  mixed-bin oracle passed. Four readers completed 49 queries across 60
  writes in 10.159 s (read/batch p99 2,225/350 ms). This project's Zig
  runner was idle during that repeat. Other work shared the host.
  No query triggered the 15 s sampling threshold on the repeat.
  Reproduce from `zig/` with `ANTFLY_HOURLY_BATCHES=60 python -m pytest -s
  'e2e/antfly/test_hourly_statement.py::test_hourly_statement_versions[distributed-120000-16-20]'`.
- [ ] Enable only after every Raft writer, including topology and recovery,
  negotiates the new lineage. Prove idle closes advance with no queries,
  then restart owners mid-decision and repeat the hourly workload.
  Legacy workload results cannot qualify the new protocol.
- [x] Release an unsuccessful standalone rerank page before a different revision
  needs the same retained slot. On both branches a forced reranker 500
  produced a 503 and left one binding. With capacity one the next query
  returned 422. The strict reproduction requires the second request to
  succeed without waiting for expiry. It then checks that a third revision
  cannot displace the delivered token and the token still resumes.
  From `zig/` run `uv run --project e2e/antfly pytest -q e2e/antfly/test_native_rerank_budget.py`.
  The original builds failed on the second request. The new regression
  limits both caches to one, checks three consecutive quota denials,
  and resumes the issued cursor. It and both rejected-sort tests passed.
- [ ] **Remaining retention cases.**
  The ordinary statement reader and the durable cursor slot have separate
  lifetimes. Release the provisional physical generation only after
  excluding delayed publication, active readers and aliases. Retain any
  cursor with uncertain delivery through expiry. Cancel after reservation
  but before linking and admit a new first page immediately. A competing
  chunk upload must remain charged. Exercise each composed leaf through
  response encoding, plus cancellation before dispatch and during handoff.

## Connector qualification

At Antfly d01bb9f36a, 12 federation CLI tests passed. With a service
profile, doctor and ranked search use the same authorized catalog.
The old binary failed both new doctor cases by probing another database.
The rebuilt binary reported five authorized sources, all three stale
personal sources and exit status 2. A live connection only confirms
discovery. The combined request returned two shared hits and a separate
unavailable Slack outcome.

Colony c76cf3c61 passed the focused Cloud, organizations and importjobs
suites. The Slack stage and redaction checks passed twice. Observe
`colony_slack_search_failures_total` by stage and class after deployment.
A recovered capability failure increments the counter too. Compare with
the fallback counter before attributing an unavailable result to it.

Colony `939e7aa2b` passed the local PostgreSQL scheduling, renewal,
permission and ranked-route tests and the Slack provider tests. The
scheduler checks the active employee and connection before the page
limit and again after locking. Auto mode uses keyword retrieval for
502/503/504 from capability discovery after confirming the delegated
actor. Authentication, throttling and search errors still fail.
The counter `colony_slack_search_capability_fallbacks_total` records this
case without user or provider content. The live cause remains unconfirmed.

Antfly `789c840911` and `8c9c0a13e8` passed
`zig build antfly-api-ranked-cohort-test antfly-api-native-query-repository-test -Dstrip=true -j1`
with 137 and 133 test executions respectively. These cover the pinned
grouped projection and a cancellation before the first reservation.
The subsequent baseline and independent floor suites passed 54 and 36
executions. Verify the named decoder tests in the metadata worker suite.


**Read-only production check, December 17.** Nectar reports all four
Google source configurations reconciled. The most recent Engineering run
succeeded but the status endpoint reports unknown consistency. Gmail and
personal Drive ended partial, Calendar failed, and none of the three
reports search readiness. Both Slack connections are active. These are
control-plane observations only. Require successful per-user retrieval
and revocation checks on the qualified release before closing this gate.

Colony `441b74e3c` with Antfly `9dca2cb321` passed the Sources package,
Slack provider tests, 16 PostgreSQL permission tests and 47 dashboard
job-status tests. Missing catalog entries remain due and recover after
convergence. Overlong citations reject a complete Slack page and increment
a bounded counter. Neither regression identifies the cause of the live
failures. Recheck provider outcomes and publication state after rollout.

## Sorted cursor windows

A shard can return fewer hits than its corpus total on the final cursor
page. Only the native sorter can attest that it exhausted the eligible
input. An interrupted scan or a post-selection drop cannot supply that
proof. A merger still rejects insufficient windows without evidence.
The proof stays internal and is independent of cursor lifetime.

## Verification ledger for #2172

### December 17, commit timeline and read-only admission

The distributed query path no longer samples placements at completion
or queues frontier proposals. Existing proof lookup and overlapping
primary fences remain available. The archive experiment was withdrawn.
The storage timeline module implements lower-bound selection and
intersection of sparse coverage under applied closes and unresolved
votes. It has no authority to issue or persist a close. Live admission
still uses the legacy acquisition path until the replicated write and
version retention gates above pass.

On each branch, the following command passed 39 checks across query
contracts, cohort admission and legacy recovery with no skips or leaks.

```sh
cd zig
zig build antfly-api-ranked-cohort-test antfly-statement-frontier-test -Dstrip=true -j1
```

The independent storage oracle also passed on both branches using
`zig build antfly-statement-timeline-test -Dstrip=true -j1`. It checks
4,096 sparse history combinations at five floors against exhaustive
intersection, plus invalid coverage, clock exhaustion and reserved votes.
These are tests of the selection rules. Live failover remains unqualified.

On both branches `zig build antfly-statement-apply-test -Dstrip=true -j1`
passed a DocStore rollback/reopen test and a TxnManager intent test.
They cover lower-bound rejection, a delayed commit after a close, abort,
owner mismatch, a missing oldest vote, and rejection of unstamped
mutation or resolution. At main `56db561cef` and release `5a52167`,
`zig build docstore-test -Dstrip=true -j1` passed 201 and 125 tests
respectively. The point probe test distinguishes an immutable root
retain during intent capture from copied bytes (zero). The original
release transaction module reproduced the old counter mismatch.
Both focused suites subsequently verified lost-response recovery
across reopen, including conflicting and unstamped terminal retries.
The ordered storage primitive remains opt-in.
The two-store test on both drafts validates the exact BEGIN roster,
rejects missing, foreign, duplicate and reordered votes, reopens after
one commit and refuses the mixed cut. It recovers the durable decision
at tick 6 and reads both new documents at tick 9 after follower apply.
This exercises primary roots with synthetic log positions. Replicated
negotiation, all-writer coverage, authenticated delivery and a live
multi-owner restart remain activation blockers.

Both full DocStore suites passed after ordered ACK and GC integration
(202 main, 126 release, zero skips and leaks). The cold coordinator test
rejects premature ACKs, preserves the decision through skipped cleanup
and the exact retention cutoff, retires it after both ACKs, and advances
the close again. Still require authenticated remote ACK evidence and
fault injection during collection. A read-only Cloud recheck found two
active Slack connections, searchable Engineering and three paused
personal jobs. Gmail and Drive lack a publication. Calendar's permission
lease expired. These production services have not run this candidate.

Lake frontier tests passed 42 embedded and 142 API cases on each draft
at main `eaf737f62c` and release `3da2bac652`. A fresh published receipt
may follow a compatible publication before lease acquisition. A cursor
or a bound scope may not. Repeat the failing HTTP workload before
attributing the intermittent 503 to this race.

The previous two-shard 422 reproduced with a text-postings collector
and a short resumed window. Main `2bd49811fa` and release `37110c3cc5`
passed one- and two-shard forward, backward and empty cursor pages after
restart. With `ANTFLY_E2E_COMPOSED_CONCURRENT_WRITES=1` the local
retention, composed Lake and distributed finalization selection passed
11/11 on main and 10/11 on release. The release published Lake receipt
barrier returned a storage 503 with no change to the Lake-specific
unavailable counters. Both Lake cases passed in isolation on rerun.
Keep the Lake gate open until repeated combined runs pass. The standalone
reranker regression and remaining retention cases are tracked above.

### December 17, statement retention and source scope

- [x] At 08863841da and 9b3ebf3eb5 the Lake regression requires complete
  batch prefixes throughout ingestion, then exact convergence and the
  original retained cursor after restart. The initial two runs recorded
  240 complete observations. Distributed finalization changes, deletes
  and inserts matching documents after acquisition. Three repetitions
  each on one and two shards passed on both branches (12 cases).
- [x] Both Sources module suites passed with a short Gmail deadline,
  provider cooldown, repeated pagination token and wrong-account cases.
  These tests use fixtures and do not establish live renewal.

- [x] Before the fix, a fully indexed three-row sort returned HTTP 422
  on v0.3.x. The statement cell had lost its typed-column directory.
  At ea84daef3a and 8f4bb17dc6, readers share physical metadata and
  compute eligibility under their own frozen masks. The serial command
  `zig build antfly-storage-db-text-query-test antfly -Dstrip=true -j1`
  passed 54 embedded tests per branch. The native retention, concurrent
  local Lake and distributed finalization selection passed 9/9 each.
  Whole-batch observations were 115 on main and 113 on v0.3.x with
  zero binding conflicts. The release rerun followed cleanup of stale
  compiler archives after the fixture rejected low disk headroom.
- [x] At 069a538173 and a5bbc15b2a the text query suite passed 56/56
  per branch without leaks or skips. It covers sparse present and missing
  membership, writer destruction before first use, late accounting,
  budget rejection and recovery. This second run exercised embedded
  tests only. Repeat server qualification on the final candidate.
- [ ] A separate failure after implicit first-page capture can retain
  capacity until expiry. Prove cancellation and pre-delivery abandonment
  with capacity one, late remote publication and a live sibling alias.
  Preserve caller-owned continuations and any possibly delivered token.
- [ ] Recover an older compatible searchable cut after a newer primary
  aggregation supersedes the durable head. Require a cold coordinator,
  exact participant identity, independent transaction evidence and a
  verified decoder floor. A matching ordinal alone proves nothing.

### December 17, concurrent histograms and revocation

- [x] At 892261fba8 and ef205c859b the distributed 120,000-row case
  in `zig/e2e/antfly/test_hourly_statement.py` ran 400 concurrent
  batches with four readers and 16 shards per branch. No mixed batches,
  hourly mismatches or 503s in 860 reads. Both passed the tagged,
  restart_indexed, distributed_fallback and 120,000-row bounded_scan
  cases and the one- and three-owner distributed minimum revision tests.

  | Branch | Reads | Seconds | Reads/s | Read p99 ms | Batch p99 ms |
  |---|---:|---:|---:|---:|---:|
  | main | 383 | 50.260 | 7.62 | 1291 | 175 |
  | v0.3.x | 477 | 48.447 | 9.85 | 2199 | 206 |

- [ ] Three v0.3.x exact fallback reads took 6.03–6.67 seconds. Determine
  the source of the tail under replacement and compare to baseline.
  These runs do not qualify sustained replay or real owner failover.
- [x] At 6428482bc2 and 7302e894e3 the serial command
  `zig build antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test -Dstrip=true -j1 --summary all`
  passed 85/85 and 110/110 steps. No skips or leaks. The synthetic
  unreachable-owner test apportions 512 ms across 128 remote closes.
  Each cleanup pass releases local resources first and gives every
  remaining remote handle a close attempt even after cancellation.
- [ ] Measure writer progress after lost closes on real remotes. The
  allocation is per pass. It excludes transport and scheduling overhead
  and allows a minimum 1 ms attempt after exhaustion. Owner expiry and
  final borrower release still determine actual reclamation.
- [x] Colony 39892bd1b reproduced two cases where the latest successful
  generation remained searchable and renewable after a managed account
  reconnect or a Gmail label change. Activation, discovery and renewal
  now check the same Workspace authority. All 484 top-level import
  tests passed with disposable PostgreSQL. The 177 gated SSO subtests
  passed separately after migrations. Both server binaries passed
  staging retry. Nectar a67df0b passed 34 shared source tests, including
  removal of Slack hits, timestamps and generated answers while keeping
  the authorized indexed result after grant loss.
- [x] After personal consent, production discovery listed the delegated
  Slack source. A live query returned ten hits without partial results
  and a no-match control returned zero. A combined request completed
  for both providers with one Engineering match.
- [ ] Another query returned Slack HTTP 503, also reproduced as partial
  results alongside Engineering. Colony 9a2c4aa2a adds bounded rejection
  counters with no provider payload. Local Slack validation tests passed.
  Production cause remains unknown. Engineering is still unretained.
  Verify all three paused personal sources after recovery and check
  isolation with a second employee before closing the product gate.

### December 17, publication and permission recovery

- [x] Serial server builds succeeded on main (152/152 steps) and
  v0.3.x (175/175). Run from each Zig root with
  `zig build antfly-api-ranked-cohort-test antfly-statement-frontier-test antfly-statement-frontier-worker-test antfly-api-retained-snapshot-test antfly -Dstrip=true -j1 --summary all`.
  No reported skips or leaks. The retained-owner test reproduced a
  disconnect during search that surfaced as encoder cancellation.
  Check lease validity both before encoding and before returning bytes.
- [x] Colony ran 483 top-level import tests with disposable PostgreSQL,
  grepaf and a local standalone runtime. All 177 gated SSO cases passed
  separately on the migrated fixture. Reconnect and membership loss
  immediately before activation produced no catalog writes. The staging
  test exposed an empty artifact_view on main. The SDK now requests
  descriptive fields and read_index explicitly. Both local binaries
  passed the injected second-batch failure with four batches, two
  downloads, two staged writes and no extension calls.
- [x] Both branches passed the ranked cohort target with an asymmetric
  three-owner handoff and an injected placement transport loss. A lost
  attestation discards the historical proof. A replacement reader must
  match the original fenced revision, identity, domain and bounds.
  **Superseded queue design.** Optional publication samples ran only after the last mandatory
  validation, before releasing readers. A late RPC cannot contend with
  scoring on the same lease. Per-table sampling shares a 64-table
  admission limit per second. The queue retains at most 16 candidates,
  2 MiB each and 4 MiB total, with no retained reader references.
- [x] Both single-voter metadata worker tests rejected inactive and
  replaced incarnations. After explicit activation, a missing route
  advanced the log without certifying a head. A registered store,
  enrolled root and serving replica produced the expected durable digest
  through a normal service round. This fixture supplies the candidate
  using synthetic sequence data. It exercises metadata application only.
- [ ] Prove the full path with real remote owners and a new coordinator.
  Require a safe decoder floor across cold restart and learner admission,
  progress when only followers receive reads, safe authority transfer
  while an old voter remains enrolled, and recovery when a primary-only
  aggregation advances ahead of text coverage. A fresh cluster cannot
  activate the protocol by reading. Uncertified cuts still need exact
  alignment. Bound aggregate cleanup time for unreachable owners.
- [x] Sources tests at db684867a1 and 4bfd663166 checked a live,
  paginated Gmail label selection before renewing retained messages and
  attachments. Missing parents fail closed. An upstream failure remains
  retryable. Verification fetches IDs without downloading message bodies.
- [ ] Production read-only check on December 17 returned one Engineering
  match for roadmap with no partial results and unretained consistency.
  Personal jobs remained paused. Calendar's permission lease expired.
  Drive and Gmail had partial imports. The completed Gmail attempt
  wrote 900 of 6,302 rows and needs a new sync. An active Slack
  installation lacked the employee's live grant. Require explicit consent,
  verified personal results and cross-user denial before closing this gate.

### December 17, native admission and recovery

- [x] Separate logical mutation exclusion from physical compaction.
  Storage pins native rows and index versions under short logical fences.
  File images exclude both kinds of work. Acquire physical before logical
  when blocking. A statement borrowed for an image may only try the
  reverse acquisition. A cleanup worker must obtain mutation admission
  before changing records, otherwise its ledger entry remains pending.
- [x] One 400-batch run per branch on 120,000 rows, 16 shards and
  four readers passed with the original five-second admission bound.
  Main completed 378 reads in 50.580 s (read/batch p99 1011/182 ms).
  Release completed 438 in 47.852 s (2221/197 ms). Neither observed
  a wrong histogram, 503 or 504. A stale-index scan took 5993 ms
  on release. Admission and total query latency are separate budgets.
- [x] Four-shard tagged batch and restart-indexed HTTP tests passed on
  both branches. The focused ranked cohort and statement admission
  targets passed 41 tests on main and 40 on release, with no skips or
  leaks. This includes local-first pin disposal, cancelled nested fold
  copying, physical maintenance overlap and cleanup promotion.
- [ ] Repeat during live owner replacement. The standalone
  table queue offers one waiting reader a bounded opportunity before
  prepare. It supplies no proof of visibility. A prior run with this
  queue alone timed out after 35 offers. Sampled contention included
  replay mutations, physical work and unresolved decisions. Keep checks for
  replay mutations and unresolved decisions mandatory even if affinity or scheduling changes.
- [x] Colony final-audit retries passed isolated PostgreSQL recovery
  and revocation checks. Nectar kept reconnect controls after catalog
  failure and passed 48 hosted tests and type checking. These local
  checks leave production consent and two-employee verification open.

### December 17, split coverage and contention

- [x] A donor kept a physical row at 02:00 after its lower bound moved
  to x. The owner-pair regression on main returned three rows instead
  of two. The scan now uses the original bounded transaction if either
  exterior identity interval contains a mapping. Only 01:00 and 03:00
  remain. The range changes in `2374f80f0c` / `59e02abd17` passed
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` in the
  working trees with the pending scheduling and histogram changes
  (32 tests each, no skips or leaks). This proves the narrowed-owner
  fixture. Simultaneous transfer and compaction still need coverage.
- [ ] Qualify scheduling independently. Instrumented main exhausted
  admission with 939–1,025 attempts and no projection retries in each
  of eight timeouts. Scheduling readers in order alone still produced
  three 504s at 400 batches. A bounded pre-prepare handoff produced
  359 correct reads at 600 batches, but five whole-table scans took
  8–12 seconds. A later 400-batch run with per-owner reduction failed
  with two 503s and two 504s. These later runs overlapped unrelated
  compiler activity. They establish failures, not a latency baseline.

### December 17, sustained #2164 admission

- [x] At `517ec1d6bd` / `82e191c893`, each branch passed all 18
  selected HTTP cases (hourly statements and distributed minimum
  revisions). A second 400-batch run completed 375 reads on main
  and 442 on release, read p99 1336 and 2183 ms. Across both repetitions
  and branches there were 1,633 checked reads with no HTTP failures
  or histogram discrepancies. This local standalone exercise does
  not establish remote coordinator or owner replacement safety.
- [ ] For quiet-host release qualification, from `zig/`, point `ANTFLY_BIN` at the freshly built server and run
  `ANTFLY_HOURLY_BATCHES=400 python -m pytest -s e2e/antfly/test_hourly_statement.py -k distributed-120000`
  with no compiler running. Require all four readers to make progress,
  zero 503s or 504s, exact counts and hourly buckets, and identical
  post-write cuts for accelerated and forced exact execution. Keep the
  original five-second admission budget. Repeat the tagged distribution
  case separately to detect mixed versions hidden by balanced rotations.
- Baseline on `dfaf843bac` / `7b6f4e9e73`, 16 groups and 120,000 rows.
  Main completed 227 materialized reads with five 504s in 49.293 s
  (4.71 attempts/s, read p99 5005 ms, batch p99 172 ms). Release
  completed 306 materialized and three exact reads with three 504s
  in 49.921 s (6.25 attempts/s, read p99 5016 ms, batch p99 205 ms).
  No wrong histograms or 503s were observed. The 20-batch control
  passing on both branches did not qualify sustained admission.

### December 17, owner execution and recovery

- [x] `4b9611fca9` / `4458070d49` passed four frontier, 30 ranked
  and three selected compiled owner cases per branch. The metadata
  transaction supplies each previous revision, sequence domain and
  document identity with the predecessor digest. A duplicate cut,
  a rewind, or equal revision with different identity produces no
  candidate. One changed owner cannot compensate for another owner's
  reset. Committed apply still verifies placement and predecessor.
  This suppresses redundant proposals after a head exists. Concurrent
  issuers of the same initial cut still need a shared admission policy.
- [x] Before that issuance change, `dfaf843bac` / `7b6f4e9e73` built
  with `zig build antfly -Dstrip=true -j1` (86 and 84 steps).
  Both passed seven cases in `python3 scripts/ci/check_source_native.py
  --no-build` and complete, changed and failed catalog pagination
  with their branch-specific CLI. Main also passed the grepaf
  distributed published-read test.
- [x] The same two binaries passed all 18 selected HTTP cases with
  `1fd3ea1f32` / `a93095417e` as test inputs. Four shards and 8,192
  rows now exercise creation, drop and recreation. Each stable domain
  compares its materialized hourly result against exact scans with
  both field orders and identical observed revisions. Under 20 writes
  and four readers the 120,000-row 16-shard case completed 19 reads
  on main and 10 on v0.3.x with zero mixed bins or spurious 503s.
  Read p99 was 1,727 and 3,689 ms respectively. The small samples and
  concurrent compilation make these correctness runs unsuitable for
  release latency comparisons. Repeat on a quiet host.


- [x] `655201cdc7` / `91780d66a7` passed 30 tests per branch in
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`. A fresh
  coordinator with no witness cache reads the first coordinator’s
  serialized candidate via a fixture lookup. It serves exactly
  `[103, 206, 305]` at targets `[105, 207, 309]`. Advancing any one
  reader disqualifies that cut. When reacquisition loses authority,
  the statement fails as a whole and releases all pins and fences.
  This exercises the handoff contract. A live owner issuing the record
  through consensus and replacing a replica remains a release gate.

- [x] `d800bcc392` / `6af2b71fa3` passed 29 tests per branch in
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`. The
  hosted and provisioned full-route checks classify the worker input
  after removing coordinator-only projections. Dense search with and
  without a scalar select accepts contiguous ranges and rejects gaps,
  overlaps and premature open ends before any shard capture.

- [x] `09f773b3ef` / `5d5c079e90` passed four cases per branch in
  `zig build antfly-statement-frontier-test -Dstrip=true -j1` and
  three per branch in `zig build antfly-storage-owner-test
  '-Dstorage-owner-test-filter=selected owner readiness compiled'
  -Dstrip=true -j1`. Raft advances its log before the application queue
  drains. Admission for the managed metadata store now checks both the
  log and the durable application checkpoint. A queued publication or
  missing prefix fences membership growth. Successful apply, snapshot
  installation and cold open recover the decoder requirement. Pure
  removals and joint exit still go through normal Raft policy.
  With the projected dense change above, `zig build antfly-raft-restore-test
  -Dstrip=true -j1` passed 48 cases on main and 36 on v0.3.x.
- [ ] This blocks additions after activation, including compatible ones.
  Keep automatic issuance off. Require a proven decoder for prospective
  members, custom builders and externally supplied apply queues before
  enabling it. Test same-ID process replacement before startup and on
  the transport session. A prior status probe cannot certify a later
  process. Exercise the full replacement sequence in a mixed cluster.
- [x] `dfaf843bac` / `7b6f4e9e73` passed
  `zig build antfly-system-catalog-host-test -Dstrip=true -j1`
  and the selected compiled storage owner suite on both branches.
  The original catalog host target matched no named tests. The restore
  root now runs the default owner, restart and custom builder fixtures.
  The builder binds its own guard at startup. A preinstalled queue
  cannot borrow a checkpoint from an inactive builder. Without an
  admission hook a managed host rejects new frontier commands.
- [x] Both direct frontier suites passed four tests with the real
  queued metadata apply worker. With log index 1 already restored,
  a proposed learner is fenced while the application checkpoint is 0.
  After draining the queue the checkpoint reaches 1 and the durable
  decoder requirement still fences that learner. A failed observation
  stays closed until the next successful read. A checkpoint from a
  different metadata group cannot advance this guard.
- [x] Colony `8a72339a1` passed 49 focused tests (299 with subtests)
  against disposable PostgreSQL 18. Transient SQL lookup failures retry
  within the same run. Revocation before retry prevents provider I/O.
  Nectar `c4b900a` passed 45 hosted tests, TypeScript and Biome error
  checks. A negative eligibility observation suppresses the affected
  Slack workspace even if a concurrent catalog result is older.
  These regressions do not establish the cause of any live pause.

- [x] Main `b4858c39b8` and release `9ad43ab17b` passed 29 cases
  each in `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`.
  Two owners returned private afterimages for global winner selection.
  Only projected fields and the scalar result reached the client.
  Hosted and provisioned cases checked revocation before handoff,
  response cleanup and exact aggregate totals with a paged result.
- [x] Main `cb909bfba2` and release `ac1db14030` passed four
  direct frontier tests and two selected compiled owner tests each.
  `statementProtocol` returns activation, identity and checkpoint from
  one read transaction. An empty application store requires an absent
  checkpoint, install receipt and all registered projections. A populated
  store without identity is unidentified. Retirement and replacement
  preserve the decoder requirement at checkpoint 2. The initial test
  checked for 2 before installing the replacement and correctly saw 1.
  The regression now checks both positions.

- [x] Main `3da10a5142` and release `cd43a91a06` each passed 52 tests
  with zero skips or reported leaks in
  `zig build antfly-storage-db-text-query-test -Dstrip=true -j1`.
  The second numeric bucket exceeds the significant-term candidate
  budget after the first finishes. A cancellation sweep then interrupts
  successive checkpoints before a successful two-bucket reduction.
- [x] The same command passed 53 tests per branch on `fb86400a24` and
  `79634319f3`, with no skips or reported leaks. The additional sweep
  injects allocation failures at successive points of numeric histogram,
  simple and composite terms, numeric range and geohash grid reductions.
  Each fixture has two parent buckets with nested terms. The release
  parser now propagates memory exhaustion separately from malformed JSON.
- [x] Both rebuilt servers passed 17 HTTP cases in 399 s on main
  and 501 s on release, before the later metadata observation and select
  changes. In `zig`, run `pytest -q -s e2e/antfly/test_hourly_statement.py
  e2e/antfly/test_aggregations.py -k "hourly_statement or distributed_minimum_revisions"`
  with `ANTFLY_BIN` set to the built server. Four readers, 16 shards,
  120,000 rows and 20 write batches produced 14 and 11 reads respectively
  with exact hourly bins and no mixed versions or 503s. The small samples
  do not establish tail latency under sustained load.
- [x] Debug runtime allocator comparison using the storage test
  `published text query pins one document generation under continuous replay`
  with `ANTFLY_BENCH_STATEMENT=1 ANTFLY_STATEMENT_WRITES_PER_SECOND=200
  ANTFLY_STATEMENT_BUCKETS=1 ANTFLY_STATEMENT_RUNTIME_ALLOCATOR=1`.
  Columns show locked baseline → native in QPS and p99 microseconds.
  Each pair ran a fixed query count, so mixed runs completed different
  numbers of writes. All native runs had zero mismatches and no leaks.
  Recheck the main LSM read-only slowdown and large baseline variation
  on an isolated host before drawing performance conclusions.

  | Branch and store | Read QPS | Read p99 | Mixed QPS | Mixed p99 | Mixed mismatches |
  |---|---:|---:|---:|---:|---:|
  | Main LSM | 18028 → 16319 | 71 → 79 | 5690 → 8743 | 799 → 491 | 1143 → 0 |
  | Main Lite | 16715 → 16395 | 92 → 84 | 3366 → 5619 | 538 → 343 | 885 → 0 |
  | Release LSM | 6372 → 16347 | 266 → 79 | 2370 → 9385 | 1137 → 527 | 1534 → 0 |
  | Release Lite | 6145 → 15742 | 213 → 83 | 2178 → 8257 | 1330 → 761 | 1429 → 0 |

- [x] Colony `0a590b7cb` and `21f444a29` passed 48 Go tests
  (294 including subtests) against disposable PostgreSQL 18 and 66
  dashboard tests. Missing legacy scheduled deliveries reuse the
  unattempted run. Slack eligibility is per grant.
- [x] Cloud CLI `6719a86` passed both CLI and SDK suites. Its read-only
  `antfly-cloud sources schedules --json` confirmed all three personal
  jobs were paused after partial or failed runs. Automatic pause on
  incomplete acquisition is consistent with the evidence. The API does
  not attribute the pause. Scheduler logs showed 89 successful ticks
  in 90 minutes. Recovery of missing deliveries does not apply to these
  completed runs. The managed source returned a hit with unretained
  consistency. Slack had an installation and no discoverable delegated
  grant. No production state was changed.
- [ ] Before enabling distributed issuance, prove decoder admission for
  same-ID replacement, fresh learner and promotion after compaction.
  An empty application store cannot attest the binary on a future session.
- [x] Both branch-matched command-line clients passed complete, changed
  and failed catalog traversal. Use `GREPAF_TEST_BINARY` with main's
  `grepaf` and `ANTFLY_GREP_TEST_BINARY` with release's `antfly-grep`.
  Using main's binary with the old fixture produced a 403 because the
  fixture configured only the old token variable. Main also passed
  `TestGrepafDistributedPublishedRead`.
- [x] Colony `00a782f9c` passed both Go advisory checks and 223 dashboard
  tests. Both API paths derive the reconnect action from the stored
  binding. The UI preserves disconnect and blocks a direct reconnect
  link when identity review is required.
- [x] After integrating main `603c8a2671` and release `fcc509d49b`,
  a server build found missing compiled storage methods that the 29
  direct cohort tests did not cover. Main `43e91b4fb8` and release
  `f7f370322f` passed both selected cases in
  `zig build antfly-storage-owner-test -Dstrip=true -j1
  "-Dstorage-owner-test-filter=selected owner readiness compiled"`.
  A complete ordered two-range preflight survived arena teardown.
  Partial and reversed routes, an absent head, an expired lookup and
  incompatible query controls exercised the failure paths.
- [x] Main `31034933de` and release `bb4dba76a7` passed 38 and 36
  tests respectively in `zig build antfly-metadata-relational-topology-test
  -Dstrip=true -j1`. A forced metadata projection failure must retain
  current Raft diagnostics and discard a poisoned cached incarnation
  before decoder admission.
- [x] Both rebuilt servers passed the seven native Sources cases in
  `python3 scripts/ci/check_source_native.py --no-build` with the
  matching CLI, including migration, streaming, PDF, transcript and
  restart coverage. These fixtures do not verify live provider grants.
- [x] Main `4b9fc4f69c` and release `e176b23ac8` each passed the
  29 ranked cases again with a 64 MiB workspace for scalar selection.
  Hybrid tests used primary and vector-store embeddings, two owners,
  pagination, a full-domain sum, forced budget failure and revocation.
  The direct test initially failed on full-keyspace databases routed as
  half-ranges. It passes after persisting the matching boundaries on
  each owner and retains the route checks on every read.
- [x] Main `2b50c4d9ae` and release `b7da5926e6` each passed all
  three selected compiled storage tests. A registered node and enrolled
  store applied two version-zero placement requests, advanced both
  fences to one and stored a [105, 207] head. The test compares exact
  bytes before and after closing and reopening the owner and checks
  the predecessor digest used by the next CAS.
- [ ] Repeat through actual Raft publication and coordinator process
  replacement. Standalone apply tests only the compiled store boundary.
- [x] Main `08da4bdb6f` and release `5b2d09e0c9` passed four cases
  each in `zig build antfly-statement-frontier-test -Dstrip=true -j1`.
  Metadata append rejects a forwarded publication, a mixed membership
  and publication batch in either order, and conflicts with unapplied
  entries inherited from an earlier term. Release now propagates the
  proposal origin. Once the log entry applies the pending-entry guard
  no longer covers it. The durable membership check below is separate.
- [ ] Check decoder capability at the final Raft admission boundary for
  new voters, learners and promotions, including unapplied frontier
  commands and forwarded proposals. Check same-ID receiver replacement
  separately. Preserve removals and joint exit without requiring a
  response from a departing node. Keep activation gated until proven.
- [x] Colony `1934b2d6a` passed 23 local connector tests with disposable
  PostgreSQL. Nectar `5aa6df3` passed 42 hosted/private tests and type
  checking. A conflict with the immutable Slack account binding blocks
  reconnect for that account only. It does not decide search visibility.
  The live test skipped for lack of delegated authorization.
- [x] `ea98a2f908` / `bc79a0214a` check activity before projection,
  before and after loading deferred columns, and while streaming. In
  the 65-row regression cancellation after 64 releases left exactly one
  loader call and zero header starts. An expired deadline took priority
  over a malformed projection.
- [x] `859141a7f9` / `cfbb8fd015` prepare the route, table definition,
  transition generation and current predecessor in one metadata read.
  Capture and apply share ordered coverage checks. Missing or reversed
  ranges and a foreign incarnation fail admission. A stale placement
  invalidates the predecessor without discarding surviving histories.
  Two nested routing sessions now reach the original metadata owner for
  preparation and recovery. Both preserve an absent capability.
- [x] `1c04ac54cb` / `e7aa5c1c83` passed 28 cases per branch in
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`. A frozen
  cut requires equality with the correlated quorum. After capture,
  subsequent commits can advance the quorum and completion cursor.
  Rewound history and changed terms fail validation.
- [x] Cloud SDK and CLI source, profile and connection tests passed at
  `0772493`. Colony passed 22 provider and permission cases against a
  disposable database, including native grepaf over Docs and Slides
  fixtures. The separate live Slack test skipped without a delegated
  account. Nectar `12b2eb8` passed 40 hosted and private-data cases.
- [x] `ef62fb70a5` / `000a5bc2c4` passed all three metadata frontier
  tests per branch. An expired routing budget rejects both preparation
  and recovery. Both paths check the same budget during route traversal.
- [x] Earlier standalone builds passed all 15 cases per branch with
  `pytest -q -s e2e/antfly/test_hourly_statement.py` in `zig`. The
  120,000-row test used 16 shards, four readers and 20 write batches.
  Main completed 12 reads with read p99 2148 ms and batch p99 219 ms.
  Release completed 10 reads with read p99 3327 ms and batch p99 253 ms.
  The histogram and batch-version checks passed without a 503. Compilation
  ran concurrently. These small samples qualify correctness for that
  workload only. Repeat on the final candidate with isolated load before
  drawing latency conclusions.
- [ ] Verify a real owner issues the candidate through replicated apply
  after admission. Exercise cold recovery, a lost proposal, a competing
  placement change and a same-voter election without relying on the
  coordinator cache. The prepare and recovery hooks alone cannot
  establish that background publication is operating.


- [x] Both standalone servers passed the one- and three-shard cases of
  `pytest e2e/antfly/test_aggregations.py -k distributed_minimum_revisions`
  with nested significant terms. Both branches used the same revision
  for the foreground and two differently filtered backgrounds. These
  binaries predate the allocation and decoder hardening below.
- [x] Both branches passed all three `antfly-statement-frontier-test`
  cases with `-Dstrip=true -j1`. The first committed frontier command
  records decoder support in the existing metadata incarnation even
  when the candidate loses admission. The v5 extension reserves both
  schema fields and requires a final capability byte. Release readers
  reject nonzero schema fields. Snapshot validation rejects a head
  stripped of its floor. Restoring a snapshot after retirement retains
  the floor without retaining the head.
- [ ] Confirm the deployment floor on a fresh learner, an incompatible
  same-ID restart and a mixed-version snapshot receiver. A durable
  encoding check cannot preflight a process with an empty disk.
- [x] Colony `3b8e4b973` passed 58 top-level import worker, scheduler
  and admission tests on disposable PostgreSQL. An exclusive lifecycle
  lock delayed the queued run without spending an attempt. With one
  spare connection the worker then observed revocation and recorded
  failure. Nectar `12b2eb8` passed 29 Slack and shared-source cases and
  type checking. A disabled unrelated grant no longer hides legacy
  installation recovery.
- [ ] Repeat provider verification after rollout. The read-only check
  found an unretained Engineering result, two unavailable personal
  publications, an expired Calendar lease and no delegated Slack user.
  Local pool contention and authorization regressions do not establish
  why the production schedules stopped advancing.


- [x] On both branches, 51 storage tests exercise scoped native counts
  and analyzer serialization. Routed text reduction obtains each analyzer
  from the retained owner. It submits sorted foreground terms to that
  same pin and checks the number of returned counts, the visible
  population and overflow before reducing. Only frequencies cross the
  boundary. Missing protocol capability fails closed.
- [x] The ranked cohort suite exercised counts on local and remote owners
  after publishing newer versions. An excluded match contributed to
  neither the numerator nor the denominator. Two nested reductions with
  the same label and field returned distinct background populations
  (4 and 2). Each reduction uses its original preorder position even
  after the plan splits into primary and pipeline operations.
- [x] The independent decoder check in
  `antfly-metadata-relational-topology-test` passed with 37 main and
  35 release cases. Metadata probes require an unambiguous version 1
  response header. Numeric topology activation and cached readiness
  cannot establish support for this command. Real mixed-version
  replacement and durable downgrade protection still need qualification.
- [x] Colony `a513a77b3` passed 60 selected publication, permission and
  generation tests with disposable PostgreSQL. `3ef849046` passed
  scheduler rollback and retry for manual and scheduled imports with
  one available SQL connection. The scheduler selection passed 46
  top-level cases. All four SSO subcases ran with a migrated identity fixture.
  These changes do not repair historical orphan runs or prove the cause
  of production delays.

- [x] Both branches passed 24 cases in `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`.
  A route owner can request a candidate from all original pins after
  fence release. The candidate uses primary identity and revision even
  when returning an older publication or aligning with a newer target.
  A mismatched range discards the candidate.

- [x] Both branches passed the pinned checkpoint assertions in
  `antfly-api-native-query-repository-test` (94 main, 90 release)
  and both `antfly-statement-frontier-test` cases with
  `-Dstrip=true -j1`. The latter exercise the unchanged domain through
  a route reset, including regression and mismatched identity rejection.
- [x] A canceled request or expired binding discards encoded hits before
  delivery. From `go/pkg/sources`, `GOWORK=off GOMAXPROCS=2 go test -p 1
  -count=1 -short -v .` passed 538 top-level tests on main and 333 on
  release. This local deadline check complements the provider's current
  authorization at delivery.

- [x] The v0.3.x retained reader failed all ten isolated attempts at
  `external lake native reuse avoids capture`. Primary lookup succeeded
  at sequence 1 but the reader reported text applied through 0.
  Switching checkpoint functions alone still failed. Binding the immutable
  repository as generation storage at open restored the captured checkpoint.
  The same test then passed ten times and the release repository suite
  passed 90 cases. This is a local reproduction, independent of any
  attribution of production 503s.
- [x] `zig build antfly-raft-restore-test -Dstrip=true -j1` passed 48
  main and 36 release checks, including nonblocking catalog observation.
  The separate catalog token is local evidence of an unchanged mount.
  A busy catalog declines the optimization.
- [x] Local PostgreSQL verification on Colony `58e47bf52` passed 194
  selected tests after the SDK update. The live consent attempt timed
  out. The existing installation remains active without a delegated user.

- [x] Stripped local server builds succeeded on both branches. Main passed
  multi-list fusion, four Iceberg cases and all 26 selected HTTP cases,
  including the hourly offset check. A prior main binary failed during
  standalone table creation. Rebuilding restored service. Root cause
  remains unconfirmed. The final owner builds at `ca3c4451a4` and
  `353d823556` passed multi-list fusion, four Iceberg cases, 26 and
  25 HTTP checks respectively, and 51 storage text cases each.
- [x] On those builds, rerun `test_hourly_statement.py -k distributed-120000`
  with four readers, 16 shards and 20 batches. Main returned 13 reads
  (1.48/s, read p99 8754 ms, batch p99 196 ms). Release returned 17
  (1.72/s, 6741 ms, 321 ms). Both passed the hourly and batch oracle.
  This small sample includes tail reads after writes. It does not close
  the latency or sustained-load gate.
- [x] Calendar renewal previously accepted canceled events and lost
  the provider cooldown when the caller deadline preceded Retry-After.
  Both failures reproduced on both branches. The short Sources suites
  passed 539 and 334 cases after `4c91186843` and `fdd8fd4d39`.
  Colony `81ffe50ee` passed PostgreSQL failure injection for reading,
  mapping, internal flush and final flush. Historical Gmail labels
  cannot distinguish those causes. Nectar `e1628f6` passed three Slack
  consent tests and type checking. Live delegated consent remains open.
- [ ] Exercise background statistics in the complete hosted and
  provisioned stacks, including cancellation, replacement and analyzer
  mismatch. Algebraic joins still need all operands pinned before admission.
  Temporal acceleration fallback already scans the retained readers.
- [x] Seven native Sources cases passed per server, covering prefix
  resolution, migration, streaming, PDF admission, transcript evidence,
  search and restart. Main passed three rounds of five federation, grepaf,
  inference and revocation tests. These results cover local deployments.
- [x] Nectar `5cbcd08` passed 38 hosted tests and type checking. Cloud
  SDK `0772493` passed focused decoding tests and returned typed status
  without reading file diagnostics into the client model.
- [ ] Production acceptance requires retained Engineering hits, private
  search for each personal source, denial after revocation and delegated
  Slack discovery and search. Engineering returned one unretained hit.
  Gmail loaded 900 of 6302 items and Drive 296 of 325 without available
  publications. Calendar reported an expired permission lease. The active
  Slack installation did not appear as a delegated live source.
- [x] Both ranked suites passed 24 tests, including cacheless admission,
  strict reads, mixed-version remote owners and same-term remount checks.
  Tests use a supplied head. They do not qualify production issuance.
  Release also passed 60 consecutive Parquet replacement checks on the
  earlier stripped binary. This did not reproduce the previous 503.
- [ ] Verify live cold admission with no routing cache, including rejection
  under strict consistency, unavailable placement on older peers and
  catalog contention. Require original mounted replica evidence through
  delivery. A changed placement must never certify a historical cut.
- [ ] Prove Lake cursor expiry and cancellation after upload and reuse
  of the selected lease only. Check that the floor deadline expires
  independently of execution across all copies of the reader.

- [x] Before adding offset coverage, both branches passed all 15 cases
  in `zig/e2e/antfly/test_hourly_statement.py` with stripped local servers
  (382.40s main, 493.30s release). At 120k rows, 16 shards, four readers
  and 20 batches, main completed 18 reads with 2715ms read p99 and
  231ms batch p99. Release completed 11 with 3339ms and 234ms. These
  small samples qualify correctness only.
- [x] Both binaries previously returned 422 with a valid floor and
  offset one. All 15 hourly tests subsequently passed per branch (main
  379.05s, release 521.61s), including matching proofs and buckets with
  empty pages on accelerated and exact paths. At 120k rows, 16 shards
  and 20 writes each branch sampled 11 reads. Main read and write p99
  were 10889ms and 231ms, release 3471ms and 230ms. Repeat without
  concurrent builds before drawing any performance conclusions.
- [x] Both branches passed 51 storage cases with
  `zig build antfly-storage-db-text-query-test -Dstrip=true -j1`.
  Exhausting the LSM file budget during speculative hybrid admission
  declined the optional reservation. A second reader acquired the
  previous text/vector pair while replay was paused.
- [x] Both metadata suites passed portable installation, retired-head
  replacement and stale placement checks. Repeat with
  `zig build antfly-statement-frontier-test -Dstrip=true -j1`.
  The ranked cohort suite also passed cold lookup after fence release,
  exact domain and identity matching, floor admission, strict reads and
  metadata outage fallback. These tests supply the head.
- [ ] Require a running storage owner to issue a head safely. Verify
  placement from the original owner, transaction completion and metadata
  decoder support before CAS. Prove recovery on a different coordinator
  without injecting a head. Keep exact alignment when evidence is absent.
- [x] Reject a same-term remount during or after capture. Accept a newer
  quorum on the same mount after capture only through completed apply.
- [ ] Exercise cold and warm Lake replacement with reason counters. A
  cursor issued near reader expiry must reopen across process restart
  through its full lifetime without reviving an expired generation.
- [x] Colony `89514980f` passed 194 selected import tests, including
  a page of 100 failed reconciliations and manager reconnect guidance.
  Nectar `0f7c468` passed 36 hosted tests and type checking. Changing a
  Slack account resets its requested services. Missing selections block
  submission. Live consent and production search remain unverified.
- [x] Colony `8eea6600c` passed 188 top-level import tests with temporary
  PostgreSQL and 46 dashboard tests. A read-only personal source owner
  can request a fresh sync after reconnect. The old publication stays
  unavailable and excluded from renewal. Production attribution is open.

- [x] On both stripped servers, the filtered HTTP suite passed
  (26 main, 25 v0.3.x). This includes all six previously missing tokens,
  one and three owners, and the indexed 8192-row hourly cases. The kernel
  adapter now forwards the full native reader including revision evidence.
- [x] Both stripped servers returned the accepted WAL revision for
  managed queues without optional serving cuts. All four cases of
  `test_native_iceberg_accepted_text_windows_and_retained_cut_restart`
  passed, including hybrid and restart. Local Sources tests also passed.
- [ ] The separate Parquet incremental replacement case returned a
  storage 503 on v0.3.x during hybrid reads. Require a cause-specific
  reproduction and zero failures with concurrent index replacement.
  Do not treat a passing Iceberg test as proof of this gate.
- [x] Colony `6ddbeed04` with migrated PostgreSQL rejected absent and
  zero-byte Slack credentials and recovered the original authorization
  ID through same-account OAuth. Nectar `e1a80df` allows explicit
  selection of a Slack connection. All 34 hosted tests and tsc passed.
- [ ] Live read-only CLI verification still showed Engineering with
  unretained consistency, partial private Drive and Gmail imports, failed
  Calendar and no personal Slack target. Recheck after deployment and
  consent, including denied access for a second principal.
- [x] Caller-only Slack recovery at Colony `4c031370b` passed migrated
  OAuth, callback and SSO tests. Nectar `674ad6c` passed all 34 hosted
  tests and TypeScript checking. Verify legacy disclosure, management
  isolation and suppression after consent again with live accounts.

- [x] Both branches passed 22 ranked cohort cases and 182 Lake cases
  with `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` and
  `zig build lake-text-frontier-test -Dstrip=true -j1`. These cover
  single routed owners, lost alignment replies, and managed WAL floors
  across archive replacement. HTTP qualification remains separate.
- [x] Colony `288ea64dd` passed 73 import cases. The personal rename
  regression then reproduced loss of the retrieval binding. At
  `e9c5c058b`, 187 top-level tests passed on temporary PostgreSQL
  including two consecutive renames and a changed acquisition.
  At `ea6863610`, a migrated database passed Slack callback, discovery
  and organization SSO checks. A missing team ID previously caused a
  NULL scan error and hid a valid grant. Malformed grants remain
  manageable and undiscoverable. Live Slack was skipped. These local
  failures do not establish the production cause.
- [ ] Qualify portable floors only after proving ordered coverage.
  Ordered resolution persists the receipt with the mutation, but local
  recovery can change visibility without advancing it. A later receipt
  cannot certify that gap. Require an uninterrupted replicated history
  and the receipt from the selected primary transaction. Until then,
  bind replay floors to the physical owners and reject lineage changes.

- [x] At Colony `ad35aa3e3`, all 72 selected import tests passed on
  temporary PostgreSQL, including loss of employee membership during
  a successful or failed provider request and before projection. At
  Nectar `481cc33`, 32 hosted tests and the type check passed. The
  assistant command requires an eligible organization. Individual live
  consent remains separate.
- [x] Both branches reproduced a single-owner HTTP 422 on terms after
  successful ranked and hybrid token reuse. The previous storage ABI
  always took the legacy aggregation lease. Its implicit response omitted
  revision evidence, and encoding an explicit response failed. The
  storage and ranked suites alone passed 51 and 20 tests respectively.
- [ ] Require the same revision and buckets with implicit, published
  and minimum reads through the storage ABI. Retest cold restart and
  table recreation, a changed physical owner, and dropped capture replies.
- [ ] Production remains unqualified. The read-only check returned one
  Engineering hit with unretained consistency. Gmail and Drive reported
  partial runs, Calendar failed, and personal Slack was absent. Establish
  the cause from delivery evidence before attributing any failure to a
  permission change. Recheck after deployment with two consenting users.

### December 17, admission and delivery

- [x] Both lines passed all 50 storage cases with zero reported leaks.
  An unpublished target races foreground publication and registry
  replacement. Check replay's selected afterimage before indexing and
  refuse callbacks for retired bindings. An old admitted text cohort
  drops unused primary reservations before scoring. Block-backed dense
  reads prefer the new physical mapping at the same document revision.
- [x] A local ranked statement accepts its floor after a cold reopen and
  rejects the same floor on another root with a larger sequence. Verify
  token identity before waiting and again during response encoding.
- [x] Local Colony recovery and federation passed 40 tests, including
  eight checkpoint scenarios on temporary PostgreSQL. A fresh personal
  Workspace audit is reusable only in the same delivery, with a matching
  manifest, configuration and current grant. Live discovery survives
  indexed route failure. Grant loss before delivery discards the page.
  Nectar passed 32 hosted tests, including missing grant revalidation.
- [ ] Verify the same changes in production. A duplicate provider audit
  is a demonstrated retry hazard. Attribution of the live failures
  requires delivery traces and a fresh authorized run.

The following entries record evidence at particular revisions. Earlier
failures and unchecked experiments are preserved for reproduction.

- [x] At main `3af00c600a` and v0.3.x `e7ddc0436a`, the final stripped
  server builds passed the focused Lake, hybrid, hourly and distributed
  HTTP matrix (25 and 24 tests), the complete `test_aggregations.py`
  file (16 and 11 tests, overlapping the matrix), and seven native
  Go Sources checks per branch including restart. Five more runs of
  the tagged, restart and histogram latency tests on each final build
  passed the stricter per-tag shard version check. The 162 tagged reads
  on main and 292 on v0.3.x had no HTTP errors or mixed batches.
  Per-run tagged p99 ranged from 1774 to 2170 ms and 1129 to 1704 ms
  respectively. No tail-latency guarantee is inferred. Use an isolated
  standalone server for `ANTFLY_SOURCES_E2E_URL` and persist
  `ANTFLY_SOURCES_KNOWLEDGE_RESTART_STATE` across its restart.
- [x] Main `zig build grepaf -Dstrip=true -j1` replaced a stale binary
  that omitted the distributed lag warning on every run. From
  `go/pkg/sources`, set `GREPAF_TEST_BINARY` to that binary. Three runs
  of the five federation, inference, collaboration, distributed read
  and delivery revocation cases passed. This CLI suite is main-only.
  Nectar `2921af2` passed all 31 checks in `npm run test:hosted`.
- [x] The full 15-case hourly suite passed in 373.39 s on main and
  530.63 s on v0.3.x before final deadline tightening. The distributed
  120,000-row control used 16 shards, four readers and 20 batches.
  Main completed 12 reads with p99 2679 ms. The release branch completed
  10 with p99 3284 ms. Concurrent compilation makes these correctness
  observations unsuitable as comparative throughput benchmarks.
  An additional tagged run on each branch checked that every changed
  shard advanced strictly between distinct observed batch IDs.
- [x] With the shared native admission deadline, the ranked suite passed
  19 cases per branch. The retained suite passed 22 on main and 25
  on v0.3.x, including cold metadata validation without a witness ring.
  Main also verified signed temporary-relation close after request
  allocator exhaustion. Both suites reported zero skips and leaks.
- [x] Cloud CLI and SDK at `8157429` passed 60 tests filtered with
  `Source|Personal|Slack`. Nectar `2921af2` passed 20 source tests and
  TypeScript checking. Mixed access changes refresh both catalog and
  connections without query replay. Discard generated answers and
  require an unchanged catalog revision before retaining unaffected hits.
- [x] After bounding admission, 30 consecutive rounds of the compiled
  ranked cohort suite subset passed on both branches (13 cases per
  round including two-owner statistics, no skips or reported leaks).
  With `ANTFLY_RUN_PROFILE_BENCH_TESTS=1`, pass both suite filters
  `retained read client search cohort` and `aggregation completeness preserves global ranked scores and metrics after writes to two fenced owners`.
  This subset does not exercise the retained transport allocator.
- [x] The restart and distributed minimum tests passed on both local
  HTTP builds. A same-name, same-shard-count recreation rejects the
  original floor for text, hybrid and terms requests before returning
  any hits, buckets or owner proofs. The new floor succeeds. Normal
  table restore derives new physical groups from the incarnation
  generation while retaining document identity. A restore that rewinds
  the entire deployment at unchanged lineage is a separate open case.
- [x] Local HTTP builds after the contention pacing change passed 23
  selected cases on main and 22 on v0.3.x, plus seven native Go Sources
  tests on each including restart. Five repeats per branch of
  `pytest -qs e2e/antfly/test_hourly_statement.py -k 'tagged or restart_indexed or latency_bins'`
  passed. With four concurrent readers, four shards and ten tagged
  960-row replacements per run, main returned 157 reads and v0.3.x
  returned 287. No mixed versions, bad buckets or HTTP failures.
  Per-run p99 ranged from 1741 to 3934 ms on main and 1124 to 1749 ms
  on v0.3.x. Before pacing, two main runs hit HTTP 504. This is a
  regression check, not latency qualification. Repeat after tightening
  admission deadlines and test scans exceeding the candidate budget.
- [x] Colony `1df707ac9` passed PostgreSQL recovery after a simulated
  final permission audit 429. Same-run target proofs avoided duplicate
  reads and merges. A revoked grant blocked publication. A missing row,
  changed projection or new run forced fresh reads. Colony `6febcafd7`
  excluded missing credentials from live discovery while retaining
  owner repair. Nectar `cd5c9ea` passed 19 source tests and type checking
  including suppression of disabled grants in stale catalog results.
- [ ] Live Nectar still lists only Engineering as searchable with
  unknown consistency. Personal Drive and Gmail are partial, Calendar
  failed, and no Slack live target was listed. No link between these
  historical failures and the local reproductions has been established.
  The rebuilt grepaf returned one Engineering hit with partial false,
  unretained consistency and no freshness or shard observations.
  Verify fresh live consent and two employees before rollout.

- [x] At main `9a8ab83222` and v0.3.x `e916363222`, the retained
  snapshot suites passed 21 and 24 cases respectively, including
  cleanup after cancellation with an exhausted request allocator.
  The client uses a separate 1 MiB cleanup budget and keeps the
  transport's 100 ms cleanup timeout and current authorization.
  Unreachable owners must still expire abandoned leases.
- [x] Colony `b596517d6` passed the PostgreSQL route test with a
  simulated older catalog writer replacing the digest under the same
  version. The replacement stayed unqualified until separately bound.
  Colony `12b28a56b` passed 32 focused permission and renewal tests
  including cancellation during external publication and immediate
  redelivery at the same source revision. Run
  `go test -p 1 ./pkg/colony/importjobs -run 'Test.*(Permission|Renewal)|TestRankedServingRoutePostgres' -count=1`
  with an isolated PostgreSQL test URL.
- [ ] Nectar `cb0e677` passed type checking and 15 shared source tests.
  Verify tab return, blocked popups, revoked grants and two different
  employees in a browser. Only an authenticated catalog read confirms
  live discovery. Never replay a query on focus or changed permissions.
- [ ] Cold frontier acceptance requires a three-owner counterexample.
  After a certified old cut, pause text on B and vector on C, atomically
  change A and B and write C independently. Replace the coordinator
  before replay resumes. Require the entire retained old cut including
  hourly buckets and ranked rows, then require a newer floor to time out
  without pins. Repeat with an owner replacement and a divergent restore
  at identical counters. No reader may use a partial or foreign cut.
  The existing ordered apply receipt and source authority namespace
  identify local positions. Transaction decisions resolve individual
  writes. Neither proves arbitrary old versions coexisted. A durable
  certificate must bind the full overlapping fenced vector to cluster
  incarnation, table and route coverage, reset lineage, schema, identity
  and reader versions. A volatile owner lease still guards delivery.
  Persisting the coordinator ring or comparing Raft indexes cannot
  substitute for this proof.

  For a durable head, check the existing TableTransitionFence inside
  metadata replicated apply, in the same transaction as the head
  update. Require the expected incarnation, generation, zero active
  transitions and exact ordered range descriptors including effective
  identity namespace. Membership alone authenticates only the group set.
  Compare the previous head and require non-regression per owner within
  the same lineage. Discard proposals from replaced routes. Persist
  only after releasing owner fences. A coordinator must reacquire
  independent matching readers and recheck current access. A head
  record alone cannot make a retired generation readable. This transition
  and the matching storage retention protocol remain unimplemented.

- [x] Nectar `cb1f9ac` passed 17 source tests and TypeScript checking.
  The personal account ID joins the live catalog entry. Workspace labels
  distinguish identical names and exclude Slack team and user IDs.
  A revoked grant cannot make a listed workspace selectable.
- [x] Both branches passed the ranked cohort suite (18 checks) with a
  dropped reply after remote pin transfer in either route order. Both
  acquisition fences and all remote slots were empty on return. During
  replay a lagging reader must supply its separately fenced identity.
  Omitting it cannot seed history or authorize a replacement.
- [x] Colony `91f11d507` ran the personal Google and Microsoft member
  tests and quota cancellation cases against disposable PostgreSQL with
  migrations through 175. The sync owner can cancel ordinary work with
  read access. Repeat requests wake deferred work once. Other users,
  purge operations and restarts stay outside this delegated path.
- [ ] **Durable publication protocol.** Reuse the metadata group's
  replicated conditional updates and snapshot transfer. Reserve a
  typed operation so an old writer or generic job CAS cannot install
  unchecked evidence. Inside apply, check nonzero cluster incarnation,
  table and schema, transition generation, absence of active transitions,
  the expected previous head and complete membership. Compare ordered
  range bounds, execution owner, effective identity namespace and reset
  lineage with the current records. Test a split followed by a stale
  proposal in the same apply batch. The catalog cursor advances after
  projection of the batch and can miss that split. Group membership
  alone cannot distinguish a bounds change.
  Capture under overlapping primary fences, release them before any
  metadata proposal, and keep the old available cut until every new
  component is reconstructible. Suppress stale completions. On restart
  reacquire and verify all native readers before serving. Verify that
  a metadata outage cannot break a freshly proven in-request read.
  A live publication digest includes an owner lifetime and cannot
  represent a durable reset lineage. Do not persist it as a certificate.

- [x] On main `7037886fce` and v0.3.x `48b0e0e753`, stripped
  local servers passed seven Sources integration checks and the
  distributed minimum revision HTTP test. The retained snapshot
  suites passed 20 and 23 cases respectively with no reported leaks.
- [x] At those same revisions all 12 hourly HTTP cases passed on
  main (368.71 s) and v0.3.x (517.37 s). On each branch 30 rounds
  of the two-owner ranked fixture and the ten search cohort cases
  passed without reported leaks. Use the stripped ranked cohort test
  executable with `ANTFLY_RUN_PROFILE_BENCH_TESTS=1` and the two
  `--suite-filter` values `aggregation completeness preserves global ranked scores and metrics after writes to two fenced owners`
  and `retained read client search cohort`. This checks 660 executions
  across the two branches. It does not measure retained disk pressure.
- [x] Both branches passed 15 ranked and two query contract tests with
  a direct provisioned root generation swap after scoring. The fixture
  verifies refusal with changed roots and success with original roots.
- [x] Colony `7dbf64923` qualified-route fixture passed against local
  PostgreSQL and a synthetic HTTP server. The exact digest and profile
  admitted one native search and rejected missing proof without a retry.
  No deployed digest was qualified. Production still reports Engineering
  searchable with unknown consistency, partial Gmail and Drive imports,
  failed Calendar and no discoverable live Slack source.
- [ ] Repeat the provisioned root swap with actual remote owner
  replacement. The in-process generation check above exercises only
  one part of the delivery fence.
- [x] Raw read-only Parquet append and concurrent index replacement.
  Run `python -m pytest e2e/antfly/test_lake_sql.py -k native_remote_incremental_generations`
  from `zig` with PyArrow and `ANTFLY_BIN` set to the stripped server.
  Both branches passed. Before the admission fix, 11 of 45 rapid main
  runs failed with a catalog conflict during reader admission. With
  the fix, 45 rapid runs per branch passed (1 ms polling through first
  append, reopening the first eight observed tokens, no query retries).
  The complete fixture also checks same-size overwrite, missing old
  files, replacement during reads, and reopen after restart.

- [x] At `42c3c79b6c` and `2fb11f0e02`, run
  `zig build lake-text-frontier-test -Dstrip=true -j1` in `zig`.
  Both branches passed 39 local and 138 API cases with zero reported
  skips or leaks.
- [x] Both branches passed 181 cases (42 local, 139 API) with
  zero reported skips or leaks after adding the typed delivery test
  to the Lake frontier suite. Public requests default to ungrouped
  members. They can use the same pinned, deferred column hydration
  as ungrouped parents. Grouping and hierarchy-dependent transforms
  retain their separate eligibility checks.
- [x] With the same local binaries used for the delivery regression,
  ten runs per branch of the concurrent Parquet case completed 1,012
  main and 1,035 release reads. Two readers overlapped 16 atomic file
  appends at 50 ms intervals per run. Every response contained a whole
  prefix and its exact sum, both readers caught up, and earlier tokens
  reopened with unchanged results. Run the parameterized
  `native_remote_incremental_generations` fixture with `-s` for counts.
  This checks append convergence, not long-term resource pressure.
- [x] Colony passed 14 local Slack and ranked-access tests using
  disposable PostgreSQL migrated through 175, including personal grant
  isolation, rotation, revocation and enforcement at both boundaries.
  The live Engineering query returned one hit. Live Slack still needs
  a separate personal grant and cross-account verification.
- [x] The Lake and aggregation HTTP subset passed 20 cases on main
  and 19 on v0.3.x. Both now stream the 600 highlighted hits and reject
  a stale retained cursor with 409. Only the release branch needed the
  error mapping backport. Both final binaries also passed the four-shard
  indexed and 16-shard fallback hourly cases. To repeat, set ANTFLY_BIN
  to the built server, enter zig/e2e/antfly and run
  `pytest test_lake_sql.py test_aggregations.py -k "native_remote_text_corpus or native_remote_incremental or native_nullable_parquet or vector_only_remote or real_join_filters or snapshot_manifest_refresh or hybrid or fusion or distributed_minimum"`
  followed by
  `pytest test_hourly_statement.py -k "distributed_fallback or (indexed and 8192)"`.

The prefix optimization applies only to required ranked reads over
current, read-only raw Parquet. Fresh discovery must prove strict growth
and membership of every published file by ID, URI, size and strong
version evidence. The selected inventory, canonical plan, scanner and
version pins move together before lending a reader. The old coverage
digest must still validate. The storage owner receives a publication
wakeup even when the old generation can serve the request.

If publication wins between catalog lookup and lease acquisition, the
first admission may follow up to three strictly newer generations with
unchanged table, storage, schema, index definitions, namespace, desired
fingerprint, credentials and store. This is limited to a known preflight
rejection before any scoring. Never advance a retained cursor, an owned
cut, an explicit Lake request or an ambiguous mutation. This local test
does not establish the cause of earlier production Engineering 503s.

- [x] Both branches passed 15 coordinator and query contract cases
  before the opaque token and cancellation changes. On main the
  three-group HTTP test observed [6, 0, 6] advance to [7, 0, 7].
  Waiting for the untouched range to advance correctly timed out.
  The five distributed and indexed hourly cases passed on main.
- [x] Local Colony tests passed on a private PostgreSQL socket with
  `POSTGRES_TEST_URL`, including deferred progress, retry expiration,
  cancellation and mixed Drive failures. Nectar passed all 13
  `lib/shared-sources.test.ts` checks including personal Slack discovery.
- [x] The intermediate main build passed the public distributed token
  wait and seven native Sources checks including restart. Six hourly
  controls passed, including the 120k-row bounded scan. An isolated
  backfill rerun observed materialized bounded and unbounded reads and
  8,193 total hits with 8,192 bucket contributions after a sparse write.
- [ ] Repeat the entire matrix on both final binaries. The earlier
  unbounded backfill poll never observed acceleration in one run.
  A separate 16-shard run timed out during seed ingestion. Neither
  result establishes an error in histogram reduction. Preserve both
  original assertions and record the owner route and replay status.
- [x] Both branches passed 2 contract and 14 coordinator tests with
  exact handoff, premature retirement and malformed fold cleanup.
  Retained-reader suites passed 19 cases on main and 22 on v0.3.x,
  including admission cancellation. These runs preceded the changes
  to transaction collection and routed owner propagation.
- [x] Both intermediate servers passed the complete 12-case hourly
  matrix (355.55 s on main and 495.43 s on v0.3.x), seven native
  Sources tests and the distributed minimum-revision HTTP test. These
  runs preceded the single-transaction intent collector.
- [x] The embedded transaction suites passed 83 cases on main and
  76 on v0.3.x, including LSM and Lite preparation, concurrent changes
  and retirement under a pinned intent snapshot.
- [x] Scoped restore now serves the explicit vector immediately and
  after reopening, both with cached and regenerated artifacts. Both
  branches reproduced posting revision 3 with exact vectors at 2.
  On the hidden owner, finish replay first and check every authoritative
  posting watermark and the shared exact generation. Request online
  publication for one missing index outside apply, then recheck before
  sealing. The server storage suites passed 91 cases on main and 76 on
  v0.3.x. Sustained large restore pressure remains unqualified.
- [x] Both branches passed 15 coordinator and two contract cases
  after the transaction change (main `86adb1334d`, v0.3.x `ef56fe1727`
  plus the statement changes in this patch). The hybrid cases update
  and delete on different owners after capture. Explicit descending
  score then ascending ID preserves offset and original sum. The two
  one-hit pages agree with one two-hit page when f64 scores round to
  the same public f32. Field ordering and cursors remain open.
- [ ] Repeat the v0.3.x Cypher catalog retirement case. One diagnostic
  run reported `RaftApplyWriterUnavailable` during reconciliation.
  Two subsequent suites passed. The cause is still unknown.
- [ ] Reproduce the 16-shard commit race after the transaction fix.
  On an intermediate main binary, four concurrent 500s followed
  `IntentSnapshotChanged`, deferred propagation and repeated
  `Backpressured` admission failures. Earlier quiet 500s lacked
  server evidence. Exercise competing recovery during commit and
  require complete intent batches, no lost acknowledgments, exact
  hourly results and zero failed reads. A typed timeout still fails.
- [ ] Requalify the current server and token contract on both branches.
  Require the waiting writer to finish, zero outstanding remote pins
  at handoff, and cleanup after cancelled RPCs and malformed folds.
- [ ] Live verification remains open. The read-only check found
  Engineering ready with unknown consistency, personal Gmail and Drive
  partial, Calendar failed, and an active Slack connection without
  live strategy or user binding. Local tests do not identify the
  production cause. Verify authorized results and denied controls
  before declaring recovery. Five subsequent Engineering probes via
  grepaf each returned one hit and `unretained`, without freshness.
  All three personal run receipts omitted code and retry time.
  Reconnecting the indexed Slack grant preserves its strategy. Verify
  a separate user-authorized live grant in discovery and ranked search.

### Replay handoff acceptance

For an unwitnessed read, first establish the primary vector with
overlapping validated fences. A lagging owner may join an existing
pending publication only at its fenced revision and binding. After the
fences drop, the coordinator can consume the retained primary and
immutable text reader before statistics or reduction. Never substitute
a newer component. The remote owner must validate scope and lifetime
on handoff. Cancel or retire the reservation with the ordinary reader.

The owner-pair regression resumes a paused text worker and overwrites
the same row again before returning to the coordinator. Require the
original sum of 118, both owner proofs, and completion of the second
write before the read. This tests exact single-text publication handoff.
For multiple text lists, an owner can retain a published cut for a
fast component and reserve the pending cut for a slower one. Every
component must agree on the target and identity. Stage all native
primary forks before swapping the first reader. Cancellation or failed
acquisition unwinds the staging set. A two-list test pauses beta while
alpha reaches revision 2, lets both advance again, and verifies that
the reserved reader still reports the revision-2 term statistics.
The original reader remains at revision 1. No query result can certify
the next query. Durable proof of older cuts across owner restart and
a common reservation with asynchronous vector replay remain open.

### Reproduce the public acceptance runs

Run in each branch's `zig/` directory with the E2E Python dependencies,
including PyArrow. Unset external server overrides to exercise the local
binary. Run each build serially.

```sh
unset ANTFLY_STATEFUL_URL ANTFLY_STATEFUL_API_ROOT
zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all
zig build antfly-statement-frontier-test -Dstrip=true -j1 --summary all
zig build antfly-raft-restore-test -Dstrip=true -j1 --summary all
zig build antfly-system-catalog-host-test -Dstrip=true -j1 --summary all
zig build antfly-storage-owner-test '-Dstorage-owner-test-filter=selected owner readiness compiled' -Dstrip=true -j1 --summary all
zig build antfly-storage-db-txn-test -Dstrip=true -j1 --summary all
zig build antfly-api-retained-snapshot-test -Dstrip=true -j1 --summary all
zig build lake-native-source-test -Dstrip=true -j1 --summary all
zig build antfly -Dstrip=true -j1 --summary all
export ANTFLY_BIN="$PWD/zig-out/bin/antfly"
python -m pytest -q -s -rs --tb=short e2e/antfly/test_hourly_statement.py e2e/antfly/test_aggregations.py -k "hourly_statement or distributed_minimum_revisions"
python -m pytest -q e2e/antfly/test_lake_sql.py -k native_remote_incremental_generations
```

### Hourly publication gate

#2165 (c3adfd92a1) is integrated with the native reader lifetime. Main
forks only changed deletion masks. v0.3.x reuses its statement visibility
cells, since it does not have main's kept-segment publication API. Both
reject unpublished algebraic generations even with a current watermark.
Every temporal expression borrows the same primary transaction, and the
owner releases apply locks before computing partials.

The following focused cases passed on both branches with no leaks.

```sh
cd zig
zig build antfly-query-capture-test -Dstrip=true -j1 \
  -Dtest-filter='db algebraic generation build yields' \
  -Dtest-filter='managed replay keeps replacement' \
  -Dtest-filter='time series grouped materializations'
```

The grouped test inserts a new axis after opening the read. The old
transaction still exports six cells and a new transaction exports nine.
The Python negative control catches a half-applied rotation at full mass.
The distributed concurrency gate remains open until all six HTTP cases
pass. A passing single-owner export cannot establish cross-shard atomicity.

### Distributed aggregate admission

An aggregation-only statement has zero scoring lists. It acquires the
same routed owner vector as a ranked query. Omitted and explicit match-all
predicates have the same meaning for a plain primary reduction. Grouped
hierarchy projections require their own coverage proof. Key scopes are
resolved in each pinned identity namespace before contributing rows.

For an aligned date range, owners retain the physical algebraic namespace
and immutable configuration beside the primary transaction. Each partial
export and the final fold use the existing statement handle. The fold
checks signatures, cell counts and transfer limits. The coordinator can
derive exact totals from complete, unclipped date histograms only. Multiple
histograms must agree on mass. A missing or stale materialization is never
interpreted as an empty result. Delivery revalidates all owners.

The mixed local and remote test captures before a delete and replacement.
The scoped scan must return four rows with a sum of 188 and hourly counts
of two and two. The unscoped materialization must return five rows with
hourly counts of two, two and one, including when the remote owner folds.

On both branches, `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`
passed two contract tests and four coordinator tests with no skipped
cases or reported leaks. The two-owner case covers mutable and reopened
read-only roots, admission and delivery revocation. Admission releases
all pins before waiting for a busy or rebuilding owner, bounded by the
request deadline or five seconds. Execution is never retried. The Python
negative control checks all 4,094 proper nonempty prefix subsets for
each of the two alternating write sizes on both branches.

### Cross-shard experiment history

- [ ] Qualify legacy cold acquisition under load. After admission, the coordinator
  freezes the vector from the overlapping validated primary fences. It
  releases all fences before waiting. A lagging component can be exchanged
  for a native reader at exactly its original target after a fresh, short
  fence and a lineage, range, schema and identity check. It keeps the other
  readers, with at most one extra pin during replacement. Overtaking the
  target invalidates the whole attempt. A witnessed older vector can still
  avoid this wait. Execution itself is never retried.
- [x] With empty legacy witness history, align [103, 206, 305] to [105, 207, 309].
  This rule never applies to empty logical visibility intervals.
  Release all pins on timeout, cancellation, overtake or owner loss.
  Test a paused remote worker on an actual storage pair. Bind the selected
  identity to the **primary at the fence**. Hashing or comparing the old
  reader identity as the target incorrectly rejected normal replay.
- [ ] Prove replay coalescing and writer throughput during prolonged churn,
  owner restart and repeated loss of intermediate publications.
- [x] A missing temporal index on one owner discards the other owner's
  partials and scans **both original pins** for an exact half-open range.
  In the mixed local/remote test, a delete and overwrite complete before
  reduction. The two retained bins still contain two rows each. Six
  focused tests passed per branch with no skips or leaks.
- [x] Exercise the pinned fallback for compound row filters, exclusions and
  incompatible accelerator configurations. A missing, busy or stale
  accelerator, incompatible config or accelerator transfer limit discards
  all partials before scanning. Actual schema changes, owner changes,
  cancellation, authorization and exact scan limits remain errors.
- [x] Reproduce HTTP schema preparation in the two-owner coordinator
  test. The parser, default index router and prepared table ID together
  reproduced `UnsupportedQueryRequest` for a bounded hourly histogram.
  Both the coordinator and the owner check a nonzero prepared ID before
  pinning. The storage shape check ignores this validated routing field.
  A wrong ID returns `CatalogGenerationChanged`. All 14 checks in
  `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` passed on
  each branch with no skips or reported leaks.
- [x] Exercise a never-written owner before seeding the native fixture.
  A visibility summary proves when visibility checks can be skipped.
  If absent, read visibility from the retained primary transaction.
  A 960-row HTTP case populates only one of four ranges. Before the
  change, both bounded and unbounded reductions returned HTTP 422.
  Require a proof for every range, identical accelerated and exact
  revisions on quiet data, and exact totals for every bucket.
- [x] Carry optional projection readiness through local and remote pin
  admission. A missing projection selects exact fallback immediately.
  If every owner has a projection and one is pending, release the
  unexecuted cohort and operation admission before backing off. The
  deadline is half the available admission interval, with at most eight
  additional attempts for pending projections. Then the selected cohort
  must use its own pins even if replay is still behind. No execution
  retries, delayed authorization decisions or changes to scan limits.
  The earlier 100 ms cutoff allowed transient scans in three of five
  short main runs. Include the 960-row 16-shard case in every run.
- [x] Observe a durable `committed_pending` outcome without replaying a
  batch. Check exact affected primary values and, for the indexed cases,
  wait for healthy planner readiness and the replay target. Keep all
  four independent readers active during a delayed rotation. Reject
  terminal failures, timeouts, unexpected counts and repair requests.
- [x] Verify the original pinned owner pair through a per-shard
  reduction. For aligned temporal histograms with `min_doc_count=1`
  and no explicit sort, a declined accelerator scans the pinned rows
  of one range at a time. Release hits before the next range. Merge
  validated UTC bin counts by instant, charge each unique output cell
  and reject duplicate primary identities. Keep the per-owner page
  limits, the explicit total candidate limit and the coordinator's
  memory ceiling. Final validation covers all participating owners.
  Both branches passed 15 coordinator and contract checks with no
  skipped cases or reported leaks.
- [x] Run the full public hourly suite on the stripped server from each
  branch. All 12 cases passed in 375.26 seconds on main and 496.60
  seconds on v0.3.x. The original 120,000-row indexed case required
  materialized execution throughout. After adding the per-owner fold,
  require identical quiet revision vectors for the indexed query and
  its equivalent compound scan at both sizes. During writes require at
  least one materialized read and permit only typed busy or stale
  fallbacks with all 16 proofs and all hourly counts. Quiet reads before
  and after the writes must still use the index. A separate unindexed
  control reproduced HTTP 422 before the shard fold and passed twice per
  branch afterward. The small 16-shard replay case permits only a typed
  busy or stale scan during writes and requires materialization before
  and after, exact counts and complete proofs on every read.
  The unbounded control previously permitted a budget rejection. The
  additive scan folds one owner at a time even with compound predicates.
  Count hits separately from histogram mass when no time predicate
  proves a timestamp exists. An extra document without a timestamp in
  the empty-range test must add one hit and leave every bin unchanged.
  These durations include setup and teardown and are not benchmarks.
- [ ] Verify nested statistics, joins, and hosted and provisioned
  fallback paths outside the pinned reduction. Preserve explicit
  caller limits. Qualify prolonged concurrent replacement and retention.
- [x] Check distributed top-k over per-component windows. A local winner
  displaced by another shard must not hide a global winner. Run a mixed
  local and wire owner hybrid request twice after delete and replacement.
  Verify the original body, two raw scores and both revision observations.
  Retain the vectors until the statement closes. Charge list fusion and
  reductions to the bounded coordinator workspace.
- [x] On mixed local and RPC owners with the dedicated vector store,
  reduce all matching text rows plus the global vector prefixes, once per
  identity. Keep the original windows for ranking. An off-page text row
  must count, a vector-only local loser must not, and stored projections
  must omit unrequested metric fields. After a delete and replacement,
  repeat on the original pins. Require sum 10, zero-window sum 7 with
  three matches and no hits, and atomic rejection above the row budget.
  Both branches passed all 15 cases in `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1`.
- [x] Verify hybrid reads on default LSM over three populated owners.
  The public `test_hybrid_statement_versions` passed on both stripped
  servers. Each run pairs 12 cross-shard replacements with terms queries.
  A separate writer session avoids the shared HTTP lock. Require at least
  one measured overlap per run. An earlier version used the same session
  for both operations and does not count toward concurrency qualification.
  Require a single 60-row epoch bucket, five matching projected bodies,
  three distinct shard observations and convergence after each write.
- [x] Verify explicit match-all with vectors and vector-only reductions
  on local and RPC owners with LSM and dedicated vector storage.
  Match-all must include non-neighbors. Without text, include only the
  deduplicated global vector windows. A zero window selects no vectors.
  Require sums 110 for explicit match-all, 3 for two global prefixes,
  2 for a single list, and 0 for the empty window. Both vector-only
  reads still return the original projections after deletion and update.
  Run `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all`
  from zig and repeat the resulting `api-ranked-cohort-tests` executable
  ten times with no filter. All 170 main and 150 v0.3.x cases passed
  without skips or reported leaks. The additional tests in the unfiltered
  binaries include harness imports. This is a functional regression loop,
  not a retained-memory or throughput measurement.
- [x] Compare one owner with three populated ranges for fusion, including
  tied text scores at the window boundary, filters and highlights. Using
  only `doc:` keys masked a different top ten on the spread fixture.
  Complete the text boundary tie on the pinned reader before truncating
  by public ID. A candidate ceiling fails closed on an unresolved tie.
  The single-vector path compares raw scores against a one-shard reference.
- [x] Prove the same behavior over the public API using default LSM
  placement, including ranges with no writes. Require exact bucket keys
  and one published read proof per owner on both the page and reduction.
  Both stripped servers passed all five selected HTTP cases in
  `e2e/antfly/test_aggregations.py` covering hybrid domains, versioned
  replacements, multi-list fusion and highlights. Both passed the seven
  local native Sources tests including restart with
  `python3 scripts/ci/check_source_native.py --no-build`. These synthetic
  fixtures do not establish live provider access.
- [x] Recheck v0.3.x after namespace reader changes. All 10 public
  aggregation tests passed. Five further runs each of the hybrid epoch
  test and indexed and unindexed hourly replacement controls passed with
  independent writer sessions and measured request overlap. The Lake
  generation/restart case and all 12 hourly statement cases passed,
  including 120,000 rows on 16 shards (515.35 seconds for the suite).
- [x] Preserve named aggregation membership across offset and projection.
  Require one proof per owner, the unchanged exact total of 40, and
  matching page, retriever and fused buckets in `test_aggregations.py`.
  With concurrent replacements the text list, vector list, fused rows
  and page must report one epoch matching every projected body.
  All 15 HTTP cases passed on the stripped main binary in 69.85 s.
  This includes one and three owners with a range over the page of
  an indexed match-all query. Keep the explicit text binding so the
  storage owner never mistakes it for a primary-only scan.
- [ ] Repeat the 120,000-row, 16-shard hourly rotations on main. One
  run returned eight materialized responses and one HTTP 500 during
  writes. The original fixture discarded the error body. Keep this
  qualification open until the failure is explained and addressed.
  Three isolated repeats passed in 146, 145 and 150 seconds with
  `pytest -q e2e/antfly/test_hourly_statement.py -k 'distributed and 120000'`.
  The fixture now retains a bounded synthetic response for HTTP errors.
  Passing repeats do not identify the original error.
- [ ] Qualify hosted and provisioned parity, hybrid aggregation and
  hierarchy, scoped exclusions, deferred projections and highlighting,
  and replacement during incompatible Lake recipe changes.
- [ ] Qualify automatic publication under sustained writes and replacement.
  Measure page, segment, memory, disk and compaction retention through
  cancellation, release and eventual reclamation.
- [ ] Verify distributed minimum-frontier waits and authenticated reusable
  snapshots where supported. Reject expired, revoked or out-of-scope
  tokens, independently of ordinary Lite statement reads.
- [ ] Run sustained mixed-load correctness and comparative throughput and
  p99 tests on both branches, followed by live connector acceptance.

Run `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all`
from `zig`. Both branches passed 13 coordinator cases and two contract
tests without skips or leaks. This is separate from server qualification.

### Storage and routing qualification, December 16

Run each target with `zig build <target> -Dstrip=true -j1 --summary all`
in `zig/`. The following passed on both branches with no skips or leaks.

- [x] `antfly-api-ranked-cohort-test` (14). Parse the public hourly
  request and apply schema routing with a default full-text index before
  testing pinned acceleration and exact fallback.
- [x] `antfly-storage-db-text-query-test` (48). Contend on the replay
  completion lock with a primary queued, then advance the primary and
  require the selected postings and original row to publish together.
  Preserve a single pending slot and recheck after status notification.
  A longer contention interval still needs sustained qualification.
- [x] Reran each stripped storage test binary 10 times under
  `/usr/bin/time -l` with suite filters `published text query pins`,
  `published view survives` and `dense scoped snapshot keeps two tenant rankings`.
  Each invocation passed 40 tests with zero skips or leaks, including
  continuous replay, replacement, cancellation and revocation. Process
  maximum RSS ranged from 113,623,040 to 119,767,040 bytes on main and
  116,064,256 to 118,472,704 on v0.3.x. Independent test processes do
  not establish a bound on long-running compaction or disk retention.
- [x] `lake-native-source-test` (15). Reopen a sparse checkpoint in a
  new scratch directory and publish a second checkpoint. Before the fix
  the LSM parent sync reached above the overlay on main and failed with
  `InvalidNativeLakeFileRoot`. Ignore only scratch ancestor syncs. Reject
  sibling syncs and ordinary file reads above the root.
- [x] Verify a compatible Lake publication during an additive index
  rebuild. A new declaration changed the desired fingerprint and the
  public hybrid request returned 503 on main. Only statement selection
  may reconstruct the old subset from authenticated artifact names.
  Recompute the original digest over the entire previous definition,
  including schema, table and recipes. Store, source, credential and
  lease checks remain mandatory. A new index still needs its own artifact.
  On v0.3.x the immutable file reader also needed the main durability
  callback. It validates the file against the published directory and
  leaves writable overlay sync on native storage.
  `test_lake_sql.py -k native_remote_incremental_generations` passed
  four times per branch. This covers a one-hit text and vector page,
  projected fields, the sum over all candidates, concurrent declaration,
  file updates, deletion and restart. Incompatible recipe replacement
  and prolonged retention pressure remain separate gates.
- [x] Compile the complete HTTP binary. The v0.3.x storage client was
  missing the policy lease operation used by temporal reads. Match the
  versioned main contract and validate policy after releasing admission.

### Cross-shard review and open gates

The first main public binary with the kernel temporal callback (before
standalone admission) returned two torn hourly distributions in 117 plain
four-shard reads. Both preserved mass. Profile output identified the
legacy scan path. The indexed writer separately returned HTTP 202
`committed_pending`. Do not replay a committed stateless batch. Keep
this outcome distinct from an HTTP 503 or a proven mixed read.

The bounded 16-shard run produced 56 materialized responses, 22 HTTP
422s and two HTTP 503s. The backfill and both single-shard controls
passed. Replaying the four-shard quiet request against this same binary
with a mandatory shard-observation check failed with
`missing_shard_proof`. The main server at `520cb8db6e` then built with
`zig build antfly -Dstrip=true -j1`. Running
`pytest -q e2e/antfly/test_hourly_statement.py` against it passed four
controls and failed all four multi-owner cases before concurrent writes.
A reduced 96-row case also lacked shard observations for unbounded
reads and returned HTTP 422 for bounded reads. The HTTP schema router
binds the default text index for match-all, which excludes the resulting
request from primary reduction. Test shared admission through schema
routing and require the full workload before closing this gate.

- [x] Verify standalone routing on both branches. A non-replicated local
  owner has no frozen Raft proof. Admit a local cohort only under explicit
  standalone ownership and validate every range. Keep remote admission
  dependent on the frozen proof. Require a publication and freshness
  observation for every shard, including empty ranges.
- [ ] Remove remaining fresh reads from fallback. The pinned reduction
  must consume only the cohort's rows, or use its temporal partials and
  fold. Outside that path, `tryApplyTemporalOwnerAggregations` calls the
  first owner again. Provisioned and hosted full-result reruns can reopen
  storage with only an identity generation. The bound path without a
  lease also uses a new barriered search. An identity generation can
  survive an overwrite, so it cannot certify content consistency. Require
  an explicit decline before execution and select an exact pinned scan
  across all owners if any materialization is unavailable. For unsupported
  shapes without a safe scan, return an explicit unavailable result.
- [ ] Close the cold-frontier gap under sustained load and lost replay
  boundaries. Never treat matching maxima, per-shard freshness or separate
  successful observations as proof of simultaneous visibility. Capture
  an exact target vector while the existing primary fences overlap and
  transaction debt is clear. Use that vector to request compatible native
  readers at those exact revisions. Allow replay to advance independently
  after releasing the fences. Coalesce outstanding targets, charge the
  native retention budget and reacquire the entire vector if any owner
  loses the target. Test a cold coordinator, skewed replay, replacement
  and restart, plus a permanently paused owner. No query-history cache
  or separate application snapshot should be required for correctness.

### Named relations on main

A named aggregation can read a retriever list, the fused prefix,
candidates, or the returned page. Retain the shard result arrays until
the coordinator finishes all requested reductions. The ordinary
statement merger computes global list membership before paging. An ID
map borrows the original full rows, including losing candidates. Reject
duplicate owners and missing rows. Group only the IDs in each relation,
project the page after grouping and recheck authorization at delivery.
No additional owner request is needed to resolve a relation member.

For a single scored text list the first three hits can supply a page of
two at offset one without changing an exact total of 40. For hybrid
fusion, aggregating just the returned hits would silently omit members
of the component lists. The concurrent test changes a field omitted
from projection and compares the epoch in all four buckets to the
projected body. A mixed query collects the full filtered domain before
taking the named prefix. Require an exact filtered total and a three-row
page on one and three shards. All 15 HTTP cases passed with this check.
Graph expansion, score transforms and full-domain reduction over several
text-only lists remain separate qualification work. The v0.3.x API has
no named relation syntax.

### Compound hourly scans

Both lines reproduced HTTP 422 at 120,000 rows when a positive term
and an exclusion were added to the time range. The predicate required
a scan, but the coordinator only used its per-owner fold after a
materialization declined. Direct primary reductions went through the
flat row ceiling instead. Select the fold by the output algebra.
Require flat, unsorted, unclipped date counts with min_doc_count 1.
Keep owner page limits, duplicate identity rejection, workspace limits
and explicit request budgets. Timestamp mass is an additional check
only when the source range proves every row belongs in a bucket.

Run `python -m pytest -q e2e/antfly/test_hourly_statement.py -k
'distributed or bounded_scan or empty_ranges'` in each Zig tree with
the local server. The unbounded control must now succeed. All five focused
cases passed on main in 207.42 s and v0.3.x in 222.23 s. Both stripped
server builds and both sets of 15 coordinator and contract checks
passed. Native Sources passed seven checks per branch including restart.
The main aggregation suite passed 15 cases and v0.3.x passed 10.

### Commit ordering audit for #2172

The write coordinator in `api/table_writes.zig` passes the start value
through `distributed_txn.commitVersion`. The embedded
`api/transaction_contract.zig` computes a checked successor of the start
value. This does not close a timestamp against later decisions or
establish that every earlier transaction has applied on every owner.
A completion certificate binds one manifest and its resolutions.
An effect sequence names a committed frame in its own namespace.
It must not be interpreted as a derived-index replay sequence.

The existing storage admission path already checks durable debt.
`tryPrimaryReadFence` excludes mutation and replay during capture and
`statementReadHasDebt` checks external barriers and unresolved intents.
The overlap of these fences proves a target vector even on cold start.
Once the fences drop, `alignAtFence` can use that exact vector only if
each pin still names the corresponding owner, range, schema and document
identity. Replay can skip a target. A permanently lagging owner may
never supply it.

A durable head records a previously fenced cut. The metadata state
machine checks incarnation, definition, transition generation, full
range coverage, placement, replica root and predecessor. A route reset
must preserve surviving sequence domains. On a cold miss the coordinator
reads through a metadata barrier after releasing storage fences. It
checks native domain, identity, revision and placement against retained
pins. Treat an unsupported owner or unavailable evidence as a miss.
Never infer consent, retention or index coverage from the head.
The writer path still needs decoder negotiation and independently
verified owner evidence before enabling live publication.

To prove an older vector without a certified cut, each owner needs a complete
mapping from the selected native cut through the fenced target to
committed effects, including empty resolutions. Match each atomic
decision across all participating ranges. Reject gaps, retired history,
topology transitions and missing participants. The coordinator must
also preserve causal ordering of independent writes. Until that proof
exists, a cold coordinator must reacquire a compatible cut or fail.
Never infer compatibility from equal lag, group count or token contents.

### Distributed minimum revisions

Pass the previous result's opaque `revision_token` back in
`consistency.minimum_revision_token` with mode `at_least`. Numeric
`minimum_revision` remains available for existing scalar callers.
The token retains no readers. It names a lower bound, never an exact
snapshot, authorization or proof of atomic visibility.

A distributed rev2 token binds the ordered group and range cover, table,
topology epoch and each physical sequence domain. Include the metadata
group and incarnation when available. Validate the selected owners after
releasing the fences and before waiting on local floors. If a leader
change selects a different physical root, reject the old local position.
Portable floors require evidence that the new reader covers the original
replicated mutations. A local replay counter cannot supply that evidence.
A checksum detects corruption. It conveys no privilege.
Local scalar rev2 tokens include a domain digest of the durable owner
root. Unidentified roots cannot issue them. A legacy scalar token has
no lineage and fails admission. Preserve explicit numeric floors for
callers using local sequences. Unbound rev1 vectors cannot resume local replay positions. A full rollback that copies the root identity, replica continuity,
and write receipt issuance still need independent evidence.
The coordinator validates the exact group set and checks each pinned
reader independently. Workers never wait for an individual floor under
the acquisition fence. Release insufficient cohorts before waiting.

- [ ] Verify opaque bounds, malformed inputs, timeouts, writer progress,
  text, hybrid and terms on both branches.
- [x] The 12-case hourly runs above reuse an observed token in both
  accelerated and exact compound scan paths. The quiet responses have
  identical per-owner revisions, token and buckets, including empty ranges.

### Fenced primary history

The routing generation now witnesses primary vectors independently of
which index the caller requested. A digest covers each ordered owner,
range, schema, identity generation, open incarnation and revision.
The sum of revisions only addresses sparse history within the supported
lag window. It cannot prove consistency. Capture records the fenced
target even while derived readers lag. No grants or snapshots are cached.
Cold routes and combinations never observed under a fence still require
a compatible read or fail closed. This supersedes the four-entry cache.

Both branches passed six ranked coordinator cases and the retained
snapshot suites (13 on main, 16 on v0.3.x), including lag, wraparound
and equal-sum incompatible vectors. The hourly workload is a separate
release gate and these coordinator tests do not qualify it.

## Historical implementation notes and test recipes

Only the main conversation runs Zig builds. Wait for each process to exit, including after a compiler error. Use one build process across all worktrees.
Run these in order from the first checkout’s `zig` directory, then repeat
in the second checkout. Each invocation has its own job limit.

```sh
zig build antfly-storage-db-text-query-test -Dstrip=true -j1 --summary all
zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all
zig build antfly-api-retained-snapshot-test -Dstrip=true -j1 --summary all
```

The first target covers Lite and LSM. The second exercises one and two
resident owners and validates scalar and per-shard metadata. The third
exercises the owner registry, transport and cancellation lifetime.

### Routed ranked query validation

Use the ranked cohort target above to exercise the coordinator with two
physical databases and one loopback peer. The test resolves both leader
orders from a prepared span and verifies cleanup after partial acquisition.
It also checks single-field and ID-only pages, caller-specified candidate
limits and overlapping primary keys. The ownership check detects duplicates
among returned candidates. Before ranked fanout, the provisioned and hosted query paths compare
the full route with the same pinned routing session that produced it.
The session verifies adjacency and both unbounded ends when indexing
a table. The coordinator checks this proof, table ID, topology epoch,
ordered owner list and document identity namespaces. It uses the original
range records because compact routes omit key boundaries. No additional
catalog read is required. The embedded ownership mask excludes residual
rows during movement. Check the captured interval against this plan before
using the readers. Lagging multi-owner cuts remain
unavailable pending a shared transaction frontier.

The native ranked read callback requires rebuilding the storage engine,
adapter and consumers together. Check the production units sequentially.

```sh
zig build runtime-unit-storage-engine -Dstrip=true -j1 --summary all
zig build runtime-unit-storage-adapter -Dstrip=true -j1 --summary all
zig build runtime-unit-api_kernel -Dstrip=true -j1 --summary all
zig build runtime-unit-distributed -Dstrip=true -j1 --summary all
```

### Ranked owner handoff

- [x] Capture a ranked reader at a short physical fence, reject incompatible schema, release the fence and finish a write before scoring. Both branches passed the five ranked cohort cases, including cancellation after a successful page.
- [x] Verify retained owner admission, expiry, authorization revision changes, transport cleanup and independent cancellation controls using the owner fixture on both branches.
- [x] Combine physical local and loopback remote full-text readers after writes on both owners. Verify scope filtering, global scores, projection, original document value, distinct revisions and release.
- [x] Begin row-policy publication with local and remote pins open. Check that neither returns new statistics or results after revocation. Reject a changed registry scope during the last validation RPC.
- [x] Check revocation during ordinary scoring and on a reused transaction. Both branches passed all five ranked cohort tests with no leaks.
- [x] Exercise production participant callbacks against two databases. Both branches passed six consecutive failures after remote pin transfer against four registry slots, followed by successful scoring. The fixture supplies resolved routes and uses stale admission.
- [x] Check single-field and ID-only projection on both owners. Both branches rejected two hits with a one-candidate limit, exposed no partial shard metadata and returned the original results with a two-candidate limit.
- [x] Exercise acquisition from a prepared full span with local and remote group leader resolution. Both branches passed with the production encoder and router, a fixture leader map and an in-process transport.
- [x] Reject overlapping owner candidates before merging ranked results. Two owners returning different values for the same key fail without shard metadata on both branches.
- [x] Verify that dispatch rejects process-local filters and tie ordering before capturing any owner. Each branch passed five ranked cases and the Apache source boundary check.
- [x] Compile descriptor 89 on main and 47 on v0.3.x with the storage adapter, API kernel and distributed unit. This checks the production archives at main `afd12be7b3` and v0.3.x `28b12c5956`. Linked execution and changes after those commits require separate verification.
- [x] Verify hosted and provisioned wire output on a shared route. The loopback owner changes its scope revision at final validation. Both paths reject the page before the delivery sink starts. Fresh requests return one observation per group and only the requested fields. This verifies scope enforcement with the fixture identity. Real provider authorization remains separate.
- [x] Charge the remote reader and request allocations to one stable 16 MiB budget. The retained-owner fixture limits remaining capacity to zero, expects an admission error and successfully pins after restoring capacity without reacquiring the capture fence. Shared page retention requires separate storage accounting.
- [x] Run all three stripped targets in sequence. Main passed 5 ranked, 11 retained and 47 storage cases. The release branch passed 5 ranked, 14 retained and 47 storage cases. No failures, skips or leaks were reported.
- [x] Verify routed row-only reduction on both hosted and provisioned paths. A sum of 5 covers both scoped documents at offset 1 with a one-hit page. Single-field and IDs-only projections, late revocation and read-only reopening pass on both branches. Joins and background statistics require additional pinned readers and remain outside this path.
- [x] Recompile distributed, API kernel, storage adapter and storage engine at `96bf09d415` and `42878d0e05`. All eight production units passed.
- [x] Run `zig build opaque-read-session-abi-integration-test -Dstrip=true -j1 --summary all`. All seven cases passed on each branch. The separately compiled client captured revision 1, released its fence, replaced the matching row with full-index synchronization and scored the old term with the retained document. The client saw cancellation across the boundary. After release, a fresh search found the replacement. The Darwin linker warned about duplicate sanitizer symbols. Both executables completed without reported leaks.
- [x] Measure peak temporary allocations and the surviving page after reduction across 130 rows and eight concurrent full-index replacements. Check both budgets return to zero.
- [ ] Measure process and storage retention over sustained ingestion beyond this bounded allocator test.
- [x] Route full-text ranking through local and remote pins. Check projection, per-shard identity, candidate counts and duplicate returned keys. Bound reduction allocations and release remote statistics before advancing to the next owner.
- [x] Certify catalog coverage across the full domain before ranked fanout. Both branches passed six focused cases. The routing regression checks adjacency, gaps, overlaps, empty intervals, missing owners, changed shard identity and deadline expiry.
- [x] Exclude moved rows before ranking and aggregation. Exercise a transfer with both physical copies still present and hybrid readers retained across a range change on Lite and LSM.
- [x] Compare the physical interval in every ranked pin with the catalog before collecting statistics. This runs on the reader set, independently of hit count. Check that a mismatched peer cannot start the response sink.
- [x] Exercise scoped in-process RPC, revocation, partial owner failure and certified replay lag with two real databases. Require the exact previously coordinated publications, including every named text component.
- [ ] Verify authenticated network transport and owner replacement under sustained writes.

Keep this list aligned on main and v0.3.x. Check a row only when its stated scope has passing evidence on both branches. Record the regression, measured limits and any unsupported paths below. Release and production rollout are separate.

### Active capability — statement-consistent aggregations

- [x] Compute primary text buckets and nested metrics over the complete scoped domain on Lite and LSM. Preserve the original page and projection during replacement. See the primary aggregation section for embedded and bound API checks.
- [x] Union primary text matches with one dense window on Lite and LSM. Deduplicate overlaps and preserve filters and freshness through replay lag.
- [x] Verify deletion during paused vector replay on both dense and hybrid statements. On both branches 33 tests passed, followed by 20 rounds of four deletion cases per branch. The lagging hybrid sum is 10. After convergence the restricted sum is 2 and the unfiltered sum is 102. The vector-only window switches from the deleted winner to the surviving row.
- [x] Verify hybrid significant-term counts and scores on Lite and LSM during physical text replacement. See the scoped background regression below.
- [x] Reduce standalone vector windows against their captured primary rows. Verify projected and omitted documents and minimum revision waits.
- [x] Compute significant terms over scoped source parents for a single asset or passage stream on both embedded engines.
- [x] Reduce grouped scalar assets and passages by source parent. Check projected labels across replacement and paused replay.
- [x] Verify key inclusion, exclusion and explicit empty scope during independent vector replay, including aggregation.
- [x] Verify multiple vector lists with one text reader, including duplicate physical indexes, independent replay and pressure.
- [x] Verify the pending primary enrollment race and repeat mixed reads on both engines.
- [x] Verify standalone multi-vector capture on both engines during replay, with key filtering, aggregation, offsets and minimum revisions.
- [x] Verify named primary text indexes on one owner, including skewed replay, deletion, slow readers and aggregate pages.
- [x] Verify mixed multi-text and vector search on a single owner, both replay orders and multiple named lists in API responses.
- [x] Verify cancellation while waiting to acquire the joint publication lock.
- [x] Qualify per-list statistics, field projection and highlighting with two named indexes on fenced resident shards.
- [x] Cover nonresident local text owners with stable storage for statement readers.
- [x] Rank source groups across locally routed shards. Expand scalar assets and passages for global winners on the captured reader. Verify scoped population counts and numeric sums after concurrent deletes and updates.
- [x] Select document-extraction unit groups across local owners and merge their pinned child evidence. Cover exact counts, lower bounds, overlapping owners, stale fingerprints and local hydration.
- [x] Verify unit-only rows and identity-only results, including omission of internal metadata, and split posting versus payload placement on local databases.
- [x] Aggregate complete unit populations on one owner and across local owners. Verify split payloads, overlapping inputs and candidate rejection.
- [ ] Qualify disjoint primary placement, unit background statistics, joins and remote readers.
- [x] Verify empty domains, count-only queries and cancellation between ranking and primary text reduction.
- [x] Reduce zero and nonempty count-only vector and hybrid windows and verify automatic publication after a deletion on Lite and LSM.
- [x] Check aggregation union revision agreement, split hydration ownership and cleanup at each allocation failure.
- [x] Verify cancellation during statistics merge and cleanup on every allocation failure. Four API cases and twelve extra resident repetitions passed on each branch.
- [x] Verify scoped significant terms on named text lists with an explicit complete primary reader on each shard.
- [x] Check the aggregate candidate limit across resident owners and cleanup after the second owner rejects admission.
- [x] Verify candidate limits on reopened readers and partial acquisition cleanup on uncached and cached roots.
- [x] Verify caller-supplied candidate limits and partial cleanup for remote owners on a two-owner loopback request.
- [x] Check independent index sets during a concurrent replay stall.
- [x] Apply parent key restrictions and structured filters together for a single asset or passage stream under replacement and replay lag.
- [x] Highlight each named text list from its retained analyzer and hydrate excerpts after deletion on Lite and LSM.
- [x] Verify implicit and explicit primary aggregation in the Lite C API, including freshness during paused replay. Verify text, count-only, vector and hybrid responses via the bound API.
- [x] Pin term statistics and identity visibility through deletion. Main `2d356d758f` and v0.3.x `6207f25673` passed 33 storage tests each and 30 additional rounds per engine and branch. The stripped reader suites also passed 74 and 71 cases respectively, including 200 extra statistics cases combined.
- [x] Encode per-shard observations. Main `e541cfbc3d` and v0.3.x `755ed582b4` passed schema regeneration and the published consistency contract suites. The checks cover duplicate owners, revisions above target, contradictory scalar observations and unsupported minimum revisions.
- [x] Verify a single fenced statement across statistics, scoring, hydration and metrics on two writable resident owners. Main `cf4dbcb198` and v0.3.x `d0608b629f` passed the focused two-DB test and ten additional repetitions each. The test captures unequal sequences, releases all fences, deletes one hit and updates another before scoring. It verifies equal global scores, per-shard revisions and the sum before and after paging. Both aggregation suites passed 21 cases during implementation.
- [x] Qualify restricted document statistics, projected pages and count-only aggregation in the same two-owner test. Each branch passed the focused build and 20 repetitions. The test excludes a second match before statistics and scoring, projects away the metric input and checks that count-only and projected responses retain the same sum.
- [x] Check agreement on the indexed field across two resident owners and include the projection and explicit index name in each group observation. Main and v0.3.x passed the two query contract cases and the two-owner test in `antfly-api-ranked-cohort-test`.
- [x] Combine scoped significant-term populations and scores on fenced resident text owners. Both branches passed 35 storage tests, the stripped ranked cohort target and ten additional two-owner runs with no leaks or logged errors.
- [x] Recheck Lake frontiers with `zig build lake-text-frontier-test -Dstrip=true -j1`. Main `1c3b38c083` and v0.3.x `985b61bb6b` passed 39 local and 136 API cases each. The hybrid reduction fixture simulates its component hits.
- [ ] Verify hosted and provisioned responses and cross-shard domain consistency. Exercise Lake with actual hybrid components under replacement.
- [x] Bound numeric reduction body batches on primary, vector and composed statement paths. Verify page output, metrics-only requests, cancellation and missing values.
- [x] Qualify resident numeric reduction without collecting every stored body. Verify projected highlights, offset, count-only and full-domain totals.
- [x] Validate each unit body once per hydration. Reuse its parsed fields for public projection. Check cleanup with only 1 KiB of working memory left.
- [x] Charge unit rows and numeric scratch to the aggregation working set. Exercise rejection and retry on the same captured readers.
- [x] Include bucket construction and owned result labels in the embedded reduction budget. Verify parent and unit pressure recovery on two local owners.
- [x] Compare native versions in alternating order with identical bucket workloads.
- [x] Rank eligible projected text bucket pages once. Keep the exact domain until reduction, then trim and project.
- [x] Measure terms bucket peak and release under concurrent ingestion on Lite and LSM.
- [ ] Extend ingestion measurements to large aggregation domains, including candidate collection and retained response memory.

### Scoped background regression

On top of main `665515db84` and v0.3.x `7ff41c818b`, the new regression first
observed three occurrences of the tenant label after updating one of two
matching documents. This reproduced on both engines and branches. A dictionary
frequency includes obsolete postings before compaction. That made the numerator
incompatible with the live population. Count visible postings for unfiltered
backgrounds and intersect filtered backgrounds with the statement's ordinal
scope. Apply the same scope at nested levels, including count-only requests.
Keep BM25 scoring statistics separate.

The test pauses a hybrid query after fusion, updates two rows, advances replay
and activates a shadow full-text index before releasing the old reader.
The dense admission ends after fusion. Primary rows, schema, analyzer and
text visibility remain pinned during reduction. Check the original JLH score,
a narrower analyzed background, replacement counts and subsequent deletion.
A standalone dense statement cannot supply this text background. The
aggregation suite also injects allocation failures during key ownership
transfer and rejects a candidate window of 100001 against a 100000 limit.

An initial 20-round stress run stopped at round 17 on v0.3.x. One replacement
yielded inside a 500 ms activation budget. This is inconclusive about reader
blocking. The test now uses a five-second activation budget and a 15-second
reader timeout, and requires replacement to finish before releasing the
reader. Both branches also logged a canceled WAL open during replay testing.
The old drain could return with a merge in flight. Check the scheduler under
apply, release both gates while waiting and require zero in-flight and failed
merges at teardown. Cancellation was observed locally, without a production
trace connecting it to a search failure.

From each branch's zig directory run
`zig build antfly-storage-db-text-query-test -Dstrip=true -j1 --summary all`.
Both branches passed 35 cases. Reusing the stripped test executable with
`--suite-filter` for hybrid aggregation, aggregation rows, standalone vector,
owned term allocation and continuous replay, each branch then passed 20
sequential rounds of eight tests. Across the 320 cases no errors were logged,
no reader timed out and the allocator reported no leaks.

For resident distributed execution, each participating statement lends
its own immutable text reader, field analyzers and resolved scope. A reduction
visits one local bitmap at a time and sums counts for each candidate term.
It computes one score after merging counts. Document numbers are never
compared between shards. Incompatible analyzers fail the operation. The
two-owner regression pins both readers, deletes one matching row and
updates another. The excluded row contributes to neither population. The
whole visible background has four rows, two matches and a JLH score of one.
The analyzed subset has two rows, two matches and a score of zero. Both
cases request no returned documents. This covers local resident groups.
Cross-process acquisition and Lake background readers remain open.

### Native statement ownership

- [x] Exercise single primary text, single dense and one text plus one dense reader on Lite and LSM independently of Cloud. Check projected documents and writer progress during paused reads.
- [x] Verify primary highlights, omitted source fields and cancellation on both engines.
- [ ] Finish consistent defaults across all ranked shapes, including derived highlights, deferred projection and scoped predicates. Bind schema, identity, primary and all index readers once. Release apply before execution.
- [x] Share deletion masks by immutable revision. Preserve mapping lifetime across composed reader retirement and cancelled capture.
- [x] Account for statement arrays and shared deletion masks. Exercise hard-pressure and age-based retirement in a vector-only catalog while a reader retains its own pin.
- [x] Reserve deferred unlink capacity before publication and drain a burst larger than the old 256-entry queue. A reader delayed one of 258 files while the other 257 were reclaimed. Verify abort and allocation failure. Main `1a10c12a17` passed 52 tests and v0.3.x `54ca46f741` passed 42. Both passed ten extra rounds of six lifetime tests.
- [x] Exercise dense generation file accounting, shared pins and reclamation on both branches. The expanded 34-test suite includes two-tenant physical publication, a third simultaneous generation, a smaller replacement at its exact byte limit and rejection under a zero overlap budget.
- [ ] Measure page and obsolete file retention, allocator overhead and sustained compaction under pressure.
- [ ] Close missed publication windows during ingestion and index replacement. Coalesce replay work, preserve the last compatible view and account for retained pages, segments and obsolete files without per-commit pins or database copies.
- [x] Stop implicit full-text fallback at admission. Check late errors from text and vector reductions after satisfying a minimum revision. See statement admission and execution below.
- [ ] Verify bounded minimum waits, optional retained snapshots, and separate consistency and freshness diagnostics across supported routes.
- [x] Validate retained range partitions before fanout. Bind the Lake WAL overlay to the selected immutable publication and exercise pinned text reductions.
- [ ] Coordinate ordinary distributed reads across shards. Prove rank, reduction and hydration share a compatible frontier, including partial acquisition cleanup and replacement.
- [x] Exercise catalog revocation during a valid two-shard result through the shared grepaf client. Main `94599f91f2` suppressed hits and shard diagnostics in both output modes. Three runs also passed the inference tests for revocation before and during generation.
- [x] Recheck distributed ranked leases at handoff after spill preparation, before typed consumption and before returning buffered JSON. Revalidate the physical policy on remote stats and search replies.
- [x] Keep a live policy lease for single-owner delivery, including a separate current authority for retained data. Reject changes during spill before sending headers. Drop aggregation and database references before transport backpressure.
- [x] Recheck prepared Lake cut validity and per-request cancellation at delivery. Test current grants through physical aliases, API key and owner filters, and denial during spill on hosted and provisioned coordinator paths.
- [x] Verify provider decisions at delivery using shared Sources main `300bd9652a` and grepaf `07321254d1`. Both Drive fixtures previously returned success after simulated provider revocation with a stable catalog. They now reject delivery. See the viewer authorization contract in main's collaboration sources design.
- [ ] Combine these checks under sustained concurrent user changes, routed replacement and actual provider revocation. Verify joined and composed response boundaries independently.

### Qualification and consumers

- [ ] Repeat embedded concurrency tests with continuous ingestion, slow readers, updates, deletes, replacement, cancellation and revocation. Require zero mixed revisions, unauthorized results or spurious rebuilding failures, writer progress and eventual convergence.
- [x] Compare read-only and paced mixed-load throughput and p99 on both branches in stripped Debug builds. See the eight-round statement benchmark.
- [ ] Profile the read-only deficit and compare optimized builds at matched load. Bound memory and disk retention and verify recovery after restart.
- [ ] Once storage evidence holds, remove normal Sources index probes, generation comparisons and consistency retries. Verify compatibility with older servers.
- [ ] Keep publication and authorization in Colony. Verify JobsAF scheduling, progress, partial import recovery and provider permission renewal.
- [x] Verify the shared client contract locally. Main’s stripped grepaf passed terminal and JSON checks against the Sources HTTP handler and a simulated two-shard response, with one scoped query per invocation. Nectar passed 23 hosted checks. Colony passed 78 distinct fixture checks. See Colony `docs/dev/connected-source-search.md` for revisions and scope. These consumers are shared across engine branches.
- [ ] Verify grepaf and Nectar use public search and freshness diagnostics. Test Engineering, private Drive, Gmail, Calendar and delegated Slack across users. Separate confirmed production findings from local reproductions.

### Pagination on a pinned statement

- [x] Verify nonzero offsets through the bound API and storage on both branches. All four focused API cases passed on each branch with explicit and implicit text and hybrid pages.

On main `8e98eafd1b` and v0.3.x `bdedf3a4de`, a nonzero offset
made explicit text reads fail with `UnsupportedQueryRequest`. Implicit
hybrid reads lost revision metadata. Both branches passed 31 of 35
storage tests with these regressions added. Simply admitting the offset
produced the wrong hybrid winner on both engines.

The text retriever and hybrid components now rank a common prefix of
`offset + limit` with checked arithmetic. The reduction uses that original
candidate window and all scoped text matches. The statement slices the
final page once, before highlighting, projection and expansion. The
prefix check compares actual ranked keys instead of assuming equal scores
sort alphabetically. Both candidate documents change during a paused
second-page read. The old page must return its original projection and
nested sum of 5. The next statement sees the update and sum of 9.
The storage suite passed 35/35 per branch, including a page beyond
the end and overflow rejection. This provides single-statement consistency.
Separate HTTP pages still need a retained snapshot for a stable cursor.

### Statement admission and execution

The local owner selects the executor before ranking. It can decline an
implicit request when the shape requires the leased executor. An explicit
published request must propagate an unsupported shape. Once a reader has
been acquired, a failed scoped predicate, ranking pass or reduction must
propagate its error. Waiting for a minimum revision only applies while
acquiring a compatible reader. Retrying a failed reduction can otherwise
switch revisions after the caller's requested frontier was already met.

On main `5fd9ae5f29` and v0.3.x `657e777b97`, a synthetic failure after
ranking caused both Lite and LSM to return a second executor's result.
Each stripped storage run reported 33 passes and two failures
(`TestUnexpectedLegacyRetry`). With fallback limited to capture, each
passed all 35 tests with zero leaks or skips. The test consumes a one-shot
error so a retry cannot accidentally look like error propagation.
This is local evidence of an executor selection defect. It does not
establish which error occurred on a hosted request.

The aggregation API asks the owner for an optional statement result.
Only a decline before execution lets an implicit request use a lease.
The native interface now has a matching entry and descriptor version
88 on main and 46 on v0.3.x. Rebuild the storage archive with its consumer.
Both branches passed the four focused ranked API tests, including an
unsupported offset, a late reduction failure and a normal two-owner query.
These tests exercise the embedded path. The separate archive also compiled
on both branches with `zig build runtime-unit-storage-engine -Dstrip=true -j1`
(24/24 steps each, compiler MaxRSS 5G on main and 3G on v0.3.x).
The archive check does not run a linked server.

The separate standalone vector wait loop also retried a reduction
after ranking. On main `7bb0748197` and v0.3.x `2525251026`, inject
`IndexRebuilding` once into a vector sum after revision 2 is searchable.
Both engines incorrectly returned success on a second attempt. Each
branch reported 33 passes and two `TestUnexpectedVectorRetry` failures.
The same fixture checks a real minimum-revision timeout while replay
is paused and successful admission after convergence.

With vector waits restricted to admission, the stripped suite passed
35/35 on each branch without skips or leaks. This check covers ordinary
replay lag and late reduction failures. Dense generation repair and
primary mapping fallback remain separate paths to qualify.

### Distributed publication evidence

The coordinator compares participant projections before releasing their
results. A conflict fails the statement. The merged response owns the copied
descriptor, parsed once into the response arena and shared by the per-group
observations. Omit scalar freshness for distributed reads. The encoder
requires one observation per participant, unique nonzero IDs and a read
revision no greater than that group's target.

The federated Sources client on main accepts the shard evidence on its
explicitly enabled published path. Each projection must bind the requested
stream. A partial status, contradictory freshness, mixed scalar and vector
evidence, or missing projection rejects the response without a retry. Sources
passes the separate observations as `shard_freshness` to clients. Nectar
`21f83cb` displays the number of lagging shards and rejects other sources'
outcomes. All 23 hosted tests passed, as did TypeScript checking.
On main `07321254d1` the full Go Sources package passed. The grepaf target
`zig build grep-unit -Dgrep-test-filter="ranked freshness" -Dstrip=true -j1`
passed 50 tests including independent counters and duplicate group rejection.
The v0.3.x branch has no corresponding federated client. These local proofs
do not enable negotiation for unsupported deployments.

### Statement ownership across shards (under qualification)

The provisioned local coordinator leases every resident owner under the routing snapshot before attempting capture. It must hold the primary and replay fences on all of them at one instant. Each pin must match its own current target, table, group, schema and routing epoch. Local revision counters can differ. Partial capture releases the fences and every acquired reference. A successful capture releases all fences before term statistics, scoring, hydration or reduction. Physical leases remain until the response is encoded.

The coordinator gathers term statistics from those readers, merges statistics once and uses them for every shard. A full-domain aggregation must fit the configured candidate budget and have an exact hit count before paging. The public response can carry per-shard observations in `shard_reads`. There is no fabricated scalar revision. Supporting lag in the response format does not establish a compatible lagging cut on multiple shards.

The first implementation covers local resident primary text readers. Cross-process ownership, independently lagging replicas, minimum revision tokens, derived field projections and remote vector fusion need additional coordination. A compatible lagging cut must preserve dependencies across transactions. Reusing arbitrary previous cuts from different owners would break that guarantee.

A deletion exposed a separate problem in both embedded engines. The new test captured revision 2 with three rows, collected term statistics, deleted a row and finished scoring. The held statement returned the expected total of 109. A fresh query fell back to legacy execution with two hits, no observed revision and no statement metrics. An explicit length assertion replaced the test’s out-of-bounds access. The regression now requires revision 3, a sum of 9, and a scoped sum of 2. Visibility must come from the identity records in the same native primary read as hydration.

## Contract and rollout

A ranked read can be consistent and behind. The reader must see the same document versions during scoring, filtering, grouping, highlighting and projection. Source authorization is always current and is checked again before delivery.

The embedded text executor can query a published pair of index snapshot and primary read transaction. The Go Sources adapter can consume a runtime proof. The DB selects a statement snapshot by default for eligible primary full-text reads. Eligible snapshot-backed dense reads also report their observed revision. An explicit published request requires a valid proof. The text path pins the primary transaction, schema and immutable text reader under the apply boundary and releases that boundary before scoring. During replay an eligible query can fork the previous compatible primary and text snapshot. The response reports its revision separately from the committed target. An explicit minimum revision waits outside the boundary until the request deadline, with a one-second default. The vector path reports a proof only for a compatible graph, block and primary snapshot. Eligible hybrid reads require all three vector participants to agree with the text and primary revision.

The default text path accepts one match, phrase or term query with a compatible projection and complete identity visibility. Unsupported implicit shapes continue through ordinary execution without claiming consistency. An admitted text statement during replay without a compatible pair requests publication and returns IndexRebuilding until one is ready. The response includes consistency and freshness only when storage supplies the evidence. In particular, a successful unfiltered primary query does not certify scoped Sources queries. The embedded statement supports document key inclusion and exclusion and exact structured predicates covered by the pinned text reader. An empty positive key list selects zero rows. An explicit published query fails if either predicate lacks exact coverage. Source grouping on a primary text index is a single document per group. A single chunk stream supports source grouping with per-parent expansion. Multiple artifact streams, unit grouping and authorization callbacks still need independent verification. Keep capability negotiation off until the owner and the transport meet the following contract. A successful health check, a version string or support for retained cursors is insufficient evidence.

The scoped replacement regression matches tenant and page together while replacing the page. It checks key exclusions, duplicate keys and empty scopes. Both branches passed 15 repeated scoped runs and 30 mixed runs each with the mixed fixture’s merge worker enabled. These checks exercise embedded requests. A second regression sends both ungrouped and source-grouped requests through public parsing, worker encoding and decoding, embedded execution and public response encoding. It checks that the projected document omits unrequested fields and that a field-bound text index reports its name, type, field, observed revision and target revision. Projection can run after ranking only with the original statement transaction and schema or its captured document bytes. The concurrent replacement regression also starts from a parsed public request.

Both focused suites passed 15 tests with zero leaks. The public projection and concurrent replacement regressions each passed 15 additional runs per branch. Main logged a deferred directory sync on cancellation during the mixed fixture. The Go Sources ranked and permission tests passed separately. These results do not cover a networked coordinator, chunk-backed retrieval, provider permission changes or distributed agreement.

## Embedded hybrid statements

One primary full-text query and one named dense query can use the native statement path with authoritative HBC postings and external vector blocks. Admission runs under the shared apply boundary. It binds the visible identity generation, schema, primary row transaction and text reader, then requires the graph, vector blocks and vector metadata transaction to cover exactly the same revision. The executor releases the apply boundary before resolving predicates, ranking either component or loading documents. The catalog lease protects the vector index lifetime.

The ordinary serial composition executor merges the ranked lists. Exact shared predicates are evaluated once on the pinned text reader and translated to document ordinals for both components. Fusion reads projected fields through the statement transaction. The dense owner retains the last compatible pair published by replay or observed by a hybrid statement. It holds references to the immutable HBC generation, vector blocks and the text reader with its native primary transaction. A later query can fork the pair while either participant lags, even after text-only reads have advanced. It returns the earlier read revision and the current target. Each fork has its own cursor and vector loading session. The text binding, identity requirement, minimum revision and retention gates still apply.

The pair shares the dense generation pin budget. Text retention sweeps, hard pressure during a sweep, portable publication and catalog teardown release owner pins. Compaction can evict an older pair to admit a smaller successor. Active readers retain their own references.

Replay can seed the first view without a query. After a worker advances its watermark, the primary text owner checks a native transaction against that exact journal sequence under the text writer fence. It reads visibility from the same transaction. An outstanding requested boundary takes precedence. With an existing compatible view, idle sampling skips the next 63 revisions to avoid pinning every commit. The second worker to finish can pair the default primary text reader with native vector blocks and HBC postings, whichever component finishes first.

This is one retained pairing per dense index. A different text partner may displace it. Publication is best effort. Contended admission or a primary already ahead of replay can leave a cold query without a view. Nondefault text partners, index replacement, multi-vector plans, permission revocation and distributed execution still need separate coverage.

The embedded regression `published text query pins hybrid ranking and hydration during replacement` starts with distinct text and vector winners. It suspends readers after capture while a fully indexed batch changes the vector winner and replaces projected fields. The filtered reader must exclude the nearest vector outside its scope. After release, the next search must see the replacement. Before wiring the executor, the explicit published request failed with UnsupportedQueryRequest on main at `e1496dde03` and v0.3.x at `b332a192a1`.

At `f97cd520bd` and `cb79f57c85`, pausing vector replay and advancing a text-only query to the target reproduced IndexRebuilding on the next hybrid read. The extended regression checks that filtered and unfiltered queries continue to return the previous pair until replay catches up.

On each branch, `zig build antfly-storage-db-text-query-test -Dstrip=true -j2` passed all 18 tests without reported leaks. The extended hybrid regression passed another 50 runs per branch. It checks simultaneous filtered and unfiltered readers, paused vector replay, a current identity fence, bounded minimum revision timeout, convergence and a reader surviving retention sweep eviction.

### First query during vector lag

Before the replay hook, `abaf6a10e9` and `825c3c9150` failed with NoAutomaticHybridPublication. The test observes a pair directly at the storage owner without issuing any queries, pauses vector replay, writes a replacement and advances text replay. The first hybrid query must return the original page and report the newer target. A query after convergence must return the replacement. The 19-test suite passed on each branch without reported leaks. The new regression passed another 100 times per branch.

A separate Debug text benchmark ran 4,096 reads per case with a 200 writes/s ceiling. Each cell gives reads/s and p99 in microseconds. The mixed cases achieved 111–192 writes/s. Native mixed queries saw zero mismatches and at most two revisions of lag. The locked baseline returned 2,089–3,035 mismatches per mixed case. One retired segment directory sync was deferred on cancellation on v0.3.x. These figures measure the text workload with the publication hook installed.

| Branch and engine | Locked read-only | Native read-only | Locked mixed | Native mixed |
|---|---|---|---|---|
| main LSM | 12094 / 130 | 11756 / 106 | 5830 / 1208 | 6848 / 611 |
| main Lite | 10610 / 173 | 9828 / 223 | 2695 / 955 | 3410 / 559 |
| v0.3.x LSM | 11622 / 122 | 11738 / 115 | 4319 / 1606 | 6981 / 654 |
| v0.3.x Lite | 10153 / 133 | 10349 / 157 | 2790 / 2219 | 5755 / 1249 |

### Single-file Lite hybrid reads

Lite pins the native posting transaction at the compatible checkpoint. The retained pair owns that root. After admission each reader forks private transactions from the root and uses the generation's lazily initialized HBC scoring runtime. The last reference closes the runtime before releasing the root. The node cache is capped at 64 entries. This caps one cache, leaving total retained bytes and obsolete file pressure to be measured.

The embedded suite passed 21 tests per branch. Both single-file cases passed 50 more times per branch, covering the first query during replay lag and document replacement between ranking and hydration. Index replacement is still a separate test requirement.

Set `ANTFLY_BENCH_HYBRID=1` on the storage DB text query suite to run 1,024 reads per path after convergence. The Debug run below uses one row, the locked executor with a prebound request first and the ordinary native search entry point second. Values are reads/s and p99 in microseconds. The difference includes request binding and admission. This comparison does not isolate runtime reuse.

| Branch and engine | Locked read-only | Native read-only |
|---|---|---|
| main LSM | 5179 / 306 | 4432 / 343 |
| main Lite | 4882 / 258 | 4314 / 304 |
| v0.3.x LSM | 5333 / 316 | 4380 / 275 |
| v0.3.x Lite | 4500 / 283 | 3195 / 565 |

All native cases lost throughput in this run. Profile transaction acquisition on v0.3.x Lite and repeat with matched binding costs, concurrent writes and larger datasets before qualification.

### Single-vector statements

The standalone regression on deb9d68222 and 899e4f9bd2 returned no read revision on both Lite and LSM. Eligible single-vector requests now attempt native admission by default on single-file Lite and external vector-store tables. The catalog retains one compatible posting and primary transaction per dense index, sharing the same slot with hybrid reads. A standalone publication cannot displace a usable hybrid pairing. Replay seeds a vector-only table and samples idle updates every 64 revisions. Reads can advance the retained cut sooner.

The request checks the catalog incarnation, primary root, schema, identity, minimum revision and retention pressure before reusing a publication. During lag, supported text predicates use the retained partner and resolve to ordinals after releasing apply. A missing compatible partner for such a predicate returns rebuilding. Current structured filters can still require resolution during admission. The snapshot path excludes member-backed indexes, special projections and general multi-vector requests. Native access still depends on the index representation and available exact scoring data.

The standalone tests pause before scoring, acknowledge a write changing the winner, stop vector replay, check the old projection at 1/2 and require a minimum of 2 to time out. After replay the same minimum returns the new winner at 2/2. A separate scoped test checks that another tenant's closer vector remains excluded. Both branches passed 23 focused tests and 50 additional iterations of each of these three cases without reported leaks. The broader `antfly-cold-split-test` passed 58 tests on main and 59 on v0.3.x with no skips. This establishes local statement behavior for those cases. It does not establish revocation safety for a provider or quantify retained bytes.

### Primary document highlights

On 94e9ab221f and b66ce9ff53 an explicit published highlight request returned `UnsupportedQueryRequest` on both Lite and LSM. A primary text statement now prepares the matcher once after ranking or hybrid fusion. The matcher uses the pinned schema, analyzer and selected field. When the hit already carries the full row it supplies the highlight source directly. Otherwise the storage owner reads up to 32 original rows at a time through the statement transaction, releasing the temporary batch after attaching owned fragments. This bounds row count only. Large documents still need byte accounting. The matcher observes cancellation and deadlines. Derived asset and passage highlights remain outside this path.

The regression pauses the statement after ranking, replaces the document and verifies that the first reader returns the original projected value and snippet while a second reader returns the replacement. It checks span offsets, immediate and deferred projection, omitted and full documents, cancellation and recovery. Filtered hybrid cases also check highlighted text during vector replay lag.

Both branches passed 25 tests in `antfly-storage-db-text-query-test` and 30 additional iterations each of five tests covering highlights, hybrid replacement and continuous replay. The replay test drains scheduled merges after the timed interval. A canceled WAL open observed once on v0.3.x before the drain did not recur in these iterations. Three main runs reported deferred retired segment directory sync on cancellation. The cleanup code leaves retirement metadata pending when sync fails. These runs do not establish eventual cleanup after restart.

### Primary text aggregations

At 074e2ac2f1 and b7e5ea0810, an explicit published request with a terms aggregation failed with `UnsupportedQueryRequest` on both Lite and LSM. The local table API could also take a separate apply-shared lease and run a second database query for partial pages. An identity generation alone cannot establish that two such queries saw identical search postings.

For a supported primary text statement, ranking and aggregation share the same pinned index reader, document transaction, schema, analyzer and filter bindings. The storage owner reduces an already complete set of full rows directly. When the page is full, projected or incomplete, the owner uses the same text executor to collect full matching rows within the existing aggregation candidate budget. It checks completeness before reduction and preserves the original ranked page. An exact total from the expanded scan supersedes a page-local count. These scans can still materialize all matching rows up to the budget. Retained byte accounting and streaming reduction remain open.

The local response metadata takes ownership of completed buckets and nested labels. A failed or unused result releases them itself. The Lite envelope can identify a primary hit as a member or a parent. Unit-level grouping, background statistics, joins, multiple vector windows and distributed merging still need distinct proofs. The legacy query lease remains available for unsupported implicit requests.

The two embedded cases use a one-hit projected page, two matching keys and an excluded third key. A writer replaces a value after ranking while the old reader is paused. The old terms bucket has count 2 and sum 5. The next statement observes sum 9. Both branches passed all 27 focused tests and 50 further iterations per engine with no reported leaks. The `antfly-api-aggregation-test` suite also passed on both branches. Its bound local API case checks one encoded hit, a two-row sum and consistency metadata for implicit and explicit published requests. The physical Lite C API checks are described under Local protocol checks.

### Primary hybrid aggregations

The dense executor records the selected document keys before fusion. The aggregation planner expands the text component on the captured reader and hydrates only the original dense window. Both legs retain their filters. The existing union deduplicates by document identity. Page projection does not restrict metric inputs.

On both branches the initial embedded regression returned `UnsupportedQueryRequest` on Lite and LSM. The first repeat after adding hybrid reduction found a second failure on Lite, `DenseSnapshotNeedsPrimary`. Text publication can precede vector mapping writes at the same document revision. Lite now pairs the immutable text index with the primary transaction checked after vector replay. A retained reader continues to own its original pair.

The regression forces text publication before vector replay. It checks a one-hit projected page, a sum of 12 for the complete union, 5 under the tenant filter, 12 during replay lag and 10 after the new nearest neighbor overlaps a text match. A paused reader still sees 12. The bound API fixture checks implicit and explicit reads with reciprocal rank fusion. These are local reproductions. They do not identify the cause of a specific production 503.

### Count-only windows and vector replay demand

A count-only response can still have a nonempty selection window. Compute the requested vector window before discarding page hits. A zero window contributes no neighbors, so the union with text still contains every matching text document. The embedded fixture checks totals of 2 and 3 with sums of 5 and 12, respectively. Standalone vector counts are 0 and 1. All four responses contain no hits. A retained ordinal mapping may omit a verified deletion, while an unknown ordinal still requires primary resolution.

On main `2ea6481a92` and v0.3.x `806bb8f341` both hybrid fixtures returned `UnsupportedQueryRequest`. Both standalone fixtures returned no read revision. After correcting selection, a repeated LSM deletion case sampled revision 2 immediately after the worker reported applying revision 3. An applied watermark is visible before the publication callback completes. A `published` read can legitimately observe that lag. To test convergence independently, the regression now waits up to three seconds for the owner to advance without issuing a query. Both engines on both branches failed that check before the replay changes.

Standalone vector requests record the highest revision requested on the existing index owner. Replay can skip small idle advances when there is no outstanding demand. With demand, it captures a compatible primary after vector mapping writes and replaces the previous pair. A tombstone no longer suppresses the entire publication. Primary and vector statements resolve visibility against their own pinned transactions. The regression then uses `at_least` for a bounded read of revision 3 and checks ordinary published reads as well. This remains best effort under resource pressure and contention.

A combined main run still missed one LSM publication after those changes. The isolated LSM test passed 60 times, and 30 combined rounds with profiling passed per branch. That intermittent miss did not record a reason. The worker previously abandoned a busy catalog or unavailable vector capture immediately. It now tries again once after status notification. Both engines force a first-attempt miss in the regression. This does not promise progress through sustained contention.

The short replay regression once reported zero commits on v0.3.x. It now waits up to five seconds for the first write before issuing the 48 reads. The performance workload retains the original startup and write pacing. The earlier uninstrumented failure on main is unclassified.

### Vector file retention

A subsequent unprofiled repeat still failed. Instrumenting the capture gates on main caught the failure on iteration 185 of the isolated LSM regression. The applied worker had demand for revision 3 and no hard resource pressure. Capture declined with `pin_budget` after the first forced miss. That diagnostic covered two distinct causes, exhaustion of two fixed slots and rejection when the predecessor was larger than the successor. It did not distinguish them.

An exact posting generation, sequence and vector block owner share one reference count. The current pair is the serving baseline. The resource manager charges each overlapping predecessor once for the posting WAL and segments, vector WAL and blocks, optional backing snapshot and pin descriptor. Block extents shared by two generations can be counted twice. This estimates logical retained file space, not heap residency or unique physical disk usage. `Options.dense_retained_file_bytes` defaults to 1 GiB across indexes sharing a resource manager. An index manager without one has a local fallback. A smaller replacement can publish while its predecessor is retained, within budget. When a predecessor's last reader exits its charge is released. If the newest pair goes away first, the remaining head becomes the baseline.

The initial byte-budget change passed all 33 focused storage cases on each branch. The standalone LSM test then passed 220 consecutive times per branch without profiling, including forced capture failure, retained revision 2, automatic publication of revision 3 and release to zero charged bytes. Run `zig build antfly-storage-db-text-query-test -Dstrip=true -j1 --summary all` in each branch's `zig` directory in sequence. Repeat the resulting `test-local` binary with `--suite-filter "published text query pins standalone vector LSM"`. On the final implementation each branch passed another 20 rounds combining continuous replay with two hybrid and two standalone vector cases. These checks establish local behavior only.

### Identity during asynchronous vector deletion

The new test deletes the best vector match after revision 2 and pauses vector replay. The old pair still owns its primary transaction and the previous document mapping. A current tombstone in the writable database cannot disqualify that cut. At revision 3 the same query must no longer select the deleted document. The retained structured predicate and the tombstone set must constrain both branches of fusion.

The first regression on `7a8899d381` and `84e54cea16` rejected the lagging pair with `UnsupportedQueryRequest` on both engines. Allowing the older compatible visibility set exposed a second failure on both engines. The caught-up vector lookup returned `DenseSnapshotNeedsPrimary` because replay had already removed the deleted vector's mapping. Standalone dense aggregation lost its revision through compatibility fallback. A missing mapping can be skipped only when the ordinal state in the same pinned document transaction records its deletion. At that checkpoint missing live and unknown mappings still failed closed. The sparse membership section below covers live rows without embeddings. Compaction of the mapping list invalidates positional hints.

### Vector windows and count-only text

At `76de4f930c` on main and `966550c033` on v0.3.x, both engines returned a null read revision for a published standalone vector aggregation. The regression uses a named dense query. Readers now reduce the original candidate window under the captured primary transaction and apply the page offset afterwards. Omitted and projected hits load metric inputs independently of the response fields. Complete stored rows are reused. During a paused replay the old sum remains 2 and a minimum revision of 2 times out. After convergence the top hit contributes 7 and both neighbors contribute 84 even on the second page.

Primary text count-only requests collect one bounded full result, verify completeness, reduce it and discard the hit page. The fixture checks an empty match, a scoped two-document bucket and cancellation after ranking. Both branches passed 31 embedded tests with `zig build antfly-storage-db-text-query-test -Dstrip=true -j2 --summary all` from `zig`. Repeating the two aggregation rows and two standalone vector cases 30 times per branch added 240 passes. The forced hybrid ordering added 200 passes across the branches.

### Segment visibility and ownership

The focused index tests at `3d947f0fb6` and `5fd66579db` cover deletion revision retention, interrupted capture and a composed reader surviving physical segment retirement. Both tests passed 100 repetitions on each branch. The mask is shared after the first capture for a revision. The first capture still copies it. Physical residency and heap storage are distinct resource costs.

The resource manager charges the statement inventory per reader and the exact compressed bitmap buffers and visibility object once per pinned mask. The default heap budget is 48 MiB soft and 64 MiB hard. Admission under a deletion lock cannot run reclaimers. The newest mask remains cached until invalidation or retirement. These figures exclude allocator overhead, other storage layers and disk space.

One resource ledger observation checks aggregate memory, segment and statement storage, Lite pages, WAL retention and compaction pressure. Hard pressure at a commit bypasses the periodic 64-sequence sweep. The catalog drops owner references even when it contains only vector indexes. Active readers keep their independent references. The sweep uses nonblocking catalog admission and retries on the next commit after contention.

Both branches passed 33 embedded cases. The focused index runs passed 40 tests on main and 30 on v0.3.x, including 100 further iterations per branch of each of four visibility cases with zero leaks. Run the compiled index test executable with `--suite-filter "index.test.published text query pins"`.

### Lake and distributed boundaries

When narrowing a retained request to one physical group, validate the contiguous partition and selected slot before dropping the logical range list. Every slot uses the same generation identity format. Old namespace-based covers and explicit generation IDs are distinct formats. Two isolated contract tests per branch include a regression where narrowing previously discarded evidence of a gap.

Lake uses the prepared statement for domain collection, preserves the response page’s delivery state, and hydrates unique metric inputs at the selected manifest and WAL boundary. Nested background statistics, significant terms and joins require additional readers and remain unsupported. Three cases passed 30 iterations on each branch. They exercise the archive boundary, a real WAL-backed text rank and hydrate pass, and a simulated hybrid component union. The resident owner regression above covers two local groups. Remote end-to-end ranked reductions remain open. A list of shard identity generations alone cannot establish the primary and index versions used by a later pass.

### Local protocol checks

The bound response matrix passed for implicit and explicit requests on both branches. Run `zig build antfly-api-aggregation-test -Dstrip=true -j1` in `zig`. The four suites ran 20 cases per branch. The primary page contains one hit with a sum of 5, the hybrid sum is 105 and the vector-only sum is 100. Count-only text returns the same sum as the primary query with no hits.

The physical Lite C ABI regression passed 50 times per branch with no leaks. Build with `zig build capi-contract-owner-test-build -Dstrip=true -j1` and run `./zig-out/bin/capi-contract-owner-tests --test-filter 'complete aggregates on Lite'`. A public request during stalled replay returned the previous sum after a value changed from 2 to 88 and reported lag. The local statement chooses its compatible identity. Remote leases and unsupported implicit reductions retain stamped admission.

## Source-scoped scalar assets

A Sources text stream can select the `text` output of a `text/plain` asset. The input may have a different field name or use a template. Both inline collection and replay use the explicit output selector. Unqualified indexes keep the input field for compatibility. This change affects newly projected data. An index that already skipped scalar values needs a rebuild or replay of the affected rows.

The grouped statement supports a single scalar asset per parent. It acquires a primary text reader for the scope and a separate text reader for the asset. The parent index must be explicit or unambiguous. Both readers must agree on the committed revision and identity generation. Only a completed enrichment watermark permits a new asset read. The scope resolves to parent ordinals that constrain candidate scoring before pagination. Index-local document numbers are never shared. Parent metadata and the matched asset come from the captured primary transaction. The response reports the asset name, field and content type for stream verification. A retained result still requires a current authorization check before delivery.

The embedded regression uses a one-group page and three matches. Only one parent matches both `source_id` and `doc_type`. The original implementation rejected the request. After reader admission, the first fixture had three parents and zero indexed assets even after a complete drain. The stored scalar was present under the producer input field. Selecting its declared output restored three indexed members and one scoped match. This is a local reproduction. It does not establish the cause of production search errors.

Both branches passed the 16-test focused suite with zero leaks and 60 additional runs each of the scalar asset regression. It exercises a worker request, empty and excluded scopes, concurrent replacement, paused replay with an older consistent response and convergence after resume. The earlier 15-test measurements above predate this fixture. Separate coverage is still needed for multiple chunks, production rebuilds, retained resource pressure and a networked coordinator.

## Ranked passages within a source

A stable parent page proves which sources were selected. More passages for those sources can still lie below the candidate window. For an index selecting the text of one chunk stream, the statement ranks the source page, then runs a bounded descendant query for each selected source. Both passes use the same immutable index reader and captured transaction. The descendant pass receives the parent ordinal from the first pass and verifies each returned member’s ordinal, source key and artifact name. It reads the chunk and derivation state through the same captured transaction. Cancellation discards the partial result.

The embedded test originally returned `UnsupportedQueryRequest` on both branches. The regression now compares each group's passage IDs and scores with a complete ungrouped ranking over the same documents. It covers short groups, a three-passage cap, empty and excluded parent scopes, cancellation between passes, and a writer finishing replacement before descendant ranking begins. A separate pause holds back replay and checks that the prior pair stays readable until convergence. Both 17-test suites passed without leaks and the final regression passed 50 additional runs per branch. Main logged a deferred retired-segment directory sync on cancellation during the mixed workload.

Expansion performs one additional bounded ranking operation per selected parent. These checks establish correctness on the synthetic corpus. They do not establish large-page latency or qualify multi-stream, unit-grouped, hybrid or distributed execution.

## Statement ownership

Use the existing DocStore read transaction as the primary version authority. An ordinary query should acquire its compatible index readers with that transaction, pass them through every query operator and release them as one unit. A live probe or a second point-read transaction cannot hydrate a ranked hit. Identity visibility, schema and analyzer selection belong to the same statement. Revalidate revocable authorization at delivery. The engine owns the last compatible revision during replay. A separate registry per engine is unnecessary where the native transaction can reopen that revision.

A reference on IndexSnapshot alone preserves physical readers but allows later deletions to change visibility. The primary text regression pauses a statement before scoring while a writer replaces a row and completes replay. The original statement must see the original projected field and a subsequent statement must see its replacement. Statements retain the physical inventory and share immutable visibility cells per segment. Writers detach the cached cell when taking the exclusive deletion lease. Old statements keep their own references. The next read pins a new cell using a copy of the changed bitmap and its exact cardinality. Concurrent first readers can race to install one cell. Losing candidates release their private copies. Unchanged masks require no copying. Acquiring the segment list still costs O(segment count), and the first acquisition after a mutation pays for the modified masks.

Start with the latest compatible revision. A searchable delta is a separate optimization that would also need consistent scoring statistics, duplicate suppression and deletion visibility. Reserve cross-request leases for explicit retained snapshots.

## Publication owner

The embedded database retains one native primary transaction and one immutable text snapshot per queried projection. Each reader forks independent cursor and payload decoding state. When a query encounters lag, it pins the requested primary revision even if no previous pair exists. Subsequent requests share that outstanding boundary. The threaded worker limits its next dispatch to the requested sequence and leaves the final replay target unchanged. Collection forks the pending read for batches through the boundary. Otherwise, a later update could replace the term being indexed even though hydration returns the earlier value.

After replay advances, the worker pairs the immutable index reader with the pending transaction only at the exact requested revision. A later primary commit does not prevent publication. The callback skips publication if the boundary was missed or acquisition would block. A subsequent query can request a fresh boundary. The next statement still checks current visibility, schema, root and projection identity.

Primary group commit can complete after its writer drops apply admission. A sample of the database target alone can therefore label a transaction with the wrong revision. Check the journal sequence inside each newly acquired primary read, including requests queued for replay. Discard a mismatched candidate and continue on the previous compatible view if available. Pin the cached pair before sampling worker progress, since replay publishes its watermark first. Reuse a caught-up pair only while identity, schema, root, projection, revision and index epoch agree.

A best-effort sweep after 64 or more sequence advances retires owner references more than 1024 revisions behind, or all owner references under hard resource pressure. This policy limits lag without establishing a physical byte budget. Active readers keep their own references. Portable import and crash rollback release owner pins before draining readers.

The embedded test `published text query pins primary while a writer replaces it` pauses replay, updates the document repeatedly, checks lagged reads and minimum revisions, then verifies worker publication after both warm and cold reads. Its cold case advances the primary before dispatch, changing both the term and the returned field. Before the dispatch fix, both branches published revision 5 instead of 4. Limiting the dispatch alone still returned zero matches instead of one until replay used the corresponding native transaction.

The owner captures a primary snapshot at the commit boundary. It joins that snapshot to replay of the same commit sequence, schema, index incarnation and policy generation. For multiple indexes it must select a common cut. Sampling each latest reader independently can mix versions. Coalesce intermediate candidates under pressure and retain the current usable publication until a successor is valid. Never substitute the latest primary if a matching historical pin is missing.

The owner supplies the lifetime of the schema and analyzer data. Reserve before capture and reconcile the charge to the measured segment lengths at publication. The pool accounts for backend pressure separately. The native page, obsolete-file and compaction counters must be sampled by the owner before admission. Shared segment lengths are conservatively counted once per retained generation. This charge does not measure RSS. The bounded pool transfers ownership only on successful publish. On rejection the producer releases both resources. Retired entries stay charged until the last reader releases them and cleanup completes. A replacement may supersede the same revision. Destructive changes, quarantine or policy invalidation advance the epoch, reject outstanding builds and invalidate prior leases. Stop admissions and join producers and waiting queries before draining on shutdown.

## Query contract

For a capable runtime the default ranked mode is `published`. It acquires the current publication once. An initial build without a view returns 503. Ordinary replay, including stalled replay, leaves a valid view readable. An explicit `at_least` waits for the minimum revision within the caller's deadline. An explicit `snapshot` requires a retained, authenticated, scoped token. The pool serial is internal. Lite can support a single published read independently of token retention.

A proposed request fragment is `{"consistency":{"mode":"published"}}`. Each successful result carries its own observation. The Sources adapter additionally validates index identity and the projection configuration against the selected stream. This example omits projection details.

```json
{
  "consistency": {
    "mode": "published",
    "read_revision": 103,
    "index": "antfly_source_text",
    "config": {"type": "full_text", "field": "body"}
  },
  "freshness": {"target_revision": 105, "caught_up": false}
}
```

The target is sampled at acquisition. A later commit cannot invalidate the read. Lag is per source and does not imply a partial result. A published read does not prove exhaustive absence or provide a reusable snapshot. Preserve existing retained snapshot requirements. Unsupported query shapes must reject explicit guarantees they cannot provide.

## Owner responsibilities

The synchronization boundary ends after reference acquisition. A reader may delay reclamation of a retired generation. It must never hold the apply lock while scoring or projecting. Advancing the target on a commit does not pin a transaction. The replay owner chooses a boundary, captures once and publishes only after the matching replay completion. Coalesce commits that arrive during replay into the next boundary. A failed attempt must release the pending transaction before retrying.

| Owner | Resources that must remain compatible |
| --- | --- |
| Lite | Read transaction, immutable index segments and deletion masks |
| LSM | MVCC sequence, memtables, retained files and segment readers |
| Vector | Graph generation, mutation overlay and visibility mask |
| Hybrid | One primary revision visible to every selected index |
| Distributed | Per-shard pins for one topology and compatible read frontier |
| Lake | Manifest, immutable segments and WAL boundary |

The optional revision token identifies a composite frontier. Callers cannot compare token bytes as counters or use them for authorization. Only a validated retained capability can request another read of the same snapshot.

## Reproducible check

Run from the Zig directory.

```sh
zig build query-contract-test -Dstrip=true -j1
ANTFLY_BENCH_PUBLISHED_READS=1 zig build antfly-storage-db-text-query-test -Dstrip=true -j1
ANTFLY_BENCH_STATEMENT=1 zig build antfly-storage-db-text-query-test -Dstrip=true -j1
ANTFLY_BENCH_STATEMENT=1 ANTFLY_STATEMENT_WRITES_PER_SECOND=200 zig build antfly-storage-db-text-query-test -Dstrip=true -j1
```

The statement fixture runs the embedded DB and threaded replay worker against the default LSM and an external Lite primary with sync disabled. One writer swaps the selected term and payload between two documents in a single batch. Each native query must report a monotonic revision, return exactly one hit, select the ID implied by that revision and hydrate the matching payload. The test waits for replay convergence after stopping the writer. Benchmark mode runs 512 unpaced or 4,096 paced queries per configuration and compares the previous locked executor with the normal statement path. The locked executor supplies no revision proof, so its mismatch count checks only cardinality and payload. Throughput includes validation and writer startup and shutdown. Per-query latency excludes validation. The optional write rate caps the start frequency of batches. Slow commits never cause catch-up bursts. The writer reports actual batches per second. Stage times describe the query at the p99 rank in admission, acquisition, search including hydration, and cleanup order.

The separate published-reader fixture measures a prebound executor, a new reader per query and a concurrent writer. The writer makes 128 primary updates with a replay boundary every eight updates. It changes a stored value outside the indexed term. A reader remains pinned during this run. The earlier replacement case deletes a posting between ranking and hydration. Each sample checks the hydrated value against its pinned revision. The peak charge is a pool counter. These timings are neither baseline server measurements nor disk or RSS measurements.

Production qualification must compare the same optimized build and corpus with the existing server path. Record throughput, p99, replay debt and convergence time, pinned bytes, RSS, disk usage and compaction backlog. Include cancellation, slow readers, source revocation, hybrid replacement and shard failure during acquisition. Confirm release of all previously acquired participants on failure.

## Sequential statement benchmark after the visibility fix

Storage revisions were main `fc996b620784deca74b9aa26cfcf789006bd885c` and
v0.3.x `cd4dc18e1a1259995751cdc8ee39aaa62b3b8cbc`. The binaries included the
pending API evidence edits later recorded in `9a598a7497` and `82c681e9d9`.
Use one branch at a time. From its zig directory build the storage test as
above, then use the test-local executable path printed by the build summary.

```sh
python3 ../scripts/bench/statement_reads.py "$binary" ./statement-results --rounds 8 --rate 200
```

These Debug results combine three rounds and a five-round repeat. Each
workload ran 4096 queries per round. Cells show median queries/s, median
per-run p99 in ms, median actual writer batches/s and total mismatches.
The writer targets a ceiling and does not burst after a slow commit.

| Branch | Engine | Load | Locked | Statement |
|---|---|---|---|---|
| main | LSM | read | 8326.5 / 0.372 / 0 / 0 | 7950 / 0.318 / 0 / 0 |
| main | LSM | mixed | 4463.5 / 2.168 / 188 / 26494 | 4599 / 1.390 / 188 / 0 |
| main | Lite | read | 7288 / 0.456 / 0 / 0 | 6434 / 0.403 / 0 / 0 |
| main | Lite | mixed | 1757 / 2.868 / 109.5 / 24788 | 2185 / 1.222 / 106 / 0 |
| v0.3.x | LSM | read | 8868.5 / 0.397 / 0 / 0 | 8530 / 0.360 / 0 / 0 |
| v0.3.x | LSM | mixed | 3386 / 2.747 / 186 / 28988 | 4334 / 1.460 / 187 / 0 |
| v0.3.x | Lite | read | 8020 / 0.388 / 0 / 0 | 7297.5 / 0.384 / 0 / 0 |
| v0.3.x | Lite | mixed | 1910 / 5.066 / 174.5 / 27976 | 2690.5 / 3.966 / 187 / 0 |

The 262144 native queries had zero mismatches. The locked path has no
revision proof and was checked only for cardinality and matching payload.
Mixed throughput and p99 improved in every row. Main Lite read-only
throughput was 24% lower in the first three rounds but 1% lower in the next
five. Across all eight rounds the read-only deficit was 9–12% on Lite
and about 4% on LSM. Read-only apply wait p99 was 1 µs in the median native
run. Acquisition and cleanup warrant profiling on optimized binaries. The
native v0.3.x Lite mixed median apply wait p99 was 3360 µs and ranking p99
was 551 µs. Worst observed lag was 37 revisions on v0.3.x LSM. Maximum
post-write convergence time was 80.015 ms on main Lite. Actual write rates
varied and executor order was fixed. These results establish local correctness
for this workload and leave production performance qualification open.

## Admission and execution timing

The diagnostics at `ab4c3662c3` and `ee6817cef3` report independently sorted p99 values for request setup, apply admission wait, retirement checks, capture, ranking and cleanup. The earlier `p99_stages_us` tuple decomposes only the query at the total latency percentile. Neither adding percentiles nor using that one sample gives a population breakdown.

Debug smoke run with `-Dstrip=true -j2`, background merging and a 200 batch/s cap. Each cell is queries per second, p99 milliseconds, actual writer batches per second, and mismatches across 4,096 queries. Other builds competed for CPU. These numbers identify areas to retest under controlled load. They cannot establish release performance.

| Branch | Primary | Workload | Locked | Native |
| --- | --- | --- | --- | --- |
| main | LSM | read only | 5746 / 0.569 / 0 / 0 | 5618 / 0.602 / 0 / 0 |
| main | LSM | mixed | 2836 / 3.302 / 184 / 3288 | 2939 / 1.918 / 185 / 0 |
| main | Lite | read only | 3385 / 1.257 / 0 / 0 | 4190 / 0.629 / 0 / 0 |
| main | Lite | mixed | 1223 / 8.779 / 86 / 3162 | 1364 / 3.708 / 81 / 0 |
| v0.3.x | LSM | read only | 5528 / 0.518 / 0 / 0 | 3777 / 0.607 / 0 / 0 |
| v0.3.x | LSM | mixed | 1911 / 7.526 / 165 / 3603 | 1407 / 4.090 / 161 / 0 |
| v0.3.x | Lite | read only | 2905 / 0.704 / 0 / 0 | 3334 / 0.452 / 0 / 0 |
| v0.3.x | Lite | mixed | 1576 / 10.449 / 115 / 3676 | 1179 / 12.623 / 122 / 0 |

The v0.3.x Lite mixed reader spent 10.303 ms at the p99 of apply admission wait. The same run measured 0.166 ms for capture and 0.903 ms for ranking at their respective p99s. Investigate the admission delay before treating throughput or tail latency as qualified.

## Statement measurements with background text merging

The main benchmark at `674524ac4dba889215b53c3c33208a522d1383fa` and v0.3.x benchmark at `3e5ede35d41e171d48fe1a3900c3794c188975df` explicitly enable the production text merge worker. Test builds disable this worker by default. An earlier paced run accumulated over 7,000 segment files for two documents on main before it was stopped. Each configuration now starts with a fresh database. This also removes any effect of the previous path warming or fragmenting the index.

In one local Debug run with `-Dstrip=true -j2` and the 200 batch/s cap, each cell lists queries per second, p99 milliseconds, measured writer batches per second, and mismatches in 4,096 queries. Lite uses a native primary with sync disabled. The previous internal executor bypasses readiness admission, so it can return empty or inconsistent results. Compare rates with that caveat.

| Branch | Primary | Workload | Locked executor | Native statement |
| --- | --- | --- | --- | --- |
| main | LSM | read only | 11692 / 0.136 / 0 / 0 | 11944 / 0.108 / 0 / 0 |
| main | Lite | read only | 10689 / 0.147 / 0 / 0 | 11069 / 0.129 / 0 / 0 |
| v0.3.x | LSM | read only | 10919 / 0.255 / 0 / 0 | 11870 / 0.106 / 0 / 0 |
| v0.3.x | Lite | read only | 9975 / 0.140 / 0 / 0 | 10553 / 0.135 / 0 / 0 |
| main | LSM | mixed | 5842 / 1.161 / 192 / 2505 | 7030 / 0.668 / 193 / 0 |
| main | Lite | mixed | 2879 / 0.991 / 115 / 2107 | 3630 / 0.556 / 118 / 0 |
| v0.3.x | LSM | mixed | 4298 / 1.340 / 191 / 3013 | 6956 / 0.650 / 195 / 0 |
| v0.3.x | Lite | mixed | 3103 / 2.096 / 190 / 2987 | 5690 / 1.256 / 188 / 0 |

The native mixed runs finished with one or two active segments, 112–133 completed merges, no failed merges and at most two revisions of observed lag. Replay converged after stopping the writer. The separate unpaced 512-query native Lite runs measured 0.780 ms p99 on main and 6.808 ms on v0.3.x. The latter sample spent 6.153 ms entering the read. A deferred directory sync warning on v0.3.x during teardown requires separate durability testing. Neither fixture establishes a physical retention bound or production performance.

## Earlier statement measurements without background text merging

The main-based implementation at `3e788a7fb99eb9fb8afd56a7da9fd4e3acff15cb` and v0.3.x at `79f746fdf0b48c9cfe057c0a4b25736cef17f4e9` each passed 13 focused tests and 100 repetitions of the concurrent test with 48 queries per engine. During development, 11 pending reads in 30 main runs observed the following revision inside the transaction. A native journal check now rejects those candidates.

One local Debug run with `-Dstrip=true -j2` measured 512 queries per row and path. Each cell lists queries per second, p99 milliseconds, completed writes and mismatches, in that order.

| Branch | Primary | Workload | Locked executor | Native statement | Native peak lag |
| --- | --- | --- | --- | --- | --- |
| main | LSM | read only | 11532 / 0.126 / 0 / 0 | 12096 / 0.122 / 0 / 0 | 0 |
| main | Lite | read only | 10287 / 0.178 / 0 / 0 | 10969 / 0.129 / 0 / 0 | 0 |
| v0.3.x | LSM | read only | 11476 / 0.144 / 0 / 0 | 11543 / 0.157 / 0 / 0 | 0 |
| v0.3.x | Lite | read only | 10027 / 0.137 / 0 / 0 | 10596 / 0.139 / 0 / 0 | 0 |
| main | LSM | mixed | 538 / 4.419 / 414 / 469 | 344 / 7.653 / 2254 / 0 | 30 |
| main | Lite | mixed | 1419 / 2.438 / 218 / 488 | 134 / 59.271 / 2738 / 0 | 22 |
| v0.3.x | LSM | mixed | 564 / 4.649 / 395 / 471 | 517 / 5.317 / 1405 / 0 | 50 |
| v0.3.x | Lite | mixed | 247 / 13.042 / 464 / 508 | 179 / 14.321 / 1004 / 0 | 21 |

The locked comparison invokes the internal executor directly and can return stale or empty results. It bypasses the normal admission checks. Different writer progress and incorrect results limit timing comparisons. Compare fixed write rates on a larger corpus before drawing performance conclusions. The main Lite mixed tail needs investigation. These synthetic cases do not establish the cause of production errors.

## Activation checks

- Cover missed replay boundaries during continuous writes and index replacement. Measure retained pages, obsolete files and delayed reader cleanup.
- Bind all query callbacks to the lease, including hierarchy and deferred projection. Verify hybrid participation before advertising vector support.
- Verify the parser and response contract through each deployed HTTP route and its storage owner. Gate the Sources adapter on a positive capability for that route. Never downgrade a malformed proof.
- Run the embedded storage tests on both branches. Also exercise the real public route during sustained multi-source writes, slow readers, replacement, deletes, revocation, cancellation and shutdown. Require matching versions, convergence, bounded retained bytes and no response failures due solely to advancing the target.

## Hybrid reads with multiple vector lists

Before this change (main `76fff37afc`, v0.3.x `602c87a61e`), the
two-engine regression returned `UnsupportedQueryRequest`. Each statement now
owns one pin per distinct vector index. List order and duplicate weighting
remain part of scoring. An incomplete capture releases its partial readers
before trying a previously published set. All legs must agree on the text
snapshot, identity, schema, root and revision. When replay finishes out of
order, the last completion revisits recently requested peers. Demand expires
after the retention window. Hard pressure can release owner references
without invalidating a running statement.

## Replay selection during primary enrollment

One Lite stress run returned the wrong key and a hidden payload at revision
17. Twenty-four further rounds per branch did not repeat it. A separate
deterministic test pauses replay, opens a candidate primary, advances the
store and makes replay choose its input before the candidate enters the
pending slot. Both branches accepted revision 1 after replay selected 2.
This demonstrates a race, without identifying the exact interleaving of
the earlier stress failure or establishing a production cause.

Replay advances an epoch under the pending slot mutex when choosing input.
A request samples the epoch before opening the transaction and checks it
again at installation. A conflict releases the candidate and keeps the
existing publication. No storage operation runs under that mutex.

Both branches passed all 38 storage tests and four ranked API cases after the fence. Each binary
also passed 35 consecutive repetitions of eight tests covering enrollment,
mixed reads, multi-vector fusion and text and hybrid aggregation on Lite
and LSM. Run the following from each branch's Zig directory with the
storage test binary from the build above. Use separate output directories.

```sh
python3 ../scripts/bench/statement_reads.py "$binary" unpaced --rounds 2 --rate 0
python3 ../scripts/bench/statement_reads.py "$binary" paced --rounds 2 --rate 200
```

Stripped Debug, two rows swapped by one writer. Each round runs 512
queries per case unpaced or 4,096 paced. Rates and p99 are medians,
lag and convergence time are maxima, and errors count incorrect hits
across both rounds. Only native reads report revisions, so locked
lag is unmeasured. The locked path checks count and payload while
the native path also checks the document key against revision parity.

| Branch | Write cap | Engine | Load | Path | QPS | p99 ms | Writes/s | Lag | Catch-up µs | Errors |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|
| main | 0 | LSM | read | native | 10944 | 0.151 | 0.0 | 0 | 1 | 0 |
| main | 0 | LSM | read | locked | 11348 | 0.165 | 0.0 | 0 | 0 | 0 |
| main | 0 | LSM | mixed | native | 1186 | 2.220 | 1333.5 | 48 | 6888 | 0 |
| main | 0 | LSM | mixed | locked | 1212 | 3.640 | 887.0 | 0 | 7924 | 765 |
| main | 0 | Lite | read | native | 9528 | 0.203 | 0.0 | 0 | 0 | 0 |
| main | 0 | Lite | read | locked | 9926 | 0.216 | 0.0 | 0 | 0 | 0 |
| main | 0 | Lite | mixed | native | 3320 | 1.052 | 1430.0 | 9 | 3331 | 0 |
| main | 0 | Lite | mixed | locked | 1878 | 1.879 | 733.5 | 0 | 56803 | 842 |
| main | 200 | LSM | read | native | 10712 | 0.134 | 0.0 | 0 | 0 | 0 |
| main | 200 | LSM | read | locked | 11204 | 0.192 | 0.0 | 0 | 0 | 0 |
| main | 200 | LSM | mixed | native | 6356 | 0.827 | 188.0 | 2 | 3810 | 0 |
| main | 200 | LSM | mixed | locked | 5379 | 1.408 | 187.0 | 0 | 3315 | 5934 |
| main | 200 | Lite | read | native | 10294 | 0.135 | 0.0 | 0 | 0 | 0 |
| main | 200 | Lite | read | locked | 9524 | 0.284 | 0.0 | 0 | 0 | 0 |
| main | 200 | Lite | mixed | native | 3364 | 0.629 | 113.5 | 2 | 2463 | 0 |
| main | 200 | Lite | mixed | locked | 2685 | 1.181 | 113.0 | 0 | 50298 | 4812 |
| v0.3.x | 0 | LSM | read | native | 10816 | 0.143 | 0.0 | 0 | 0 | 0 |
| v0.3.x | 0 | LSM | read | locked | 11592 | 0.130 | 0.0 | 0 | 1 | 0 |
| v0.3.x | 0 | LSM | mixed | native | 1381 | 1.679 | 1490.0 | 52 | 9949 | 0 |
| v0.3.x | 0 | LSM | mixed | locked | 1176 | 2.173 | 856.5 | 0 | 12638 | 755 |
| v0.3.x | 0 | Lite | read | native | 10116 | 0.136 | 0.0 | 0 | 1 | 0 |
| v0.3.x | 0 | Lite | read | locked | 9938 | 0.136 | 0.0 | 0 | 1 | 0 |
| v0.3.x | 0 | Lite | mixed | native | 369 | 8.424 | 362.5 | 14 | 18077 | 0 |
| v0.3.x | 0 | Lite | mixed | locked | 387 | 5.366 | 383.5 | 0 | 49031 | 543 |
| v0.3.x | 200 | LSM | read | native | 10400 | 0.194 | 0.0 | 0 | 1 | 0 |
| v0.3.x | 200 | LSM | read | locked | 11186 | 0.177 | 0.0 | 0 | 0 | 0 |
| v0.3.x | 200 | LSM | mixed | native | 6849 | 0.694 | 190.5 | 2 | 6103 | 0 |
| v0.3.x | 200 | LSM | mixed | locked | 4741 | 1.495 | 187.0 | 0 | 9748 | 6246 |
| v0.3.x | 200 | Lite | read | native | 9906 | 0.161 | 0.0 | 0 | 1 | 0 |
| v0.3.x | 200 | Lite | read | locked | 9803 | 0.165 | 0.0 | 0 | 1 | 0 |
| v0.3.x | 200 | Lite | mixed | native | 5280 | 1.433 | 188.0 | 3 | 6218 | 0 |
| v0.3.x | 200 | Lite | mixed | locked | 2998 | 2.344 | 186.0 | 0 | 4133 | 6344 |

All 73,728 native queries across the two branches matched. Paced
mixed reads improved throughput and p99 on both engines. Unpaced Lite
on v0.3.x had worse native p99 (8.424 ms vs 5.366 ms), with 7.667 ms
at p99 for admission wait alone. The write rates varied substantially
between runs. LSM read-only throughput remained slower. Repeat at
matched load in an optimized build before drawing capacity conclusions.

## Key scope across hybrid generations

At main `fb99f6a686` and v0.3.x `57563b56cd`, hybrid admission
declined document key filters. Admitting them exposed an intermittent
`DenseSnapshotNeedsPrimary` under LSM on main. The first full run failed,
then four of fifteen isolated repetitions failed. The v0.3.x run and its
fifteen repetitions passed before the mapping change.

The primary transaction attached to the text snapshot can precede
vector ordinal mappings written during replay of the same document
sequence. A retained hybrid pair therefore keeps the transaction checked
with its own vector generation on both engines. The text snapshot and
document identity still have to match across every pair. This lets a
reader resolve key visibility once against a common logical revision
and translate ordinals using each leg's corresponding mapping.

The regression holds the right-hand worker at revision 1 while the
target advances to 2. The inclusion set contains two known keys and
one unknown key. Excluding the text match must leave only the other
allowed document and a sum of 3. Explicit empty inclusion must yield
zero hits and a sum of 0. This checks database key filtering. Live
provider revocation requires a separate current authorization check.

After keeping the vector mapping transaction, all 38 storage tests
passed on each branch. The same binaries passed 50 additional rounds per
branch with `--suite-filter "published text query pins multiple vector lists"`
(100 Lite and 100 LSM executions total, zero failures and leaks).

## Standalone queries with multiple vector lists

The initial regressions at main `f12ddaea74` and v0.3.x `f0fa61412b`
received no read revision on either engine. Each uses two physical
indexes and three named queries without a full-text index. The left
worker advances first, before demand for the next revision is recorded.
The right worker stays paused. During lag, every list must use revision
1 and report target 2. After the last worker completes, the owner must
publish revision 2 before another query arrives. The sum over unique
candidate keys changes from 12 to 22. A single fused hit cannot supply
the full reduction domain.

Vector-only statements use the hybrid acquisition and scoring code.
Each vector reader retains its own mapping transaction. A common
primary transaction supplies row visibility, projection and reduction.
The text reader is optional and can supply structured predicates.
A minimum revision bounds admission waiting. A missing or incompatible
component cannot be replaced by a fresh read partway through scoring.

The first implementation passed the lagged search but missed publication
on both engines and branches. The final completion now revisits requested
peers that finished before the query registered demand. Both branches
passed 40 storage tests and four ranked API cases. Each also passed 25
repeat rounds with both the standalone and hybrid multiple-vector tests
(200 executions across branches). These included empty and nonempty key
sets, projected second pages and a bounded minimum-revision timeout.
The API case checks duplicate lists on a single physical index. Distinct
physical indexes were tested directly in storage.

## Queries over multiple full-text indexes

The standalone vector work is at main `8590ab5bbf` and v0.3.x
`0dae50a66c`. On these baselines the two-index regression expects
revision 1. The earlier executor did not report a read revision.

A named text query acquires the participating primary indexes under
the statement admission fence. The readers must agree on document
revision and identity. Their projection and instance identifiers are
checked against each physical index separately. Only the first
transaction hydrates rows. Component lookups use the name bound during
capture, including the rerun that collects the full aggregate domain.
The last compatible set retains references to the existing cuts. An
exact requested revision triggers replay publication and idle indexes
keep their normal sampling interval. Retention pressure and age sweeps
drop owner references independently of readers.

The two workers index three rows including one that matches both
lists. While the second worker is paused the writer updates one row
and deletes the common hit. The retained page must still total 12.
After catch-up a new statement must total 15, an older reader must still
total 12, and restricting keys to the second match must total 3.

Each branch passed 42 storage tests, 25 further runs of both engines
with `--suite-filter "published text query pins multiple text indexes"`,
and four API cases. The bound response has consistency metadata and
sums both lists (105) on implicit and explicit reads. The first API
fixture used the English stop word “other” and returned 5 on both
branches. Changing the indexed and queried term to “handbook” exercised
the intended second match without changing the expected sum.

## Mixed full-text indexes and vector lists

At main `dffde9393f` and v0.3.x `2c3590a8a4`, the multi-text admission
check explicitly excluded vector lists. A mixed statement now requests
one document frontier. The last worker to reach the requested revision
can install the participating text and vector references under the same
short mutex. Component readers remain independently reference counted.
A partial acquisition is released before trying the previous compatible
set. This selection happens before scoring and never retries execution.
The aggregation pass merges all matching text rows with each original
vector window and deduplicates keys before reducing.

The regression adds a fourth document worth 11 that only vector search
can find. With a text worker paused the sum stays 23, then reaches 26.
With the vector worker paused the two text indexes advance to revision
3, while reads stay at revision 2 with sum 26. When vector replay
finishes it must publish revision 3 before the next query, which must
return 34. The older captured reader checks the original sum after the
first update and deletion.

Both branches passed 44 storage tests and four ranked API cases.
With `--suite-filter "published text query pins multiple text indexes"`,
each branch passed 25 repetitions of the four text-only and mixed
regressions. The API test uses two named text lists and two vector
lists over one vector index. Implicit and explicit requests report
consistency and deduplicate the three rows into a sum of 105.

## Aggregation component consistency

A decomposed aggregation unions the unpaged text domain and vector
windows. Its statement owner supplies the identity and read revisions of
the pinned readers, including when the raw scorer omits metadata. Before
taking ownership of any hits, the merger checks the scalar revision and
either the local identity or the generation of every shard group. Group
order can change. Missing, repeated or conflicting groups fail closed.
The maximum observed target describes freshness only when every part
supplies a target. Legacy inputs with no proof remain unversioned.

On both branches, `zig build aggregation-plan-test -Dstrip=true -j1`
initially passed 11 of 13 cases. The failing cases demonstrated acceptance
of mixed revisions and borrowing a hydrated body from another allocator.
All 13 passed after validation and ownership changes, including injected
allocation failures. This checks agreement among components and does
not coordinate independent shard admission.

The first strict merge check exposed six hybrid failures among 44 storage
cases on each branch. The text scorer omitted the identity carried by
the vector windows. The pinned owner now adds both revision and identity
and rejects disagreements. All 44 cases passed on each branch. The final
planner suite passed 15/15 with cancellation during hit transfer and an
unknown target on one component. The planner checks deadlines during
both shard validation and hit transfer, including duplicate hits.

### Highlighting named text queries

Prepared highlights borrow a binding for every pinned analyzer, field
and runtime schema. The four named-text tests hold a reader while one
document is deleted and the remaining indexes advance. The response
omits stored documents. It still highlights both terms of the original
deleted row and leaves vector-only results without spans. This exercises
both Lite and LSM with and without vector fusion.

On each branch 44/44 storage and four ranked API cases passed, including
serialized highlight spans with implicit and explicit published reads.
The same storage binary ran 25 times with three suite filters prefixed
by `published text query pins ` and ending in `multiple text indexes`,
`hybrid aggregation` and `multiple vector lists`. Each run passed eight
cases with no reported leaks (400 cases across the two branches).

### Statistics for named text queries on resident shards

The coordinator groups statistics by list position before merging field
statistics across shards. A field name can appear in several independently
analyzed lists. Each component resolves scope through the same statement
and collects frequencies from its own pinned index. The composed executor
uses that component's statistics when ranking. A single field projection
can describe the union only when all readers select that field.

Initial admission requires simultaneous primary and replay fences and a
fully caught-up reader per resident shard. Different local sequence
numbers are expected. Independently choosing older shard generations
could expose only part of a multi-shard change. Accepting lag requires
a previously coordinated frontier or equivalent commit visibility proof.
This implementation keeps the fence checks and rejects missing lists or
conflicting field selections. Multi-index significance backgrounds remain
outside this admission path.

The two-owner test initially returned `UnsupportedQueryRequest` on
both branches. A selected-field reader need only cover matching rows
to score a named text list. Complete coverage remains required to
evaluate shared JSON predicates or pair with a vector index.

Both branches passed four ranked API cases and 12 additional runs
of the two-owner case. Use the ranked API binary with
`--suite-filter "aggregation completeness preserves global ranked"`.
Only one of two right-hand rows is in scope. The scoped frequencies for
archive and manual are 0 and 1. After deletion on the left and update on
the right, the old page projects only n, highlights the original text,
and sums 2 + 3. These checks exercise resident execution with match
queries. The new route admits named term and match lists. It does not
qualify distributed phrase scoring or remote worker transport.

### Resource counters during replay

Both branches passed 45/45 storage tests including cancellation during
publication lock acquisition. The reader checks cancellation and expiry
before each group of 32 lock attempts. Contention leaves ownership intact.

Run `python3 ../scripts/bench/statement_reads.py "$binary" "$new_directory" --rate 200 --rounds 2` in each Zig directory after the stripped Debug build.
Each case used 4,096 queries per round. The first two numbers in each
pair are native and locked respectively. Rates and latency are medians.
Memory is the largest resource manager charge across both rounds, in
bytes. It includes initialization. Each workload uses a separate manager.

| Branch | Engine | Workload | QPS | p99 ms | Peak ledger bytes |
|---|---|---|---|---|---|
| main | LSM | read | 11493.5 / 11910.5 | 0.0985 / 0.137 | 3196487 / 3196487 |
| main | LSM | mixed | 6809.5 / 5725.5 | 0.648 / 1.1295 | 13642159 / 66644263 |
| main | Lite | read | 10945.5 / 10549.0 | 0.107 / 0.1465 | 2104341 / 2104341 |
| main | Lite | mixed | 3647.5 / 3476.5 | 0.516 / 0.9305 | 12445971 / 65040423 |
| v0.3.x | LSM | read | 11489.0 / 11897.5 | 0.1215 / 0.122 | 3195502 / 3195306 |
| v0.3.x | LSM | mixed | 6938.0 / 4522.0 | 0.613 / 1.3015 | 13668307 / 21697468 |
| v0.3.x | Lite | read | 10351.5 / 10025.0 | 0.1235 / 0.1315 | 2104191 / 2104191 |
| v0.3.x | Lite | mixed | 5809.5 / 3060.5 | 1.212 / 2.085 | 12448435 / 19477125 |

Native reads had no mismatches across 65,536 queries and lagged by at
most three revisions. The four mixed locked cases reported 5,121, 5,192,
5,897 and 5,824 mismatches in table order. Main Lite mixed delivered
only 115.5 / 111.5 writes per second, with native catch-up as long as
50,399 µs. The other mixed workloads delivered 185–192 writes per second.
LSM read-only native throughput remained about 3.5% below locked.

The runner records independent peaks of statement visibility, segment
residency, Lite snapshot cache, WAL and compaction work. Zero cache or
compaction charges cannot establish zero pinned pages or obsolete bytes.
Physical disk and RSS measurements and optimized comparisons remain open.

### Bounded numeric aggregation

An ungrouped primary statement can collect keys and scores without
retaining the complete set of stored bodies. The reducer loads at most
32 bodies at a time through the pinned transaction and schema. A vector
window supplies its original keys, and a fused request deduplicates the
original component windows before any metric consumes a row. This does
not rerun approximate vector search. When a complete page already has
all its fields, the reducer can use those documents directly.

Sum, minimum, maximum, average, stats and sumsquares use the same
accumulator for materialized and batched reads. The branch-specific
stored field parser still defines array and missing-field semantics.
The temporary arena is reset after each batch. If a caller already
has an allocator budget it remains authoritative. Otherwise a configured
resource manager accounts for scratch allocations against
`search.aggregation_working_set` (48 MiB soft and 64 MiB hard). Only
the final results and labels use the response allocator. Candidate
keys, ranking buffers and the requested page have separate lifetimes.

This bounds extra numeric hydration on the supported embedded paths.
It does not remove the full candidate budget, stream bucket aggregations
or bound nonnumeric distributed or Lake row collections. A document can
be large enough to exhaust the scratch allowance by itself.

At main `364766bbc5` and v0.3.x `b71f867dce`, adding the batch counter
produced 43 passes and two failures. Both engines returned the expected
metrics but never used bounded hydration. After the change, the 67-row
fixture takes three batches, counts 134 array elements and returns 335
for their sum. It checks null for an absent field, metrics without hits,
cancellation in the second batch, rejection under a full reservation,
zero outstanding scratch charges and successful recovery. Both branches
passed 45 storage cases, four ranked API cases and ten repetitions of
12 numeric, vector and hybrid storage cases per branch.

### Resident numeric reduction

Each owner scores the complete bounded domain using the coordinated
term statistics. For a numeric-only request the coordinator merges the
ranked keys to select the requested page. It keeps the original per-shard
candidate lists through reduction. Every owner then reads its keys in
batches through the same pinned transaction. Only a returned key needs
its stored body copied to the response allocator. Its original owner
attaches highlights before the coordinator applies field projection.

The accumulator sees rows in route order and within each route in shard
ranking order. Floating-point sums can differ in the last bits from a
global score-order fold. Metrics-only requests skip page construction.
Missing page rows or repeated ownership of a returned key fail the
request. The full-result budget limits total candidate count. This
still retains scored keys and does not generalize to arbitrary buckets.

Both branches passed the four ranked API cases with two named lists
and two owners. The eligible values were 2 and 3. Filtering excluded 100.
After pinning, one owner deleted its row and the other replaced 3 with
80. Full, offset, keys-only and count-only queries all reported 5.
Keys-only pages copy bodies only when needed to produce highlights.
The ownership check tracks each page key separately from the payload.
Duplicate and missing winners failed closed. The initial pagination
case also passed twelve additional runs per branch.

### Ownership of distributed statistics

The coordinator borrows field and term names from the shard statistics
during accumulation. It copies names into the result exactly once.
Previously, map insertion preceded a fallible key duplication. Failure
could cause cleanup to free a borrowed key or visit an uninitialized
nested map. The input now lives through the merge and every inserted
value is initialized before the next allocation. The regression changes
input names after merging and injects failure at each allocation.

Resident requests poll cancellation and the statement deadline at each
field, every 64 terms during accumulation and output construction, and
before returning the result. The regression cancels successively later
in the same 65-term input until one merge completes.

### Background statistics across named query lists

Named lists can score the same documents on different indexes.
Significant terms uses the deduplicated foreground after fusion.
A statement with several lists selects one complete primary reader
by its internal `primary_text_index_name` binding. The list order
does not determine the population. A field-only index may contribute
matches but cannot establish coverage of every document. Missing
or ambiguous bindings remain unsupported on this path.

The primary supplies the background snapshot and analyzer. Resolve
visibility and key constraints once per owner, verify ordinal coverage
on all participating readers and use the same scope for implicit and
explicit backgrounds. Each shard contributes its own scoped population
exactly once. Owners share no ordinal numbers.

The original regression on both branches passed 41 of 45 cases.
Lite and LSM each rejected the named background with and without
a dense list. The fixture pauses replay of one text index, removes
a matching document and advances the other index. At read revision 1
and target 2, the authorized background has three documents. The
filtered background has one. The foreground includes two text matches
and, for hybrid search, one additional vector candidate.

### Sparse vector membership

Once named populations were accepted, both text cases passed but
both hybrid cases still failed with `DenseSnapshotNeedsPrimary` on
each branch. The allowed set included two live rows with no embedding.

A missing ordinal mapping alone cannot prove absence. Resolve the
ordinal state, document key and live reverse identity on the pinned
transaction. Check the document mapping and legacy ordinal mapping.
For older unmapped vectors, check ordinal and deterministic IDs against
the retained ANN metadata. A known live document with no vector in
any supported representation contributes only to text. Unknown identity
or inconsistent mapped metadata still fails. Never consult a newer ANN
or reopen primary storage to complete the mapping.

The reducer consumes borrowed batch values before point lookups.
Cancellation and deadlines apply before mapping, between batches and
during sparse resolution. Mapped vectors still use batched lookup.

Both branches passed 45 storage cases, four ranked API cases and twelve
extra repetitions each of the four named-list cases and the two-owner
API scenario. Use `zig build antfly-storage-db-text-query-test -Dstrip=true -j1`
and `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` in `zig/`.

In the two-owner regression the second owner rejects admission after
the first reader is pinned. Both fences release, clear their target
and permit fresh admission. Each shard returns one authorized hit.
A coordinator limit of one rejects the combined result before metrics
or observations escape. A limit of two returns both rows, background
population two and restricted population one despite subsequent writes.

### Independent publication during replay lag

Previously, the owner attempted to publish one set for every text and
dense index requested at the same target. An unrelated stalled worker
could prevent a second pair from retaining its searchable revision even
after both readers had answered successfully. Both branches reproduced
this in all four multi-text cases. The first fix passed 45 storage cases
per branch, including the second pair reading 15 at revision 2 while
its own replay was paused at target 3 and then 28 after convergence.

Admissions now register dependencies under the existing publication
mutex. At one target, requests sharing a text or vector participant
join the same set. Disjoint sets publish independently. A mixed request
uses a complete primary from its own set. The owner collects references
outside the mutex and rechecks the member list before the exchange.
Each participant still owns only one common fallback. Overlapping
requests can therefore delay one another. A successful new admission
does not reserve a separate snapshot pool.

For a single text reader with several vectors, or for standalone vector
search, the common generation uses the same bounded demand window as
before. Each connected set now has its own identifier for that window.
Expired membership cannot join a new request to a previous group.
A vector participating in a named text group publishes with that group
at the requested revision.

The cold vector regression starts four indexes and pauses one worker.
On each branch two Lite tests failed to retain the unrelated pair and
two LSM tests reported `IndexRebuilding`. LSM scoring requires the shared
exact payload generation to cover the same sequence as the postings.
An earlier compatible reader must be available when that generation
lags. Publication therefore revisits unseeded peers on completion,
even when no query has registered demand. A query cannot combine new
postings with an older vector payload generation.

A local trace caught the final two posting workers with no exact vector
generation. Five seconds later their payloads were ready but neither had
a statement reader. The background projection owner, explicit stable-tip
drain and online rebuild now check the shared generation counter on exit.
If it changed, the owner revisits the published sequence after releasing
the build and apply locks. Each candidate must still pass the sequence,
precision, primary and incarnation checks. This proves a local failure
mode. No trace ties this particular ordering to a hosted 503.

Run `zig build antfly-storage-db-text-query-test -Dstrip=true -j1 --summary all`
in each Zig tree. Both passed 45 cases. The eight multi-index tests also
passed twelve consecutive runs on each branch (192 cases, no leaks).

### Provisioned local readers

A full-span ranked request now uses the same route-bound owner selection
as point reads. Each shard contributes a resident lease, a cached lease
or a freshly opened read-only database. The coordinator checks the route
namespace, acquires every owner before taking fences, and releases every
statement pin before returning any lease. The per-shard owner fits in six
machine words. An uncached database has a separate stable allocation.
A failed allocation closes the database. The generation used for a
replica cache key only identifies its root. The primary and index
sequence proof still comes from each shard's storage transaction.

Run `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all`.
The checks include reopening two writers read-only at unequal revisions,
rejecting an aggregate that exceeds the cross-shard candidate limit,
reusing the same pins, rejecting a local-only filter before opening a
shard, and cleaning up a first lease when the second route is invalid.
They also run the routed query uncached, on cache fill and on cache reuse.
These checks do not exercise remote transport or a running Cloud cluster.

Execution compares the requested group IDs with the entire acquired list
before reading statistics. Truncated, duplicated or reordered groups fail
before any reduction. Scoring, numeric paging and background statistics
then address those readers by position, removing the repeated linear
search for each group. The provisioned fixture encodes the resulting
response and checks a published view and freshness per group with no
scalar revision across shards.

Both branches passed five focused API cases, plus twelve additional
runs of the two multi-owner cases each with zero leaks or failures.

### Parent keys and derived hits

Both branches rejected explicit published queries with public parent IDs
on the asset and passage fixtures. Before the fix the focused storage
suite passed 43 of 45 cases on each branch. A key restriction now resolves
to ordinals in the statement's primary transaction. Structured filters
use the matching primary index. The same include and exclude sets then
constrain scoring and aggregation. Passage expansion uses the selected
parent ordinal and the original posting reader.

The regression uses duplicate and missing keys, overlapping restrictions,
an empty positive list, an update during execution and paused replay. It
checks labels and excerpts before replacement, at a lagging revision,
and after the worker catches up. The two cases each cover Lite and LSM.
Both branches passed 47 focused storage cases and twelve additional runs
of the four parent-scope cases each, with zero leaks.

### Background populations for derived results

Four fixtures on each branch exposed `UnsupportedQueryRequest` when a
grouped query requested significant terms. The statement parses the
reduction plan before taking its apply lock. A reduction that needs a
background population acquires a complete primary reader even without
a structured filter. It must have the same revision and identity as
the asset or passage reader. An ambiguous primary requires an explicit
selection. A private projection cannot supply this population.

The regression compares the parent population with one filtered row,
all three rows and two after exclusion. The multi-passage parent
contributes one document to the term count. An update during paused
replay must leave the old label and its background count together.
Both branches passed all 47 storage cases and twelve additional runs
of the four grouped cases with zero leaks.

### Source groups on local shards

The coordinator requests the top parent prefix on each owner. A reduction
requires the entire scoped parent set, so only the internal selection step
widens its window. The response still uses the caller's group and passage
limits. Significant terms read the primary population captured with the
artifact index. Numeric metrics collect parent keys and read up to 32 rows
per batch from the same transaction. Only page winners keep stored data.

The merge checks that exactly one shard owns each winning key and restores
the corresponding local ordinal. That reader expands the passages or loads
the scalar asset before the coordinator releases the cohort. An error
during projection, expansion or cancellation discards pending metadata.

The two-owner regression in `antfly-api-ranked-cohort-test` deletes one
parent and replaces another after capture. It checks old labels, excerpts,
and child identities. With one visible row and three matching parents it
checks both complete population counts and the sum. A two-candidate limit
must fail without returning shard observations or metrics.

### Extracted document units

Unit selection retains the identity and revision fingerprint of each
winning group. The source ordinal alone cannot distinguish units. Every
participating reader resolves the document in its own namespace, checks
its scope, and selects matching passages for that exact unit. Ranking
uses the original statement statistics. Growing windows stop at the
grouped candidate budget or when enough matches have been found. The
coordinator merges and deduplicates these bounded lists. Hydration uses
a pinned transaction and requires agreement with the selected unit
fingerprint before the response can expose its payload.

A one-result unit page can report a lower bound for distinct units.
The exhausted two-owner union reports two for distinct documents and
one for overlapping copies. The fixtures mutate both owners after
capture and exercise both single-owner and merged reads. They also
reject mismatched unit fingerprints. The fixtures use local readers
with overlapping or separate documents. They do not prove correct
routing when different ranges own the primary, unit and passage keys.

A request with no `matches` block leaves the parser's default match
projection untouched. Checking that projection in the unit-only path
caused `UnsupportedQueryRequest` on both branches. Admission now checks
the match projection only when the caller asks for descendants.

The split-payload regression moves each extracted record to the opposite
database before capture and removes both live records before retrieval.
The source and postings stay together. Both rows must retain their
payloads and two correctly attributed excerpts. This models physical
placement in two local databases without a network or topology change.
For unit-only queries, readers skip passage expansion. An ID-only
response also consumes the internal revision envelope without fetching
the unit body.

### Unit aggregation domain

An aggregation over extracted units counts each unit once, regardless of
the number of passages or owners. Before reduction, every shard proves
it returned its full match set. The global candidate budget charges all
input rows including duplicates, up to the smaller of the configured
aggregation limit and 1,000. The distinct merge can prove exhaustion
when the last input fills the final slot. An incomplete input still
prevents a claim of completeness.

Readers retain the original revision envelopes for page expansion.
Only the reduction reads the full unit fields. The projected response
can omit the aggregation field. The regression groups by unit ID while
returning only text and checks two distinct units behind one visible
row, one for overlapping owners and two for disjoint payload owners.
A one-candidate budget rejects both input rows before exposing metrics.
Background terms and joins require their own compatible domains.

Numeric unit metrics fold one verified body at a time. The coordinator
uses the first pinned owner's resource manager when the request lacks
an enclosing budget. Other reducers keep their bounded input rows until
bucket construction. The working set covers hydrated unit inputs, numeric scratch,
bucket construction and owned labels during reduction. A transparent
budget wrapper charges the caller's allocations while the reducer runs.
The result contains only slices backed by the original allocator. After
the wrapper releases the temporary reservation, the caller owns those
slices until response cleanup. This test does not measure process memory,
candidate collection, coordinator page state or retained response bytes.

The pressure regression reserves the entire aggregation slice, checks
that rejection returns neither metrics nor shard metadata, then frees
the reservation and repeats the request without recapturing readers.
The scoped sum of the two unit end offsets is 600. Each local statement
sees 300. The remaining aggregation charge after success is zero.

Reduction borrows the selected unit ID and score, leaving the original
ranked hit and revision envelope untouched. Each owner verifies the
payload fingerprint on its pinned transaction before serializing the
public fields from the same parsed object. Numeric reductions use no
additional hit array. The pressure test also allows 1 KiB of scratch
and checks that all charges from the failed attempt are returned.
The same captured readers succeed after both failures. On each branch,
the stripped ranked cohort suite passed five cases, then two cases
repeated twelve times. The storage text suite passed 47 cases.

Parent reductions now use the same working-set admission as units.
Reserving the entire slice rejects both a significant-terms request
and a sum before publishing any shard reads or buckets. A retry on the
same pinned readers returns the expected pre-update data. The five
ranked API cases, twelve repeats of the two global cases and 47 storage
text cases passed per branch with the stripped single-job builds.

### Bucket checks during continuous replay

The standard mixed regression now requires the selected document,
its body and one matching payload bucket with count one. The benchmark
uses the same fixture with a two-row window covering both possible
keys. The locked path reduces that complete window under its original
apply lease. Each writer batch switches which document is visible.
After the writer stops, wait for index replay, check that the aggregation
charge returned to zero and drain the merge worker.

Run these commands in each Zig directory using the test-local executable
from the stripped storage test log.

```sh
zig build antfly-storage-db-text-query-test -Dstrip=true -j1 --summary all
python3 ../scripts/bench/statement_reads.py "$binary" ./bucket-report --rate 100 --rounds 2 --buckets
```

Each workload ran twice with 4,096 reads per round. Rates and p99 are
medians. Lag, catch-up time and aggregation reservation are maxima.
Errors count mismatches across both rounds. This measures Debug builds
on a shared workstation. Reservation peaks include allocator credit.
The fixture exercises visibility under mutation with a small fixed
population. It does not characterize large bucket cardinalities.

| Branch | Engine | Load | Path | QPS | p99 ms | Writes/s | Lag | Catch-up µs | Peak bytes | Errors |
|---|---|---|---|---|---|---|---|---|---|---|
| main | LSM | read | native | 3311.5 | 1.6035 | 0.0 | 0 | 0 | 1048576 | 0 |
| main | LSM | read | locked | 5534.5 | 0.699 | 0.0 | 0 | 1 | 1048576 | 0 |
| main | LSM | mixed | native | 2154.0 | 2.759 | 94.5 | 3 | 2490 | 1048576 | 0 |
| main | LSM | mixed | locked | 2229.0 | 3.75 | 94.0 | 0 | 3796 | 1048576 | 3712 |
| main | Lite | read | native | 3185.5 | 1.8455 | 0.0 | 0 | 1 | 1048576 | 0 |
| main | Lite | read | locked | 4156.5 | 1.38 | 0.0 | 0 | 1 | 1048576 | 0 |
| main | Lite | mixed | native | 884.0 | 28.771 | 58.0 | 4 | 3403 | 1048576 | 0 |
| main | Lite | mixed | locked | 996.5 | 11.3145 | 59.5 | 0 | 6460 | 1048576 | 4340 |
| v0.3.x | LSM | read | native | 3335.5 | 1.653 | 0.0 | 0 | 0 | 1048576 | 0 |
| v0.3.x | LSM | read | locked | 5585.5 | 0.8195 | 0.0 | 0 | 1 | 1048576 | 0 |
| v0.3.x | LSM | mixed | native | 1629.5 | 4.892 | 93.0 | 8 | 10448 | 1048576 | 0 |
| v0.3.x | LSM | mixed | locked | 2255.0 | 4.2635 | 91.5 | 0 | 7907 | 1048576 | 4124 |
| v0.3.x | Lite | read | native | 2781.0 | 2.5275 | 0.0 | 0 | 1 | 1048576 | 0 |
| v0.3.x | Lite | read | locked | 4049.0 | 1.1705 | 0.0 | 0 | 0 | 1048576 | 0 |
| v0.3.x | Lite | mixed | native | 1312.0 | 8.155 | 89.0 | 8 | 15007 | 1048576 | 0 |
| v0.3.x | Lite | mixed | locked | 1468.0 | 6.999 | 90.5 | 0 | 12263 | 1048576 | 4129 |

Across 65,536 native queries there were zero mismatches. The locked
comparison had 16,305 mismatches during ingestion. Both paths released
their aggregation charge. One MiB is the allocator credit granularity
observed here. On main the mixed Lite native p99 of 28.771 ms included
a separately measured admission wait p99 of 27.609 ms. The two
percentiles need not refer to the same query. Read-only LSM throughput
was about 40% lower on the native path on both branches. The native
plan repeats ranking when projected hits lack full documents even for
an exhausted page. Measure the cost of avoiding that second pass.

### Projected bucket pages in one pass

For a single primary text list with a positive field selection, the
ranker can collect the complete bounded population once. The reducer
requires exact coverage before it uses that population. Offset and limit
apply after reduction. Only the selected rows are projected. The
regression counts a single text result pass for two scoped matches and
checks page ordering, an empty final page and omission of the private
aggregation input field. The numeric path continues to batch documents.
Composed retrieval, derived rows, custom ordering and continuation
cursors retain their own selection rules.

The same stripped serial test and bucket benchmark commands ran on
top of main `fbb4c8afff` and v0.3.x `7c6793dd98`. The 47 storage tests
passed on each branch. The host also ran independent compiler jobs.
These measurements include scheduling and memory contention.

| Branch | Engine | Load | Path | QPS | p99 ms | Writes/s | Lag | Catch-up µs | Peak bytes | Errors |
|---|---|---|---|---|---|---|---|---|---|---|
| main | LSM | read | native | 3505.0 | 1.36 | 0.0 | 0 | 2 | 1048576 | 0 |
| main | LSM | read | locked | 4118.5 | 1.3475 | 0.0 | 0 | 0 | 1048576 | 0 |
| main | LSM | mixed | native | 2041.0 | 4.8015 | 92.0 | 5 | 14022 | 1048576 | 0 |
| main | LSM | mixed | locked | 2235.0 | 4.9505 | 92.5 | 0 | 30973 | 1048576 | 3759 |
| main | Lite | read | native | 3449.0 | 2.224 | 0.0 | 0 | 0 | 1048576 | 0 |
| main | Lite | read | locked | 3847.5 | 1.2635 | 0.0 | 0 | 1 | 1048576 | 0 |
| main | Lite | mixed | native | 1291.0 | 5.666 | 57.5 | 4 | 291 | 1048576 | 0 |
| main | Lite | mixed | locked | 1050.0 | 9.6295 | 58.0 | 0 | 497 | 1048576 | 3798 |
| v0.3.x | LSM | read | native | 3681.0 | 2.069 | 0.0 | 0 | 0 | 1048576 | 0 |
| v0.3.x | LSM | read | locked | 4002.5 | 1.4705 | 0.0 | 0 | 0 | 1048576 | 0 |
| v0.3.x | LSM | mixed | native | 2202.5 | 3.3715 | 94.0 | 5 | 13389 | 1048576 | 0 |
| v0.3.x | LSM | mixed | locked | 1533.5 | 7.001 | 92.0 | 0 | 8260 | 1048576 | 5331 |
| v0.3.x | Lite | read | native | 2886.5 | 1.9915 | 0.0 | 0 | 0 | 1048576 | 0 |
| v0.3.x | Lite | read | locked | 3082.0 | 1.8005 | 0.0 | 0 | 1 | 1048576 | 0 |
| v0.3.x | Lite | mixed | native | 1790.5 | 5.26 | 92.5 | 11 | 15574 | 1048576 | 0 |
| v0.3.x | Lite | mixed | locked | 1256.5 | 8.1245 | 89.0 | 0 | 7886 | 1048576 | 4372 |

All 65,536 native reads agreed with their captured revisions. The locked
comparison had 17,260 mismatches during ingestion. The maximum observed
native lag was eleven revisions. All mixed cases converged, within
15,574 µs on the native path. Peak aggregation credit remained 1 MiB
and was fully released. The read-only LSM throughput gap relative to the
locked comparison narrowed to 14.9% on main and 8.0% on v0.3.x. The
locked baseline also slowed, so these numbers cannot isolate the gain.
Both mixed Lite cases had lower native p99 than the locked comparison.
The one-pass assertion is deterministic. Release throughput and tail
latency still require a machine without competing builds.

### Paired native comparison

Build the stripped storage text target once per revision and retain
the two test-local executables. On main the before and after commits
are `fbb4c8afff` and `cc7c78cd09`. On v0.3.x they are `7c6793dd98` and
`b1190265c0`. Run each branch serially in the order below.

```sh
python3 ../scripts/bench/statement_reads.py "$before" a --rate 100 --rounds 1 --buckets
python3 ../scripts/bench/statement_reads.py "$after" b --rate 100 --rounds 1 --buckets
python3 ../scripts/bench/statement_reads.py "$after" c --rate 100 --rounds 1 --buckets
python3 ../scripts/bench/statement_reads.py "$before" d --rate 100 --rounds 1 --buckets
```

Each pair shows the median of A and D followed by the median of B and C.
This compares two native plans. Each invocation also runs a locked
comparison in the same process.

| Branch | Engine | Load | QPS | Change | p99 ms | Writes/s | Rank p99 µs |
|---|---|---|---|---|---|---|---|
| main | LSM | read | 2732 / 4368 | +59.9% | 1.9955 / 0.902 | 0 / 0 | 880.5 / 462 |
| main | LSM | mixed | 1972.5 / 2501.5 | +26.8% | 3.6845 / 2.59 | 91.5 / 91.5 | 917 / 702.5 |
| main | Lite | read | 2454 / 3931 | +60.2% | 3.138 / 1.222 | 0 / 0 | 1226.5 / 521.5 |
| main | Lite | mixed | 898 / 1139.5 | +26.9% | 20.3425 / 8.5975 | 55 / 57 | 974 / 847 |
| v0.3.x | LSM | read | 2928 / 4633 | +58.2% | 2.135 / 0.9205 | 0 / 0 | 1005.5 / 312.5 |
| v0.3.x | LSM | mixed | 1821 / 2272.5 | +24.8% | 3.125 / 3.456 | 95.5 / 92.5 | 895 / 716.5 |
| v0.3.x | Lite | read | 2250.5 / 3005 | +33.5% | 2.382 / 2.5705 | 0 / 0 | 967 / 905 |
| v0.3.x | Lite | mixed | 1329.5 / 1956.5 | +47.2% | 6.141 / 4.8185 | 88.5 / 94.5 | 1267 / 771.5 |

All 131,072 native reads matched their captured revisions. Locked
comparisons recorded 35,663 mismatches. The one-pass plan improved
throughput and ranking p99 in all eight pairs. End-to-end p99 rose
in two v0.3.x workloads, mixed LSM and read-only Lite. The workload
and machine contention limit generalization. These Debug runs qualify
the regression on this fixture only.

The benchmark runner now accepts a previous executable and alternates
order within one sequential process. Use an even number of rounds to
give each build the same number of first runs.

```sh
python3 ../scripts/bench/statement_reads.py "$after" paired --baseline "$before" --rate 100 --rounds 2 --buckets
```

On v0.3.x, mixed LSM median admission wait p99 rose from 1,126.5 to
1,515.5 µs while ranking fell from 895 to 716.5 µs. Read-only Lite
median cleanup p99 rose from 388 to 684.5 µs. In round C the particular
Lite query at p99 spent 2,560 µs in capture, while independent capture
p99 across that round was 109 µs. The separate stage distributions help
identify follow-up experiments. They cannot establish the cause of
an individual tail event or be summed to estimate end-to-end p99.


### Retained ranked reads across storage owners

The coordinator resolves an ordered group cover, releases operation admission
and prepares the immutable query inputs before entering the capture phase.
Remote owners parse the query once in the existing retained-read registry.
Each prepared query has a distinct connection identifier, cancellation flag,
lease deadline and 16 MiB allocation budget shared by the request and
its native reader. The
short capture owns separate controls and can be released as soon as every
participant has pinned its local statement and validated its route. An
abandoned response consumes registry capacity only until cleanup or expiry.

A zero requested schema version asks the ranked owner to report the actual
pinned schema, including an absent schema. The coordinator requires agreement
across participants. A shard sequence is local to that shard. An individually
lagging revision cannot join this exact cut until the coordinator can certify
a common earlier frontier. Per-component field and term statistics come from
the same pins used to score, filter and hydrate. The ordinary query response
decoder verifies ranked observations before merging. Score replies must
include the published revision, its matching target and the caught-up flag.
The physical owner also checks that the result matches its native pin.

The mixed regression in `local_search_cohort_test.zig` uses a real database
on each side and runs an in-process request executor for the second one.
It includes a row excluded from scoring and compares scores across owners
after one row is deleted and another updated. It repeats on read-only
roots. The fixture supplies the authenticated scope directly. Network
ingress, service authentication and employee permission renewal require
separate checks. The registry authorization revision must come from the
current authority on every operation. An internal service identity alone
does not establish an employee's access to a source.


The owner handoff first passed on main `932ed73760` and v0.3.x
`775f860ab0`. Repeating the stripped tests after adding revocation checks
passed 5 ranked cases on each branch and 11 main / 14 v0.3.x retained
cases with zero skips and leaks. The added check begins policy preparation
while both readers are open and verifies that statistics, ranking and
the remote validation operation reject the prior policy. Each participant
must pass a final authority check after post-processing. This covers the
storage policy transition and registry scope change. End-user access
revocation in the provider remains a separate requirement.

### Routed reduction workspace and writer progress

- [x] Bound temporary allocations during row-domain reduction and verify
  rollback on admission failure for hosted and provisioned coordinators.
- [x] Interleave remote full-index writes with a two-owner reduction and
  compare the old statement and the next statement.
- [ ] Measure aggregate process residency under concurrent requests,
  including retained owner pins and encoded responses.

A row limit alone allows large projected documents to occupy the entire
coordinator. The coordinator charges allocations for statistics, shard
results, merging, reduction and post-processing against a 64 MiB limit per
aggregation. Output uses the original response allocator because its
lifetime can exceed the statement. The limit covers logical live allocations.
Backing arenas can retain freed storage. Remote request admission and
returned response size have separate controls. A denial by the local
workspace returns QueryCandidateBudgetExceeded. A backing allocator
failure propagates independently.

Run `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all`
from zig/ on each branch. A one-byte allowance forces denial before
delivery. The same pins must succeed with the normal allowance and
workspace usage must return to zero with the response still readable.
The mixed-owner fixture also pauses the second shard request after
local scoring while a writer thread replaces the peer row eight times
with 2 KiB of padding and waits for each full-index publication. Both
the aggregate and hydrated row must retain 80 and then advance to 107
on a fresh cut. This deterministic interleaving checks writer progress
during an open statement. It does not measure throughput.

Both branches passed five focused cases. Repeat the compiled
`api-ranked-cohort-tests` binary ten times in sequence under Darwin
`/usr/bin/time -l` with `--suite-filter 'aggregation completeness preserves global ranked scores and metrics after writes to two fenced owners'`.
All twenty runs passed without skips or leaks. Process peak RSS ranged
from 105,103,360 to 107,610,112 bytes on main and 96,124,928 to
98,631,680 bytes on v0.3.x. These measurements include two databases,
the test runtime, read-only reopen and other checks in the same case.

### Visibility during shard movement

The ownership interval is part of the statement. Split cleanup can lag
behind metadata publication, so a live document and an index posting on
a donor are insufficient evidence of current ownership. Copy the two
bounds while capturing the statement and release apply. On the pinned
transaction, seek the ordered document identity index before the inclusive
lower bound and at or after the exclusive upper bound. Combine moved
ordinals with the existing visibility exclusions. The resulting mask
applies to statistics, candidate selection, hydration and metrics. Empty
bounds skip both seeks. Scan cost grows with the number of residual
identity records outside the owned interval. The bitmap is query-local.

Before this change the mixed-owner transfer test returned
`CatalogGenerationChanged` on both branches even with disjoint ranges.
Both owners had a copy of x. The regression now checks the old overlap
and a fresh statement on the same files. Only the receiving row contributes
107 to the fresh sum. A separate full-row nearest-neighbor check initially
returned the out-of-range row a on Lite and LSM. The dense admission
check had declined full stored rows despite the batched loader already
supporting them. Check both the stored value and read revision to catch
fallbacks that happen to return the expected key.

The stripped ranked cohort suite passed six cases per branch after the
transfer fix. The stripped storage target passed all 47 cases on each
branch after full-row hydration was enabled. In the hybrid regression a
reader acquired before narrowing sums 112 across the text and vector
union. Another acquired while the interval was [b,d) sums 10. Both
execute after the range has returned to unbounded.

### Physical owner and catalog agreement

A successful capture returns a digest of the copied lower and upper
boundaries. BLAKE3 covers the big-endian u64 lower-bound length followed
by the two byte strings. An empty end means unbounded. The owner sends
only the digest in its internal retained-read reply. The coordinator
checks every participant against the ordered range records from the
pinned catalog, before statistics or scoring and after releasing the
short capture fences. This catches a stale owner even when no document
matches. A changed table, group, missing proof or mismatched digest
invalidates the whole cut. This check supplements the existing route,
generation, schema and permission checks.

Rebuild the physical engine and consumers together. The storage descriptor
was 90 on main and 48 on v0.3.x for the range digest. A peer that omits the new required field
cannot participate in a ranked read. The response format for public
queries is unchanged.

Both branches passed six ranked cases and seven separately compiled
client cases. Main passed 11 retained reader tests and v0.3.x passed
14. The client verifies the [a,z) digest across the storage boundary.
The in-process peer regression changes the remote interval before
delivery on both provisioned and hosted paths. Neither starts the sink
on disagreement. Darwin reported duplicate sanitizer symbols at link
time. Both clients completed with zero leaks.

### Previously coordinated reads while replay lags

- [x] Build the distributed, API kernel, storage adapter and storage engine
  units with physical boundary validation on both lines (d71c18bc73 and
  50da35cd54).
- [x] Reproduce IndexRebuilding with one paused owner after an exact
  coordinated read on each line. Confirm the old pair is still available.
- [x] Bind the ordered set of native text publications to one table in
  one shared routing generation. Check the observed and target revisions
  independently at the remote response boundary.
- [ ] Extend the proof to additional reader kinds and recover a compatible
  frontier when only some members of a previously seen set remain available.

Each text index starts with a random 128-bit seed. Under its existing cut
mutex it assigns a new identifier only when installing an immutable
reader. Reopening the owner, replacing the index or republishing the same
sequence cannot intentionally reuse that identifier. Missing entropy
disables this optimization. Named text lists include the identifiers of
every component in order. Readers with additional unbound dependencies
such as vectors or derived parent projections cannot supply this proof.

When all owner fences overlap and each reader matches its own target,
the coordinator can remember that exact set. After dropping the fences
it hashes the ordered table, group, topology, schema, identity, range,
read revision and publication identifiers with BLAKE3. Only the latest
digest is held per table in the routing generation. No transaction,
payload, reader or token is retained by the coordinator. Sessions borrow
the digest from the generation and retirement frees it with the route.
The physical storage descriptor is 91 on main and 50 on v0.3.x after
the single-owner policy lease backport.

A stale route or an explicit published read may use the digest. Public
ReadIndex admission still applies before selecting a published cut.
Implicit strict reads, minimum revisions and retained snapshots bypass
this optimization. Every request
still acquires fresh leases and checks current policy, owner fences and
the catalog cover. An advanced target changes freshness without changing
the identity of an old publication. If any owner is behind, all members
must match the same earlier digest. A changed member, cold route, missing
identity or lack of a shared generation fails closed. This is deliberately
conservative when a faster shard has already evicted the previous cut.
No shard sequence is compared with a sequence from another shard.

Run `zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` in each
Zig tree in sequence. The mixed owner case pauses replay after a range
transfer and checks a sum of 107 while the receiver is one revision
behind. Advancing just the donor must fail. After replay resumes, both
owners report current reads and sum to 118.

Both lines passed six ranked cases, including two named text components
on a single owner at different replay positions. The lagging request
returned the old sum of 5 and reported revision 1 with target 2. A
separate mixed-owner check revalidated a revoked scope with old results
still pinned. The retained suite passed 12 cases on main and 15 on
v0.3.x, including rejection of a changed publication at the same
revision, altered bounds, changed identity, missing proof and a failed
second fence. The coordinator retained no leases on these paths.

### Authorization at ranked response delivery

Post-processing, hydration and serialization can take substantial time.
The coordinator validates its readers at the handoff to the consumer.
For a prepared byte stream this is after exact byte counting and spill
preparation, before starting the transport. For a typed result the check
runs immediately before consumption. A rejected buffered response frees
its JSON. Failure propagates the original policy or lease error. There
is one validation round for the coordinator at handoff. This provides
no recall of bytes already handed to a transport. Remote owners check
local row policy and RPC lease validity before returning their statistics
and search replies.

An in-process peer test changes the authorization revision during
hydration. Both hosted and provisioned adapters reject the entire page
before starting the sink. It also covers a typed consumer and buffered
JSON, with and without projection and reduction. The physical-owner
fixture supplies valid data and a valid RPC lease while changing row
policy. Both remote operations must discard the encoded payload.

### Ranked reduction allocation sample

Run `ANTFLY_RUN_PROFILE_BENCH_TESTS=1 zig build antfly-api-ranked-cohort-test -Dstrip=true -j1 --summary all`.
Two physical owners contribute 130 matching documents, including 128
with 2048 bytes of padding. A separate writer replaces one remote row
eight times with full-index synchronization after local scoring. The
pinned sum is 246 and a new read returns 245. Both pages contain five
hits. The request workspace has a 64 MiB ceiling. The test gives the
separate response allocator a 1 MiB ceiling.

| Line | Sum | Workspace peak bytes | Live after reduction | Response peak bytes | JSON bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| main | 246 | 3251691 | 9577 | 104224 | 7157 |
| main | 245 | 3253748 | 11634 | 98453 | 9214 |
| v0.3.x | 246 | 3286392 | 9577 | 104344 | 7157 |
| v0.3.x | 245 | 3288449 | 11634 | 102737 | 9214 |

Both budgets returned to zero after each page. The counters measure
allocations through the supplied budgets. Storage snapshots, pinned
segments, registry slots, process RSS and compaction require independent
measurement. These are local debug runs with stripping enabled.

### Single-owner delivery checks

The database owning the current policy issues a short-lived authorization
lease without taking the apply lock. Data may come from a historical
owner. Validate the live lease and deadline at handoff, including after
spill hydration. The compiled client exercises this lease across a write.
Both branches passed six ranked cases and seven compiled-client cases
with `-Dstrip=true -j1` on `antfly-api-ranked-cohort-test` and
`opaque-read-session-abi-integration-test`. The preceding ranked fixture
also passed ten additional serial executions per branch, each with the
same allocation peaks and sums of 246 before and 245 after advancement.
These repeat counts cover the two-owner workload only.

### Current authority and Lake response delivery

The synchronous encoder checks the storage owner first. Remote validation
can block, so the last check before a sink starts is the caller's authority.
For buffered data the caller owns that check and frees a rejected reply.
A cached Lake reader holds neither the requesting principal nor its
delivery callback. Each leaf checks its own deadline, the prepared
context and the expiry of its native or retained cut at handoff.

For a locally authenticated principal the live manager checks the user
instance, API key ownership and expiry, logical table grant and applicable
user, role and key filters under one mutation lock. Filtering also binds
the roles and metadata used to expand the predicate. An unrelated table
restriction leaves the result usable. A new applicable restriction
invalidates the old response even if the table grant survives. A change
after the final check cannot retract bytes already sent.

Run `zig build lake-text-frontier-test -Dstrip=true -j1` and
`zig build antfly-api-ranked-cohort-test -Dstrip=true -j1` serially.
The first exercises the prepared reader and live user manager independently.
The second changes authority during spill before delivery on both routes.
Both branches passed all 177 Lake and six ranked cases with zero skips or leaks.

### Process-level retention check

- [x] Run each storage executable in an isolated directory. Record the
  child's own peak resident set with wait4 and sample allocated file
  blocks every 50 ms, counting hard links once. Require zero remaining
  allocated file bytes after the fixture exits. Verify the measurement
  rejects a nonzero exit and intentionally retained files.
- [ ] Measure sustained compaction and open unlinked files separately.
  Sampling misses short-lived peaks and unlinked files. These figures
  cover all eight cases in a process, including test runtime overhead.

Use the stripped executable from the storage text suite on each branch.

```sh
cd zig
zig build antfly-storage-db-text-query-test -Dstrip=true -j1 --summary all
python3 ../scripts/bench/statement_reads.py "$binary" resources --resources --rate 100 --rounds 3 --buckets
```

December 16, three rounds of the earlier storage binaries 6ab398501f98
(main) and b82876ffabe0 (v0.3.x), before the delivery checks. Peak RSS
was 81,969,152 and 81,772,544 bytes respectively. Maximum sampled disk
usage was 999,424 and 2,646,016 bytes. All six processes cleaned up.
Each pair below gives native and locked medians. Mismatches are totals.

| Branch | Engine | Load | QPS | p99 ms | Mismatches |
| --- | --- | --- | --- | --- | --- |
| main | LSM | read | 6290 / 7799 | 0.487 / 0.329 | 0 / 0 |
| main | LSM | mixed | 3718 / 3542 | 1.114 / 1.819 | 0 / 3848 |
| main | Lite | read | 5135 / 5338 | 0.572 / 0.758 | 0 / 0 |
| main | Lite | mixed | 1771 / 1548 | 2.199 / 2.959 | 0 / 4357 |
| v0.3.x | LSM | read | 5894 / 6774 | 0.455 / 0.393 | 0 / 0 |
| v0.3.x | LSM | mixed | 3382 / 2263 | 1.253 / 2.079 | 0 / 5811 |
| v0.3.x | Lite | read | 5279 / 6204 | 0.502 / 0.402 | 0 / 0 |
| v0.3.x | Lite | mixed | 2820 / 1576 | 2.181 / 3.921 | 0 / 5639 |

Native replay converged within 7,348 µs after writes stopped. Other
compilers were active. The main Lite mixed workload achieved 64 writes
per second on both paths. Read-only throughput fell by up to 19%,
despite lower native ranking p99. Recheck admission and capture costs
under quiet, matched load before drawing performance conclusions.

### Direct query equivalence and overlapping text searches

Both branches reproduced two failures in the stripped ranked suite
before these changes. A second current search using alpha and primary
overwrote the only evidence for alpha and beta. Once beta paused,
acquisition returned IndexRebuilding even with the exact original pair
still resident. Separately, the bound aggregation response omitted
consistency for direct ranked expressions. Extending API eligibility to
direct expressions exposed a second gate for direct dense KNN at the
storage planner.

The bound and local routes now dispatch through executeLocalStatement.
Storage and control agree on the direct text shapes. Canonicalize a
standalone dense KNN expression to the existing bounded vector lane
before reduction planning. Keep named lists, mixed lanes and graph
expansion on their own plans. The regression checks the response
revision envelope, page size and reduction value for default and explicit
published reads, including count-only text.

Each table in a routing generation remembers up to four exact ordered
publication digests in recency order. Release all acquisition fences
before computing or checking the digest. Check cancellation during
hashing and lock contention. Only a fully current observation admits a
new digest. A lagging request may reuse an exact prior digest, never a
combination of several observations. Each entry costs 32 bytes and
retains no readers. A fifth distinct observation can still evict useful
evidence. A cold coordinator, an unavailable reader, or such an eviction
can still require a fresh coordinated cut to prove compatibility.

Use the ranked cohort, retained snapshot and compiled read session suites
with -Dstrip=true -j1, one invocation at a time.

- [x] Both branches reproduced IndexRebuilding and missing consistency
  before the fix. Both passed six ranked cases after the fix. Ten more
  runs of the four bound cases per branch passed with no leaks or skips.
- [x] The retained suite passed 12 cases on main and 15 on v0.3.x.
- [x] Verify the compiled read-session boundary and split benchmark costs.
  Separate projection, reader release and final handoff in test builds.
  Keep the combined cleanup measurement for older binary comparisons.

On main and v0.3.x all seven compiled client checks and 47 storage
tests passed per branch. Repeat the process-level run above with
`--rounds 2` using the instrumented binaries. The test checks that
each native query's three intervals sum to its original cleanup time.
The parser also accepts older logs. Production builds omit the probes.

| Branch | Engine | Load | Native QPS | p99 ms | Projection µs | Release µs | Handoff µs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| main | LSM | read | 6987.5 | 0.362 | 2.5 | 93 | 4.5 |
| main | Lite | read | 6800.5 | 0.3805 | 2.5 | 100 | 4.5 |
| main | LSM | mixed | 3207 | 1.098 | 4 | 181.5 | 6.5 |
| main | Lite | mixed | 2032.5 | 1.716 | 15 | 186 | 7 |
| v0.3.x | LSM | read | 6444.5 | 0.3415 | 3 | 104 | 5 |
| v0.3.x | Lite | read | 6013 | 0.461 | 3 | 131.5 | 5 |
| v0.3.x | LSM | mixed | 3706 | 1.141 | 4 | 201.5 | 7 |
| v0.3.x | Lite | mixed | 3075.5 | 2.1285 | 4 | 184.5 | 8.5 |

Stage columns are independent medians of p99, so do not add them.
Release includes execution scratch destruction, snapshot release, the
statement arena and policy lease. Projection includes the final check
inside execution. Handoff includes the outer policy check. Mixed
workloads achieved 65–98.5 writes/sec against a target of 100 under
ambient load. All four runs had zero native mismatches and zero remaining
fixture bytes. Peak RSS was 87,293,952 bytes on main and 83,329,024 on
v0.3.x. Isolate allocator and reader costs in an optimized build before
changing the resource lifetime contract.

- [x] Run `zig build antfly-graph-metric-default-test -Dstrip=true -j1`
  from zig on both branches. Each passed seven storage tests, three HTTP
  cases and the runtime boundary dispatcher case. On v0.3.x the old
  filter selected no boundary tests. The corrected filter matches the
  renamed readiness and storage contention test. Both runs verified the
  case by name with zero skipped or leaked tests.

### Native reader release and allocator comparison

- [x] Separate scratch destruction, reader unpin, acquisition arena
  retirement and policy release. Check the sum on each native sample
  before reporting independent percentiles.
- [x] Compare both allocators on both release builds. Keep the normal
  leak-checking suite independent of process-allocator measurements.
- [x] Verify that cloning a plain native statement needs no additional
  lifetime allocation. Preserve final-owner capability revocation on Lake.

From each branch's Zig directory, use the test executable from the build
summary as `$binary`. Use a fresh output directory for each invocation.

```sh
zig build antfly-storage-db-text-query-test -Dstrip=true -Doptimize=ReleaseSafe -j1 --summary all
for allocator in testing runtime; do
  python3 ../scripts/bench/statement_reads.py "$binary" "reads-$allocator" --allocator "$allocator" --rate 100 --buckets --rounds 2 --resources
done
```

The runtime option uses the same process allocator selection as the
server for both the database and the caller. It does not model the
HTTP layer or change the default regression allocator. The harness
rejects a runtime comparison if either binary lacks allocator support.

Both stripped ReleaseSafe suites passed 47 tests. Each cell below
summarizes two rounds of 4,096 searches using the runtime allocator.
The last columns show independent p99 values in microseconds.

| Branch | Engine | Load | Native QPS | Locked QPS | Native p99 | Locked p99 | Unpin p99 |
|---|---|---|---:|---:|---:|---:|---:|
| main | LSM | read | 68213 | 85910 | 35 | 21 | 1 |
| main | LSM | mixed | 27390.5 | 69624.5 | 70 | 44.5 | 1 |
| main | Lite | read | 58890.5 | 59546.5 | 39.5 | 58.5 | 1 |
| main | Lite | mixed | 25088.5 | 56962.5 | 86 | 45 | 2.5 |
| v0.3.x | LSM | read | 77505.5 | 94406 | 17 | 15 | 1 |
| v0.3.x | LSM | mixed | 51193 | 82697 | 34 | 19.5 | 1 |
| v0.3.x | Lite | read | 55231.5 | 64235 | 84.5 | 24 | 1 |
| v0.3.x | Lite | mixed | 37481 | 53711 | 63 | 35 | 4 |

Across both allocators the 131,072 native queries had zero mismatches.
Locked results had 3,715 mismatches with the runtime allocator and
4,137 with the testing allocator. Arena retirement p99 was 5.5–7.5 µs
under the testing allocator and 1 µs under the runtime allocator.
The release path alone does not explain the mixed throughput deficit.
The short runs and concurrent machine load make tail comparisons noisy.

#### Open files after unlink

- [x] Add independent samples of unlinked regular files held by the
  benchmark child. Exercise retirement, duplicate descriptors and final
  close with `python3 -B scripts/bench/test_statement_reads.py` on macOS.
- [x] Repeat the descriptor regression on Linux (Python 3.12 Alpine).
- [ ] Qualify extended compaction
  with slowly retiring readers. Mappings that outlive all file
  descriptors need separate engine or mapping accounting.

With `--resources`, the runner samples file descriptors through Linux
procfs or macOS libproc. The two `unlinked_sample_peak_*` values report
distinct inodes and allocated bytes at their respective high water
marks across the process. The directory traversal reports linked files.
Samples are sequential and can race with unlink, so do not add the
peaks. A zero sample cannot rule out retention between samples.

Both branches passed 48 stripped ReleaseSafe storage cases. A native
snapshot with private visibility shares its intrinsic count. Capability
leases retain final-owner cleanup. A single text aggregation uses at
most live rows plus one exhaustion slot, still subject to its budget.
Two alternating rounds with `--allocator runtime --baseline "$before"`
against 0103ca8217 and 3b938d985b had zero native mismatches or leftover
fixture blocks. Main mixed LSM and Lite went from 52,524 and 43,917
queries/s to 51,675 and 41,880. On v0.3.x they went from 28,549 and
19,010 to 27,464 and 25,958. Shared machine load varied substantially.
This establishes the allocation and correctness properties only.

### Prior main checkpoints

- Run 2109py5 passed 116 offline checks. Six more checks covered
  participant diagnostics and lost replies. Failed attempts count toward
  client latency. Incomplete native samples cannot qualify admission.
  Unidentified routes invalidate materialized timing. A pending receipt,
  a partial sample or a write-only run cannot qualify indexed commit. Debug runs cover the
  original and balanced layouts, async resource sampling, paced readers
  and the isolated serial control. Repeat the timings in ReleaseFast on
  a quiet host before attributing a performance change.
- Run 2101 verified that an indexed wait drains only through its
  confirmed transaction. The Lake reopen case failed and is recorded in
  the [experiment archive](published-search-reads-evidence.md). All 95
  native repository tests passed after the storage path fix in Run 2102.
- Main `6f5734db1f` passed 286 of 286 build steps in Run 2099.
  Fifteen suite summaries recorded 441 passes with zero skips or leaks.
  The linked consumer ran the relational cancellation case and the catalog
  router cases. The implementation suite ran graph cursor cleanup. Run
  2098 had rejected a consumer filter in the implementation suite.
  QuePaxa advanced a second group during a ten-second storage hold.
  The pinned projection tests covered nested fields and numeric fallback.
  Reproduce from `zig/` on an isolated host with
  `zig build statement-admission-test antfly-statement-admission-test antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test antfly-statement-frontier-worker-test antfly-statement-frontier-test lite-reclamation-test quepaxa-mounted-table-test raft-mounted-batch-writer-test quepaxa-shard-http-test source-vector-contract-test antfly -Dstatement-timeline=fresh -Dstatement-terminal-trace=true -Dstatement-test-faults=true -Dstrip=true -j1 --summary all`.
  The fault-enabled binary is for local qualification only.
- Run 2099q passed disjoint QuePaxa participant resolution during
  index replacement on `6f5734db1f` with a frontend outside both voter
  groups. Run 2099r passed the Raft index replacement case. The earlier
  intermittent voter and timeout failures below remain open.
- Run 2097 passed 181 of 181 build steps on main at `c8f9739d8a`.
  The 81 cohort, 67 retained-reader and 43 admission cases reported no
  skips or leaks. They cover the first owner wait, lost decisions, fresh
  creation, restart recovery and cancellation during capture. Build from
  `zig/` with `zig build statement-admission-test antfly-statement-admission-test antfly-api-ranked-cohort-test antfly-api-retained-snapshot-test antfly-statement-frontier-worker-test antfly-statement-frontier-test -Dstatement-timeline=fresh -Dstatement-terminal-trace=true -Dstrip=true -j1 --summary all`.
- Main `813157cab5` passed `GOWORK=off GOMAXPROCS=2 go test -p 1 -count=1 ./...`
  from `go/pkg/sources`. The catalog reports temporary indexed failures
  separately from permission failures and malformed responses.
- Local runs 2091 and 2092 checked final delivery after revocation
  and live discovery during an indexed outage. The broader run passed
  80 tests using PostgreSQL with simulated provider responses.
