# Published search reads

## Contract and rollout

A ranked read can be consistent and behind. The reader must see the same document versions during scoring, filtering, grouping, highlighting and projection. Source authorization is always current and is checked again before delivery.

The embedded text executor can query a published pair of index snapshot and primary read transaction. The Go Sources adapter can consume a runtime proof. The DB selects a statement snapshot by default for eligible primary full-text reads. Eligible snapshot-backed dense reads also report their observed revision. An explicit published request requires a valid proof. The text path pins the primary transaction, schema and immutable text reader under the apply boundary and releases that boundary before scoring. During replay an eligible query can fork the previous compatible primary and text snapshot. The response reports its revision separately from the committed target. An explicit minimum revision waits outside the boundary until the request deadline, with a one-second default. The vector path reports a proof only for a compatible graph, block and primary snapshot. Neither path establishes a common hybrid frontier.

The default text path accepts one match, phrase or term query with a compatible projection and complete identity visibility. Unsupported implicit shapes continue through ordinary execution without claiming consistency. An admitted text statement during replay without a compatible pair requests publication and returns IndexRebuilding until one is ready. The response includes consistency and freshness only when storage supplies the evidence. In particular, a successful unfiltered primary query does not certify scoped Sources queries. Hierarchy, filters and authorization callbacks require their own compatible pins. Keep capability negotiation off until the owner and the transport meet the following contract. A successful health check, a version string or support for retained cursors is insufficient evidence.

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
zig build query-contract-test -Dstrip=true -j3
ANTFLY_BENCH_PUBLISHED_READS=1 zig build antfly-storage-db-text-query-test -Dstrip=true -j3
ANTFLY_BENCH_STATEMENT=1 zig build antfly-storage-db-text-query-test -Dstrip=true -j3
```

The statement fixture runs the embedded DB and threaded replay worker against the default LSM and an external Lite primary with sync disabled. One writer swaps the selected term and payload between two documents in a single batch. Each native query must report a monotonic revision, return exactly one hit, select the ID implied by that revision and hydrate the matching payload. The test waits for replay convergence after stopping the writer. Benchmark mode runs 512 queries per configuration and compares the previous locked executor with the normal statement path. The locked executor supplies no revision proof, so its mismatch count checks only cardinality and payload. Throughput includes validation and writer startup and shutdown. Per-query latency excludes validation. Writes vary because the writer runs without pacing.

The separate published-reader fixture measures a prebound executor, a new reader per query and a concurrent writer. The writer makes 128 primary updates with a replay boundary every eight updates. It changes a stored value outside the indexed term. A reader remains pinned during this run. The earlier replacement case deletes a posting between ranking and hydration. Each sample checks the hydrated value against its pinned revision. The peak charge is a pool counter. These timings are neither baseline server measurements nor disk or RSS measurements.

Production qualification must compare the same optimized build and corpus with the existing server path. Record throughput, p99, replay debt and convergence time, pinned bytes, RSS, disk usage and compaction backlog. Include cancellation, slow readers, source revocation, hybrid replacement and shard failure during acquisition. Confirm release of all previously acquired participants on failure.

## Local statement measurements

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
