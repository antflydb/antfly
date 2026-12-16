# Published search reads

## Contract and rollout

A ranked read can be consistent and behind. The reader must see the same document versions during scoring, filtering, grouping, highlighting and projection. Source authorization is always current and is checked again before delivery.

The embedded text executor can query a published pair of index snapshot and primary read transaction. The Go Sources adapter can consume a runtime proof. The ordinary server route still uses its existing read path. Keep capability negotiation off until the owner and the transport meet the following contract. A successful health check, a version string or support for retained cursors is insufficient evidence.

## Publication owner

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
```

The two-document fixture measures a prebound executor, a new reader per query and a concurrent writer. The writer makes 128 primary updates with a replay boundary every eight updates. It changes a stored value outside the indexed term. A reader remains pinned during this run. The earlier replacement case deletes a posting between ranking and hydration. Each sample checks the hydrated value against its pinned revision. The peak charge is a pool counter. These timings are neither baseline server measurements nor disk or RSS measurements.

Production qualification must compare the same optimized build and corpus with the existing server path. Record throughput, p99, replay debt and convergence time, pinned bytes, RSS, disk usage and compaction backlog. Include cancellation, slow readers, source revocation, hybrid replacement and shard failure during acquisition. Confirm release of all previously acquired participants on failure.

## Activation checks

- Connect commit capture and replay publication to the DB lifetime and account for retained pages, including readers delayed by cancellation.
- Bind all query callbacks to the lease, including hierarchy and deferred projection. Verify hybrid participation before advertising vector support.
- Verify the parser and response contract through each deployed HTTP route and its storage owner. Gate the Sources adapter on a positive capability for that route. Never downgrade a malformed proof.
- Run the embedded storage tests on both branches. Also exercise the real public route during sustained multi-source writes, slow readers, replacement, deletes, revocation, cancellation and shutdown. Require matching versions, convergence, bounded retained bytes and no response failures due solely to advancing the target.
