# Published search reads

## Contract and rollout

A ranked read can be consistent and behind. The reader must see the same document versions during scoring, filtering, grouping, highlighting and projection. Source authorization is always current and is checked again before delivery.

The embedded text executor can query a published pair of index snapshot and primary read transaction. The Go Sources adapter can consume a runtime proof. The ordinary server route still uses its existing read path. Keep capability negotiation off until the owner and the transport meet the following contract. A successful health check, a version string or support for retained cursors is insufficient evidence.

## Publication owner

The owner captures a primary snapshot at the commit boundary. It joins that snapshot to replay of the same commit sequence, schema, index incarnation and policy generation. For multiple indexes it must select a common cut. Sampling each latest reader independently can mix versions. Coalesce intermediate candidates under pressure and retain the current usable publication until a successor is valid. Never substitute the latest primary if a matching historical pin is missing.

The owner supplies the resident byte charge and the lifetime of the schema and analyzer data. The bounded pool transfers ownership only on successful publish. On rejection the producer releases both resources. Retired entries stay charged until the last reader releases them and cleanup completes. A replacement may supersede the same revision. Destructive changes, quarantine or policy invalidation advance the epoch, reject outstanding builds and invalidate prior leases. Stop admissions and join producers and waiting queries before draining on shutdown.

## Query contract

For a capable runtime the default ranked mode is `published`. It acquires the current publication once. An initial build without a view returns 503. Ordinary replay, including stalled replay, leaves a valid view readable. An explicit `at_least` waits for the minimum revision within the caller's deadline. An explicit `snapshot` requires a retained, authenticated, scoped token. The pool serial is internal. Lite can support a single published read independently of token retention.

A proposed request fragment is `{"consistency":{"mode":"published"}}`. Each successful result carries its own observation. The Sources adapter additionally validates index identity and the projection configuration against the selected stream. This example omits projection details.

```json
{
  "consistency": {
    "mode": "published",
    "read_revision": 103,
    "target_revision": 105,
    "caught_up": false,
    "index": "antfly_source_text",
    "config": {"type": "full_text"}
  }
}
```

The target is sampled at acquisition. A later commit cannot invalidate the read. Lag is per source and does not imply a partial result. A published read does not prove exhaustive absence or provide a reusable snapshot. Preserve existing retained snapshot requirements. Unsupported query shapes must reject explicit guarantees they cannot provide.

## Activation checks

- Connect commit capture and replay publication to the DB lifetime and account for retained pages, including readers delayed by cancellation.
- Bind all query callbacks to the lease, including hierarchy and deferred projection. Verify hybrid participation before advertising vector support.
- Carry the request and result through the ordinary query parser, storage boundary and HTTP response. Gate the Sources adapter on a positive capability for that route. Never downgrade a malformed proof.
- Run the embedded storage tests on both branches. Also exercise the real public route during sustained multi-source writes, slow readers, replacement, deletes, revocation, cancellation and shutdown. Require matching versions, convergence, bounded retained bytes and no response failures due solely to advancing the target.
