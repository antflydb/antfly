# CDC

This document describes inbound PostgreSQL CDC and outbound logical replication in
`antfly-zig`.

It is intentionally narrower than query-time `foreign_sources`.
`foreign_sources` lets a query read or join against external Postgres tables at
request time. CDC is a control-plane workflow that ingests external changes into
canonical Antfly table storage.

The proposed generalization to other database connectors, lake notifications,
authenticated commit hooks, and managed archive publication is described in
[Lake ingestion, change capture, and publication](../docs/plans/lake-ingestion-and-publication.md).
It builds on this subsystem's canonical apply, metadata ownership, and durable
checkpoint contracts; it does not imply those additional source APIs exist today.

## Recoverable native CDC intake

For native CDC intake with exact cutover or automatic handoff, configure the
same provisioned replication spool on every metadata node that can lead the
catalog. Follow the [spool provisioning instructions](#replication-spool-encryption)
and configure the same namespace and protection mode on those nodes. The intake worker
uses the spool even when the pgwire listener is disabled.

An existing scoped source can continue using its original delivery path during
a rolling upgrade or until a shared spool is configured. An attempt already
retained in a spool requires that same namespace for recovery.

Keep the payload and fencing inventory on the same mount. The filesystem must
support cross-node advisory locking, atomic rename, and durable file and
directory synchronization. The metadata worker writes the frozen delivery
before it reserves the destination upload. A successor can then inspect the
original attempt and recover without rereading provider rows.

If a catalog epoch changes while a retained transaction is enlisted, the
source can recover across refreshed routes to the same physical owners. It
checks the coordinator’s durable decision first. If the attempt is still
pending, it orders an abort, retires the followers, and fences the old attempt
before rebuilding the delivery from the retained payload.

## Outbound PostgreSQL logical replication

A native data node can serve a configured Antfly publication over pgwire. The
slot binds to that publication at creation. It retains whole committed
transactions in `pgoutput` format and advances retention after durable client
feedback. A slot can cover multiple native relational tables and up to 128
history roots. Coordinated transactions become visible only after all their
published participants can be emitted under one Begin and Commit. Clients can
start with `NOEXPORT_SNAPSHOT` or create a slot with `EXPORT_SNAPSHOT` and adopt
its initial LSN after importing the coherent cut in a repeatable-read SQL
transaction.

Stock `psql` and `pg_recvlogical` 18.6 use `pgoutput` protocol version 1 in the
end-to-end suite. Single-table and two-table cases cover feedback, restart,
resume, and slot drop. The exported-snapshot cases read pre-cut rows using
`psql` and verify that `pg_recvlogical` receives the post-cut changes. The
two-table cases also exercise transaction rollback and rollback to savepoint.
The stream-only case verifies a stored generated value and replays rows from
before and after adding a nullable column, with relation metadata for the
schema that encoded each retained row.
The replication transport can send a complete pgoutput message up to 16 MiB
in one XLogData frame. It reads up to four messages per retained-storage
round, while preserving each message's frame and byte position. A transaction
outside the spool's supported message or history budget invalidates the slot.
Recreate the slot and bootstrap after resolving the oversized transaction.
The cross-node case kills a data node mid-stream, verifies the confirmed LSN
on a surviving node, and streams a later commit with stock `pg_recvlogical`.
The topology case uses the same slot through a live range split and merge. It
verifies writes to both split participants, confirmed LSN advancement, and
continuation after the merge and serving-node failover. These fixtures use
three metadata nodes and three data nodes on a single host.

For an ordinary replicated merge, physical copy and donor finalization can
finish while the donor is still routed. The donor's frozen history cut must
have no active grants or outstanding reservations. Its retention floor must
reach the cut, and ordinary transaction completion certificates must finish
collection. The data worker then releases any coordinated integrity fence on
the receiver and commits a cutover receipt there. Metadata observes the
replicated receipt before publishing the merged route. After a restart or
leader change, an unfinished merge resumes qualification from the existing
physical checkpoints. Writing the receipt requires protocol support from
every applying member of the receiver's Raft group.
Changing replica identity invalidates the old slot binding and returns a
resynchronization error before streaming. Recreate the publication and slot
when the binding changes. The same owner can reuse a slot name once the
previous slot's history and spool cleanup completes. The new consistent LSN
is higher than any LSN assigned to the previous slot. Bootstrap the consumer
from the new slot and its consistent cut.
Publications advertise `pubtruncate=false` and reject requests to publish
TRUNCATE. Submit SQL TRUNCATE through a SQL endpoint that owns durable
generation coordination. In a cluster with separate metadata and data nodes,
use the metadata coordinator's SQL API. After the truncate job publishes the
empty table generation, old publication and slot bindings require
resynchronization. Drop the old slot, recreate the publication, and bootstrap
from a new slot on the replacement table. The old name becomes available after
metadata confirms that its former table generation is gone and spool cleanup
completes.
Run these cases from the `zig` directory.

```sh
ANTFLY_BIN="$PWD/zig-out/bin/antfly" uv run --project e2e/antfly pytest e2e/antfly/test_pgwire_replication.py
```

The stock Debezium 3.3.0.Final connector with pgjdbc 42.7.7 passed initial
snapshot, streaming, graceful reconnect, and crash recovery on a native Antfly
table. The qualified deployment used one metadata node, one data node, and
a dedicated local spool. The qualification driver and exact deployment details
are recorded in the [Debezium README](e2e/antfly/clients/debezium/README.md).

### Replication spool encryption

Mount a dedicated shared volume on every data or metadata node serving the
publication, recovering CDC payloads or reclaiming uploads. The filesystem
must support cross-node advisory locks, atomic rename, and durable file and
directory synchronization. Keep the volume mounted while these nodes run.

For a protected spool, choose a **new subdirectory** on the mount and keep
the wrapping keyring outside that volume. Provision once from one node.

```sh
antfly storage provision-pgwire-spool /srv/antfly/pgwire-spool \
  --keyring /run/keys/replication.json
```

Copy the returned namespace into each participating node's configuration.
The keyring path is local to that node. The provider must be able to unwrap
the same envelope on each node, including nodes with the listener disabled.

```json
{
  "pgwire": {
    "enabled": true,
    "replication_publication": "changes",
    "replication_spool": {
      "directory": "/srv/antfly/pgwire-spool",
      "namespace": "<64 hexadecimal digits returned by provisioning>",
      "keyring_path": "/run/keys/replication.json"
    }
  }
}
```

The configured namespace binds the inventory incarnation to the spool data
key. Back up the whole root including `artifact.key`, `artifact.key.lock`
and the hidden upload inventory. Object names, sizes and fencing metadata
remain visible. Keep volume encryption enabled.

Each owner holds open the root, upload inventory and fencing directories.
Before using them, it checks that the configured paths still point to the
same directories and that the spool identity and key envelope still match
the bytes it opened. This check does not contact the key provider. Losing
the mount, substituting a copy or rewrapping the envelope under a running
owner can return `PgSpoolStorageUnsupported`. Restore the correct volume
and restart the owners with the current keyring. Do not provision the
empty directory left behind by a lost mount.

To rotate the wrapping key, stop the owners, keep both keyrings available,
and run the following command once with the configured namespace.

```sh
antfly storage rewrap-pgwire-spool /srv/antfly/pgwire-spool "$NAMESPACE" \
  /run/keys/replication.json /run/keys/successor.json
```

The command verifies the replacement key and reopens the same namespace.
Update each owner's keyring path or mounted secret before restarting.
Verify consumer resume and keep earlier wrapping keys for retained copies
that still reference them. Rewrap preserves the data key and payloads.

Existing plaintext spools keep their original configuration without
`keyring_path`. The command `antfly storage provision-pgwire-spool DIRECTORY`
without a keyring uses an existing directory and creates a plaintext spool
identity if absent. To encrypt existing payloads or change the data key,
stop **all** data and metadata owners, including cleanup workers. Keep
the source immutable and choose a new destination directory on an
encrypted volume. Use absolute paths and the source's configured
namespace. Choose one of these two commands.

```sh
antfly storage encrypt-pgwire-spool /srv/antfly/plain "$NAMESPACE" \
  /srv/antfly/protected /run/keys/replication.json

antfly storage rekey-pgwire-spool /srv/antfly/protected "$NAMESPACE" \
  /run/keys/replication.json /srv/antfly/rekeyed /run/keys/successor.json
```

Both commands stream the payloads into a private staging directory,
copy the fencing inventory, reopen the destination and authenticate
each object against its content ID before publishing the new directory.
Use `--max-input-bytes N` to bound the total size of source files.
Save the resulting JSON report. Set `directory`, `namespace` and
`keyring_path` on every owner to the new directory, the report's
**new namespace** and the destination keyring before restarting.

The replacement inventory preserves the logical identity used by saved
slots and seals. The new mount authenticates it with the new data key.
A fresh empty spool has a different logical identity and requires
consumer resynchronization. Keep both generations isolated. Never serve
them concurrently or switch back to the stale copy after writes resume.
Verify slot progress and consumer delivery before retiring the old root.
The source remains intact, including any plaintext. Include retained
encrypted copies in the [key retirement audit](../docs/reference/backup-preflight.md#filesystem-artifact-and-logical-replication-roots).

For cross-node connections, configure the same trusted principal issuer and
signing authority on each data node. Connect with username
`__antfly_trusted_principal__` and supply a current signed user token as the
password. The issuer, subject, tenant, and signing authority bind publication
and slot ownership. Rotating the signing authority changes that ownership
binding. Local credentials bind ownership to the authenticated user instance.

For SQL transactions with retained history, the data server routes owner
discovery, participant writes and recovery through the same coordinator.
A QuePaxa group can use a mounted voter without a Raft leader. The catalog
checks decoder activation against the current membership before admitting
a history plan. During failover, wait for the old slot lease to expire and
check the confirmed LSN on the new node before resuming. See the
[cross-node drill](e2e/antfly/test_pgwire_replication.py) for the owner
and delivery checks on Raft and QuePaxa.

## Public HTTP changefeeds

Create an authorized feed with `POST /db/v1/changefeeds` and an
`Idempotency-Key` header. The definition selects tables, `start`, `include`, and an optional lease.
Row changefeeds support native document and relational tables and Antfly-written
Iceberg tables with retained WAL lineage. A subscription can select tables
from both providers. Its cursor tracks each provider's commit frontier.
External Iceberg snapshots and remote Parquet inventories expose publication
activation. Requests for row changefeeds on these read-only bindings fail
with a capability error. `start` accepts `now` and
`snapshot_then_changes`. Use optional per-table selectors to limit row payloads
and match exact scalar values.

```json
{
  "tables": ["orders"],
  "start": "snapshot_then_changes",
  "include": "rows",
  "selectors": [{
    "table": "orders",
    "fields": ["status", "total"],
    "predicates": [{"field": "region", "value": "eu"}]
  }]
}
```

A selector table name matches an entry in `tables`. Each selector supports up to
64 top-level fields and 16 exact predicates. All predicates must match. Field
selection applies to the payload after authorization and predicate matching.
The feed evaluates both historical row images. Committed row events include
inserts, updates, and deletes. Predicated feeds also report `enter` and `leave`
when an update changes whether the row matches. Delivery is at least once. Use `event_id` for
deduplication and the transaction completion marker before applying a whole
transaction.

Use `events: ["artifact_published"]` for native artifact publications and
`events: ["publication_activated"]` for coordinated activation on external
lake tables. Each starts at `now` and requires table-wide replication
permission. These event feeds omit row images and selectors. Artifact events
carry the producer generation, configuration digest, and source coverage digest.
Activation events carry the committed publication digest and generation.
The native artifact journal keeps the most recent 4,096 publications per
physical root. The lake activation journal keeps up to 256 activations per
table. A cursor behind retained history requires resynchronization.

Read `GET /db/v1/changefeeds/{id}/events?after={cursor}` and advance using
`Antfly-Changefeed-Cursor`. Acknowledge successfully applied pages with
`POST /db/v1/changefeeds/{id}/ack` and a JSON `cursor`. Get the acknowledged
cursor, current phase, outstanding delivery count and expiry with
`GET /db/v1/changefeeds/{id}`. The outstanding count measures deliveries
already issued to the client. Delete the feed to release its retention grants.
The metadata maintenance worker propagates durable native acknowledgments and
resumes bounded collection when a client disconnects after an ACK.
An idle response keeps the same cursor. Under native history pressure, an
ordered root's leader can reset public feeds that hold its retention floor.
The worker starts checking at 75 percent of the retained and reserved byte
budget. Consumers of a reset feed must resynchronize. The hard root budget
still applies during bursts that outrun the maintenance and collection passes.
When a write reaches that limit before pinned history is released, Antfly can
return a retryable `429`. A write can reclaim available frames under the same
consumer floor while background collection continues.

Extend a streaming feed with `POST /db/v1/changefeeds/{id}/renew` and a
JSON `expires_at` Unix timestamp in seconds. A successful reply confirms the
expiry at every root. The metadata worker retries an interrupted renewal.
Repeating the requested timestamp is safe and preserves the acknowledged cursor. Bootstrap deadlines stay
fixed. Active pgoutput sessions renew their one-hour history lease before
it expires. Disconnected slots remain subject to their recorded expiry.

An event that cannot fit in the 16 MiB HTTP page limit returns
`409 changefeed_event_too_large` without advancing the cursor. Use a narrower field selection or `keys_and_versions` when re-enrolling
for oversized row images. Native snapshot bootstrap pins up to 8 MiB of
physical row and schema data per root. An oversized bootstrap returns
`409 changefeed_bootstrap_too_large`. For larger roots, use a separately
coordinated baseline and enroll a streaming feed with `start: now`. If the event fits a larger page, the server returns
`429 changefeed_backpressure` and the same cursor can be retried with a
larger byte limit.

Expired or invalidated cuts require resynchronization. A native partition
split or merge can invalidate an existing cut. Each read rechecks current
authorization.

## Retained HTTP feed benchmark

From the `zig` directory, run the isolated fixture against a local binary.

```sh
uv run --project e2e/antfly python e2e/antfly/bench_changefeed.py zig-out/bin/antfly --rows 32 --batch-size 8 --fanout 0 2 4
```

A macOS arm64 debug run with one metadata node, one data node, and one table
root gave the following results. At each nonzero fan-out, one consumer stayed
offline until both servers restarted. The other consumers pulled and
acknowledged each batch concurrently using independent connections. Lag
includes the pull and durable acknowledgement. Replica growth measures the
whole replica directory. The no-feed baseline provides a comparison for the
retention cost.

| Consumers | Write rows/s | Write and deliver rows/s | Active consumer events/s | Median batch ACK lag | Replica growth | Restart | Offline catch-up |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 38.6 | 38.6 | 0 | — | 100 KiB | — | — |
| 2 | 38.5 | 1.91 | 1.91 | 3.97 s | 304 KiB | 1.68 s | 16.16 s |
| 4 | 38.9 | 1.73 | 5.18 | 4.00 s | 292 KiB | 1.48 s | 16.55 s |

## Metadata substrate

- Public create-table parsing accepts `replication_sources`.
- The canonical `TableRecord` metadata persists `replication_sources_json`,
  and metadata raft/apply storage round-trips that table field.
- Table metadata/status routes expose the raw `replication_sources` payload.
- Metadata status counts `projected_tables_with_replication_sources` and
  `projected_replication_sources`.
- Metadata persists explicit replication-source status/progress records with:
  source ordinal, source kind, external table name, slot/publication
  identity, phase, display checkpoint, structured `snapshot_offset`,
  structured `stream_checkpoint`, lag/error fields, `cutover_mode`,
  `failure_class`, `consecutive_failures`, `last_source_commit_at_ms`,
  `last_success_at_ms`, `last_change_applied_at_ms`, and last update time.
- Metadata status/admin surfaces expose `projected_replication_source_statuses`
  and projected `replication_source_statuses` records in admin snapshot
  output.
- Shared Postgres query/aggregate substrate lives in
  `pkg/antfly/src/foreign`.

## Snapshot and backfill

A snapshot/backfill runner handles simple Postgres sources. It resolves the
configured DSN, then prefers a repeatable-read PostgreSQL snapshot session
through the shared foreign-source runtime seam when the source supports it,
falling back to a stable `ORDER BY` derived from simple key templates when a
source does not support a consistent snapshot, so snapshot paging stays
deterministic for common `id`-style sources. It writes rows through the
normal Antfly batch-write path; in the metadata HTTP runtime, it resolves
target shards from the metadata catalog and forwards CDC mutations to
data-store API URLs instead of opening metadata-local replica paths. It
honors source-level `on_update` transforms during snapshot import and
supports routed snapshot fan-out into target tables. It persists `snapshot` /
`cutover_prepared` status plus offset checkpoints.

A metadata-owned snapshot backfill coordinator discovers configured
replication sources from projected table metadata and resumes from stored
`snapshot_offset` checkpoints, preserving an already-established
`prepared_checkpoint` / `cutover_mode` on snapshot resume instead of
drifting the cutover marker forward. It skips sources already marked
`cutover_prepared` or later, and establishes the logical publication/slot
before snapshot import starts, so the later streaming phase does not miss
writes that land after snapshot rows become visible.

For brand-new Postgres sources, the coordinator prefers an exported-snapshot
exact cutover path: create the logical slot with `EXPORT_SNAPSHOT`, import
that snapshot into the repeatable-read backfill transaction, and persist the
slot's consistent point as `prepared_checkpoint`. When an exact exported
snapshot is unavailable, it falls back to the older slot-first handoff with
repeatable-read snapshot import plus idempotent apply semantics. When the
source attaches to an already-existing logical slot, that path is exposed
explicitly as `cutover_mode = "slot_resumed"` instead of being conflated with
fresh fallback slot creation. The coordinator is wired into metadata
service/server `runRound()` on the leader path with a throttled cadence.

## Streaming

A metadata-owned streaming CDC coordinator runs only after snapshot reaches
`cutover_prepared`. It polls an optional foreign-source replication seam with
stored checkpoints, deriving Go-shaped `slot_name` / `publication_name`
defaults when omitted. It applies `insert` / `update` through normal Antfly
document transforms with upsert semantics, and applies `delete` through field
unsets by default, honoring `$delete_document` when explicitly configured. It
supports source-level `on_update` / `on_delete` transform evaluation and
routed fan-out replication with route-local filters, `key_template`,
transforms, and `$delete_document`. It persists `streaming` /
`streaming_failed` status plus structured stream checkpoints, and is wired
into metadata service/server `runRound()` on the leader path with the same
throttled cadence.

## Distributed apply

CDC follows the same ownership split as the Go implementation:

- The metadata leader owns source discovery, snapshot/stream orchestration,
  durable checkpoints, retry classification, and operator-visible status.
- Source reads happen in the CDC runtime under metadata control.
- Target writes are data-plane writes, not metadata-local storage writes.
- In the HTTP/runtime path, CDC uses the metadata admin snapshot to resolve
  placement, merged leader status, healthy stores, and store `api_url`.
- CDC forwards batches through the same group batch API used by normal
  routed table writes, so schema validation, indexing, enrichment,
  transactions, and shard movement semantics stay on the canonical path.
- The CDC router treats the metadata process as non-local for apply
  purposes, even in `standalone`, so the same route is exercised in combined
  and split deployments.
- If placement, leader/store health, or store API URL is missing, CDC
  surfaces a retryable route failure and resumes from the persisted
  checkpoint after metadata/data topology converges.

The important constraint is that metadata owns CDC state, but it does not
become the owner of table shard files. Distributed and standalone mode both
use the metadata snapshot plus data API route for CDC apply; direct local
shard access is only appropriate for explicitly local, non-HTTP test/service
paths.

Per table, Zig supports one or more replication sources, with source config
and phase/status persisted in metadata, backfill and streaming progress
checkpoints, operator-visible status and errors, and deterministic apply into
the normal Antfly write/index/enrichment path.

## Status and observability

The CDC status model tracks:

- Slot/publication identity, persisted per source.
- Snapshot progress in `snapshot_offset`.
- Prepare/cutover state in `prepared_checkpoint`.
- Stream progress in `stream_checkpoint`.
- Failure state classified as `retryable` vs `terminal`.
- Both record-count lag and time-based `lag_millis` derived from source
  commit timestamps when available.
- An `observed` lag rollup derived from `last_source_commit_at_ms` in
  metadata status, so stalled sources remain visible even when no new poll
  result updates `lag_millis`.
- Aggregate per-phase counts plus lag/error rollups for projected
  replication-source statuses, including failure class, failure streak,
  source commit timestamp, and lag-millis maxima.
- The older `checkpoint` field, retained as a display/backcompat summary.

Metadata status/admin also surface reseed guidance: an aggregate
`projected_replication_source_statuses_reseed_recommended` count and
per-source `replication_source_action_hints` in admin snapshot output. An
explicit metadata-admin reseed path rotates one PostgreSQL source onto a
fresh derived slot and publication and requires exact cutover. On hosted
native storage, the request waits for the old scoped actor to retire and
fence its participating roots. The catalog records the replacement and
retains the old provider authority in the same update. The replacement
worker removes the superseded Antfly-managed resources under the provider
lock.

Hosted native sources that set `require_exact_cutover = true` capture the
exported snapshot in durable pages before applying it. Scoped snapshot
transactions advance the durable snapshot offset one committed page at a
time. The stream begins at the provider checkpoint after the final page.
Public progress retains the original snapshot cut in `prepared_checkpoint`.
The managed-source status reports durable acceptance in
`accepted_stream_checkpoint` and destination commit in `stream_checkpoint`.
Writable Iceberg publishes acceptance after its WAL admits the transaction.
The committed checkpoint advances after the catalog commit. Treat checkpoints
as opaque provider values. A new routed
source can use this path after a destination closes legacy CDC intake.

PostgreSQL progress tokens bind a slot position to the enrolled table
incarnation and publication filter. Publication recreation with the same
membership and filter preserves progress. Changing membership, column
projection, or the filter requires an explicit source reseed. Captures are
bounded at 32 MiB of decoded pgoutput payload and 65,536 messages per poll.
The receiver advances only through complete transactions. A transaction
that alone exceeds the capture budget reports a terminal source error.

Use `GET /db/v1/tables/{table}/sources/managed` to read the destination
contract, source configuration hash, and per-source progress. For a managed
configuration change, `POST` to the same route with the table ID,
`expected_sources_hash`, and the replacement `replication_sources` array.
On a table already using scoped CDC, append new definitions after the
existing definitions. The catalog preserves the existing ordinals and
checkpoints. Use the reseed operation to rotate an existing source's
PostgreSQL resources.

Capture is bounded to 4,096 pages and 256 MiB of retained page data per
export. An oversized capture reports backpressure and leaves the streaming
checkpoint unadvanced. Before a capture is sealed, recovery may need to
restart the provider export. Once sealed, recovery replays the retained
pages without reopening the original export.

## Testing

Real Postgres CDC E2E coverage exists in `e2e/antfly/test_cdc.py` for:

- Snapshot import.
- Logical-stream insert/update/delete.
- Restart/resume on the unified `standalone` entrypoint with persisted
  `prepared_checkpoint` and `stream_checkpoint`.
- Publication recreation during streaming.
- Terminal visibility for mid-stream logical slot loss.
- Metadata status aggregate for slot-loss failures.
- Metadata status aggregates for `exact_cutover` vs `non_exact_cutover`.
- Opt-in `require_exact_cutover` for Postgres replication sources, so an
  existing-slot fallback can fail terminally instead of silently degrading
  to `slot_resumed`.

## Open work

- Exported-snapshot / exact cutover only covers fresh-slot sync. Existing-slot
  / resume flows preserve the original prepared checkpoint and surface
  themselves as `slot_resumed`, but still rely on non-exact slot-based
  handoff plus normal upsert/delete idempotence. The operator escape hatch
  for that case is explicit reseeding onto a fresh slot/publication pair, not
  automatic mutation of an existing slot.
- Other foreign runtimes (beyond Postgres) still fall back to the non-exact
  cutover path.

## Provider-neutral lake transaction ingress

The complete row-transaction envelope lives in
`pkg/antfly-embedded/src/storage/source_transaction.zig`, independently of
Iceberg. The Iceberg row writer aliases that type and continues to own typed
schema validation. Its retry identity retains the existing source/epoch/batch
hash, so extracting the contract does not change durable queue identities.

PostgreSQL poll results expose complete committed transactions. All rows in
one transaction share an opaque source checkpoint. Native destinations admit
the transaction through their canonical write path. Writable Iceberg
destinations admit it through the lake ingress and resolve the catalog commit
before advancing the durable source checkpoint. On a distributed cluster, the
metadata leader uses the configured shared S3 or GCS artifact lane for that
ingress. Configure the same artifact store on metadata and serving nodes.
Each writable Iceberg table owns one PostgreSQL source cut and checkpoint. A retry uses the
same source epoch, transaction identity, and checkpoint. Unsupported mutation
messages, including inbound TRUNCATE, stop progress before the checkpoint.
Use Iceberg equality columns covered by PostgreSQL replica identity. Use
`REPLICA IDENTITY FULL` when the destination key includes other columns or the
table can emit unchanged TOAST values that Iceberg must reconstruct. Configure
replica identity before capturing the baseline.

An Iceberg bootstrap records its staged checkpoint under the source ordinal
and cutover authority before uploading pages. When a replacement cutover
retires that authority, the destination marks it retired before sweeping its
staging objects. The table maintenance worker revisits retired authorities
with a durable cursor to collect uploads that arrived after the initial sweep.

Each Antfly Iceberg row commit records the exact WAL interval in its catalog
snapshot. WAL garbage collection preserves groups inside the maintenance
retention window and honors the configured minimum count of committed groups.
Active changefeed pins and index readers can hold the collection floor back
further. An Iceberg changefeed advances its pin after acknowledgment and
can renew it while streaming. If a server stops after persisting an
acknowledgment, maintenance advances the pin from the durable cursor.
Managed vacuum preserves the snapshot lineage
and historical row images needed by retained groups.

A native destination can separately expose retained committed history through
the public changefeed API and eligible relational tables through pgoutput.
For a native source with a fenced scope, the hosted metadata worker verifies
the PostgreSQL provider identity and stages each complete source transaction as
a durable reservation and immutable plan. The worker recovers the original
plan after interruptions and acknowledges PostgreSQL through the committed
frontier. The distributed metadata owner automatically hands an existing
exact-cutover PostgreSQL stream over at its durable stream checkpoint when it
is the sole CDC writer for its native destination and uses passthrough writes
with optional document deletion. Handover preserves the snapshot checkpoint,
slot and publication. Legacy intake closes before the destination establishes
its fenced baseline. Roots with unresolved legacy transactions remain fenced
until the original transactions resolve. A failed handover attempt leaves
compatibility polling active when metadata still confirms legacy ownership.
The fenced actor reports retryable and terminal failures alongside its last
accepted and committed checkpoints. A terminal failure requires an explicit
reseed, which can retire either an original scoped writer or a handed-over
writer before rotating its PostgreSQL resources.

An interruption between a compatibility write and its source checkpoint can
replay that write. Use idempotent transforms on a compatibility stream.
Non-idempotent transforms require the fenced native admission path before
relying on crash recovery.
Writable Iceberg reports its ingress and catalog commit capability. External
read-only Iceberg attachments report committed snapshots as their change
authority. Index publication is a separate milestone across these contracts.
External Parquet can follow a producer-published manifest that names the
committed immutable file set. Listing a prefix gives no atomic multi-file
commit boundary. Parquet attachments have no row-changefeed capability.
The managed-source status reports the durable published generation and its
base snapshot alongside pending or failed index generations. Its
`destination_contract` reports transaction scope, commit authority, and the
outbound event and bootstrap capabilities available on that runtime.
`cdc_supported` reports whether the runtime can run an inbound connector
for that destination.

| Binding | Commit authority | Managed PostgreSQL | Outbound capability |
| --- | --- | --- | --- |
| Native local or replicated document table | Native transaction | Runtime with managed sources | Row history and bootstrap when the runtime exposes native history |
| Native local or replicated relational table | Native transaction | Runtime with managed sources | Row history and bootstrap when installed. Eligible tables can also serve pgoutput on a configured native data node |
| Antfly-written Iceberg table | Catalog snapshot covering one table's committed WAL | Standalone writer or distributed metadata owner with configured artifact storage | Row history and bootstrap when retained catalog WAL is available. Publication activation where installed |
| Read-only Iceberg attachment | External catalog snapshot | Unavailable | Publication activation where installed |
| Immutable Parquet manifest | Producer's committed file set | Unavailable | Publication activation where installed |
| Parquet prefix inventory | Producer's visible objects | Unavailable | Publication activation where installed |

Native artifact publication requires the runtime's artifact history and owner
ports. A native row bootstrap additionally requires snapshot paging support.
Object-backed tables without a qualified writable Iceberg binding advertise
their external snapshot capability when applicable. Their managed PostgreSQL
connector remains unavailable.

See [destination integration](https://github.com/antflydb/antfly/issues/1698)
and [committed history and changefeeds](https://github.com/antflydb/antfly/issues/1639).

Writable native Iceberg tables also accept complete provider-neutral CDC
transactions at `POST /db/v1/tables/{tableName}/lake/changes`. This push boundary
uses stable source epochs, batch IDs, key definitions, and predecessor
checkpoints. It durably owns a transaction in a segmented object-store WAL
before acknowledging it, then drains native Parquet and Iceberg delete/manifests
through either configured catalog authority. Catalog commitment and searchable
index publication are distinct visibility stages. This does not replace the
metadata-owned PostgreSQL snapshot/slot coordinator, provide automatic vendor
subscription setup, or make recent uncommitted rows queryable.

The exact envelope, recovery contracts, configuration and limitations are in
[Native transaction ingestion and searchable publication](../docs/plans/lake-ingestion-and-publication.md#native-transaction-ingestion-and-searchable-publication).
