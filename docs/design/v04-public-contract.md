# v0.4 public API removals and upgrades

These decisions apply to the v0.4 server, Lite public JSON API where supported, and the SDKs generated from the release contract. With few consumers, v0.4 is a single migration point for the public APIs. Existing Antfly installations move their first-party writers to the new forms before the server upgrade. The supported direct upgrade starts with a released v0.3.x server. Deployments on v0.2 must upgrade to v0.3.x first.

## Stored formats and continuations

- Standby restores chunked seed artifacts v2 and topology-bound artifacts v4. Both were emitted by v0.3.x. Pruning counts supported generations for each slot and leaves retired v1 and v3 objects untouched.
- Lite upgrades from v0.3.x use a portable backup from the released writer. Restore into a new v0.4 file. Within the v0.4 file, redo records use the salted v2 header and checksum. [Lite upgrade procedure](../guides/lite.mdx#upgrading-lite)
- Serverless exact-search continuations require state format 2. The signed cursor envelope remains `antfly-exact-v1`. A caller with expired or retired state can start a fresh search.
- Retain Raft checkpoint and delta readers. A v0.3 host can skip catalog records during descriptor admission. It rewrites a replica's WAL only after opening that replica and validating its durable snapshot payload.
- Serverless upgrade support starts at v0.3.x. Those releases wrote document-facts root versions 10 through 14. Read all five formats and reject roots 3 through 9. Retention follows each retained manifest to protect shared pages across generations.
- Stable v0.3.x serverless writers emitted tightly sized v2 flat text segments and base document-fact records of 80, 136, 144, or 184 bytes. Reject v1 text segments, padded v2 segments, and 120-byte packed fact records.
- Read serverless coordination HEADs as decimal generation numbers, preserving coordination metadata and the whitespace fingerprint used by lease updates. Reject the pre-release JSON body. Distributed SQL reads retry limits from its admission object and rejects the pre-release inline field on mutable v2 records.
- Serverless manifests use wire version 25. Remove `--manifest-write-version` and `ANTFLY_SERVERLESS_MANIFEST_WRITE_VERSION` from deployments before upgrading.
- Serverless enrichment resumes from the per-stage `AFESCAN3` record written by v0.3.x. Its checkpoint includes the source head, cursor, and document offset in one compare-and-swap. Retire the independent enrichment offset and head accessors.
- Distributed SQL resumes the counting and shared tiling phases written by v0.3.x. Retire per-partition tiling. Require the recorded tenant when authorizing a query and its admission object when retrying a task. Cloudflare recovery can authenticate the plan while submission is still creating the query record.
- Native lake index catalogs require reader protocol 103 for serving publications, pending attempts, and construction checkpoints. A v0.3.x build can resume while its previous publication continues to serve.
- Distributed SQL requires an explicit expression version of 2 and an explicit key width of 32 bytes in paged WAL cuts. Page bounds remain hexadecimal SHA-256 digests.
- Indexed serverless WAL HEADs accept formats 2 through 8, including the smaller representation used when the inline tail would exceed the object size limit.
- Lake row-identity roots accept values formats 2 and 3. Composed-search continuations use v3 and preserve each source’s identity pin even while its total is unknown.
- Native range snapshots require a v3 descriptor with a routing cover and a generation ID for every range. An expired or retired snapshot requires a fresh query. Lake snapshot leases require an explicit envelope version of 2.
- Derived index replay uses the change journal (`CJ2`). Iceberg changefeed continuations use v3 for single-table and multi-table feeds. Retired continuations require resynchronization.
- Crash recovery reads `AFDROP2` table-drop intents and `AFRTRM3` replica-retirement intents. Older headers go to quarantine. Graph ownership restore resumes with `GRC4` within an artifact and a raw scan key between artifacts.
- External-source inventories use the v20 `AFXS` layout emitted by stable v0.3.x. Both row-identity versions (1 and 2) are valid in that layout.
- Prepared DAG participant votes use packet v2. The recovering owner applies the adjacency and membership delta saved at prepare time.
- Index-repair checkpoints accept formats 7 through 13. A v0.3.x server writes format 13 and can carry an older checkpoint through an upgrade without rewriting it.

## Standby

Use `antfly standby`, the `hot_standby` config section, `--hot-standby-*` standalone flags, and `ANTFLY_STANDBY_ADMIN_URL` and `ANTFLY_STANDBY_ADMIN_TOKEN`. Use the `/admin/v1/standby`, `/standby/v1` and `/internal/v1/standby/replication` routes. Go callers use the Standby names and canonical routes. The old HA interface was unsupported. Remove public route negotiation and duplicate metrics. Keep the internal replication fallback for mixed-version peers through v0.4. The deprecated Go operation constructors forward to canonical Standby paths through v0.4, as promised. Point alerts at `antfly_standby_*`. Colony has no existing customer deployments to migrate. The v0.4 operator supports both released v0.3.x servers and v0.4, including a direct server upgrade between them. It uses the standby admin token and canonical routes on both. Offline seed Jobs run the cluster image and use the identity flags accepted by that binary. v0.3.x requires the `--ha-` prefix for these five flags. v0.4 exposes `--cluster-id`, `--shard-id`, `--table-id`, `--timeline-id` and `--epoch`.

Preserve the data-directory migration from `ha/`, old file names, persisted schema readers, WAL replay and backup restoration. An existing deployment can adopt new command-line flags while reopening its original files. Qualify that path using the [released-server fixture procedure](../reference/v03-server-upgrade.md).

## Graph and hierarchy queries

Submit named operations under `graph_queries`. Read the matching named entry in `graph_results` and its typed result variant. Replace `graph_searches` and its `expand_strategy` hit-merging behavior. Callers that combined ordinary search hits with graph nodes must explicitly decide how to combine table-qualified identities. Cypher and the operation-keyed graph query language remain supported.

Omitting `hierarchy` and passing `hierarchy: {}` both return direct index hits. A chunk-backed index may return multiple passages from the same document. If the index retained the vector alone, the direct hit carries its chunk identity and score. Set `store_chunks` when the application also needs the chunk payload. Applications listing documents must ask for source grouping and supply a top-level field projection. For example, a document listing can use the following projection and grouping.

```json
{
  "limit": 10,
  "fields": ["title"],
  "hierarchy": {
    "group_by": {
      "level": "source",
      "matches": { "fields": ["text"], "limit": 3 }
    }
  }
}
```

This returns up to ten source documents and up to three passages per document in `hit.hierarchy.matches`. Replace `return_level`, `rollup`, `include` and `max_children_per_parent` with explicit grouping, `ancestors` for context, or `children` for traversal. Read grouped evidence from `matches` in place of `chunks`. Verify result identities and pagination against a source with several matching passages.

## Index definitions

Use typed `producer`, `chunker` and `scorer` objects on public create and update requests. Migrate examples and client builders that emitted `producer_json`, `chunker_json` or `scorer_json`. A legacy serialized value must be decoded into an object. Admission should identify the field to replace. Retain the ability to read stored recipes and reopen or restore existing indexes with their producer identities intact. A public field rename requires no re-embedding.

## Agents, inference and ranking

* Replace the generated AnswerAgentRequest, AnswerAgentSteps and AnswerAgentResult types with their RetrievalAgent counterparts. The endpoint is `/agents/retrieval`.
* Remove ignored inference configuration knobs. Use the top-level `log` configuration and the explicit budgets under `resources.inference.memory`. Remove `inference.pool_size`, `inference.max_queue_size`, `inference.backend_priority`, `inference.allow_downloads`, `inference.request_timeout`, `inference.max_memory_mb`, `inference.log`. Set an explicit backend per preload when needed. Download availability is a build setting.
* Send `documents` to `/ai/v1/rerank`. A text-only request can pass its original array of strings. For a search request set the final page size with `limit` and use `reranker.candidate_count` for the larger scoring window. Replace any previous `reranker.top_n` override with its effective value in the top-level limit.

## Standalone and operator resources

Run `antfly standalone`. Use `Standalone` in Colony manifests and `standaloneStorage` for standalone volumes. Colony has no deployed `Swarm` resources requiring conversion. Both supported server versions use `/antflydb/standby/` and explicit path overrides still take precedence. The operator can render the correct volume and workload names on the first reconcile.

## Retrieval steps and storage policies

An optional retrieval-agent step runs when its configuration object is present. Send `{}` for defaults and omit a disabled step. This applies to `classification`, `generation`, `followup` and `confidence`. Follow-up and confidence require generation.

A new embeddings index consumes `sources: [{"artifact":"dense_v1"}]`. Set `source_artifact_name` on the embedding enrichment when its producer reads chunks. The stored recipe reader retains both v0.3 root fields. Use the nested `ttl` object on new table schemas and graph indexes. Table schema patches carry existing TTLs forward and can clear a TTL with `{"ttl":null}`.

## Scheduled archives

Colony backup and restore resources require a named server connection with `backup.write` or `restore.read`. The optional `spec.apiTokenSecretRef` selects a bearer credential for the public Antfly HTTP API. The server owns access to the archive location.

## Query and inference contracts

Table queries use `QueryRequest` and return `QueryResponses` containing `QueryResult`.
SDK callers importing the corresponding `StatefulQuery*` types should switch to
the canonical names. The global query request still supports a composed source and
its continuation cursor.

Use `task_type` in inference embedding requests. Map `query` or `search_query` to
`RETRIEVAL_QUERY`, `document` or `search_document` to `RETRIEVAL_DOCUMENT`,
and the classification and clustering roles to `CLASSIFICATION` and `CLUSTERING`.
For new embedder configs put `query_input_type`, `document_input_type` and
`query_instruction` under `retrieval`. When migrating a Cohere configuration, preserve
each explicit query or document role under `retrieval`. Use the old `input_type`
only for roles without an override. For example, `input_type: classification` with
`document_input_type: search_document` becomes
`retrieval: {query_input_type: classification, document_input_type: search_document}`.
If the old configuration specified only `input_type`, use that value for both roles.
Reopening v0.3 recipes preserves their role settings and semantic producer
identity. The server continues to accept `sync_level: "full_text"` so clients can
use the same request across a v0.3.x upgrade.

Python query clients should pass `aggregations=` and read the buckets from
`result.aggregations`. In Go use `SyncLevelFullIndex` for the former
`SyncLevelEmbeddings` constant. In React use `useSearchHistory().upsertSearch`
for the former `saveSearch` method. For inference builds, replace `-Dantfly-root`
with `-Dshared-lib-root`. Run recall tests with `zig build antfly-recall-conformance`
in place of `zig build antfly-recall-test`.

Terminate server TLS at a trusted reverse proxy. A non-null server `tls` config
still stops startup. Configure logging with top-level `log`. Privacy scan
resumption checkpoints are internal to the worker.

Colony Cloud starts standby replication for the entire catalog on approved stable
v0.3.x and v0.4.x images, including an empty instance. The dashboard uses the
eligibility returned by Cloud. Send `node_config.data_storage` for volume capacity
and top-level `storage` for engine placement. Hosted rerank accepts `documents`
containing strings or arrays of content parts.

Bugeye runs migrations before submitting each platform service deployment through
the asynchronous deploy endpoint. The synchronous deploy-all endpoint has been
removed. The dashboard continues to report progress service by service.

Use `tables.replaceSchema` for full schema replacement in the TypeScript SDK.
Standalone and inference commands use `--process-memory-budget-mb`.

Colony object listings return `objects`, `prefixes` and `truncated`. Authenticated
invitation lists return `invitation_id`. Emailed links use the issued bearer token.
The metering scheduler uses `cloud_meter_resources`. The queue migration renames
outstanding `cloud_meter_node_hours` jobs before the new workers start.

## Internal RPC and worker formats

Retained SQL row pages use `application/vnd.antfly.sql-page.v2` (ARP2 with
NCB2 column blocks). Retained-read control replies use JSON. Algebraic
partials carry binary values in `value_base64`. Coordinators advertise both
encodings when talking to v0.3.x workers. Run
`scripts/ci/qualify-v03-server-upgrade.py --rpc-only` with the release and
candidate binaries to check both coordinator/worker combinations. Internal
group query and vector-worker requests advertise support for `resolved_indexes`
with `X-Antfly-Resolved-Indexes: 1`. Workers omit the field for the strict
v0.3.0 decoder. Public queries continue to report their resolved index names.

Inventory stream checkpoints resume from ASC5, including checkpoints with no
execution revision. Worker output coverage uses AMO2, which includes diarization
counters. The earlier ASC4 and AMO1 layouts predate the supported v0.3.x formats.

## Index observations and query errors

Full-text, embeddings, algebraic and graph index stats expose serving and convergence through
`status.milestones.queryable.reached` and `status.milestones.complete.reached`.
Read `readiness_state`, `pending_reasons`, `sources` and revision fields directly from
`status`. The same fields apply to shard observations. An index alias keeps its
`readiness` receipt, which records the evidence that admitted the swap. Colony and
the source SDK can read released v0.3.x observations during an upgrade.

Query dependency failures identify their cause with `code`. Use `message` for
display and `retryable` and `Retry-After` for retry decisions. A document artifact
publication conflict still carries its `error` discriminator on HTTP 409. In
TypeScript catch `QueryTemporarilyUnavailableError` and inspect `code` to
identify a temporarily unavailable storage read.

Use `SearchStream` and `SearchStreamBoundary` in source clients. Version 1
stream payloads continue to work. Colony proxy route discovery returns namespace
and pool name together in `PoolTargets`. Configure spooling with `SpoolDir`
and `MaxSpooledBytes`. Opening an old email-change link shows that email changes
are disabled and leaves the token unused.

## Graph and frontend SDK imports

Use the named graph queries and their result types in place of the retired
`TraverseResponse`, `PathFindRequest`, `PathFindResult`, `PathFindWeightMode`,
`Path` and `PathEdge` SDK models. The browser package exports `Inference`,
`WeightPrecision`, `InferenceProgress` and `InferenceRequest` for the former
`InferenceClient`, `Precision`, `Progress` and `Request` imports respectively.
Components callers use `getCitedResourceIds` in place of `getCitedDocumentIds`.

The decision API supports both `POST /ai/v1/decisions` and `POST /ai/v1/decide`.
Both paths use the same handler and contract.
