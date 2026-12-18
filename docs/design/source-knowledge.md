# Source knowledge discovery and native processing

This implements the initial deployment modes in [#1546](https://github.com/antflydb/antfly/issues/1546), alongside SearchStream v2. Acquired source records remain authoritative. Extraction, resolution, promotion, relationship ownership and curation remain native Antfly operations. Source synchronization acquires content; it never becomes an inference or graph execution engine.

## Declarations and ownership

A source may declare `knowledge` independently of its search streams:

```json
{
  "knowledge": {
    "version": 1,
    "mode": "instance_one_audience",
    "audience": "research",
    "entities": [{
      "name": "facts", "index": "facts_graph-PIN",
      "resolver": "facts", "table": "entities",
      "namespace": "source/SOURCE_UUID/facts/",
      "source_artifact": "facts_extraction-PIN",
      "resolution_artifact": "facts_resolution-PIN",
      "location_field": "provenance"
    }],
    "graphs": [{
      "name": "facts", "index": "facts_graph-PIN",
      "artifacts": ["facts_extraction-PIN"], "entities": ["facts"],
      "temporal": {"mapping": "native_intervals_v1", "history": "current_state"},
      "location_field": "provenance"
    }]
  }
}
```

Names and PIN values above are illustrative. The native declarations live in `processing.indexes`; knowledge bindings reference them rather than describe another producer language. Generic `artifacts` remain available for structured outputs without search or graph indexes. `schema_uri` and `location_field` are discovery mappings, not instructions to fetch an arbitrary schema or a claim that every output contains a location.

`BuildKnowledgeProcessing(KnowledgePreset)` builds an asset enrichment, graph source and resolver using their native schemas. Supply ordinary native `Producer`, graph `Source`, and `Resolver` configurations. The builder supports canonical fields, nested input paths and upstream artifacts; a nil producer copies structured fixture input. Production extractors must provide their native output schema, model/prompt and confidence policy. Structured outputs retain mention IDs, relation IDs, confidence meanings and applicable spans/locations from that producer. They are generated assertions, not original-source evidence.

The builder content-addresses extraction, resolver execution, resolution and index declarations. Discovery names and canonical key namespaces remain stable. Each resolver generation consumes an independent native local-copy input artifact; this isolates native table-wide label routing while sharing the expensive extraction output. A resolver-only migration therefore reuses extraction and reruns only the local copy, resolution and dependent graph branches. Multiple generations can coexist until consumers switch and old native resources are explicitly retired. Native curation remains authoritative for their shared entity namespace. Changing a model or extraction recipe versions affected native resources without changing acquired-content identity. Key namespaces remain stable across those versions. Omitted/null knowledge on a source PUT preserves existing declarations for older clients. To clear managed knowledge, submit an explicit versioned declaration with empty entities/graphs and remove graph declarations from the desired processing plan; shared native resources are retired separately. Existing conflicting shared indexes are never overwritten. Knowledge recipes created without `candidate_key_prefix` must migrate to a newly named scoped resolver/index generation; the extraction artifact and acquired content can be reused. Prepare referenced entity tables through native administration before installing a resolver, even with promotion disabled: candidate resolution still reads its target table.

Desired-plan validation checks resolver identity, namespace/template, source membership and graph provenance before DDL. Independently administered resources may be referenced with omitted processing; their complete installed resolver target set must still pass bounded observation and query-time checks. Every installed resolver must have a matching entity binding selected by the graph. Complete native runtime diagnostics also fence independently administered table-scoped consumers of its artifact set; unrelated consumers do not invalidate the graph query. Omission cannot hide an entity table from hosted authorization. Entity-only bindings also verify their active resolver target and namespace before advertising readiness, even without graph discovery. Readback, not declaration presence, decides whether a binding is usable.

## Security and deployment

Knowledge is disabled by default. Standalone operators can select one of three deployment modes outside the mutable profile.

### Single-audience instance

The original `instance_one_audience` mode requires an operator-enforced **one instance, one audience** boundary covering all participating source data, entity tables, graph outputs, curation, native API routes and cached projections. Every person able to reach those resources must belong to that audience. Equal source lists do not establish this boundary if row, attribute, table or curation permissions still differ.

Use this deployment assertion on a standalone service.

```sh
antfly-source serve --config PROFILE --state-dir STATE --public-url URL \
  --knowledge-audience research
```

The embedding Go API uses `ServiceOptions.KnowledgeAudience` or `Runner.KnowledgeAudience`. CLI `sync` and `processing` accept the same flag. This value is deliberately outside mutable source profiles and PUT bodies. Enabling it does not install authorization in the native server. The operator must isolate routing and configure native access accordingly. Do not enable it for mixed-audience deployments.

Colony reads `IMPORT_SOURCE_KNOWLEDGE_AUDIENCES` once at service creation: a JSON map from `ORGANIZATION_UUID/INSTANCE_UUID` to audience identity. An absent/invalid configuration disables knowledge. A source's audience must match its exact organization/instance entry. Hosted installation and queries require source-table administration and administration of referenced entity tables; access is rechecked after retrieval. Credentials remain runtime-owned. The dashboard displays discovery/status and offers bounded administrative inspection.

### Private source tables

Use `private_source_tables` to run multiple tenants or audiences on the same standalone native instance. Each input must be a complete source authorized for exactly one tenant and audience. Assign each copy a distinct source UUID. One operator controls the source service, native credentials, catalog, state, curation and all derived tables. Keep the input and entity tables outside the tenant SQL allowlist and deny direct tenant access to native APIs. Only release authorized evidence through the [tenant search interface](../reference/auth.md#searching-mixed-audience-evidence).

1. Review each acquisition, connection, permission set and endpoint. Use an independent input for each audience. Do not pass mixed raw records to a resolver.
2. Derive a private recipe and pair of table names for each source with the Go sources package. The example assumes an existing configured source with a structured `facts` field.

   ```go
   source := &profile.Sources[i]
   domain := sources.KnowledgeDomain{SourceID: source.ID, TenantID: "alpha", AudienceID: "red"}
   input, _, err := domain.Tables()
   if err != nil { return err }
   plan, knowledge, artifact, err := domain.BuildKnowledgeProcessing(
       sources.KnowledgePreset{Name: "facts", Field: "facts"},
   )
   if err != nil { return err }
   source.Table, source.Processing, source.Knowledge = input, &plan, &knowledge
   source.SearchVersion = 2
   source.Artifacts = []sources.ArtifactBinding{artifact}
   pinned, err := domain.Pin(profile)
   if err != nil { return err }
   domains = append(domains, pinned)
   ```

3. Store the resulting `sources.KnowledgeDomains` array as JSON in an operator-controlled file separate from the profile. Every source in this profile needs its own pin. Reissue the pin after reviewing changes to acquisition, permissions, endpoint, destination or processing. Never generate it automatically from a management request. Revoked connections stay disabled across restart. Reconnecting requires the approved acquisition identity.
4. Use `ServiceOptions.KnowledgeDomains`, `Runner.KnowledgeDomains`, or the `--knowledge-domains` flag for `serve`, `sync`, `processing` and `knowledge`. Omit `--knowledge-audience`. For catalog inspection, pass the approved `--config` alongside `--catalog`. A mismatched endpoint, source acquisition, recipe or table rejects inspection.

```sh
antfly-source serve --config PROFILE --state-dir STATE --public-url URL \
  --knowledge-domains /etc/antfly/knowledge-domains.json
```

The runner provisions an input table and an entity table per source. Source identity, canonical namespace, graph and resolver identities derive from the approved tenant, audience and source ID. Traversals require both source and domain provenance. Migrate into fresh tables, rebuild the projections, and verify the new evidence before switching discovery. Keep the previous instance isolated until its data can be retired. Colony continues to use the single-audience mode.

### Shared domain tables

Use `shared_domain_tables` on standalone when several complete sources can use exactly the same processing declaration. A group shares one input table, one entity table, one resolver and one graph index. The operator assigns each source to one tenant and one audience. Two sources share canonical entities only when group, tenant and audience all match. Those sources must have equivalent visibility across the entire input. Startup checks their declared permissions and permission lifetime. The operator must still check the upstream grants.

Use the private source setup above with this change before calling `domain.Tables()`. Give each source its own UUID. Use the same group and recipe for each member of the physical pair.

```go
domain := sources.KnowledgeDomain{
    SharedGroup: "contacts", SourceID: source.ID,
    TenantID: "alpha", AudienceID: "red",
}
namespace, err := domain.RecordNamespace()
if err != nil { return err }
source.Identity.Namespace = namespace
```

Pin every source after building its recipe and pass the resulting file via `--knowledge-domains`. An administrator must review the complete set of pins together. The issuer and the native writer are trusted. Keep the tables, indexes, resolver administration, catalog and data-plane token private to the operator. Anyone with unrestricted write access can choose record keys. Anyone with raw read access can inspect multiple domains. Give tenants access only through authorized evidence queries.

- The writer reserves `source://job/<source UUID>/records/k1/<digest>/<record hash>`. The digest covers group, tenant and audience. The record key supplies the binding even if extracted fields claim another owner.
- The native resolver expands `knowledge/v1/<recipe>/{domain}/` using that digest before rendering keys, matching exact keys, scanning prefixes or selecting ANN candidates. Reader version 34 is required for these recipes. Results, redirects, alternative candidates, review and replay must stay in the concrete namespace. Unbound render and resolve requests are disabled.
- A relationship needs two local, resolved mentions in the same domain. The graph writer derives source and domain provenance from the record key. Traversal requires an entity binding and concrete start keys, and applies both source and domain filters at each hop. Two sources can therefore share an entity while returning different evidence.
- Curation uses concrete keys. A merge, alias or distinct decision cannot cross domains. Use key suppression for shared recipes. Global text suppression could affect every audience. Promotion and recovery validate the recorded owner before writing to the entity table.

Use fresh tables for a migration. Rebuild and verify each domain before switching discovery. If a source changes ownership or visibility, isolate the old data and rebuild affected projections before releasing them. This mode assumes a uniform audience per source and does not retract individual contributions from a shared entity when upstream grants change. Use separate domains for different permissions. Colony continues to require the single-audience mode.

Unknown modes and missing or mismatched audience grants fail closed. Every installed resolver must have a matching entity binding. Native administration remains separately authorized. Embedding-cache domains are unrelated. Current permissions continue to apply to historical queries.

## Stable entities and client composition

Entity bindings expose the resolver, target table, source/resolution artifacts and a stable key namespace. Supported portable templates use normalized native mention label/text fields under that namespace. Candidate IDs, array positions and generated display names cannot define join identity. Native exact-key, prefix and ANN candidate search/scorers remain available. Portable entity bindings require native `candidate_key_prefix` to equal their namespace after any shared-domain expansion. Prefix scans include the full namespace and rendered label; ANN applies the namespace before top-k selection. Candidate records, redirects and final curated/adjudicated decisions must remain in that namespace and entity table. A literal prefix alone provides an identity boundary. Authorization still depends on the deployment and the caller’s grant. Ordinary native recipes with an empty prefix retain unrestricted matching. Scoped recipes persist a minimum-reader-version fence so older binaries cannot silently ignore their identity boundary. Native equal-score selection breaks ties by durable candidate table/key identity, independently of enumeration order. Changes to the candidate corpus or matching recipe can change decisions through native replay; clients preserve the returned canonical reference and redirect/revision evidence rather than reconstructing identity from a display name.

`EntityJoinKey` losslessly encodes an explicit deployment/local authority, table, namespace and canonical key. Use a stable native endpoint or a durable local deployment identity as authority; unrelated deployments with equal table/key strings remain distinct. It rejects keys outside the declared namespace. Equal-looking names from unrelated namespaces do not become the same entity. Clients can independently retrieve authorized graphs from different deployments and compose them locally, retaining each source's namespace, revision and evidence. Cross-namespace association is an explicit reversible client decision; it grants no additional hosted access.

`EntityResources` returns the resolver and entity table for shared recipes. For other recipes it also returns render/resolve, configured alias, suppression and review routes. `EntityCurationResources` resolves the native entity-namespace merge/unmerge/distinct/suppression authority for a canonical key. Use that shared authority for curation that must survive resolver migrations; resolver-local configured aliases remain specific to their execution recipe. It returns relative references, not authority or alias contents. Read current redirect/curation revisions through those APIs; use their existing merge, unmerge, distinct, suppression and revision-fenced mutation semantics. There is no second source-specific curation store. Local compositions must revalidate current access and remove revoked evidence; persisted local associations cannot preserve access to hosted evidence.

Resolvers and indexes are native table-scoped resources. A source's discovery namespace does not turn its resolver into a row-filtered execution engine. Within an enabled one-audience table, resolution/promotion may consume all native inputs selected by the declaration. Use separate native tables/instances when matching or promoted projections require stronger isolation. The bounded source graph query below filters relationship contributions by source before expansion.

## Relationships, evidence and time

Graph bindings must name exactly their installed artifact source set. Every source carries native graph mapping context for the parent's `source`, plus these edge metadata templates:

```json
{
  "source_id": "{{ _doc.value.source.id }}",
  "parent_revision": "{{ _doc.value.source.revision }}"
}
```

For resolver-backed relations, use native endpoint resolution without `_item.source`/`_item.target` string templates: those templates can stringify a local mention object instead of selecting its canonical identity. Explicit endpoint templates are for already identified document/external endpoints.

Native `owner_document`, artifact/member identity and stable per-item `edge_id` distinguish independently supported claims, even between identical endpoints. Every portable graph source must map a stable member edge ID; the builder defaults to `{{ _item.id }}` and inputs must provide that stable ID. The builder preserves supplied edge mappings and adds parent provenance; it does not derive IDs from incidental array order. Native deletion/empty-output retirement retracts the producing document's contribution without erasing other owners' claims. Artifact evidence can be inspected through existing native document/artifact APIs under current access.

`native_intervals_v1` names the existing four relationship metadata fields:

| Axis | Inclusive lower bound | Exclusive upper bound |
|---|---|---|
| Valid time | `valid_at` | `invalid_at` |
| Knowledge time | `created_at` | `expired_at` |

Use RFC3339 instants with explicit UTC/offsets and preserve available precision. Producers/ingestion must populate these values from their actual meanings. A provider modification time is not automatically event time or knowledge time. Missing/null valid bounds are open. `known_at` requires a non-null `created_at`; a missing upper bound is open. Invalid timestamps do not match native temporal predicates.

Corrections update native projections. To preserve independently queryable historical assertions, publish separately identified retained claims with their actual knowledge intervals and retract/supersede them explicitly. Updating a mutable edge alone does not preserve its prior value. Discovery therefore advertises `history: current_state`: temporal predicates filter retained current relationship metadata, and **do not promise complete historical replay**. Historical access cannot resurrect revoked evidence.

## Bounded query, readiness and lifecycle

`BuildKnowledgeQuery` emits ordinary native traversal. `QueryKnowledge` verifies installed graph/resolver compatibility and complete/queryable readiness around execution. It pins native configuration/readiness, checks source freshness and preserves opaque native response JSON, including exact numeric evidence. An incompatible generation or expired access fails instead of returning apparently current results. Standalone publications carry an opaque acquisition identity covering source selection, permissions, connection configuration and row-key namespace. Query admission compares it against a consistent live source/connection snapshot before and after native execution, and pins the catalog endpoint. Processing-only edits can republish discovery without extending access; selector, credential-reference or keying changes require a matching publication. Legacy publications without this witness fail closed until a successful run or verified processing-only discovery refresh.

The source companion/Colony route is:

```text
POST /sources/{id}/knowledge-query
{"graph":"facts","start":["alice"],"depth":1,"limit":20,
 "valid_at":"2022-01-01T00:00:00Z","known_at":"2023-01-01T00:00:00Z"}
```

The helper limits requests to 16 starts, 8 hops and 100 returned paths, with a 30-second deadline, native shared work limits and a 2 MiB response budget enforced while reading native transport responses. Every relationship is filtered on `/metadata/source_id` **before expansion**, not after paths/ranking/counts. Parallel claims remain distinct through `deduplicate_nodes: false`. The native authorized coordinator supports this evidence traversal across shards, reuses bounded adjacency reads across paths, and charges every expanded path against the shared work and retained-state budgets. Entity document hydration is disabled; fetch authorized entity/parent/artifact evidence separately. The `entity` binding derives table-qualified canonical starts from that graph's declared entity table and namespace. Shared domain tables require it and apply `/metadata/security_domain` at every hop. Other modes allow it to be omitted. Arbitrary native query overrides, arbitrary table qualifiers and unbounded graph patterns are not accepted by this helper. Existing native query APIs remain available to independently authorized advanced clients.

Native graph statistics and truncation stay intact. `source_knowledge` adds binding identity and operation consistency. Unmarked native results are `unretained`; live reads do not prove absence. `require_snapshot` rejects a live/unretained result. Source acquisition completion, graph readiness, access expiry and native curation progress remain distinct.

Status observation uses the shared eight-worker index observer, five-second deadline, per-request deduplication and 32 MiB aggregate metadata admission budget. It reports building/partial/failed/unsupported honestly. Prefix candidate scans enumerate bounded keys and hydrate candidate documents through the existing chunked bulk reader. They never infer storage format from application fields such as `version`, `schema_version` or `row`. Both legacy and relational documents retain their original values. Polling does not scan the corpus or fabricate per-artifact completion. Desired configuration and observed execution remain separate.

Backfill, resolver changes, graph projection, promotion and deletion reuse native durable replay and dependency invalidation. Source processing jobs accept declared extraction artifacts and retain their existing whole-table scope, bounded advancement, cancellation and table-admin requirement. Resolution artifacts are not falsely exposed as ordinary reprocessable assets. Reconfigure native resolver/curation state through native APIs to trigger re-resolution. Migrate recipes by creating new immutable resources, awaiting readiness and switching bindings; do not retire shared old indexes until their consumers are migrated. Provider resynchronization is unnecessary when acquired content remains valid.

## Local qualification

Against a disposable loopback native owner:

```sh
GOWORK=off go -C go/pkg/sources run ./examples/source-knowledge \
  --endpoint http://127.0.0.1:8080/db/v1 --catalog source-knowledge-catalog.json

GOWORK=off go -C go/pkg/sources run ./cmd/antfly-source knowledge \
  --catalog source-knowledge-catalog.json \
  --source 11111111-1111-4111-8111-111111111111 \
  --knowledge-audience fixture --graph facts --entity facts \
  --start source/11111111-1111-4111-8111-111111111111/facts/person/alice
```

The example copies explicitly synthetic structured facts, performs native resolution/graph publication, prints a bounded query and writes a portable catalog. It leaves its uniquely named table for inspection. It needs no Colony or model download.

`TestNativeSourceKnowledge`, included in `scripts/ci/check_source_native.py`, checks actual public native APIs for table/readiness validation, temporal filtering, source separation, parallel owner evidence, owner deletion and empty-output retraction. Shared Go tests cover declaration/version rejection, unstable keys, namespace collisions, alias boundaries, query limits, recipe mismatches, numeric evidence and unchanged acquisition identity. Colony adds deployment/tenant fencing and table-admin regressions; dashboard tests cover stale binding removal.

Extraction accuracy, promotion quality and model/hardware throughput still require deployed-data qualification. Deterministic fixtures and the microbenchmarks are not model-quality or full historical-replay evidence. `TestNativeSourceKnowledgePrivateDomains` checks two private audiences on one owner, overlapping labels, the wrong audience and independent deletion.

Run the shared domain tests from the repository root with the local toolchain.

```sh
(cd zig && zig build antfly embedded-resolver-replay-test db-index-race-vopr-test -Dstrip=true -j2 -fno-incremental)
GOEXPERIMENT=simd python3 scripts/ci/check_source_native.py --no-build
```

The native source suite puts four sources across three domains in a single pair of tables. It checks overlapping names and local IDs, provenance, a foreign relationship, promotion, cold restart, independent deletion and curation. The resolver tests check the concrete candidate range before top-k. VOPR interleaves another domain’s write with a lost promotion acknowledgement and retry, then substitutes the other resolution and checks that the sink receives no write. It replays each schedule exactly with a simulated store and sink.
