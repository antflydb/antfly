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

Use `shared_domain_tables` on standalone when several complete sources can use exactly the same processing declaration. A group shares one input table, one entity table, one resolver and one graph index. The operator assigns each source to one tenant and one audience. Two sources share canonical entities only when group, tenant and audience all match. By default those sources must have equivalent visibility across the entire input. Startup checks their declared permissions and permission lifetime. The operator must still check the upstream grants.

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

Use fresh tables for a migration. Rebuild and verify each domain before switching discovery. If a source changes ownership or visibility, isolate the old data and rebuild affected projections before releasing them. Use the contribution mode below when readers of the same identity have different permissions. Colony continues to require the single-audience mode.

Unknown modes and missing or mismatched audience grants fail closed. Every installed resolver must have a matching entity binding. Native administration remains separately authorized. Embedding-cache domains are unrelated. Current permissions continue to apply to historical queries.

### Contribution access on shared entities

Set `KnowledgeDomain.ContributionACL` on every participating source before
deriving its tables and record namespace. This selects a separate table
pair and namespace for the shared group. A source can supply a different
permission set and lifetime from its peers. The operator supplies a
structured extraction field with `entities` and `relations` on the primary
record. Each entity needs a stable local ID, label and original text.
Configure the field on the preset, for example `facts` or `metadata.facts`.

Choose matching and display policy before deriving keys.

- Exact normalized keys are the default. Enable `KnowledgeDomain.Fuzzy`
  on the whole group for a default distance of one edit. Set `MaxEdits`
  to 1 through 4 to specify the maximum Levenshtein distance. Each
  insertion, deletion or substitution costs one. Both normalized ASCII
  slugs must contain 5 to 64 bytes and share a namespace and entity type.
  Other lengths use exact keys. A larger radius can merge distinct short
  names. Validate it against the actual vocabulary before rollout.
- For distances of two or more, the reader indexes only elected spellings
  in a trie and stops exploring a prefix when the remaining distance
  cannot match. The reader rejects the query if it exhausts its memory,
  deadline or traversal budget of 33,554,432 trie visits.
- Set `AuthorityID` to a nonzero deployment ID to require
  [upstream authorization](../reference/auth.md#upstream-authorization)
  at query time. Only a matching configured service can authorize these
  publications. A change to any of these settings selects a new table
  pair and namespace. Rebuild the projection and review its grants.
- To return canonical names and aliases, set `KnowledgePreset.Resolver`
  to `map[string]any{"promote": true}`. The private native resolver still
  assigns exact keys to each mention. The tenant reader derives the name
  and sorted aliases again from that reader's surviving contributions.
  Keep upstream extraction artifacts and shared native candidate lists
  private. The tenant reader builds its own candidates as described below.
- The reader considers exact keys in descending order of visible support,
  breaking ties by key. Only elected keys attract other spellings. If
  `Alice` wins over `Alyce`, the latter cannot bridge to `Alyne`.
  The smallest display string for the elected key is the promoted label.
  A withdrawal can change the winning key or label. Store evidence IDs
  for revocation. A relationship also needs its particular target mention
  to remain visible, even if another source supports the same entity.

### Reader-specific resolution

Set the following fields on every `KnowledgeDomain` in the same restricted
group **before** pinning. Changing them changes the namespace. Upgrade
readers before publishing version 6, rebuild from source and issue a fresh
grant. Existing versions 4 and 5 retain their original matching rules.

- Enable `Curated` for issuer-approved redirects. After `AddRecord`, call
  `projection.Redirect(fromEvidenceID, toEvidenceID)` with two returned
  IDs in the same namespace and entity type. The target supplies the
  canonical key. Staging rejects cycles, chains, conflicts and missing
  endpoints. A redirect applies only while both precise contributions are
  visible. A peer carrying the same spelling cannot replace either one.
- Set `SimilarityMilli` from 1 to 1000 to enable approximate matching.
  For example, 970 requires a score of at least 0.97. With the default
  `NameWeightMilli` of zero the score is cosine similarity over quantized
  vectors. At 200 the score is 80% cosine and 20% common slug prefix length
  divided by the longer slug length in bytes. A weight requires a threshold.
  Use an edit radius of zero and disable `Fuzzy` when semantic matches
  should be the only automatic merges.

The reader first intersects the grant with source, record, mention and
optional external decisions. It then elects spelling representatives.
Visible curated endpoints take precedence and do not enter the semantic
index. For each remaining elected spelling, the first visible evidence
ID in byte order supplies its vector. Four eight-bit random projection
bands hold up to 32 elected candidates each, partitioned by namespace
and type. The highest passing score wins. Ties favor earlier elections.
The index is discarded after the read. It can miss neighbors. Exact
retrieval scoring does not turn approximate entity resolution into an
exhaustive comparison.

### Custom matching scores

Version 7 accepts a bounded postfix expression in `KnowledgeDomain.ScoreProgram`.
Upgrade readers and the publisher together. Set a positive `SimilarityMilli`,
leave `NameWeightMilli` at zero, and use the same expression for every source
in the group. The publisher includes its digest in the domain namespace and
the expression in the immutable authority manifest. To change a formula,
rebuild the projection and switch the grant to a fresh generation. Older
publications retain their previous scoring rules.

For example, `cosine 800 mul prefix 200 mul add` gives 80% weight to
cosine and 20% to the normalized prefix. `support 500 ge cosine 0 choose`
uses cosine only when the less frequent name has at least half the visible
support of the other. A positive threshold keeps zero from matching.

- `cosine` uses the elected vectors. `prefix` divides the common byte
  prefix by the longer slug length. `length` and `support` divide the
  smaller value by the larger for slug bytes and visible mention counts.
- Integer tokens from `0` to `1000` represent thousandths. Separate tokens
  with a single ASCII space and omit leading zeros.
- `add`, `sub`, `mul`, `min`, `max` and `ge` consume two values in written
  order. `ge` yields one for greater than or equal and zero otherwise.
  `condition yes no choose` selects `yes` when the condition is positive.
  Each instruction clamps its output to the interval from −1 to 1.
- A program must leave one value and fit 256 bytes, 64 instructions and
  16 stack slots. Validation runs at both publication and read time.
  Programs have no loops, calls, I/O or access to raw documents. They
  score the same bounded set of candidates described above.

The reader charges one work unit per vector component and per executed
instruction. It stops with a program limit error above 268,435,456 units
and rechecks the same authority observations before release.
Revoking a contribution can split a group or elect a new spelling on the
next request without rebuilding a global entity index.

### Publishing a projection

Use the operator's publisher and a complete reviewed profile. Pin the
deployment offline with `domains.PinAll(profile)` and deploy the pinned
file. Compile those pins once per profile revision. The following example
shows one record in a complete snapshot. Use the same projection for
the other approved owners in this tenant, audience and collection.

```go
index, err := pins.CompileKnowledgeProjector(publisher, profile)
if err != nil { return err }
projection, err := index.Open(ctx, "contacts", "alpha", "red", "people")
if err != nil { return err }
ids, err := projection.AddRecord(ctx, source.ID, relativeKey, sourceRevision, 3, []sources.KnowledgeMention{
    {LocalID: "a", Readers: []string{"basic:alice"}, Embedding: personVector, Targets: []string{"b"}},
    {LocalID: "b", Readers: []string{"basic:alice"}, Embedding: orgVector},
})
if err != nil { return err }
```

Keep the returned IDs with the owner's revocation records. Their order
matches the input mentions. Derive each vector and outgoing relationship
from that mention alone. The issuer intersects the source permissions,
the primary record permissions and the explicit mention reader list.
An empty list releases nothing. Reader strings must identify the actual
credential principal, including the authentication scheme.

To narrow individual mentions on a live record, the trusted writer can
also supply a top-level `knowledge_permissions` object keyed by local ID.

```json
{"knowledge_permissions":{"a":{"readers":["basic:alice"]},"b":{"public":true}}}
```

Only the intersection with the other three checks is eligible. A missing
entry in this map denies the mention. Removing the whole map from a record
that originally required it also denies access. A record with no map when
first projected relies on the other three permission checks.

The projection verifies the owner, record revision, exact native key and
local relationship endpoints. It rejects redirected, suppressed and
unresolved mentions. It reads the display text from the primary record.
A canonical document can contain someone else's alias, so the projection
never reads it. Keep raw tables, catalog and curation operator-only.

Use the SDK to stage the complete snapshot and activate individual grants.
The example assumes a separately provisioned membership relation and
an enabled grant. See [contribution access](../reference/auth.md#contribution-access)
for the version and membership checks.

```go
scope := sdk.TenantIndexScope{
    TenantID: "alpha", AudienceID: "red", Collection: "people",
    Generation: 7, TableID: membershipTableID, Dimensions: len(personVector),
}
published, err := admin.StageTenantKnowledge(ctx, scope, projection)
if err != nil { return err }
_, err = published.Grant(ctx, "basic:alice", credentialRevision, grantVersion, time.Now().Add(time.Hour))
if err != nil { return err }

// On a revocation event, remove just this mention and its outgoing claims.
_, err = admin.RevokeTenantContributions(ctx, "alpha", "basic:alice", published.Publication(), ids[0])
if err != nil { return err }
```

`StageTenantKnowledge` selects version 7 for custom scores and version 6
for curation or built-in semantic scores. Otherwise it produces version 5
when `MaxEdits` or `AuthorityID` is nonzero and version 4 with both unset. Upgrade
every reader and the issuer first, then stage a new generation and switch each
credential grant. An existing version 3 publication lacks source bindings
and continues to require explicit withdrawals. Use the same Antfly
deployment for the source publisher and SDK administrator. The issuer
must be able to read both table IDs.

For each request, the reader intersects the grant with the current
catalog and primary record permissions using ReadIndex. It checks the
source ID, acquisition, publication, record revision and local mention.
Deleting a record, changing a revision, withdrawing a reader or retiring
a source removes that support on the next read. The earlier of the pinned
and live source deadlines applies to each source independently. The
issuer deadline applies to the whole grant.

For versions 4 and 5, the reader collects each observed primary version
and content digest once. Before releasing the result it verifies the
physical table identities and submits a single predicate-only transaction
covering those catalog entries, records and the credential grant. A
conflict, failed validation or unresolved visibility discards the result.
Missing records supply no evidence. This validation covers committed
Antfly state. External decisions, policy publication and network delivery
remain separate checks. A change after the final check can race delivery.

The [native tenant design](tenant-isolation.md#retrieval-and-indexes)
keeps these tables separate from ordinary application documents. The
document API cannot read a mixed-audience projection. Issuers may opt in
to [compressed visibility bitmaps](../reference/auth.md#contribution-access)
once all readers support them. The reader skips denied pages and applies
the bitmap to angular and text postings. Live permission checks still
apply to remaining contributions before entity resolution.

Use a fresh record revision for changed content and a fresh publication
for a new acquisition. A live permission restored on the same evidence
can make it visible again within the approved grant. For lasting removal,
call `RevokeTenantContributions` or run `published.Watch(ctx, principal, interval)`
in the issuer. Its `Reconcile` operation checks primary permission fields
in batches of 100 and intersects the result with the current grant.
It cannot restore a cleared bit. On a catalog error it attempts to clear
visibility and reports the error. Monitor errors and retry against the
current publication.

With `AuthorityID` configured, an upstream denial takes effect on the
next live check, including the check before releasing a pending result.
Without it, deliver an external revocation to the affected grants if the
source has yet to sync. Wait for the write to commit before confirming
withdrawal. Issuer-only reader lists still require explicit grant changes.
Use a full index write barrier before relying on the issuer's batch
queries. The server checks committed primary rows even if the issuer
worker is offline.

### Moving a projection between storage layouts

The default layout stores immutable manifests, directories and vector
blocks at `p1/<digest>` in the private grants table. An operator can stage
the same projection with `StagePartitionedTenantKnowledge` to put those
objects below the tenant's key prefix. This makes the objects eligible
for [range placement](tenant-placement-controller.md#moving-sql-relations-and-immutable-indexes).
The source catalog, live permissions and visibility pages keep their
original identities and locations.

For existing readers, call `MoveTenantIndex` once per grant with its
observed row version. The SDK verifies the visibility binding and copies
children in batches of at most 64 pages and 1 MiB of payload, with a
separate readback of each page. The manifest follows all child batches.
Only the conditional grant write changes the selected layout. On conflict,
read the latest decision. Never republish a cached allowlist to force
the move. A watcher may continue to remove contributions from the same
immutable snapshot after relocation. A new generation needs its own
approval. Retain the old layout while another grant or reader can use it.

### Large shared deployments

A standalone profile accepts up to 10,000 sources, 64 MiB each for the
profile and local catalog, and 8 MiB for the pin file. These are independent
limits. Use `PinAll` and reuse the compiled projector to avoid searching
the whole profile for each owner. A full shared sync checks the common
recipe once per table and checkpoints the local catalog in at most 16
batches. Each batch is marked unavailable before its records change.
An interrupted batch can be recovered by resyncing it. Individual syncs
and Microsoft 365 retain their per-source checkpoints.

Run `ANTFLY_SOURCES_KNOWLEDGE_SCALE=10000 python3 scripts/ci/check_source_native.py --no-build`
with a local native build to exercise repeated names and relationships
in one table pair. After three readiness probes, eight clients visit
every domain once and then again in reverse order, interleaving one
extra read of the busiest domain per visit on the second pass. The
test checks the domain namespace and the unique relationship identifier
on all 30,000 responses. It reports throughput and latency percentiles.
Run the [mounted SQL probe](../reference/auth.md#contribution-access)
separately to exercise per-reader access, withdrawal and ranking.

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

The [tenant placement profile](tenant-placement.md) can further limit the
number of locally admitted evidence rows and the bytes fetched for an
immutable publication. By default the 24 MiB publication limit and each
reader’s 32 KiB visibility limit are independent. When an operator sets
`evidence_bytes`, charge the manifest and visibility record to that limit
before reading the directory. Charge each directory and lazily loaded
vector block against the remaining budget.
Reject exhausted requests before releasing results. A larger physical
partition or dedicated group never changes eligibility or allows reuse of
a different reader's resolved entities.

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
GOEXPERIMENT=simd python3 scripts/ci/check_source_native.py --no-build --tenant-sdk
```

The `--tenant-sdk` option uses a disposable Go workspace to run the
standalone publisher and SDK against the same local server. It checks
the active evidence IDs after a primary permission change, an issuer
withdrawal and a record deletion. The mounted SQL suite separately
checks enforcement on authenticated queries. The VOPR tests replay all
six interleavings of the read and release steps with a revocation and
restoration of the original permission. Each schedule checks the edit-distance,
curated and semantic paths. A separate deterministic case generates 5,000
distinct 32-dimensional vectors and gives each one to two spellings.
It checks both false merges and the fraction of identical pairs recovered.
This synthetic case does not predict recall for real names and embeddings.

The native source suite puts four sources across three domains in a single pair of tables. It checks overlapping names and local IDs, provenance, a foreign relationship, promotion, cold restart, independent deletion and curation. The resolver tests check the concrete candidate range before top-k. VOPR interleaves another domain’s write with a lost promotion acknowledgement and retry, then substitutes the other resolution and checks that the sink receives no write. It replays each schedule exactly with a simulated store and sink.
