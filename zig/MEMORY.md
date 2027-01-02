# Native Antfly Memory

This is the long-term design for Antfly's first-party `/memory/v1` service.
The native implementation lives in `pkg/antfly-embedded/src/memory/`; HTTP,
MCP and embedded bindings adapt this policy rather than owning a second one.
There is no supported Rust extension or Go memory server backend.

Design provenance: [feature request #1211](https://github.com/antflydb/antfly/issues/1211).
This document preserves the evidence and intended acceptance criteria below.
Research claims are evidence for design choices, not measured product claims.

## Native contracts and storage ownership

`types.zig` is the wire-contract source. `schema.zig` derives both strict
constrained-producer schemas and request schemas with the same native defaults.
`scripts/generate_memory_openapi.py` emits the public API source; joined OpenAPI
and SDK artifacts must be regenerated when these contracts change.

A space maps to a catalog-authorized `memory_<space>` table. The table's catalog
identity owns its database/namespace binding and lifetime. Space names are
single path components, never arbitrary physical storage keys. Each mutation
uses a control-row version/digest predicate and atomically publishes revision
history, operation receipts, source fences and dependency work with its data.
The binding is checked at ingress. Renaming an underlying catalog table is not
an implicit memory-space rename; a mismatched binding fails explicitly.
Storage adapters must route through existing table transactions or the native
embedded DB; memory owns no additional storage engine or transaction manager.

Remote spaces require native catalog support. Their catalog resources carry an
immutable `native_service: memory` ownership binding, captured with both point
identity and batched query definitions. The shared catalog data-admission boundary
rejects ordinary HTTP, MCP, SQL, join and graph access to that storage, even for a
caller with table grants. Only memory's in-process service capability admits its
backing table. Public request bodies and headers cannot mint that capability.
Generic catalog mutation cannot rename, drop or remove service ownership; lifetime
operations belong to the service. Embedded raw access remains the database owner's
authority, rather than an authentication boundary between local principals.

Native provisioning uses a distinct body-bound administrative metadata call and
requires topology protocol 38; old metadata must reject it before private data is
published. Upgrade every public ingress and metadata peer before enabling spaces.
The private catalog protocol preserves ownership across restart and projections;
unsupported catalog providers fail closed instead of creating an ordinary table.

The embedded JSON envelope is `{action, id?, body?, idempotency_key?, principal?, branch?}`.
The database owner is its authority; local `principal` is attribution. Remote
transports derive principals and table grants from Antfly authentication.
No protocol accepts a caller-supplied authorization override. Arbitrary extra
row policies must be carried through all internal reads or rejected closed.

Evidence IDs identify immutable source versions; a source edit has a new evidence
ID. Assertion IDs identify immutable assertions, with lifecycle revisions stored
separately. Physical cleanup retires an assertion ID with a durable tombstone
before removing its payload, including when support was forgotten or expired.
Old receipts may acknowledge prior admission but cannot restore a retired ID;
remaining group and dependency indexes can never resolve to a different assertion.
Validity describes when an assertion holds in the world; recorded
revisions describe when Antfly learned or revised it. Unknown validity never
becomes an update order merely because a document was ingested later.

Provisional/settled stability, factual modality, provenance role and lifecycle
are independent. Identity corrections reconcile the affected canonical belief
groups in the same transaction as redirects. Raw subject/value IDs and explicit
human or producer dispositions remain immutable inputs to that projection; unmerge
rebuilds the separate groups without erasing explicit retractions or supersession.
Missing forgotten replacements never authorize revival. Subject and typed-object
reverse indexes bound the affected set; one atomic curation admits at most 256
assertions, rejecting a larger operation without changing identity or facts.
Ontology and reconciliation-policy transitions validate retained assertions and
rebuild their belief projection in the configuration transaction. Raw subject and
value reverse indexes exist independently of whether the current ontology types
a value, so enabling object typing does not lose old facts during later merges.
Predicate-only changes skip unchanged predicates during the scan. A semantic
transition admits up to 256 affected retained assertions per canonical group
and 4,096 in total, subject to the normal work budget. Larger or incompatible
changes reject atomically before publication or a vector build. Vector-only changes use bounded asynchronous backfill.
Belief projection dispatches the admitted reconciliation strategy on both ingestion
and rebuild: explicit mode preserves client decisions without automatic disputes;
deterministic mode applies its temporal/authority rules; model mode invokes the
qualified decider on eligible active canonical groups. Model rebuilds preserve
private owner partitions even when an administrator curates another owner's
identities. A failed decider rolls back the whole identity/configuration change.
Typed links connect evidence, decisions, rationale, rejected
alternatives, episodes and procedures. Alias/name matches never authorize a
canonical identity merge. Explicit distinct IDs must remain distinct. Merge
admission checks `distinct_from` constraints on every member of both affected
alias components against the proposed redirect graph, including distinctions
declared on noncanonical members. Explicit alias replacement can move an alias
without moving its old target; it cannot collapse a declared distinct pair.
A rejected merge changes neither redirects nor belief projections.
The original assertion fingerprint and asserted upper validity bound survive
policy-derived interval closure, so source replay cannot overwrite current
lifecycle and an authorized explicit restoration can recover original bounds.
Retraction, TTL expiry and forgetting never implicitly revive superseded guidance;
restoration requires an explicit correction or newly admitted assertion.
Correction dispositions retain the authenticated principal, recorded time and
validated evidence separately from the fact's own support. A team-visible
correction cannot cite private evidence. Forgotten or expired correction support
redacts its reason and provenance references from point reads, history, enumeration
and recall, and physical cleanup scrubs those payloads. The lifecycle decision
survives that redaction; losing justification never implicitly reactivates a fact.
Model decision explanations have separate versioned internal provenance artifacts.
They retain the producing principal/configuration, incoming evidence, exact premise
revisions and previously supplied explanation artifacts, without duplicating model
input text. Each assertion/history revision binds its assertion explanation and
explicit disposition explanation independently. Forgetting or expiry of an input
redacts affected explanations across point reads, history, enumeration and recall;
cleanup scrubs the stored text while preserving the supported fact and accepted
lifecycle decision. New inference receives only authorized, already redacted
incoming and candidate explanations. Rebuilds capture the incoming explanation's
previous immutable artifact before replacing its text, so repeated policy/identity
re-evaluation preserves transitive forgetting fences. This edge refers directly to
the previous artifact, not to an assertion history row rewritten in the same
transaction. Redacted incoming explanations contribute neither text nor an inherited
explanation edge to new inference. A manual correction replaces disposition
provenance without removing the original assertion explanation's fences. Lifecycle
edits inherit bindings; recomputation publishes a new artifact instead of rewriting
old history.
Entity cleanup retains a durable identity tombstone. A retired entity ID cannot
become an untyped raw ID or be reused for a different entity after its payload is
removed; typed identity dependencies remain fenced through cleanup and restart.

Mutations require per-principal idempotency keys and fingerprint the action,
resource ID and exact request body. A conflicting reuse fails. Authenticated,
authorized receipt replay precedes the current space input budget. The global
4-MiB request ceiling applies to every action; `max_input_bytes` additionally
bounds new observations, assertions, corrections, outcomes, entity curation,
staged vectors and recall input. Configuration, erasure, maintenance and
structural reads use the global ceiling, preserving recovery even when a space
has a one-byte ingestion budget. Durable managed
operations expose evidence acceptance independently of assertion readiness,
bounded attempts, errors, retry times and configuration generation. Publication
uses the same revision predicate after inference; a stale result cannot commit.
Managed embedder admission pins `revision: "current"` and an omitted
`dimensions` from the same metadata-only capability lookup. It does not load
weights or generate a probe embedding. The stored configuration contains the
resolved revision and dimension; retrying the original operation keeps those
values. To adopt a different model or width, submit a revision-fenced
configuration change. Explicit supported widths (including EmbeddingGemma's
Matryoshka truncation) are preserved. Unknown geometry and external embedders
require an explicit dimension (`MemoryEmbeddingDimensionsRequired`); proved
unsupported widths fail admission with `MemoryEmbeddingDimensionsUnsupported`.
Providers whose catalogs do not report geometry still accept an explicit width,
with result shape checked during execution.

Model calls use existing qualified Antfly producers and embedders, without
persisting consumer session credentials. Each enabled role is qualified
independently even when one model serves several roles.

Source snapshots are scoped to a native execution. Multi-stage generation receives
a service-owned inference boundary and completes it after **each** provider call,
after restoring embedded storage access. Before forwarding source text or derived
entities to the next stage, that boundary checks live authority, the original
memory control revision, and the entire admitted generation input closure,
including uncited context. Revocation, source drift or concurrent memory mutation
stops the pipeline before a subsequent provider can receive stale input.
Every generation, reconciliation and embedding completion uses the same native
fence: live destination authority, the original memory control revision, then the
ordinary resources in that invocation’s input closure. This also protects plaintext evidence,
assertions and explanation artifacts cached before a lease release: concurrent
forgetting or reconfiguration stops batch ingestion, reconciliation and reindexing
before another provider receives stale memory. The resource closure includes
uncited generation context, shared parents and candidate explanation dependencies. Captures include cached source
reads and rebuild visibility memoization within the invocation. Lease epochs force
inputs not checked since an intervening inference to be revalidated before reuse.
Before committing
inferred changes, it revalidates the complete transaction read set once.
Independent embedding inputs therefore require linear source reads across a batch;
earlier invocations do not inflate each later invocation’s boundary check.
Revoked access rolls back the attempt without spending the durable retry budget;
a changed source cancels
work admitted against that revision. Results never silently adopt a newer source.
These live checks accompany the memory control-row CAS; they do not create a
cross-table serializable transaction with ordinary source writers.

Structural enumeration reads batches of up to 128 rows within its 4096-row work
budget. Its cursor identifies the last consumed row, including filtered rows, so
stopping partway through a fetched batch cannot skip records on the next page.
Structural enumeration paginates the accessible set; ranked recall is budgeted
and reports omitted candidates, scan limits, revisions and actual retrieval
path. A truncated ranking is never a completeness claim. Context and authoritative
lifecycle filters apply before rendering citations. Private provenance cannot
be widened by a team-visible derived assertion. Forgetting erects durable
non-resurrection fences immediately in every source-backed view, including entity
lookup, identity resolution and enumeration; bounded physical cleanup is separate.

## Codex migration contracts (a2d59cfb01)

The implementation follows the [integration review on #1227](https://github.com/antflydb/antfly/pull/1227#issuecomment-6327590919)
and the [pinned Codex integration](https://github.com/antflydb/codex/blob/a2d59cfb01/ANTFLY_INTEGRATION.md).
The native service now owns the migration features below. Moving Codex's CLI,
writers and `knowledge.search` to these contracts remains a consumer cutover in
that repository; application thread storage and approval authority stay there.
There is one native policy implementation for server HTTP, dedicated
`/memory/v1/mcp`, and direct embedded calls.

| Integration behavior | Native contract |
| --- | --- |
| Concept identity screening and external judges | `entity_candidates`, `propose_entity`, `entity_proposals`, `entity_proposal`, `review_entity` |
| Claim-backed concept descriptions | `entity_view`; `POST /spaces/{space}/entities/{id}/view` |
| Repeated concepts in history turns | `observations.mentions`, independent of immutable entity identity |
| Ordered history and related threads | `episodes`, `episode`; `GET /spaces/{space}/episodes[/{id}]` |
| Typed concept links | `ontology_pack: software_team_v1`, external assertions, relationship proposals/verdicts |
| Graph retrieval / related concepts | `recall.graph`, indexed adjacency and personalized PageRank |

All paths in the table are under `/memory/v1`. Model-free defaults remain valid.
The optional `software_team_v1` pack types `is_a`, `part_of` and `alternative_to`
as concept-to-concept predicates. Assertions retain their existing kind,
`motivates` and `rejected_in_favor_of` fields, validity, scope and stability.
Pack changes participate in the same atomic ontology validation and belief
rebuild as explicit predicate changes. The pack's concept relationship typing
cannot be relaxed by an explicit predicate override.

### Derived descriptions and evidence dependencies

An entity view resolves explicit curation, traverses the raw-identity reverse
indexes for every alias component, and derives a deterministic description from
current authorized assertion statements. Settled and newer support comes first;
existing generated summary assertions are eligible grounded inputs. The view
returns exact entity/assertion resource revisions, selected evidence references,
a content fingerprint, configuration generation and completeness. It reads at
most 256 reverse-index entries, renders at most 32 statements and 8 KiB of text,
and never treats an omitted dependency as proof that the view is exhaustive.

The description is a read projection, not a separately persisted ungrounded
summary. Consequently ingestion, correction, unmerge, suppression, expiry,
source change and forgetting immediately regenerate the applicable view under
the requesting principal. No cache of old description text survives erasure.
`known_at` and `valid_at` select assertion revisions; current retention and
curation still fence disclosure. A fingerprint identifies the derived content;
it is not an independently revision-pinned historical resource. Dependencies
can be followed through the ordinary native `explain` contract. Clients wanting
a model-written description submit a grounded summary assertion or enable the
existing optional managed summary stage. No generator is required to read views.
Descriptions returned by graph recall use the full recall eligibility policy,
including predicate, scope, kind, lifecycle and provisional filters. Their
dependencies identify only assertions admitted under that same policy.

### Episodes and repeated mentions

Evidence carrying `thread_id` and `ordinal` is indexed by signed ordinal and
immutable evidence ID, with `turn_id`, author and event time preserved. Equal
ordinals have a deterministic ID order. Pagination binds the space revision,
principal and episode. A repeated mention has its own immutable `id`,
`entity_id`, evidence references and visibility. It does not rewrite the entity's
original immutable identity evidence. Entity admission also creates a grounded
initial mention. Managed mentions inherit every causal generation input, just
as managed assertions do; external mentions use the ordinary evidence gate.
Historical mention projection admits both the original entity and its current
canonical target against `known_at`, using the same identity admission as entity
views and graph seeds. A later merge cannot introduce a target first recorded
after the requested cutoff; the earlier turn remains readable without that ID.

An episode read filters each source and mention before returning text or entity
IDs. Losing any conjunctive mention input removes that mention; independent
surviving turns remain readable. Reads perform no whole-thread rebuild and do
not invoke a model. Audience indexes separate team turns from each owner's
private turns, with a global lane for administrators. Ordinary reads merge at
most 64 index candidates from each of their two lanes, evaluate at most 64 ordered
turns and 64 mention bindings per turn, and report incomplete member scans.
Foreign private membership never affects absence, ordering or cursors. Admission
and retirement maintain exact catalog membership counts atomically; repeated
admission of the same evidence does not increment them. Episode catalogs return
only entries with a proven accessible member. When expiry or source changes
exhaust a bounded preview before one is found, the list cursor retains both the
catalog position and unfinished member scan, so later members remain reachable.
Foreground
forgetting/expiry fences all views immediately; maintenance removes retired
payload and orphaned indexes, retaining ID tombstones. Temporary resource denial
is not authority for background global deletion.

### External judgments and candidate policy

Identity candidate pages contain immutable entity revisions and grounded views.
Whole-word names/aliases, compact spelling and character trigrams admit lexical candidates; repeated
words do not inflate scores, and English stopwords are excluded from token overlap.
Name overlap is normalized by the smaller unique vocabulary. ASCII compact-name
trigrams preserve spelling neighbors such as Antfly/AntflyDB; they require at
least two distinct grams on each side and 0.5 shorter-side overlap. That is a
retrieval heuristic, not an evaluated identity threshold. Description overlap
only breaks equal name scores; it cannot admit an unrelated name or outrank a
stronger name match. These are retrieval signals, never calibrated merge confidence.
Identity candidates require matching types, visibility/owner partitions and
version-number signatures, respect explicit and shared pinned distinctions,
and exclude existing canonical aliases. `kind: relationship` permits distinct/
versioned concepts and returns the allowed predicates for each subject/object
pair, including heterogeneous custom ontology domains. Incompatible overrides
of the software-team pack reject at configuration admission.

New spaces atomically index immutable names and aliases into audience-partitioned
`entity-candidate-term/` postings. Private postings are owner-specific; team
postings are shared. A request probes at most 129 term ranges and examines at
most 64 postings, then point-loads and revalidates current entities, canonical
identity, distinctions, evidence and visibility before rendering any view.
Unrelated entities add no primary-table scans. Common names still require
pagination proportional to their posting fanout, rather than the entire space.
The continuation binds the seed, candidate kind, principal, space revision,
term ordinal and posting position. A candidate can recur across term pages;
consumers deduplicate by canonical ID. Per-page ranking reports dropped matches
in `omitted`; this is bounded discovery, not a global top-k ranking.

An entity with more than 128 unique name/alias index terms uses one overflow
posting, avoiding uncontrolled write amplification while preserving discovery.
Queries always examine the overflow lane. A seed with that much vocabulary uses
a bounded audience-catalog fallback, without scanning other owners' private rows
or rejecting previously valid entities.
Old spaces retain a primary-row fallback for administrators while owner maintenance backfills 16 entities
per transaction; ordinary readers receive `MemoryCapabilityUnavailable` until
the audience index is ready. The existing leader/owner scheduler recognizes incomplete index
debt, resumes after restart, and marks readiness only after the primary pass.
Concurrent admissions already write postings under the same space CAS. Physical
entity retirement removes its postings atomically; foreground retention checks
hide forgotten or expired entities before cleanup. The response distinguishes
`retrieval: indexed_lexical`, `bounded_audience_fallback`, and the temporary
administrator-only `bounded_primary_fallback`.

Candidate `seed_view` and item `view` use exactly the default `entity_view`
rendering: 16 statements within the 8 KiB budget, the same dependencies,
fingerprint, revision and completeness. The explicit view endpoint permits up
to 32 statements. A benchmark must pin the candidate page's revision and view
fingerprints and submit those exact descriptions to the hosted judge. The
154-case replay validates policy against supplied verdicts; it does not measure
judge accuracy on projected descriptions. Codex must rerun the merge and relation
judge evaluation on these projections before switching production retrieval.

The [follow-up integration review](https://github.com/antflydb/antfly/pull/1227#issuecomment-6330615029)
adds opt-in semantic discovery to the lexical path. Configure
`semantic_discovery: {enabled: true, name_threshold: 0.80,
view_threshold: 0.85, neighbors: 32}` and a qualified native `models.embedder`.
This feature does not require assertion semantic recall or a generator. An
external-only embedder cannot materialize these projections. Model identities
and revisions are pinned through the existing managed inference runtime;
credentials remain server owned.

Each canonical entity has two derived projections: its name and explicit aliases,
and the exact rendered default `entity_view.description`. Each projection records
entity revision, model identity/revision, embedding generation, configuration
generation, view fingerprint, and exact dependency references. The default view
has the entity's audience: team descriptions exclude private assertions; private
descriptions exclude another owner's private assertions. Rendering as an admin
cannot widen the shared projection's audience.

Both projections use Antfly's existing native cosine vector indexes. Index
namespaces include generation/model and the team or private-owner partition,
so nearest-neighbor selection cannot spend its result budget on foreign private
vectors. Routed and embedded adapters use the same bounded native neighbor
request, with at most 64 neighbors per projection and no primary entity scan.
The union enters the existing type, visibility, owner, number, canonical-alias,
suppression and distinct-pin gates. Lexical match and description overlap retain
their existing meaning; `name_similarity` and `view_similarity` report separate
semantic scores, including below-threshold scores for indexed lexical hits.
Candidate items expose `semantic_discovered` separately from their name/view
similarity values: a lexical hit can have high similarity without belonging to
the bounded ANN window. Evaluators must use this discovery flag for ANN-only
admission rather than treating every scored lexical hit as an ANN result.
Each semantic score is cosine(query, candidate-document) divided by
cosine(query, seed-document). Document and query embeddings use their respective
managed roles. Nonpositive or nonfinite self scores fail readiness rather than
silently changing the threshold's meaning. Similarity never authorizes a merge.

The owner/leader's existing maintenance lane resumes an eight-entity generation
backfill and then drains durable dirty-entity work. Retention, dependency cleanup,
source polling and due-timer admission run in transactions separate from semantic
inference. Retention debt takes priority; a provider failure or timeout cannot
roll back a completed cleanup quantum. Inference runs through the
same lease suspension/resumption and causal input fences as other memory model
work. Publication fences the space control revision, live external dependencies
and execution grant. Projection batches persist unready progress and wait for
full index publication.
Only an acknowledged successful publication permits a second control-row CAS to
advertise readiness. Ambiguous commits and crashes between phases leave a durable
unready obligation; recovery repeats the publication barrier before acknowledgment.
Candidate reads never wait for derived publication while holding a Lite lease.
Assertion edits dirty their canonical
entity neighborhoods; curation dirties the affected identity components rather
than restarting a whole-space backfill. A configuration generation restarts the
resumable backfill. Candidate reads do not generate stored projections.

Projection eligibility and rendering both use the entity owner's audience,
including private support checks. An administrator's wider read access cannot
admit an owner-invisible entity into a projection batch or cause rendering to
abort healthy work. Immutable support owned privately by another principal is
outside that entity's current audience; it does not block eligible projections.
A retained entity whose external source is temporarily unavailable keeps a durable
blocked obligation and a retry deadline. Deferred jobs leave the runnable queue so
they cannot pin healthy work or cause the worker to spin and append receipts between
poll deadlines. A rotating cursor bounds each runnable quantum. Backfill readiness
remains false until blocked obligations are materialized or authoritatively retired.
Changed historical source pins do not block eligible current projections; a retry
deadline lets them reappear if the original source pin is restored.

Projection maintenance captures the earliest future validity boundary in its
actual assertion/support closure, including `valid_from`, `valid_to`,
supersession boundaries and evidence expiry. An ordered durable due index wakes
only the affected entity; processing a deadline admits dirty work in a retention
transaction, and a later inference quantum republishes the view. Redacted source
branches receive a bounded retry deadline so access restoration also refreshes
the projection. Timers survive restart, are replaced by point operations on
refresh, and are scrubbed with forgotten entities. No primary-table sweep is
needed to discover a time transition. An internal scheduler version makes older
projection generations resume a bounded backfill to install deadline coverage;
unchanged text reuses its existing embedding.

A durable per-entity manifest records the current serving projection keys and the
external resource identities and hashed internal assertion identities in the
evaluated support closure. Reverse dependency postings include redacted branches,
transitive parents and related assertions read before view admission. Every observed source
state transition, including access denial and restoration, enters the existing
durable dependency frontier; each quantum fans out to at most 64 affected entities
before admitting projection work. This also refreshes previously ready views that
have no timer. Source changes never require a primary entity scan. The scheduler
version backfill installs these manifests and postings on existing generations.

Internal assertion corrections, reconciliation updates and retirement use the same
bounded refresh frontier. Each projection links directly to every internal
assertion read during view evaluation, so a transitive change reaches its affected
entities without expanding every path through the assertion graph. New assertions
without derived consumers create no empty refresh obligations. Projection refresh
does not retract or mark dependent facts stale: it re-evaluates their current
support, and restores their descriptions if a premise becomes active again.
Scheduler version three installs these internal bindings through a resumable
backfill, reusing unchanged embeddings before acknowledging indexed readiness.
Bindings are retired with their entity or when discovery is disabled.

Scheduler version five splits query-role artifacts from names/view ANN documents.
The owner builds both document and query roles for the same exact text and
qualified model, outside writer leases and under the existing dependency and
publication fences. Names and the exact rendered view are submitted together in
a bounded, role-specific provider batch (two document texts, followed by two query texts).
The shared managed-embedder providers retain their own batch limits, revision
checks, role instructions and retry behavior. Each entity remains an independent
authorization/dependency and failure partition; a bad entity cannot pin the other
entities in the owner quantum. This reduces fresh memory-layer embedding
submissions from four to two per entity without coalescing unrelated source
grants; provider limits may split these batches further. The document role
is checkpointed before invoking the query role, so a timeout or upgrade never
forces a successful document embedding to be recomputed. Earlier projections remain unready during a resumable backfill;
valid document vectors and version-four inline query vectors are reused. New ANN documents
carry only their document-role vector; query-role vectors live in companion
`entity-semantic-query/` records with the same complete entity, model, generation,
view and dependency provenance. Candidate reads load only the seed’s companions.
Both records are included in dependency manifests, retire together, and are
validated against the live view independently of physical cleanup. Companion
records create no additional ANN index.
Ready candidate pages, including continuations, need no provider calls. They
still render and authorize live views and validate the projection provenance
before using either vector; no authorization decision is cached across requests.
Self-normalization continues to compare the query role against the document role.

Candidate discovery keeps a request-local rendering map shared by both ANN
projections and response assembly. A requested entity is rendered at most once
within that read operation. Lexical/ANN union assembly uses an ID set and typed
records, avoiding nested JSON decoding and serialize/parse round trips.
Projection provenance compares typed model, dependency, resource and evidence
values directly, including nested slices and optional fields. Validation allocates
no serialized metadata or reconstructed names text; a request-local validation
map checks each projection once across both discovery and output assembly.
Identity type, numeric name signatures, visibility and owner partitions, and
relationship type eligibility run before source-support traversal or rendering.
This cache is deliberately separate from inference
capture, maintenance, and final-publication rendering: those paths must replay
their actual dependency capture and live fences. Policy-row reads memoize decoded
assertions, evidence, entities, and projections within an operation, replaying
assertion dependency and expiry/validity tracking on every cache hit. Overlay
writes invalidate the affected decoded value; rollback clears all decoded values.

Candidate projection, entity, lexical posting hydration and related-assertion
reads use bounded batches of at most 64 exact document IDs. Routed hydration
uses the shared table read-index query path and its key-owner routing, deadlines,
cancellation and primary document hydration. Whole-source batches explicitly use
the private `lookup` mode, so internal control/support rows have the same
visibility and exact payloads as point lookup after reopen. Public query
admission rejects this control. Primary hydration performs a sorted multi-get
on the requested keys under the admitted primary read cut, preserving owner
ranges, expiry and deduplication. Ordinary bounded positive-ID queries also
probe only requested identities in the captured generation, preserving owner
ranges and page bounds instead of scanning the primary population. Speculative prefetch is capped at four batches per frontier
so wide support sets still reach policy work limits before loading excessive
data. Embedded hydration uses the same native exact-ID plan. Missing rows remain missing and grants/provenance are
checked by policy after hydration. These data-only snapshots never supply CAS
versions or replace final publication reads. Hydration memoizes record data
within the operation; policy authorization remains live. Envelope and routed source decoding validates JSON and borrows exact
value slices, preserving numeric lexemes without constructing a payload DOM or
serializing it a second time. Transport-owned buffers are copied before release.

The native ABI ANN qualification accepts `ANTFLY_MEMORY_QUALIFY_SCALE` (up to
10,000 entities) and `ANTFLY_MEMORY_QUALIFY_DIMS` (up to 1,536 dimensions) when
launching its test executable. Routine runs use 128 entities and two dimensions.
The fixture exercises real native vector indexes, routed encoding and primary
hydration with a deterministic provider; it measures bounded retrieval work and
payload cost separately from model quality.

Previous Debug retrieval qualification, before typed provenance comparisons:

| Seeds | Dimensions | Bounded ANN calls | Full entity scans | Retrieval time |
| ---: | ---: | ---: | ---: | ---: |
| 10,000 | 2 | 20,000 | 0 | 430,254 ms |
| 128 | 1,536 | 256 | 0 | 8,676 ms |

The transaction overlay retains its ordered commit list and a key-to-position
index, making exact reads, replacements and deletions expected constant time
instead of scanning every pending write. An ordered live-key tree also seeks
prefix ranges in O(log W + K), where W is pending writes and K is the bounded
matching window. Overlay scans merge replacements and tombstones into sorted,
limited pages; unrelated writes are never visited. Rollback reconstructs both
indexes from the checkpoint. Canonical identity components are built alongside the redirect
index and reused by member lookups; policy replacement, deletion, rollback and
final-publication snapshot reconstruction invalidate that derived membership.
These optimizations add no separate store or public wire contract.

Dirty maintenance retires serving projections for merged, suppressed and
currently ineligible entities. Native index deletion uses the same full-index
publication barrier as projection insertion, before readiness is acknowledged.
The manifest also retires obsolete generation paths by point operations; config
changes arm bounded legacy cleanup, and disabling discovery removes projections,
source bindings and timers. Unsuppress and unmerge create fresh projection work.

Candidate pages report `semantic_discovery: indexed`, `not_ready`, or
`not_indexed` alongside `retrieval`. Pending backfill/dirty work and a stale seed
fail readiness; lexical results remain available. Each bounded neighbor is also
checked against the current entity, model, generation, exact view fingerprint and
dependencies, so invalidation, source changes, forgetting and curation exclude
stale projections before physical cleanup. The existing bounded cleanup lane
removes obsolete projection payloads and their native vector entries. ANN runs
on the first candidate page. A scoped, revision-bound continuation carries the
bounded remainder of the lexical/ANN union, followed by the lexical frontier.
Even two disjoint 64-neighbor windows remain fully pageable at a 64-item limit;
page-size truncation never discards candidates. Continuations carry identities,
not trusted scores: subsequent pages recompute similarity and all policy and
provenance checks using current stored projections. The remainder is bounded to
192 pending identities, plus at most 128 ANN union identities carried through the
entire lexical continuation. Later lexical windows skip these ANN identities;
draining the pending union never loses their discovery provenance or emits them
again. Cursor size and identity lengths are checked, and duplicate identities
within each cursor set are rejected. Each continuation retains the existing
principal and space-revision binding. The `union/v2` cursor uses URL-safe base64
rather than hexadecimal JSON. Encoder and decoder share a budget derived from
192 pending identities, 128 ANN identities, the maximum escaped ID length and a
separately bounded 512-byte lexical frontier. Valid generated continuations fit
the admission budget even for maximum-length IDs containing JSON escapes. Invalid
or oversized payloads fail before unbounded allocation; older cursor versions
must restart their candidate iteration. One pass over N seeds performs at most 2N bounded neighbor calls,
independent of the requested page size; additional bounded point reads validate
policy and provenance without repeating ANN.

The proposed 0.90 view threshold misses knowledge-graph/KG with the qualified
EmbeddingGemma 2 model (normalized view similarities 0.851/0.865); the evaluated
default is 0.85, with names remaining 0.80. Thresholds remain configurable and
require qualification for other models. They are retrieval inputs, not identity policy or a claim
of model accuracy. The pinned Codex fixture must report lexical, ANN and union
recall, labelled non-synonym admission, average candidates per seed and the
pure-semantic description cases with a named, revision-pinned model. Deterministic
vectors qualify lifecycle and transport mechanics, not semantic accuracy.

Entity proposals use the engine's [shared curation queue (#1233)](https://github.com/antflydb/antfly/pull/1233),
including stable proposal IDs, irreversible terminal review outcomes, reversible
merge/unmerge/suppression and reject-with-distinction. Separate service bindings
pin input entity revisions, configuration and evidence without duplicating
free-text prompts into the engine queue. The [shared resolver authority](RESOLUTION.md)
uses bounded static/native component closure, physical namespace projection fences,
and durable reverse consumer indexes. Source metadata stores compact bindings;
execution/provisioning reads share immutable snapshots, while Lite coalesces a
namespace's consumers into one catalog publication with shared immutable policy
ownership. A semantic generation advertises readiness only after its initial
backfill/publication barrier. Incremental refresh debt does not revoke that
qualification: candidate serving independently validates each seed and neighbor
against its current rendered view, revision, model and dependencies. Unrelated
dirty entities cannot disable healthy semantic discovery, and stale projections
remain excluded before physical cleanup. Continuous curation preserves
replay progress and schedules a new pass after its tail instead of restarting it.

`curator` is a shared table permission, alongside read, write and admin. It
implies read and admitted curation, but does not imply arbitrary writes or admin.
It permits entity candidate discovery, entity proposal/list/get/review, relationship
proposal/get/review and merge/unmerge/suppress/unsuppress/distinct, subject to the
same visibility/owner policy. Configuration, ontology changes, source-wide
forgetting and embedding/generation publication still require admin. Ordinary
write does not imply curator. API-key upper-bound intersections preserve the
same permission lattice, including read intersected with curator yielding read.

HTTP and dedicated `/memory/v1/mcp` admission project that shared permission
through logical-to-physical catalog aliases. MCP discovery exposes the matching
curation tools. Durable operation receipts retain `required_grant: curator`;
replay and final publication revalidate it against the live credential, including
revocation after admission. A caller-supplied actor never grants permission.
Lite's database owner retains full rights through the same native policy and C
ABI; embedded request JSON cannot mint a narrower server permission or impersonate
a remote credential.
An external verdict carries `accept: true`, `false`, or `null` (defer),
an expected space revision, declared actor, evidence and optional qualified
model metadata. The authenticated principal remains the authoritative initiator;
a supplied actor is declared agent attribution. Accept applies the same native
curation and belief rebuild atomically; config/input changes fence stale review.
Proposal admission captures the exact default entity views: requested and canonical
identities, content fingerprints and dependency references. Entity and relationship
proposal requests accept optional `views: [{id, fingerprint}]` expectations from
candidate pages; supplied expectations must cover every endpoint exactly once.
Without expectations, the service captures the current views explicitly. Verdicts
may repeat those pins, but cannot replace the admitted snapshot. Both verdict
admission and final publication rederive the admitted views, using live time and
the state before the verdict's own changes. A validity boundary, source transition
or identity change requires an explicit entity-proposal refresh or a new
relationship proposal, even when the space revision did not change. Legacy attempts
without view bindings remain auditable but cannot apply a verdict until refreshed.
Pinned assertion revisions remain retention and explanation dependencies.

Verdict admission revalidates both the proposal's original evidence and any new
judge evidence against current source resources. Successful external mutations,
including externally judged verdicts, revalidate their captured source closure
after final live authorization and before the memory control CAS. This fence does
not depend on whether Antfly invoked a model. Retained changed captures may
remain available for audit, but cannot authorize a new identity judgment.
Terminal queue entries cannot be reopened by changing an idempotency token.
For an open queue item, an explicit `propose_entity` with changed evidence,
configuration, attribution or options replaces its review inputs at a new
attempt revision. The queue ID stays stable, and the space revision fence rejects
verdicts prepared against the earlier attempt. Identical submissions preserve
the current attempt. The shared resolver validates replacement options and
refuses to refresh terminal decisions.

`inputs.revision` identifies the input attempt; `inputs.operation` points to its
latest proposal/review snapshot. The ordinary native `explain` operation accepts
that operation resource and returns an immutable `entity_proposal` snapshot for
administrators, with links to earlier operations and exact input dependencies.
Refreshing or judging a proposal does not rewrite earlier snapshots. Bindings
written before operation pointers existed recover their operation from the
native entity audit index. Each attempt has independent retention: forgotten
inputs hide its snapshot immediately and maintenance scrubs it, while a later
attempt with independent live evidence remains reviewable. Retired old bindings
do not prevent a fresh attempt for an otherwise live, still-open entity pair.

Typed relationship candidates use `propose_relationship`,
`relationship_proposal`, and `review_relationship`, exposed at
`/relationship-proposals[/{id}[/verdict]]`. A proposal contains one immutable,
independently grounded typed assertion and does not participate in recall until
accepted. Only the owner or an administrator may inspect/review it. Accept
revalidates ontology and evidence and admits the assertion through ordinary
native policy in the verdict transaction. Reject leaves the claim unpublished;
defer leaves the proposal open. Additional judge-context evidence is conjunctive
causal provenance of an accepted assertion; losing it prevents disclosure even
if the original factual support survives. Accepted relationships persist the
exact judged view pins plus a deduplicated, immutable closure of their selected
support, including transitive assertion revisions, generated context, entity
references and source evidence. Both source evidence and assertion/entity
forgetting fence reads immediately; dependency postings drive physical cleanup.
Later support alternatives or mutable parent revisions cannot replace the
context that was actually judged. Private view inputs cannot publish a team
assertion. Every accept, reject and defer verdict also writes an immutable,
operation-bound judgment artifact with that same selected support closure and
rationale. The latest relationship verdict references its artifact, independently
of accepted-assertion retention. Entity verdict rationales share this gate.
Relationship artifacts include the proposed assertion's own evidence and frozen
transitive dependency closure, even when those inputs do not appear in either
entity view. Reject and defer have the same causal retention contract as accept.
Native reconciliation snapshots every support branch actually supplied in the
incoming claim and public prior records; an independent factual alternative
cannot replace forgotten inference context. Historical support references stay
bound to their captured assertion revisions. The snapshot also covers authorized
`supersedes`, `motivates`, `rejected_in_favor_of`, conflict and supersession
references, including explicit-disposition baselines and correction attribution
in model input records. Reference targets pin their revisions and support; their
relationship annotations are not recursively expanded. Snapshotting uses the
incoming claim before model edits and the immutable external relationship
candidate. Losing reference access invalidates that candidate's verdict admission;
reviewing a newly redacted projection requires a fresh proposal, because native
policy cannot prove that an earlier external judgment did not consume the lost
reference. Legacy rationale records lacking any required input class fail closed
under the private snapshot version.
Rationales are redacted immediately when their exact context becomes unavailable;
relationship verdict detail follows the same gate. Irreversible loss scrubs the
artifact and duplicate
proposal/curation text. Explicitly forgetting an accepted assertion also retires
its duplicate proposal payload and judgment rationale. Missing legacy relationship
judgment bindings fail closed.
Minimal decision state and authenticated operation metadata remain auditable.
Proposal dependency payloads filter inaccessible references while retaining the
opaque fingerprint used for native verdict admission; internal snapshots are
never rewritten by public projection. Rejection does not imply identity separation: typed relationship review rejects `pin_distinct`. Attribution and
review reasons are retained only while their own evidence permits disclosure.
None of these contracts accepts a hosted client, credential or prompt to execute.

### Graph recall and bounded output

`recall.graph` admits up to 32 explicit entity seeds, 4 hops, 512 nodes,
4096 undirected edges and 64 fixed PageRank iterations. Defaults use relation
weight 0.5, provisional weight 0.5 and restart probability 0.15. With explicit
seeds, recall bypasses the global assertion scan and follows raw-identity and
mention reverse indexes; it never needs a client to guess foreign table names.
Without explicit seeds, deterministic lexical/vector hits personalize the graph.
All structural/temporal filters, source authorization and retention checks run
before graph admission. Typed relationship assertions remain nodes with their
proof, while a discounted concept-to-concept edge permits one conceptual hop.
Thread nodes are terminal results, preventing unrelated conversation fan-out.

The adjacency walk examines at most 4096 bindings; per-concept assertion and
mention scans are separately bounded and report incompleteness. PageRank
redistributes dangling mass to the personalized seeds. Stable ordering resolves
ties. The result carries ranked assertions, up to eight grounded entity views,
up to eight ordered episode previews, and graph bounds/status. The same byte-based
conservative token upper bound covers the **entire** response, including views,
turn text, citations and diagnostics. Budget trimming removes episode previews,
then descriptions, then lower-ranked assertions and reports omissions. Explicit
seed recall has no scan cursor; an input cursor is rejected. Flat recall remains
available and retains its existing lexical/vector pagination contract.

### Shared engine fixes and qualification

- [#1241](https://github.com/antflydb/antfly/issues/1241): Lite connection
  maintenance executes bounded grouped-source controls under owner/writer
  admission, alternating with detached enrichment replay. Compatible view refreshes
  transfer the physical worker's lease identity, cursors and definition position;
  dropped/recreated namespaces do not inherit them. Legacy opened table
  objects start resident optional workers at their stable heap address. Waiting
  at `sync_level: enrichments` is not required to publish groups.
- [#1244](https://github.com/antflydb/antfly/issues/1244): the private owner ABI
  forwards the actual entity sink's curation capability. Missing capability
  callbacks fail closed. Distributed atomic curation no longer loses support
  while crossing the owner archive boundary. Main supplies private owner ABI 82;
  the Lite grouped control adds storage engine linkage v29. Rebuild native
  runtime units together.
- [#1245](https://github.com/antflydb/antfly/issues/1245): main accepts qualified
  start identities for Lite traverse/neighbors and preserves
  table identity through admission, visited sets and paths. Use
  `start_nodes.identities: [{key, table}]` on both backends. Bare keys continue
  to name the owning table; they are not a cross-table wildcard. Distributed
  incoming traversal still requires node deduplication and now reports that
  exact restriction before the generic direction fallback.

The pinned [Codex fixture corpus](pkg/antfly-embedded/src/memory/fixtures/codex-a2d59cfb01/README.md)
replays 154 labeled supersession, identity and typed-relation cases through native
policy. Labels are supplied as external verdicts; this tests admission/lifecycle
and does **not** reproduce or claim hosted/local model precision. Additional
native cases cover descriptions, graph rank/budgets, ordered episodes, repeated
mentions, correction and causal forgetting. Live Codex extraction/retrieval,
note-file changes, Codex fork/revert adapter integration and product cutover remain consumer qualification
work; no Antfly-only test claims to execute that separate application.

## Supersession review, lineage, changes and judge evaluation

These contracts are implemented in the shared native service. HTTP, the dedicated
`/memory/v1/mcp` catalog, and the Lite JSON C ABI use the same operations, grants,
control CAS, receipts, source checks and publication fences. They do not require
an entity extractor, decider or generator merely to store external judgments.

### Supersession discovery and outside verdicts

`POST /spaces/{space}/memories/{id}/supersession-candidates` accepts `limit`
(1–64), `mode` (`lexical`, `semantic`, `union_search`), separate lexical and
semantic thresholds, and an explicit bounded response-byte budget. It returns a
seed claim view and candidate views with separate lexical coverage and
self-normalized semantic similarity. Views omit vectors and carry a fingerprint,
assertion revision and configuration generation. Similarity is discovery data.

Discovery uses the existing assertion projections in Antfly's shared full-text
and vector indexes. Derived recall projection version 3 adds hashed raw-subject
terms. The canonical subject's alias family is pushed into the native query,
along with exact-or-global scope and wildcard environment/task filters. Each
lane retrieves at most `limit + 1` neighbors; lexical and ANN results are unioned
before the live policy gate. Candidates must share the canonical subject,
visibility and private-owner partition, overlap scope and half-open validity,
and retain accessible evidence. There is no assertion-table fallback advertised
as ANN. Pending projection work reports `retrieval: not_ready`; semantic discovery
separately reports `indexed`, `disabled` or `not_ready`.

Managed claim documents use the provider's **document** role. Candidate queries
and ordinary recall use its **query** role. Vector provenance records that role,
model identity/revision, embedding generation and statement fingerprint. Backfill
rebuilds legacy managed query-role claim vectors before advertising version-three
readiness; externally supplied vectors retain their explicit document contract.
Semantic similarity is `cosine(query, candidate_document) /
cosine(query, seed_document)`; a zero self-score cannot advertise semantic
readiness. Thresholds are configurable request parameters, not merge/replacement
policy or calibrated factual confidence.

`POST /supersession-proposals` freezes an incoming/previous pair using exact claim
revisions, rendered-view fingerprints and the configuration generation. Stored
proposals contain references, not duplicate claim text. The native open queue is
partitioned by branch and paged by key; getting a proposal reconstructs retained
historical inputs through current authorization. `POST
/supersession-proposals/{id}/verdict` takes `supersedes`, `contradicts`, `restates`,
`independent`, or null to defer. Curator grants admit discovery/review workflows;
actors remain attribution and never confer authority. Review rechecks pinned
views, native sources, the current curator grant and configuration at commit.

Supersession still requires the native replacement partition and applicability
rules. An insufficiently authoritative, hypothetical or provisional incoming
claim cannot displace a stronger factual claim. A bounded-validity replacement
cannot erase the broader remainder of an older claim. Contradiction records
bilateral explicit dispositions, with provenance retained through identity
rebuilds. Restatement records a typed relationship without collapsing claim IDs
or dropping independent citations. Independent closes the proposal without a
belief mutation. Null retains the proposal in the indexed open queue. Operation
receipts, decision targets and metadata-only feed events are published atomically.

### Forks and checkpoints

Enable `features.lineage` for branch-aware memory. The empty branch selects main;
`main` is reserved. Select another branch with `X-Antfly-Memory-Branch`, the MCP
`branch` argument, or the C ABI envelope's `branch`. Ordinary table/source access,
configuration and identity curation remain space-wide governance. A branch
selector is not a table grant, and branch-local requests cannot configure the
space, publish embeddings or perform space-wide identity/relationship curation.

`POST /forks`, `/checkpoints` and `/reverts` require space revision preconditions.
`GET /lineage` reports the selected head, parent/inherited revision and migration
readiness. Branches are private by default. Forking a team-visible branch does
not expose another owner's private source material. A named branch's owner or
an administrator controls its writes; all ordinary record/source gates still
apply independently.

A fork inherits the parent's **accepted record versions**, not its future writes.
Persistent ordered roots map evidence, assertion, entity and history membership
to native immutable version references. Roots also contain the canonical claim
partition index. Forks and checkpoints share a root in constant space; writes copy
logarithmic paths. Revert atomically selects a retained checkpoint root, restoring
belief dispositions and excluding later evidence, claims and history. A child
fork retains its own snapshot after the parent reverts. IDs remain immutable
across branches; branch-local corrections create distinct lifecycle revisions.
Global forgetting, expiry, source authorization and identity suppression stay
live and cannot be undone by restoring an old root.

The native transaction publishes root references with domain changes and receipts.
Content-addressed nodes hold hashed keys and record paths, not source text. Node
height and per-operation work are bounded. Transactional reference counts cover
child edges, branch heads, checkpoints, dataset versions and evaluation runs.
Unpublished paths and retired roots enter a bounded owner-maintenance queue;
reclamation rechecks zero references and waits a five-minute grace after the last
unlink. A stale earlier queue entry cannot shorten that grace. Retained checkpoints
remain explicit durable roots. Legacy adoption visits at most 128 rows from one
primary/history lane per quantum and rejects forks until all lanes are complete.
Once enabled, lineage cannot be disabled to bypass its visibility contract.

Pending extraction is bound to its originating branch. Reverting away an accepted
input cancels late publication; a fork does not acquire later results from its
parent's pending producer. Provider work remains outside writer leases and checks
the original control snapshot after reacquisition. Claim lexical/ANN projections are shared across branches; bounded hydration
resolves each hit through the selected root. Entity semantic names/views have
branch-qualified native index namespaces, dependency bindings, timers and readiness.
A durable fair owner queue backfills inherited entities after the constant-size
fork transaction. Backfill enumerates the branch's persistent entity index rather
than scanning other branches. Matching parent document/query vectors can be reused
only under identical text, model, generation, audience and fresh source fences;
new branch provenance is published independently. Revert invalidates that branch's
semantic readiness and schedules a bounded rebuild; it never serves its old view
projection as current. Window exhaustion is reported as truncation, rather than widening
visibility or scanning a branch's entire corpus. Enumeration and exact history
resolve branch membership before returning payloads. Forget cleanup also scrubs
copied entity histories while preserving the irreversible source fences.

### Durable space changes

`GET /changes` (or read-only `POST /changes`) accepts `cursor`, `limit` (1–256)
and `start: beginning|latest` (default latest). A page returns metadata-only events,
a resume cursor, the observed revision, `caught_up` and retention bounds. The cursor
survives writes, is bound to the catalog identity, space incarnation, branch,
authenticated principal and audience, and expires independently of physical
cleanup. A missed retention horizon returns `MemoryCursorStale`; consumers must
refresh their cached context before resuming. `change_retention_ms` defaults to
seven days and is bounded to ninety days. A monotonic cutoff prevents an increased
retention setting from resurrecting previously expired events.

Assertion lifecycle changes, observed evidence, entity changes, proposal opening,
deferral/decision, configuration, lineage and evaluation progress are committed
with their domain transaction. Final staged values coalesce intermediate planner
writes. Events include their originating branch, so consumers can fetch the corresponding
record view. Private branch heads further restrict the indexed audience, independently
of a record's team visibility. Each target is checked against its current branch
root and source grants. Events carry IDs/revisions, never claim text, judge explanations or source
payloads. Pins/unpins and retained outcome-signal changes also publish targetless
context invalidations. Team pins reach the branch's readers; private pins and
outcomes keep the private owner's audience. Cleanup and signal backfill retain
the originating branch. Legacy outcomes without branch metadata conservatively
invalidate the owner's context through the trunk. Separate team/private and
curator audience indexes bound page work.
Current source grants and retention are rechecked on every target. An unavailable
or forgotten target becomes a generic `context_invalidated` event with no target
ID. An event is not a read lease. Agents, UIs or approval routers may poll this feed;
the service does not send Slack messages or create an additional event broker.

### Stored evaluation datasets and runs

External judge metadata belongs on the run creation request: for example,
`{"mode":"external","judge":{"provider":"codex","model":"your-judge","revision":"your-pinned-version"},...}`.
External providers do not require an Antfly model runtime. Each verdict batch's
`model` must exactly match the run's frozen `judge`; changing it mid-run would mix
evaluation cohorts. If the run has no judge, omit verdict `model` and use `actor`
for attribution. `scripts/bench/memory_judges.py --external-judge metadata.json`
prepares this workflow; `--judge` selects managed execution instead.

`POST /evaluation-datasets` atomically upserts/removes at most 128 labelled cases
against an expected space revision. Every revision has an immutable root over
individual native case rows, so changing a label copies logarithmic paths rather
than rewriting a dataset blob. Cases cover identity, proposed typed relationships,
four-way supersession, and retrieval with relevant-ID sets. Native production
inputs carry evidence fences; independently uploaded fixtures remain private by
default. Intake screening applies to fixtures and judge predictions too.

`POST /evaluations` pins a dataset revision, native configuration fingerprint,
model identity/revision, prompt revision and evaluation profile. Managed judges
use the existing admitted Antfly producer/provider path with storage leases
released around inference. `external` runs expose bounded `/evaluations/{id}/tasks`
pages and accept attributed `/verdicts` batches. Gold labels and relevant-ID sets
never enter judge requests. Dataset/label administration and starting runs require
admin; task consumption and external verdicts use curator admission plus dataset
visibility. The native owner records unavailable inputs and resumes managed work
one case per quantum, with ordinary retry and final-publication grant checks.
A case is bounded to one MiB of encoded native data. Persistent reference metadata
carries byte costs, so case/task hydration stays within a one-MiB page budget before
issuing grouped native reads. Completion checks use tiny atomic decision markers,
not entire saved explanations. Administrative `/evaluations/{id}/results` pages
include frozen gold inputs and predictions, default/cap at eight entries, and
reserve a smaller input budget before fetching bounded explanations. The complete
wire response remains bounded to four MiB. Reference nonces use the private input
HMAC key when available so public root digests do not expose a small dictionary
of gold-dependent record sizes.

`policy` runs exercise native entity candidates, supersession candidates or recall.
Cases may provide a separate typed `policy` input while retaining the same frozen
judge input and gold labels. Discovery-threshold overrides can be evaluated without
activating them; alternate judge models likewise do not replace the production
judge. Native-policy runs pin the corpus's knowledge revision and cancel if the
corpus/configuration changes. Managed/external judge runs evaluate their frozen
inputs with live evidence/erasure gates. Configuration changes never silently
switch a pending run to a new policy.

Reports include per-task precision, recall, F1, coverage, accuracy, unavailable
inputs, invalid outputs and abstentions. Invalid structured or credential-bearing
managed judge output is recorded as an invalid abstention instead of repeatedly
calling a failing judge or fabricating a verdict. External consumers can explicitly
report an invalid output; their verdict contract has no native candidate-admission
field. Per-case results preserve attribution and expose these distinctions. As with
all writes, current source checks follow the final authorization check. A private
view that depended on administrative access upgrades the durable receipt's required
grant and rechecks that grant; a cached admin bit is never sufficient after revocation.
Metrics with a zero denominator are null. Retrieval scores unique
ranked IDs against the labelled relevant set. Candidate admission has separate
statistics: returning an identity or supersession candidate is not a judge verdict.
The legacy Codex supersession corpus uses `expected_supersedes` to preserve its
binary replacement annotation; its negative examples are **not** relabelled as
independent claims. Reports count those binary cases explicitly. Forgetting hides
frozen inputs immediately and bounded cleanup removes duplicated fixture payloads,
gold labels and retained judge explanations; a scrubbed task can still count as
unavailable without restoring its input.

`scripts/bench/memory_judges.py --prepare-only --output <file>` exports the pinned
Codex corpus reproducibly. Against a server it uploads a dataset and starts an
external run, or a managed run when given a revision-qualified `--judge` file.
Its manifest records fixture digests. There are 94 identity cases, 141 proposed
predicate checks derived from 47 relation annotations, and 13 binary supersession
cases. The service also accepts consumer-specific retrieval sets. Fixture replay
checks policy/metric mechanics; measured model accuracy requires actual predictions.
No gold replay is reported as a model-quality result.

### Lite maintenance and model admission

Lite callers explicitly advance memory work with the memory `advance` action
and an empty operation ID, using bounded requests until the relevant operation
or retrieval generation is ready. `antfly_db_run_until_idle` drains database
index/enrichment workers; it does not run space-level memory policy or model
inference. After advancing memory, drain the database workers before testing
indexed retrieval readiness. Reads do not implicitly run model work.

Space creation/configuration accepts `revision: "current"` for managed models.
Admission resolves the model capability digest and persists that immutable
revision before committing the configuration. Receipt retries retain the pinned
revision; adopting a newer model requires a new, revision-fenced configuration
request. Execution continues to reject model drift. External embeddings require
an explicit caller-owned revision. For explicit discovery, the inference gateway
supports scoped `GET /ai/v1/models?model=<id>&task=embed` (or `task=generate`),
which returns `model_revision` without loading model weights.

Evidence requires an `id`. When `source_id` is omitted, it defaults to that ID;
when `source_version` is omitted, it is a deterministic digest of the screened
evidence. Set both explicitly to group immutable evidence versions under a
shared logical source. Resource-backed evidence retains its resolved resource
identity and storage revision defaults.

### Native workflow qualification

The native policy suite covers 272 tests, including all four outside supersession
verdicts and deferral, fork/checkpoint/revert isolation, forgotten-source fences,
branch projection reuse, private feed audiences, labelled evaluation scoring,
invalid judge output, live administrative revocation and credential screening.
The persistent-index qualification uses 10,000 entries: a cold single-record
update and a 16-entry seek each stay below 128 native reads/writes. Native indexed
recall over 10,002 assertions issues one search, hydrates one candidate and performs
zero primary scans. The ANN fixture uses 128 seeds and 256 bounded neighbor calls
with zero primary scans. These are bounded-work checks, not model-quality or
production-latency claims. The fixture exporter produces 248 reproducible labelled
judge tasks; a new judge's precision/recall still requires its actual predictions.

### Intake credential screening

An evidence reference's optional `span` uses half-open UTF-8 byte offsets into
`evidence.text`. Both `start` (inclusive) and `end` (exclusive) must fall on
code point boundaries. In `Zoë: the café pilot is live.`, `{"start":6,"end":29}`
cites `the café pilot is live`. Character indices may select a different valid
substring without triggering `InvalidMemorySpan`.

`intake_screening` is versioned native configuration. Its default `reject` mode
refuses recognizable credentials before writing evidence, claims or a receipt.
`redact` replaces detected content with `[REDACTED]`. Identifier/key changes are
refused rather than silently renaming an entity or source. Counts and detector
categories appear in operation status; matches and credential-bearing snippets
do not appear in errors or reports. External vectors are refused if their source
statement was redacted. Imported evidence spans are refused when redaction changed
the referenced text, so an old offset cannot silently cite a different substring.
Managed extraction sees the sanitized source and produces offsets against it.
Redacted evidence records the detector counts, whether its text changed, and the
SHA-256 digest of its stored text. The native resource revision and digest still
identify the original pinned source used for authorization and invalidation.
External explanation payloads separately report their returned-text digest and
whether screening changed that text.

The bounded deterministic scanner covers known provider-token prefixes, private
keys, credential assignments, sensitive JSON fields, HTTP credentials and URL
userinfo/credential query parameters. URL detection shares Antfly's native
credential-safety implementation. Administrators can add bounded prefix rules
and exact SHA-256 exception fingerprints. Native materialized source JSON and
managed output pass through the same boundary; no model call or second credential
store is used for screening. Explain redacts external payloads before rendering.
The private control row holds a securely generated HMAC key for raw-input receipt
fingerprints in redaction mode; inspection and schemas never disclose it. This
preserves exact replay without persisting an unkeyed hash of credential-bearing
input. Legacy hash-version receipts remain replayable under their original format.

Pattern screening cannot identify every arbitrary secret. It complements source
connectors and client redaction; it does not retroactively rewrite legacy evidence
or turn a shared database into a secret store. Provider configuration still uses
server-owned keystore/environment references. Pattern maintenance follows primary
provider documentation such as [GitHub's supported secret patterns](https://docs.github.com/en/code-security/reference/secret-security/supported-secret-scanning-patterns),
[AWS access-key guidance](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_credentials_access-keys.html),
and [Slack token types](https://docs.slack.dev/authentication/tokens/).

## Session brief, consolidation review and outcome utility

These follow the layer model in Anthropic's [components of agent memory](https://www.anthropic.com/research/components-of-agent-memory) (issue #1565): evidence is the transcript layer, assertions are notes, entity views are linked representations, and the brief is the small injected-context layer. Consolidation, which the article calls dreaming, maintains the layers offline.

- **Brief.** `brief` (`GET|POST /memory/v1/spaces/{space}/brief`) is a read that returns at most 64 compact items (id, statement, kind, subject, predicate, scope, stability, valid_from, pinned, score, utility) and the eight most-referenced canonical subjects. The whole rendered response fits `token_budget` (default 1024, at most `max_recall_tokens`). It uses the bounded current-memory scan: pinned ids first, then at most 4,096 primary assertion rows, through `recallHit`, so authorization, `known_at`, time, retention, evidence visibility and canonical subjects match recall. Only `active` claims enter, unless pinned. Provisional claims are excluded unless `include_provisional` is set. Restated claims collapse as in recall. The score is a fixed kind weight (constraint and preference 3, procedural and lesson 2.5, decision 2, summary 1.5, semantic and rationale 1, otherwise 0.5), plus 1 if settled, plus 0.25 if observed, minus 1 if hypothesized, plus twice the utility, plus 100 if pinned. Ties break on id.
- **Pins.** `pin` (`POST .../pins`) writes or removes `brief-pin/<sha256(branch,id)>`. Pins are branch-local raw rows and are not inherited by forks; a space holds at most 256. A pin of a team-visible assertion requires curator access, and a pin of a private assertion requires the owner. Reads recheck the pinned assertion. Pin reasons pass through the configured credential screening policy. Unpinning remains available after evidence expires; maintenance removes pins after forgetting, expiry, or removal of the assertion.
- **Outcome utility.** `outcome` writes two reverse bindings per used memory: an administrator lane, `outcome-use/<sha256(branch)>/<sha256(memory)>/<sha256(outcome)>`, and an owner lane, `outcome-owner-use/<sha256(branch)>/<sha256(owner)>/<sha256(memory)>/<sha256(outcome)>`. Utility reads at most 64 bindings per memory within the selected branch and authorized audience. Ordinary callers scan only their owner lane, so another owner’s private feedback cannot consume their read cap; administrators use the all-owner lane. It rechecks retention of every outcome input before counting it and excludes outcomes recorded after `known_at`. It counts only outcomes the caller owns, or outcomes an administrator is currently authorized to read. Utility hydrates compact `outcome-signal/<sha256(outcome)>` metadata, never task/detail payloads; shared signals and retention decisions are decoded once per request. A request admits at most 4 MiB of signal JSON, 4,096 reverse bindings and 4,096 outcome input references. Budget exhaustion or missing legacy metadata sets `utility.complete=false`. Explicit entity-seeded graph recall applies utility after graph propagation and reorders assertion results without changing graph topology. The score is `(s - f) / (s + f + 2)`. Recall applies it only when `utility_weight` is in (0, 1]; the field is omitted from encodings at 0, so pinned evaluation inputs keep their bytes. Maintenance checks outcome retention while visiting each reverse binding, so retiring an outcome input cannot strand bindings that sort before the outcome row. A branch prefix keeps outcomes in unrelated branches out of the bounded scan. A dedicated maintenance migration backfills both reverse indexes and compact signals for existing outcomes, in pages of at most 16 outcomes and 1,024 input bindings, including outcomes that predate reverse bindings. Each migration page shares its retention turn with ordinary cleanup and resource checks, so a large feedback history cannot starve retention. The lane is selected before advancing migration state and remains fixed through commit; publishing the final page cannot invoke models under a retention budget. Its control-row cursor commits atomically with the index writes; concurrent outcome writes populate both indexes even when their keys precede the cursor. Utility reads report `utility.complete=false` until this migration completes; ordinary reads never fall back to a mixed-owner scan. Legacy branchless outcomes enter the main lane. Cleanup removes retired bindings from both indexes. Policy evaluation pins a feedback revision as well as knowledge/configuration revisions and cancels on feedback changes.
- **Consolidation review.** `consolidate` (`POST .../consolidation`) is a resumable read. It visits claims and then canonical entities in deterministic record order, ordering findings by kind/id within each claim. Each request performs at most 256 root/posting work steps and emits at most `limit` findings (1–256). Follow `next_cursor` until `complete=true`, including pages with no findings. Cursors bind principal, branch, space revision and staleness window, preserve the initial review time, and resume within a claim when its findings overflow. Sum per-page `stats` for visible current-memory totals; `omitted` reports known findings deferred within the current claim. Duplicate probes use indexed postings across pages and canonical aliases. Orphans are emitted only after every identity dependency posting is checked. Alternative support dependencies are checked for dangling links. Denied source access is not irreversible retirement. Similarity never authorizes belief changes.
- **Proposal preparation.** `prepare_consolidation` consumes at most 32 review findings. Each pair uses metadata projections for support, retention and authority traversal. Only explicit current/frozen pin hydration loads complete claims, including procedure steps, preconditions and expected outcomes, into reusable pair-local scratch storage. A complete-record read bypasses and upgrades any cached metadata projection, including a dependency that later becomes a pin; full payloads never enter the shared metadata proof cache. Policy/support hydration shares an 8 MiB read budget across the prepared page; exhaustion rejects the transaction atomically with `MemoryWorkLimit`, allowing a retry with a smaller limit. Only compact proposal/index writes, owned IDs and private policy proofs survive each pair. A request-local cache retains at most 64 encoded proofs and 1 MiB of proof JSON; it memoizes fingerprints computed from complete claims and validates complete frozen records once per admitted claim. It retains no procedure/vector payloads or public ClaimViews. Cache admission stops at either bound and excess entries use the same uncached scratch path. Source and control fences cover all cached proofs, and each new preparation request rebuilds them. Fingerprints stream the same JSON bytes into SHA-256 without retaining serialized payload buffers; full frozen pins and final source fences remain mandatory. Every existing-proposal path, including legacy IDs and receipt-stable collision alternatives, checks branch, configuration, claim IDs, revisions, fingerprints, frozen records and retained provenance before reuse. An explicit ID collision cannot reuse a foreign decision or remove another branch’s open entry. Collision retries are bounded at 32 candidates and fail atomically if exhausted.
- **Bounded metadata hydration.** Brief, consolidation and inspection stream authoritative records through shared reusable scratch readers. Brief retains only compact top candidates; consolidation retains only requested findings, and inspection retains counts. Native and routed adapters project all policy metadata while omitting steps, preconditions, expected-outcome text and vector payloads before transport for all three reads. A 512 KiB page workspace adaptively reduces batch size; a single oversized record may spill into reusable scratch storage. An 8 MiB initial read budget bounds hydration and source checks; exhaustion sets `complete=false`. Consolidation and inspection commit progress only after a complete root step, so continuation retries any unfinished record without losing findings or double-counting statistics. A first record exceeding the work/read budget returns `MemoryWorkLimit`. Final source fences recheck each unique resource with reusable scratch storage. Small proof rows share a 1 MiB cache, while large payloads are discarded per record. Source validation retains payload hashes and owned routing metadata, then rechecks sources at the final read fence. The response budget remains independent of working storage. Pins participate in the evaluation feedback/context revision so policy runs cannot mix different brief pin sets.
- **Verification and access.** Explicit `correct` to active/settled records `last_verified_at`; staleness starts there, falling back to `recorded_from`. The unset timestamp is omitted to preserve pre-upgrade claim fingerprints. Forgetting correction provenance hides its verification timestamp. Reads remain side-effect free. `access` (`POST .../accesses`, `{memory_ids:[...]}`) records IDs actually consumed, once per distinct ID, with durable operation-key deduplication. `usage` (`GET .../memories/{id}/usage`) returns the caller's branch-local `recalls`, `last_recalled_at`, `last_verified_at` and retained outcome utility. Access rows are private to the principal/branch; maintenance removes retired records.
- **Growth inspection.** `inspect` (`GET .../{space}?limit=256&cursor=...`) includes `statistics`: retained memory totals by kind, lifecycle, stability and producer, pins, entities, `scanned`, `next_cursor` and `complete`. Follow continuation and sum per-page counts to track retained space growth, including superseded/retracted records. Historical revision rows are not separate memories. Authorization and retention remain live; writes invalidate cursors.
- **Write-time signals and proposals.** Observation/assertion receipts expose `duplicate_ids` from a bounded exact-restatement probe (32 postings, at most eight peers). `near_duplicate_ids` adds advisory lexical matches (coverage at least 0.8) from subject/predicate postings under a separate 32-posting/eight-peer budget. Neither signal claims exhaustive coverage or invokes inference. Deeper semantic/lexical matches remain available through supersession candidates. Curators call `prepare_consolidation` (`POST .../consolidation-proposals`) to create up to 32 deterministic revision-pinned proposals from a review page; continue with the receipt's `review_cursor`. `proposal_ids` enter the existing attributed, fenced supersession verdict flow. Each newly staged proposal emits one curator-scoped `proposal_opened` change with a supersession-proposal target; reusing an existing proposal emits no duplicate event. Disputed pairs can be proposed and reviewed under the same native authority constraints. Proposal identities include the normalized claim IDs, current authorized view fingerprints and chosen direction; incoming/previous selection prefers a replacement allowed by native validity and authority policy. A `consolidation-current/<hash>` point binding retires obsolete open-queue entries when views change, preserving the immutable old proposal for audit; retention cleanup reclaims the binding. Only still-open proposals are returned. Matching legacy pins retain their existing reviewed state; retired deferred-review provenance allocates a fresh receipt-stable attempt without bypassing forgotten-proposal fences. Dispute findings identify one current eligible peer pair each, with continuation inside a wide dispute, so a retired peer cannot poison a preparation batch or hide its remaining pairs. Managed generation merges bounded duplicate diagnostics into its original receipt and projects them through advance responses. Legacy spaces backfill restatement postings in maintenance quanta of 64 assertions before consolidation is available, then backfill outcome signals through cleanup.
- **Scoped SDK evidence.** `remember` sends `scoped_evidence_ids=true` for generated IDs. Native admission hashes authenticated principal, branch and local ID and atomically remaps assertion/support/entity/mention citations. Explicit IDs keep their original semantics. Receipts return canonical `evidence_ids` for later evidence reads. An explicit operation key makes retries stable across processes.
- **Evaluation policy.** Retrieval cases support `policy.retrieval` of `recall` (default), `brief` or `none`. Brief accepts `policy.brief` filters/budgets and reports rendered context bytes; no-memory returns an empty ranking and zero context bytes. Default recall encodings omit additive policy fields to preserve existing pinned evaluation fingerprints.
- **Agent MCP profile.** `/memory/v1/mcp/agent` lists `brief`, `recall`, `observe`, `correct`, `forget`, `outcome`, `get` and `explain` with purpose-oriented descriptions. Mutating agent tools accept an omitted `idempotency_key` and derive `agent:<sha256(action, space, branch, id, body)>`, so identical retries replay the first receipt. Automatically keyed requests canonicalize JSON object order in both the key and service body, including nested objects; array order remains significant. Receipt identities for these content-derived keys are HMAC-bound to the private space digest key, so redacted credentials do not leave public offline-guessable hashes. Legacy receipts remain replayable. `/memory/v1/mcp` keeps the full catalog.

Consolidation review is model-free. Proposal preparation and explicit access recording are separate durable mutations, available through native, HTTP, MCP and all four first-party SDKs.

## Predicate properties, pattern recall and derivation

Experimental; the design and its limits are in `REASONING.md` under
"Memory: predicates, pattern recall and derivation".

- **Predicates and rules.** A predicate definition may state `inverse`,
  `properties` (`transitive`, `symmetric`) and `sub_predicate_of`. A space may
  carry a rule pack in `rules`. Both are validated at `create` and
  `configure`. Neither changes ordinary recall.
- **Pattern recall.** `recall` with `pattern` answers a conjunction of
  `[subject, predicate, value]` triples with bindings and the claims that
  support each. It reads only claims the caller could recall, stated as fact
  and not disputed.
- **Derivation.** `derive` (`POST .../derivations`) stores what the rules
  conclude as `role: inferred` assertions that depend on their premises and
  cite their evidence. Conclusions go stale with their premises. The action
  needs write access and runs only when called.
- **Encoding.** `inverse`, `properties`, `sub_predicate_of`, `rules`,
  `derivation`, `pattern` and `derived_ids` are left out of encodings when
  unset, so records and pinned inputs written before them keep their bytes.

## Public operations and bounded execution

All timestamps are signed milliseconds since Unix epoch. `valid_at` asks about
business validity; `known_at` selects recorded assertion and premise revisions.
Forgetting and retention still apply to historical reads. `history` is the exact
audit view; current recall excludes stale dependencies and historical guidance.
Structural enumeration and ranked recall share lifecycle and validity filtering.
An explicit `valid_at` can select a superseded version in its original interval;
it never requires `include_history` merely to reconstruct that valid state.
`superseded_valid_at` stores the business-time boundary accepted by supersession,
separately from an assertion's original `valid_to`. A null boundary means the
replacement date is unknown: no current or valid-time query may use that
superseded premise as support. A `known_at` before the replacement can still
select the active premise revision. Dated boundaries survive policy rebuilds and
forgetting of the replacement; restoring a premise explicitly clears its boundary.
Dependency applicability is evaluated against the same valid and recorded times at
every depth, including during reconciliation. Ordinary supersession, dispute, or
retraction of a premise never rewrites dependent facts to globally `stale` during
maintenance. Thus historical reads and authority decisions are independent of
whether maintenance has run. Explicitly restoring a retained premise can make its
still-active dependents applicable again; it does not restore dependents that
were themselves retracted or superseded.

`stale` represents explicit semantic invalidation of an opaque derived artifact,
such as a summary or procedure invalidated by an ontology, policy, or identity
change. Such artifacts require regeneration under a new immutable ID. This
invalidation is versioned and historical reads still select the recorded artifact
revision; it is distinct from temporary or time-qualified support applicability.
Queued identity invalidation is fenced to its originating revision, so processing
an older event cannot invalidate an artifact regenerated after that change.

Discovery and review reads use native typed response contracts:
`EntityCandidatePage`, `EntityProposalPage` and `EntityProposalDetail`. The
proposal payload is the shared resolver `curation.Proposal`; memory supplies
its versioned causal-input envelope without maintaining another queue shape.
Handlers serialize those exact types, and OpenAPI/SDK generation reads their
schemas directly. Read operations must explicitly select a response schema;
they cannot silently inherit a mutation receipt. Native wire schemas preserve
integer domains and floating-point widths. Shared fixtures are captured from
actual native service calls, checked against the typed handlers, and decoded
by the generated Go/Python/Rust models and TypeScript memory transport.

HTTP routes live under `/memory/v1/spaces/{space}`. Use
`X-Antfly-Database` and `X-Antfly-Namespace` for catalog scope (defaults:
`default` and `public`). These headers select resources, never identity or grants.
Memory MCP lives at **`/memory/v1/mcp`**, separately from the general database
MCP server at `/mcp/v1`. Each native action below has a typed `memory_<action>`
tool, including evidence retrieval, configuration history, entity curation and
external embedding staging. Arguments contain `space`, optional `database` and
`namespace`, a resource `id` where applicable, and the action's typed `body`.
Mutations require `idempotency_key`. For example:

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"memory_recall","arguments":{"space":"team","body":{"query":"deployment guidance","token_budget":2048}}}}
```

The endpoint owns the memory API major version; tool names do not repeat `v1`.
MCP protocol negotiation is independent of memory API versioning. Both MCP
servers reuse the native protocol transport, but expose separate tool catalogs
and endpoint-local session stores: a session from one endpoint cannot be used or
closed through the other. Both support POST, GET event streams and DELETE session
closure. The database endpoint does not expose memory tools or the former opaque
`memory` action dispatcher. A memory client opts into only the memory catalog.

Schemas are generated from `memory/operations.zig` and the same payload types
parsed by the policy, including exact integer domains, scalar defaults and
mutation idempotency requirements. REST and MCP share the native server ingress,
which constructs read/write capabilities over its owned, catalog-projected
credential and preserves request deadlines and cancellation. Logical table grants
therefore authorize resolved storage aliases without requiring wildcard access;
publication still rechecks live permissions and row-policy support.

Embedded SDKs call `antfly_db_memory_json` with the action/body envelope directly,
with no HTTP server or Wasmtime runtime.

| HTTP suffix | Native action | Behavior |
| --- | --- | --- |
| POST `/memory/v1/spaces` | `create` | Authorized catalog provisioning; model-free defaults |
| GET `/configurations/{id}` | `configuration` | Immutable historical model/ontology/policy binding snapshot |
| GET / PATCH space | `inspect` / `configure` | Effective bindings; revision-fenced transitions |
| POST `/observations` | `observe` | Immutable evidence, optional external claims/entities, durable work receipt |
| POST `/assertions` | `assertions` | Validated external assertions and explicit relationships |
| POST `/recall` | `recall` | Context/temporal filters, lexical/vector ranking and rendered-byte token bound |
| GET `/memories` | `list` | Exact accessible enumeration with explicit pagination |
| GET `/memories/{id}` / `/history` | `get` / `history` | Authoritative record and version history |
| GET `/evidence/{id}` | `evidence` | Authorized source version and stored screened text |
| POST `/corrections` / `/forget` | `correct` / `forget` | Revision-fenced lifecycle/stability changes; non-resurrection fences |
| POST `/outcomes` | `outcome` | Utility feedback, independent of assertion truth |
| GET / POST `/operations/{id}` | `operation` / `advance` | Durable stage status and bounded explicit progress |
| POST `/maintenance` | `advance` with empty ID | One durable dependency/retention cleanup quantum |
| GET `/entities` / `/{id}` | `entities` / `resolve_entity` | Canonical entity view with provenance authorization |
| POST `/entity-corrections` | `curate_entity` | Shared resolver merge/unmerge/suppression policy |
| POST `/embeddings` | `stage_embeddings` | Stage externally produced vectors for a pending generation |

Use `relationship`, `target_id` and `missing_relationship` on structural listing
for exact typed relationship and missing-relationship queries. Predicate
`subject_type`/`object_type` constrain referenced entity types. Cardinality is
scoped by subject, predicate, scope, environment, task and visibility. Private
belief groups additionally include the authenticated owner; one principal's private
evidence cannot silently supersede another principal's state. Source authority rules
bind to authenticated principals; a client-supplied producer label is not a grant.
Authority is recomputed from the strongest complete, eligible support branch,
independently of primary/alternative ordering. Each rule must match the evidence's
persisted owner and its optional producer restriction, including after policy
changes; mismatched legacy evidence remains untrusted rather than acquiring the
new principal's authority. A complete untrusted branch has rank zero; absent
support has no rank and cannot participate in reconciliation. Competing claims
are evaluated at the start of their overlapping business interval, preserving
historically applicable superseded premises while excluding retracted premises.
Authorization, forgetting and expiry checks use the same support traversal as
reads. A surviving branch cannot borrow authority from an unavailable branch.
Source authority changes at logical forgetting/expiry boundaries, independently
of physical source cleanup and restart. Source-rule changes rebuild retained
belief groups atomically under these rules.

The implementation bounds assertion/evidence batches at 256, text at 64 KiB,
individual requests at the admitted space budget (at most 4 MiB), dependency
recursion at 32, and a recall scan at 4096 records. Large structural results must
be paginated; cursors bind space, principal, resource and space revision and
reject stale continuation after mutations. Ranked recall reports scan limits
and budget omissions explicitly.

Ranked assertion recall uses the same native full-text and vector indexes through
both embedded and routed adapters. A private derived assertion document supplies
one immutable statement to lexical and vector retrieval, so native fusion deduplicates
both sources before hydration. Index lanes partition team and private-owner data;
an administrator selects the all-audience lane, while another principal selects
only team and its own private lane. The full-text fields belong to their lane,
so search never builds a partition by scanning primary documents. Vector lanes
reuse the existing qualified assertion embeddings. They require neither a second
vector store nor client provider credentials.

The owner builds missing lane indexes and backfills eight assertions per quantum.
Durable work keys cover new writes before a lane exists; subsequent writes and
vector publication update projections atomically with their source. A phase-two
readiness acknowledgement follows the native full-index publication barrier,
current control/configuration checks, source dependency checks and live admin
grant revalidation. Denied sources remain timed, fairly paginated readiness debt.
A deadline or work limit on a later record checkpoints earlier completed records
under the background owner's bounded publication window. A record that cannot
fit a fresh quantum becomes timed retry debt, so it cannot starve later work.
Recall and entity-semantic maintenance alternate when both are due. Configuration
cutover retains the active projection generation while preparing the replacement;
forgetting immediately excludes candidates, independently of physical cleanup.

Full-text lane names are stable across configuration generations. Vector lane
names remain qualified by generation and model. A durable `memory-index/`
creation intent precedes native DDL; retirement can therefore find an index even
if its projection publication was interrupted. Cleanup retires obsolete vector
definitions after checking active and pending generations and current admin
publication authority. Stable lexical definitions remain reusable.

Ready searches create a fixed 4,096-identity ranked window before returning its
first page, then hydrate at most 128 ranked identities per page. Only these projections and assertion records are hydrated;
live policy still checks source authority, retention, lifecycle, temporal filters,
canonical identities and history before recomputing lexical/cosine scores. Since
assertion statements are immutable, current search projections also discover
historical revisions; mutable lifecycle or verdict metadata is never used as
indexed truth. Continuations bind the query and filters as well as principal,
space and revision. ANN k and the fusion window stay fixed across all pages;
continuations do not rerank successively larger prefixes. A content digest binds
the identity sequence and query vector. A data-only cache holds at most 32 windows
and 32 MiB for five minutes. Continuations normally reuse that window without
another search or query embedding. After eviction or ingress failover, the same
fixed search can reconstruct it; a different digest returns `MemoryCursorStale`.
Expiry also returns a stale cursor. Authorization and source admission remain
live on every page, including cache hits.

Immutable predicate, scope, kind, environment and task filters constrain native
lexical/ANN discovery before the ranked bound. Exact digest tokens live in each
lane's indexed field; environment and task include the existing null wildcard.
Each private/team lane applies its own indexed filter before fusion. Mutable
lifecycle and time-dependent truth continue through live policy and historical
validation. The final window reports truncation without a continuation
when the ranked bound is exhausted. Full enumeration and spaces whose initial
or replacement index is not yet ready retain the bounded primary scan, including
existing scan continuations. Explicit graph seeds retain indexed adjacency.

The C ABI qualification accepts `ANTFLY_MEMORY_QUALIFY_RECALL_SCALE` (up to
10,000 additional assertions; routine runs use 128). Its deterministic sparse
query measures native index searches, hydrated candidates and primary scans
separately from model quality. It also checks embedded/routed lexical and hybrid
search parity, immediate forgetting and the native full-index readiness barrier.

Debug qualification of the first sparse lexical query after bulk publication:

| Assertions | Indexed searches | Hydrated candidates | Primary assertion scans | Query time |
| ---: | ---: | ---: | ---: | ---: |
| 10,002 | 1 | 1 | 0 | 434.030 ms |

The same run also selects one `sparse-filter` predicate among 10,000 common-term
assertions and hydrates exactly that candidate with no primary assertion scan.

This fixture measures bounded retrieval and hydration on native storage, rather
than semantic model quality or a production latency percentile.

Lexical recall prepares the query's case-insensitive whole-word vocabulary once
per request. Per-assertion coverage uses reusable occurrence epochs without
allocating token copies or another hash set for each hit. Candidate description
comparisons prepare their seed vocabulary once and reuse a text-vocabulary map
bounded by the largest compared view. These buffers use a reclaimable allocator
and retire with the request; they do not accumulate in the policy arena across
scan pages. Duplicate words, stopwords and whole-word matching retain the same
retrieval semantics. A 35,754-byte query over 128 assertions is covered by a
16 MiB request-allocation regression with a one-result, 2 KiB response budget.


`context_evidence_ids` supplies an explicit bounded prior-conversation plan;
source thread/turn/ordinal/time fields preserve ordering and attribution.
Managed spaces process observations automatically; hybrid spaces use each source's
explicit `managed` ownership flag. All model output inherits the visibility taint
of the full input/context plan, not merely the evidence a model chooses to cite.
Durable internal generation provenance records the admitting operation,
configuration generation, and full input/context evidence plan for each newly
created assertion and entity. This is a conjunctive authorization and retention
dependency, separate from factual citations and alternative `support_sets`:
losing any inference input fences the output and its descendants, even if a model
omitted that input from its citations. Point reads, recorded-time history, recall,
identity resolution, enumeration, vector retention and physical cleanup share this
gate. Reprocessing an existing immutable ID never replaces its original generation
provenance. Cleanup includes this quantum's newly appended invalidation history,
so finishing a scrub cannot leave newly written forgotten text behind. Retired
outputs discard their internal generation metadata after fencing their identities.
Context is disambiguation evidence, not another authoritative extraction stream.
Generated assertions must cite a current observation as well as any prior support they use.
`support_sets` represents independent alternative support; each individual set is
conjunctive. Losing one set must not remove a claim with another retained set.
Point reads, history, enumeration, proposal payloads and explanation records
project authorized retained support branches. An unavailable conjunctive branch
is omitted as a unit, with a surviving alternative promoted when necessary;
other inaccessible assertion references are also omitted. Relationship filters
run against the projected links, so query results cannot disclose a hidden edge.
The persisted support
tree remains intact under temporary denial. Model reconciliation copies only its
decision fields back to storage, never a reader's filtered support projection.
The durable dependency queue propagates irreversible retention loss as a bounded
retirement frontier. Only loss of all complete retained support branches retires a
fact: fence its immutable ID, remove its primary payload and generation metadata,
and enqueue descendants. Physical cleanup scrubs affected history and projections.
Retraction, dispute, supersession, and explicit artifact invalidation preserve
retained audit history. Forgetting and expiry fence every time-qualified read
immediately, even before retirement reaches deep descendants.
Evidence admission, reads, support traversal, managed execution and physical cleanup
use one retention gate covering expiry and global, source and evidence fences.
New assertions validate every support branch against this gate; observation context
must pass it as well. Corrections and explicit supersessions require the existing
assertion to remain retained, so they cannot rewrite forgotten payloads behind an
in-progress scrub cursor. Rejected admissions publish no evidence, assertions,
producer ownership, receipts or revision changes. These checks preserve bounded,
resumable cleanup without restarting its scan for every concurrent ingestion.
Dependency admission and all read/retention traversals share a maximum of 32
assertion levels, counting the new root. Every proposed support branch reserves
that root level while validating its parents, including alternative branches hidden
by currently visible primary support. Admission memoizes the full immutable DAG
and visits at most 4096 distinct ancestors per operation.
A deeper graph is rejected before committing any assertion or receipt; bounded
batch imports have the same limit and roll back atomically on rejection.
Actual visibility/retention/decision traversals also memoize shared subgraphs;
diamond-shaped support must not expand exponentially. Memo keys include premise
revision, temporal selectors, depth, configuration and principal. Writes invalidate
view/history caches, and an operation-local row cache observes overlay writes first;
its final control-row revision/CAS still rejects concurrent changes. Historical
premise selection is cached per ID/recorded-time selector. Each operation admits at
most 65,536 support evaluation, edge, evidence and history-row work units. Exhaustion
returns `MemoryWorkLimit`, never a partial truth or a partially committed import.

Model revisions are qualified provider capability digests (`sha256:<64 hex>`),
not arbitrary descriptive labels. Admission and invocation reject a missing or
mismatched revision. A role may use the same qualified model as another role.
A generator-backed extractor is a qualified implementation of the extraction
role; an extraction-only model cannot silently become a generator. For compatible
client-produced document/query vectors, use `provider: external`, a model-space
revision and dimensions, and supply `embedding_model` with each vector.

Embedder reconfiguration retains the serving configuration while a pending
configuration builds new vectors in bounded pages. External producers stage
vectors for the exact pending generation. Configuration generations use unique
admission revisions, including failed builds; they are never allocated from the
serving generation or reused after cancellation. An immutable generation snapshot
binds every staged vector to its exact model, so a later model cannot inherit
staging left by a failed transition. Publication switches the configuration
only when the build completes; old and new vector spaces never share scores.
Vectors are generation-keyed projections of immutable assertion text, stored
separately from assertion revisions and lifecycle history. Both current and
`known_at` reads resolve the serving generation's vector using assertion ID and
statement hash; reindexing covers all retained assertions, including historical
and retracted facts. It does not rewrite recorded knowledge time. Bounded cleanup
reclaims retired or failed vector generations and forgotten assertion vectors,
while retaining serving and pending generations.
Model failures and schema/grounding rejection retain bounded retry status and
publish no partial generated output. Recovery replays committed receipts.

Server work runs on the existing bounded maintenance executor and only the
current range leader schedules mutation work. A durable signed execution binding
contains a credential principal, not a password, bearer token or Codex model
session credential. Current grants and row restrictions are rechecked before
execution; unsupported background credentials are rejected at feature admission.
Each durable operation records the permission required at admission. The space
owner field is attribution, not an enduring grant. Deferred configure, entity
curation and vector staging require current admin authority; advancing a receipt
cannot downgrade that requirement to write. The same requirement is rechecked
before model calls, publication and idempotent receipt replay.
Foreground access and durable execution grants are rechecked before publication
and before returning read results. Producer paths requesting background processing
must use a qualified revocable Basic/API-key execution identity; ordinary external
capture does not persist a caller's session credentials. Per-source TTL requires
a space maintenance identity. Unsupported producer paths fail admission explicitly.
Both native storage adapters persist policy rows in a versioned object envelope
(`memory_record_version: 1`, `value: <policy JSON>`). Policy values may be objects,
scalars, or arrays. Routed scans unwrap that payload after handling transport
metadata; they never flatten policy values into the NDJSON document. This keeps
scalar forget fences and producer metadata readable during full-table cleanup,
with the same policy row representation in embedded and routed execution. OCC
versions and content digests continue to refer to the stored envelope.
Background selection rotates an opaque cursor per immutable table identity and
alternates operation work with cleanup. Each pass examines at most 64 pending
entries; an empty continuation may wrap once. Selection advances before checking
execution authority, retry readiness, inference, or publication. Revoked or
unsupported bindings stay fenced and pending without consuming model attempts;
they cannot pin later jobs, including jobs beyond the first queue page. Execution
deadlines and transient failures also leave the selection cursor advanced.
The worker gives model processing a 120-second budget, separate from five-second
selection/cleanup and finalization budgets. A shared maintenance classification
selects retention before semantic work; semantic backfills and refreshes receive
the model budget even though they have no pending operation receipt. Retention
keeps its short budget and never invokes a provider in that quantum. Provider
deadlines leave a grace period for publication. A semantic quantum checkpoints
completed projections when a later provider/storage timeout or work-budget limit
interrupts its batch. The durable cursor remains before the unfinished entity,
including when only its names projection is ready; retries reuse completed
embeddings. Partial entities retain dependency bindings and timers, and generation
readiness remains false until every obligation is complete. Background owners
may open one fresh five-second publication window, without further inference;
publication still rechecks leadership, live grants, the memory revision and every
captured source. Foreground deadlines cannot be extended. Default description
rendering stops traversing support once its statement limit is full and skips
text that cannot fit the byte budget before evaluating its support. Rendering
work exhaustion or timeouts on the first unfinished entity, like provider
failures, persist a durable per-entity failure obligation (configuration generation, attempt count, error code,
and retry deadline), remove that entity from the runnable queue, and advance
the scan. Ordered timers retry it with exponential backoff capped at five minutes;
healthy entities can finish while the failed obligation keeps indexed readiness
false. Successful retries reuse partial projections and retire the failure row.
Rendering failures retire existing serving projections and fence retry metadata
against every successfully captured source. Leadership, grant, source and
revision failures still abort publication. Foreground expiry cannot be renewed
to persist retry metadata.

Assertion embedding reindexing checkpoints completed vectors and its last finished
assertion cursor under the same bounded publication window. Retries reuse staged
vectors and do not charge cumulative budget yields as failed model attempts. The
serving model changes only after the final page succeeds; a failed or ambiguous
publication retains the previous serving generation and its revision fences.
For receipt-backed processing, if the entire
attempt overruns, the worker
re-enters the native service with a fresh, bounded finalization context and the
original revision/receipt fence, recording the failure without invoking a model.
Receipt replay handles an ambiguously committed result; a changed control revision
rejects stale recovery. Failure finalization writes only outcome metadata, without
reacquiring the source plan or invoking a model. It retains live destination
authorization, retry limits, backoff, configuration cleanup and leadership checks.
Actual processing and artifact publication retain their source authorization gates. Foreground
request cancellation and deadlines remain authoritative and cannot be renewed by
this worker-only path. A crash or unavailable storage can still require replay;
inference calls are not exactly once.
Resource-watch admission arms polling when idle and otherwise preserves the
earliest durable deadline. An unfinished bounded round remains immediately due,
with its persisted cursor intact; new observations cannot debounce that round or
postpone already scheduled source-change invalidation and deleted-source cleanup.
Only completing a polling round schedules the next periodic interval.
Cleanup uses the space's own saved binding, independently of every operation's
binding. A revoked cleanup identity does not block valid operations, and a busy
operation queue does not starve authorized cleanup. Each authorized quantum still
passes the shared live grant/publication checks. Cursors are in-memory scheduling
hints owned and serialized by the server's existing maintenance lifecycle;
pending receipts, retry state, and cleanup obligations remain durable, so cursor
loss on restart or leader transfer cannot lose work or grant authority.
Grant authenticators and worker cursors are never returned in public receipts.
Every admitted configuration generation is retained as an immutable snapshot,
so an assertion's producing generation remains auditable after reconfiguration.
The embedded owner advances the same operations explicitly; native model calls
release the connection's writer lease and rebind before the revision-fenced commit.

## Implementation and verification requirements

The policy suite runs with `zig build memory-test`. The native C ABI must be
compiled and exercised with persistent reopen tests; HTTP/MCP tests must verify
catalog identity, authorization and the same lifecycle semantics. Generated
contract, error identity, source-owner, header and SDK checks are release gates.

Required scenario coverage includes delayed Terraform/Helm evidence, same-batch
conflicts, proposed versus actual decisions, historical recorded-time reads,
independent support, source retention, invalidation beyond conversation horizons,
configuration changes during inference, restart/idempotent retry, forgetting and
private provenance in every derived view. No benchmark superiority is claimed
until state evolution and downstream task quality have been evaluated together.

## Design evidence and complete intended scope

## Design intent

Build **memoryaf as a first-party, optionally enabled Antfly memory service**, exposed through a versioned **`/memory/v1` API**, generated SDKs, MCP adapters, and an equivalent direct embedded interface. Use Antfly's managed artifacts, search, graph, inference, and entity resolution as its execution foundation.

**Long-term architecture decision:** implement one native memory service in Antfly's Zig codebase, with shared operation semantics for `/memory/v1`, generated SDKs, MCP adapters, and direct embedded callers. Retire both `extensions/memoryaf` (Rust/WASM) and `go/pkg/memoryaf` as memory implementations. Neither remains a supported backend, compatibility layer, deployment option, or policy authority. Existing code and fixtures are historical evidence and implementation lessons only; this design specifies the desired end state, not preservation of those implementations.

The intended behavior is that agents can remember what happened, determine what is currently applicable, recover historical states, explain their evidence, and reuse successful procedures across sessions and teammates. This issue records the research, repository investigation, proposed ontology, ownership boundaries, and implementation/evaluation plan behind that proposal.

The research comparisons below motivate design and evaluation; they do not establish that native memory outperforms mem0.

## Context and dependencies

- Research cutoff: **October 19, 2026**.
- Repository implementation examined at [`70fb8dd0`](https://github.com/antflydb/antfly/tree/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a).
- Principal dependency: **#1186 — Add resolver adjudication, curation, and constrained grouped producers — merged** on October 20, 2026 at 04:42 UTC (October 19 Pacific).
- Implementation baseline: merge commit [`d227ec28`](https://github.com/antflydb/antfly/commit/d227ec2811235d618b8e50d86ab4b1472b207cc4). The initial investigation examined PR head [`5b9c1d2`](https://github.com/antflydb/antfly/tree/5b9c1d232d110afb6e6b073a78adc5334cc55f7a); the contract links below now target the merge commit. The feature is no longer waiting for #1186 to merge. Qualify the native memory service and Codex consumer against this baseline before enabling the proposed memory behavior; merge status alone does not establish that integration.
- Research findings below are author-reported results and architectural evidence. The paper benchmarks were not independently reproduced during this investigation.

## Problem

Persistent memory needs more than storing text and retrieving similar records. A useful agent must distinguish:

- What a source said from what the agent inferred.
- A proposal from an approved decision or an observed outcome.
- A currently applicable fact from a superseded or disputed assertion.
- When something happened from when the system learned it.
- Similar subject matter from guidance applicable to the current task and environment.
- A relevant subset from an explicitly complete enumeration.
- A useful procedure from a superficially similar but unsuccessful attempt.

Today, memoryaf supplies a useful memory CRUD/search surface, but it does not yet implement these distinctions as a complete memory lifecycle. Adding more search signals alone will not address stale beliefs, conflicting evidence, incomplete structural answers, or unsupported conclusions.

### Example: changed deployment guidance

1. A January runbook says production deploys with Helm.
2. A February discussion proposes moving to Terraform.
3. A March approved change establishes Terraform for production.
4. The old January runbook is imported in April.

Expected behavior:

- Current production guidance remains Terraform.
- The proposal, approval, implementation evidence, and historical Helm guidance remain distinguishable.
- Historical questions can recover the earlier state.
- Import order does not determine truth.
- A staging-specific exception does not overwrite production guidance.
- Answers cite the supporting source versions and identify unresolved conflicts.

## Historical implementation evidence (not support requirements)

The historical Rust implementation is [`extensions/memoryaf`](https://github.com/antflydb/antfly/tree/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/extensions/memoryaf), compiled to a WASM component and hosted by Antfly. The following findings explain design requirements and failure cases; they do not require supporting, repairing, extending, or matching that implementation. The native service replaces it.

Rust extension evidence:

- [`Cargo.toml`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/extensions/memoryaf/Cargo.toml) defines `memoryaf-extension` with `wit-bindgen`.
- [`extension.json`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/extensions/memoryaf/extension.json) declares memory shapes, generated embedding/full-text objects, capabilities, MCP tools, and agent/skill descriptors.
- [`antfly-extension.wit`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/extensions/memoryaf/wit/antfly-extension.wit) imports `db.query`, `db.write`, and `ai.embed`, and exports `init` and `call-tool`.
- [`src/lib.rs`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/extensions/memoryaf/src/lib.rs) implements `store_memory`, `search_memories`, and `list_memories`. On `wasm32`, its host helpers invoke the WIT imports; native builds use test stubs.
- The README's statement that host calls are only planned is stale relative to those imports. Some responses still use `status: planned`; this investigation did not establish complete host integration solely from imports or response labels.
- The historical WIT surface exposes database query/write and embedding only. The native design avoids expanding that memory-specific ABI to reach managed producers, resolution, transactions, and visibility.
- `store_memory` returns top-level success even when an embedded write result reports an error, while search/list fall back to empty rows on query errors. The replacement must test failure propagation explicitly rather than copy those behaviors.
- Parsing, request-schema enforcement, configuration use, content-derived IDs, and source/scoping behavior are useful sources of replacement test cases, not legacy feature-parity requirements.

The historical [`go/pkg/memoryaf`](https://github.com/antflydb/antfly/tree/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf) implementation provides additional product lessons and code findings. It is also replaced, not supported alongside the native service. The capabilities below are historical context, not requirements to preserve its APIs, standalone server, or dashboard.

Capabilities documented in the Go package include:

- MCP and HTTP APIs, plus an embedded dashboard.
- Episodic, semantic, and procedural memory records.
- Namespace isolation, team/private visibility, and agent/session/device scoping.
- Ephemeral session memory with TTL.
- External source identities, versions, URLs, and section paths.
- Entity extraction and entity mention graphs.
- Full-text plus semantic retrieval with RRF and optional graph expansion.
- docsaf integration for filesystem, Git, S3, Google Drive, and web sources.

Go reference implementation evidence:

- [`StoreMemory`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf/handler.go#L513) stores caller-supplied content and extracts entities. It does not automatically distill an interaction into durable assertions or reconcile competing claims.
- [`SearchMemories`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf/handler.go#L686) fuses full-text and semantic hits; [graph-only results are appended](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf/helpers.go#L120), rather than participating in a final memory-aware reranking/context-selection stage.
- [`Memory`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf/types.go#L40) already has `event_time`, `confidence`, `supersedes`, `trigger`, `steps`, and `outcome`, but those fields are not a complete assertion, revision, or procedural-learning policy.
- [`entityKey`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf/handler.go#L158) derives identities from normalized label/text. This does not by itself distinguish homonyms or resolve aliases across sources.
- The [docsaf example](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/examples/memoryaf/README.md) preserves source references and synchronizes sections, but arbitrary derived beliefs/procedures still need dependency-aware invalidation.
- The two historical implementations have different surfaces. Neither API nor their combined feature inventory defines the new v1 contract; the native service requirements below do.

The existing [agentic warehouse memory plan](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/docs/plans/agentic-warehouse-memory.md) has related ideas about source data, canonical entities, agent interaction, and feedback. Warehouse bridges and its learning proposals should remain separate deliverables rather than being implied prerequisites here.

## Relationship to mem0

Antfly and mem0 operate at different layers: Antfly provides database/search/inference infrastructure, while mem0 provides memory extraction, lifecycle, retrieval, and developer-facing APIs.

An Antfly backend for mem0 OSS is feasible through its [vector-store interface](https://github.com/mem0ai/mem0/blob/main/mem0/vector_stores/base.py), including metadata filtering and optional keyword search. Antfly was not listed in the [provider registry](https://github.com/mem0ai/mem0/blob/main/mem0/utils/factory.py) when inspected. That adapter is a useful independent adoption/integration project, but it would not deliver the full design proposed here.

Avoid positioning memoryaf around capabilities mem0 already has:

- The current mem0 platform documents semantic, BM25, entity, and temporal retrieval, plus native graph memory: [architecture](https://github.com/mem0ai/mem0/blob/main/skills/mem0/references/architecture.md).
- Its current graph connects entities and memories through shared mentions; it explicitly describes co-occurrence rather than typed entity relationships: [graph semantics](https://github.com/mem0ai/mem0/blob/main/docs/platform/features/graph-memory.mdx).
- Its current automatic extraction is additive and preserves changed facts with temporal context; explicit operations can update/delete records: [memory lifecycle](https://github.com/mem0ai/mem0/blob/main/docs/core-concepts/how-it-works.mdx).

These links are mutable upstream references; pin the actual version used for any evaluation. Platform and OSS behavior must be evaluated separately, since older external-graph documentation and newer native-graph behavior differ.

The proposed differentiation is evidence-backed temporal assertions, typed relationships, structural queries, source-change propagation, and reusable procedures, combined with Antfly's embedded/server deployment options and integrated inference. Performance and product superiority require controlled evaluation.

## Research evidence and transferable ideas

### Taxonomy and representations

- **[Memory in the Age of AI Agents](https://arxiv.org/abs/2512.13564)**, December 2025: organizes the field around forms, functions, and dynamics. Use this as a taxonomy rather than treating episodic/semantic/procedural labels as a complete architecture.
- **[Hindsight: Retain, Recall, Reflect](https://arxiv.org/abs/2512.12818)**, December 2025; [full text](https://arxiv.org/html/2512.12818v1): separates world facts, agent experience, synthesized observations, and opinions. Transfer the separation between evidence, synthesis, and beliefs. Its conversational evaluation does not establish all production governance/deletion behavior.
- **[A-MEM](https://arxiv.org/abs/2502.12110)**, February 2025: dynamically links notes and evolves contextual representations. Useful for derived associations and thematic organization, with explicit source dependencies and versioned updates.
- **[MIRIX](https://arxiv.org/abs/2507.07957)**, July 2025: distinguishes multiple memory types and includes multimodal experiences. Supports retaining resources and procedural/episodic structure rather than flattening everything into facts. Its use of multiple agents is not a requirement for this design.

### Temporal state and consolidation

- **[Zep / Graphiti](https://arxiv.org/abs/2501.13956)**, January 2025: temporal knowledge graphs integrate conversational and business data while preserving historical relationships. Supports explicit temporal validity and provenance.
- **[SimpleMem](https://arxiv.org/abs/2601.02553)**, January 2026; [full text](https://arxiv.org/html/2601.02553v1): self-contained memory units, background consolidation, and adaptive query-aware retrieval. Adopt coreference resolution, relative-time normalization, and different retrieval granularities. Treat its compression claims as experimental findings rather than a guarantee of losslessness for arbitrary evidence.
- **[EverMemOS](https://arxiv.org/abs/2601.02163)**, January 2026; [full text](https://arxiv.org/html/2601.02163v1): episodes/facts are organized into thematic structures, with time-bounded foresight. Adopt thematic derived views and explicit temporary plans/states. Foresight and profile behavior are partly demonstrated qualitatively rather than fully covered by reasoning benchmarks.
- **[TEM: Temporal State Tracking Memory](https://arxiv.org/abs/2610.21900)**, October 15, 2026; [full text](https://arxiv.org/html/2610.21900v1): preserves fact versions and renders historical status with retrieved evidence. Important limit: its update rule assumes single-valued updates arriving in source order, so it does not solve delayed evidence, concurrent valid values, or within-session conflicts. Large label gains appear in controlled state-update experiments; the public LoCoMo comparison shows little incremental benefit from labels alone. Adopt explicit temporal status, not the simplistic update rule wholesale.
- **[The Epistemics of Agent Memory](https://arxiv.org/abs/2609.33013)**, September 26, 2026: investigates consolidation quality, reversibility, and governance, and reports a negative result on a proposed metric's ability to predict real transfer. Treat consolidation metrics as hypotheses requiring downstream validation; do not optimize a surrogate without checking its usefulness.

### Ontology and context compatibility

- **[Grounding Agent Memory in Contextual Intent / STITCH](https://aclanthology.org/2026.findings-acl.584/)**, ACL Findings, July 2026; [preprint](https://arxiv.org/abs/2601.10702), [project/code](https://github.com/Seattleyrz/contextual-intent): goal, action type, and salient entity types help suppress semantically similar but context-incompatible history. Adopt task/environment/applicability context and evaluate on CAME-Bench.
- **[Ontology-Grounded Project Memory for Coding Agents](https://arxiv.org/abs/2608.13662)**, August 13, 2026; [full text](https://arxiv.org/html/2608.13662v1), [artifacts](https://github.com/Trivyn/moosedev): typed records improve completeness, missing-relationship queries, and supersession traversal; ordinary relevance retrieval was broadly comparable. This is a limited case study using a proprietary engine, with capture quality and agent-family constraints. The transferable result is the distinction between ranked relevance and exact structural operations, not universal graph superiority.
- **[PROV-O](https://www.w3.org/TR/prov-o/)** and **[SHACL](https://www.w3.org/TR/shacl/)**: established models for provenance and graph constraints. Borrow their concepts; full RDF/OWL/SPARQL adoption is not a prerequisite.

### Learning and evaluation

- **[AgeMem](https://arxiv.org/abs/2601.01885)**, January 2026: exposes memory operations as actions and learns unified short-/long-term management. Supports a coherent memory-operation API, while trained management policy remains a later step.
- **[MemRL](https://arxiv.org/abs/2601.03192)**, January 2026: separates semantic relevance from learned usefulness using outcome feedback. Record utility independently of truth or source authority.
- **[Hindsight Memory-PRM](https://arxiv.org/abs/2608.29605)**, August 30, 2026; [full text](https://arxiv.org/html/2608.29605v1): uses operation traces, retrievals, citations, and controlled interventions for memory credit. Useful direction for later offline policy learning. Its own limitations include domain schema design and insufficient stress on forgetting/deletion.
- **[Dual-Layer Agentic Memory](https://arxiv.org/abs/2608.22215)**, August 2026: explores selective write routing and parametric consolidation. Adopt cheap-to-expensive admission/routing experiments; defer internalizing tenant knowledge into weights until editability, attribution, and deletion semantics are established.
- **[Beyond Downstream QA / FEB-30](https://arxiv.org/abs/2610.22209)**, October 15, 2026; [full text](https://arxiv.org/html/2610.22209v1): directly inspecting stored fact evolution exposes failures hidden by correct final answers. Its 30 synthetic trajectories are useful diagnostics, not a broad statistical ranking or a complete episodic/procedural benchmark.
- **[LongMemEval-V2](https://arxiv.org/abs/2605.12493)**: include longer-term agent-memory evaluation beyond legacy conversational benchmarks.
- **[MemoryAgentBench](https://arxiv.org/abs/2507.05257)**: includes retrieval, test-time learning, long-range understanding, and selective forgetting.
- **[Mem2ActBench](https://arxiv.org/abs/2601.19935)**: evaluates whether memory is applied to tool selection and parameter grounding rather than merely recalled in answers.
- **[Infini Memory](https://arxiv.org/abs/2606.10677)**: maintainable topic documents are another representation worth testing against derived summaries; do not assume one representation must serve every query.

## What #1186 enables, and what it does not

Pinned contracts:

- [Generated producers](https://github.com/antflydb/antfly/blob/d227ec2811235d618b8e50d86ab4b1472b207cc4/zig/GENERATED_PRODUCERS.md).
- [Grouped sources](https://github.com/antflydb/antfly/blob/d227ec2811235d618b8e50d86ab4b1472b207cc4/zig/GROUPED_SOURCES.md).
- [Resolution and curation](https://github.com/antflydb/antfly/blob/d227ec2811235d618b8e50d86ab4b1472b207cc4/zig/RESOLUTION.md).

### Reuse these primitives

1. **Constrained producers:** schema validation, bounded batching, repair, source-aligned generated extraction, and explicit decision evidence modes.
2. **Canonical identity:** recorded resolution decisions, adjudication, reversible redirects, distinct pins, suppression, and shared destination-owned corrections.
3. **Conversation processing:** ordered bounded groups, prior-segment artifacts, durable finite invalidation, per-unit provenance, and retirement/replay behavior.
4. **Publication correctness:** source/configuration/policy revision fences, durable receipts, and distinguishable primary versus derived visibility.

Do not build a second model-provider client, resolver, or crash-recovery system in memoryaf.

### Preserve the contract boundaries

- Entity identity is different from assertion truth. A merge does not mean one deployment decision supersedes another.
- Grouping is within one table; prior context is bounded to configured earlier segments.
- Grouped invalidation is deliberately finite and does not recursively extend to an entire thread.
- Application fields such as `replaces` and `retracts` require application semantics; Antfly does not rewrite them automatically.
- Adjudication examines the best deterministic candidate, rather than arbitrating a candidate set.
- Candidate rejection does not disambiguate identical rendered keys. Homonym handling remains an explicit design requirement.
- Candidate description changes do not silently reconsider every committed identity decision; explicit re-resolution is required.
- Committed replay is stable, but inference execution is not exactly once: a crash before publication may repeat a call.
- Token probabilities and constrained verdicts are not measured factual correctness or identity precision. In verdict-only mode, selected values of one are verdict encodings, not calibrated confidence.
- Server destination-namespace curation and native/Lite resolver-local curation have different documented atomicity scopes; do not promise cross-mode equivalence beyond the contract.

## Proposed memory ontology

Use a small versioned ontology, retaining episodic/semantic/procedural as user-facing categories while separating internal object roles.

| Object | Meaning | Required information |
| --- | --- | --- |
| Evidence | Source message, document version, tool result, or observation | Source ID/version, author, timestamp, spans, access policy |
| Entity | Person, project, service, component, etc. | Stable identity, type, aliases, resolution provenance |
| Assertion | A source statement or system inference | Subject, predicate, value, scope, modality, validity, supporting evidence |
| Episode | Coherent task/event involving observations and actions | Goal, participants, environment, sequence, outcome |
| Procedure | Reusable guidance | Preconditions, steps, expected outcome, applicability, supporting episodes |

Summaries, profiles, thematic collections, and current-state answers should initially be derived views. Preserve their dependency references so they can be invalidated and regenerated.

### Orthogonal assertion dimensions

- **Epistemic role:** reported, observed, inferred, hypothesized.
- **Modality:** actual, planned, desired, conditional, hypothetical.
- **Lifecycle:** active, disputed, superseded, retracted.

Keep extraction/model confidence, identity confidence, source authority, assertion belief strength, and retrieval utility distinct. Do not collapse these into a single `confidence` value.

An assertion needs, at minimum, versioned equivalents of:

```text
id, subject_ref, predicate, value_or_entity_ref
scope, applicability, epistemic_role, modality, lifecycle
valid_from, valid_to, recorded_from, recorded_to
evidence_refs, supersedes_refs, contradicts_refs
ontology_version, producer_version, reconciliation_policy_version
```

Unknown validity must remain unknown; avoid inventing exact dates from ambiguous text. Relative dates must retain the source timestamp/timezone used for normalization.

### Ontology policy

- Begin with JSON-based definitions and validation, using predicate domain/range, cardinality, temporal behavior, and applicability rules.
- Start with a software-team pack: component/service, decision, constraint, incident, experiment, procedure, and outcome.
- Initial edges: `affects`, `supported_by`, `supersedes`, `contradicts`, `resolved_by`, and `requires`.
- Namespace domain-specific predicates and version schema/policy changes.
- Models may propose additions; admitted changes require an explicit migration/reprocessing policy and evaluation.
- Do not introduce arbitrary new predicates silently on every ingestion.
- Preserve interoperability options with PROV-O/SHACL without requiring a full ontology reasoner for the first implementation.

## Temporal assertion and belief management

Maintain both valid time (when a statement applies) and recorded time (when memoryaf learned/revised it). Preserve historical evidence according to retention policy; append-only history must not override explicit deletion obligations.

Candidate conflicts should be grouped by something like:

```text
tenant + canonical subject + predicate + applicability scope
```

Predicate policy determines whether differing values conflict. Single-valued deployment guidance and multi-valued responsibilities must behave differently. Environment, version, branch, role, and task can make apparently competing assertions simultaneously valid.

Reconciliation operations should include create, reinforce, dispute, supersede, and retract. A source edit/retraction and a real-world change are different operations. Record evidence, policy version, selected operation, and revision preconditions. Apply accepted changes with concurrency protection using existing Antfly transactions/primitives.

Replaying an accepted decision must preserve it. Re-evaluation against a changed policy or new evidence must be explicit and traceable. Authority policy belongs to memoryaf/domain configuration rather than a hard-coded universal rule that the newest or highest-scoring sentence wins.

## First-class memory service and API

### Service boundary

The public entry point is `/memory/v1`, independently versioned from `/db/v1`. Memoryaf remains the product name. The native first-party service is optionally enabled and requires no memory extension installation. A memory operation has the same policy, authorization, provenance, and completion semantics through HTTP, SDKs, MCP, or the direct embedded interface.

```text
HTTP /memory/v1       SDKs       MCP adapters       Embedded calls
          \            |            |                  /
                    Shared memory service
          space policy / assertions / recall / lifecycle
                              |
          Antfly documents, transactions, managed producers,
                resolvers, graph, search, inference
```

The memory service sits above the generic engine. Memory-specific meanings such as dispute, authority, and supersession belong in this service and its domain policy, not Raft/index internals. Extensions remain useful for custom ontology packs, connectors, experimental policies, and domain-specific memory tools.

Implement the memory operation/policy layer as a native Zig module that can run with the embedded engine without importing server-only routing or extension runtime code. HTTP authentication/routing and MCP tool adaptation belong in server/protocol layers; embedded bindings invoke the same operations with explicit execution context. Generated Go/Rust/Python/TypeScript SDKs or embedded bindings are clients of that implementation, not independent memory engines. Embedded operation requires neither an HTTP server nor Wasmtime.

### End-state scope and retirement

- One memory implementation, one durable memory schema and policy authority, and one versioned public operation contract.
- Retire the Rust/WASM memoryaf package and its memory-specific manifests, handlers, and deployment/documentation paths. Generic Antfly extensions remain supported independently.
- Retire the Go memoryaf handler/server/dashboard implementation. Do not retain it as a fallback service or implement feature parity against its old API.
- Expose memory MCP tools as thin first-party adapters over the native service. Their contract follows `/memory/v1` semantics, not the old extension ABI.
- Rewrite docsaf and Codex consumers to target the new native/remote contract. Preserve required product semantics and source provenance, rather than old implementation details, table layouts, or tool payloads.
- Import existing data only if there is an identified requirement. Such work is a bounded one-time importer with an explicit source/target cutover, never dual writes, bidirectional synchronization, or a permanent compatibility backend. Preservation of legacy memory IDs/routes is not a v1 requirement.
- Completion includes removing obsolete implementation code, examples, dependencies, tests, and docs where specific to the retired memory services. Generic engine/extension functionality and unrelated Go/Rust clients remain outside that removal scope.

### Initial route proposal

These routes describe the proposed contract, not existing endpoints. Final naming should follow Antfly's API conventions.

```text
POST   /memory/v1/spaces
GET    /memory/v1/spaces/{space}
PATCH  /memory/v1/spaces/{space}
POST   /memory/v1/spaces/{space}/observations
POST   /memory/v1/spaces/{space}/assertions
POST   /memory/v1/spaces/{space}/recall
GET    /memory/v1/spaces/{space}/memories/{id}
GET    /memory/v1/spaces/{space}/memories/{id}/history
POST   /memory/v1/spaces/{space}/corrections
POST   /memory/v1/spaces/{space}/forget
POST   /memory/v1/spaces/{space}/outcomes
GET    /memory/v1/spaces/{space}/operations/{id}
```

- `observations` accepts source evidence with stable identity/version and idempotency keys.
- `assertions` accepts externally produced structured claims, provenance, producer identity, and authorized explicit lifecycle operations. These are attributed assertions, not automatically trusted truth; apply the admitted space policy.
- `recall` accepts task context, token budget, and valid/recorded-time selectors. Return evidence references, uncertainty, temporal status, and explicit freshness/completeness information.
- `corrections` records evidence-backed explicit revisions under authorization and revision preconditions.
- `forget` has explicit selection, scope, retention, and non-resurrection semantics distinct from ordinary supersession.
- `outcomes` records task results and used-memory references without changing assertion truth by itself.

Mutations identify the accepted operation and source/configuration generation. Long-running processing exposes durable operation status, stage completion, structured failure/retry information, and a visibility target. Primary evidence acceptance, assertion reconciliation, and index readiness are separate states. Requested waits respect deadlines; asynchronous acceptance never pretends derived memory is already visible.

Transport retries use idempotency keys; the key's scope and request fingerprint detect conflicting reuse. Async workers retain admitted policy/model identities and check revision preconditions before publication. Operations and status reads use the same authorization boundary as the space and its evidence. Provide SDK operation helpers and a common embedded operation/status interface rather than making Codex poll HTTP internally.

### Memory spaces and authorization

A space is a named memory-policy/data boundary, explicitly bound to an Antfly database and namespace with identified backing resources. A memory space is not an additional identity system or an unchecked caller-supplied user ID. Resolve space IDs within the authenticated database/tenant context; cross-space access requires explicit grants. Space authorization cannot widen underlying resource access.

Each space defines ontology/version, applicability and predicate rules, source authority, retention, extraction ownership, processing features, model-role bindings, budgets, and an authorized background execution identity. Derive callers from authentication context; treat agent/session/task IDs as scoped metadata, not authorization credentials. Expose effective configuration and readiness separately from secrets. Space creation is explicitly authorized resource provisioning; model-free defaults do not justify an unauthenticated shared default space.

## Feature-based model requirements

**A space does not require a decider, generator, extractor, and embedder merely to exist.** Require capabilities for enabled features and admitted producer paths. Model-free evidence storage, external assertion ingestion, lexical recall, filters, history, and authorized explicit corrections must work without loading an ML model. This does not imply automatic fact extraction or automatic contradiction detection without a configured implementation.

| Enabled feature/path | Required capability |
| --- | --- |
| Evidence storage and externally supplied assertions | No model; schema, provenance, and policy validation still apply |
| Lexical recall, filters, history, explicit corrections | No model |
| Semantic recall | Compatible embedding configuration, or compatible externally supplied document and query vectors |
| Entity/relation extraction | Qualified extractor, which may be generator-backed |
| Managed conversation-to-assertion distillation | Qualified structured extraction pipeline, commonly a generator |
| Model-assisted reconciliation or identity adjudication | Qualified decider, which may be generator-backed |
| Summaries and procedural synthesis | Qualified generator |
| Deterministic reconciliation | No model; explicit rules, authority, cardinality, and applicability policy |

These are roles, not four distinct model processes. One admitted model can satisfy multiple roles; each role must be independently qualified on its task, schema, context limits, and evidence mode. A generator's structured output or verdict encoding is not calibrated factual confidence. Entity extraction and assertion distillation remain different operations even if one model serves both.

### Processing modes and extraction ownership

- **External:** accept evidence and client-produced assertions; no automatic raw-to-assertion distillation. Indexing, configured entity enrichment, deterministic reconciliation, and recall may still run if enabled.
- **Managed:** distill observations through an explicitly configured and permitted extraction pipeline.
- **Hybrid:** accept both, with explicit producer/source ownership and idempotency rules determining which inputs receive managed distillation.

Hybrid mode must identify a producer path per source/event or admitted source class. It must not independently extract the same evidence after a client already supplied its assertions unless an explicit parallel-evaluation policy keeps outputs separate. Source/evidence links allow later reprocessing without duplicate authoritative claims.
The shared assertion admission path enforces source ownership on primary evidence
and every alternative support set. Client-produced assertions cannot cite managed
evidence in any branch, whether submitted with new observations or through the
assertions endpoint. The managed executor supplies its internal producer context
to the same validator; a client-supplied producer label cannot select that path.
Managed generation has stage-specific ownership plans, reconstructed from immutable
observation metadata at execution and publication. Distillation marks client-owned
observations as context-only; they may disambiguate a claim but cannot independently
support a second authoritative extraction stream. Every primary and alternative
support branch must cite a current managed observation. Entity enrichment and
summary/procedural synthesis may use current client-owned observations. Prior
context never supplies a current root for any stage. The shared stage validator
rejects cross-stage output kinds before aggregation and rechecks the final output
before publication; neither model-authored kinds nor producer labels grant a stage.
The full admitted inference input plan remains a conjunctive privacy/retention
dependency, including inputs used only as context.

Codex initially uses external or hybrid mode: its authenticated model client supplies claims, while Antfly handles enabled indexing/entity processing and deliberately migrated reconciliation. Existing Codex settling, forgetting, source-note ownership, and access rules remain explicit compatibility requirements.

### Effective model bindings and profiles

Deployment configuration may provide named model resources and recommended profiles. Spaces select enabled features and resolve deployment defaults plus explicit overrides into an effective versioned configuration. Do not make an ambient change of defaults silently alter an existing space's behavior: applying changed bindings is an explicit configuration-generation transition. Allow explicitly disabling an inherited feature/binding.

Conceptual configuration (not a committed wire schema):

```yaml
processing: hybrid
features:
  semantic_recall: true
  entity_resolution: true
  assertion_distillation: false
  reconciliation: deterministic
  summaries: false
models:
  embedder: embeddings-default
  extractor: entities-default
```

Keep model-role bindings separate from memory semantics. The configuration above still needs ontology, authority/cardinality/temporal rules, source ownership, namespace binding, and budgets. Entity resolution may be deterministic; model adjudication is an additional explicitly enabled policy, not an unconditional decider requirement.

Expose resolved model revisions/specification identities, enabled capabilities, policy/ontology versions, producer paths, processing generation, and stage/index readiness. Managed credentials remain secret references with an authorized execution identity, not plaintext fields returned from space inspection. Codex session credentials do not become persistent service credentials.

Profiles are convenience configurations, not different protocols:

- **Minimal/external default:** model-free ingestion, explicit lifecycle operations, and lexical recall.
- **Managed profile:** explicit feature selection and recommended compatible bindings, enabled only when dependencies are admitted.

### Admission, runtime failures, and reconfiguration

1. At configuration admission, reject enabled paths with missing/unsupported model roles, schemas, dimensions, permissions, or execution capabilities. Resolving a valid model resource need not imply keeping it loaded; distinguish configuration validity from runtime availability.
2. Runtime load/resource/provider failures expose pending, retryable, or failed processing with bounded budgets. If configured for asynchronous durable capture, observations may be accepted while enrichment is pending. Calls requesting stronger completion must report whether the requested stage/visibility target was met.
3. Never convert model/query failure into successful empty recall, fabricated confidence, or an unreported substitute model. Lexical fallback, model cascades, and alternative producers must be explicit policies; return the actual path and reduced readiness when applicable. Required feature admission is not bypassed by a fallback that cannot satisfy the requested contract.
4. A model-free space does not require downloading/loading an unused model, and failures of disabled features cannot block basic storage/lexical operations.
5. Version model, ontology, policy, and source fingerprints. Configuration edits use revision preconditions and define whether new inputs only or explicit backfill/re-evaluation are affected. Existing committed judgments are not silently rewritten.
6. Embedder changes build a compatible new index generation before the serving cutover; external vectors carry compatible model-space identity and dimension. Do not mix incomparable vector spaces or presume supplied document vectors solve query embedding.
7. Separate idempotent recovery replay from explicit recomputation. In-flight work cannot publish through a superseding configuration/source generation; preserve auditable accepted history and forgetting fences during reprocessing.

## Ingestion and consolidation

Proposed flow:

```text
source events / docsaf documents / tool results
  -> idempotent evidence ingestion
  -> bounded ordered episodes/groups
  -> constrained extraction with attribution, modality, and source spans
  -> canonical entity resolution
  -> assertion validation and reconciliation
  -> searchable assertion/episode views
  -> asynchronous summaries, profiles, and procedures
```

Use #1186 for bounded conversation context and execution. Do not assume arbitrary generator output is already a fully maintained assertion table; materialization and reconciliation must be explicitly implemented and qualified.

Long-lived conclusions may depend on old evidence outside grouped prior-context horizons. Start with a memoryaf dependency index and durable work queue; reuse Antfly replay/artifact machinery where supported. Track dependency versions and fence stale publication. Updating or deleting one supporting source must reconcile that contribution while retaining independent support from others.

Consolidation should create derived summaries/procedures without erasing evidence needed for corrections or historical questions. Route routine inputs through cheap checks and escalate uncertain extraction/reconciliation selectively. Retention, compression, and promotion are separate policies.

## Recall and structural query design

Replace graph-result appending with a unified recall pipeline:

1. Identify query intent: current state, history, explanation, procedure, enumeration, or exploration.
2. Apply authorization and explicit scope constraints.
3. Resolve query entities through Antfly's serving resolver API.
4. Retrieve lexical, vector, temporal, and graph candidates as appropriate.
5. Validate lifecycle/applicability against authoritative assertion state, independently of which versions happened to be retrieved.
6. Rerank combined candidates and deduplicate redundant evidence.
7. Assemble a token-budgeted context with citations, historical labels, unresolved conflicts, and freshness/completeness metadata.

Use structured, paginated queries for questions such as:

- All accepted constraints affecting a component.
- Decisions with no recorded rationale.
- What replaced an earlier decision.
- Which procedures depend on a superseded assumption.

Top-k retrieval cannot establish completeness or absence. Report absence only within the caller's accessible, recorded corpus, and expose truncation or incomplete enumeration explicitly.

Possible application API:

```text
observe(events, source, scope)
recall(query, task_context, token_budget, valid_at, known_at)
record_outcome(task_id, result, used_memory_ids)
```

Map these operations to the first-party API, SDKs, MCP adapters, and embedded interface above. Define stable source/evidence identity within the new contract; old memory APIs and IDs do not constrain it. A local/Lite deployment requires explicit integration and semantic qualification, not something implied by Antfly Lite's existence alone.

## Memory service versus generic Antfly engine ownership

Memoryaf policies, ontology definitions, lifecycle behavior, and context assembly belong in the shared native memory service. Reusable execution, authorization, storage, transaction, resolver, and artifact capabilities belong in the generic Antfly engine. Reuse declarative managed producers rather than building a parallel inference or recovery system. Ontology packs and provider/connector adapters may specialize admitted service configuration; support for executing arbitrary custom memory-policy plugins is not required for v1 and must not create a second memory authority.

| Capability | Memoryaf owns | Antfly owns |
| --- | --- | --- |
| Capture | What to retain; ontology; attribution/modality; episode policy | Constrained execution, source alignment, budgets |
| Entity identity | Domain identity policy and review UX | Resolution, redirects, pins, suppression, curation persistence |
| Belief revision | Contradiction, authority, applicability, supersession | Transactions, revision fences, durable artifacts |
| Consolidation | Summary/procedure policies and quality gates | Artifact execution and reusable dependency primitives |
| Recall | Intent, temporal policy, context assembly, abstention | Search, filters, graph traversal, reranking, pagination |
| Retention | Expiration, archival, forgetting, retraction policy | TTL, deletion, index cleanup, durable execution |
| Learning | Task-specific rewards and policy evaluation | Inference and telemetry primitives |

### Antfly follow-ups to qualify

1. **Multi-candidate identity arbitration and safe homonym handling.** Build tests around aliases, same-name distinct people/services, and conflicting descriptions. Extend the reusable resolver if current best-candidate behavior cannot meet the requirements. Avoid normalization-only identity collisions.
2. **Cross-document derivation dependencies beyond grouped horizons.** First exercise existing artifact/replay/transaction primitives. Add a bounded dependency/invalidation primitive only for demonstrated reusable gaps. Maintain revision-fenced publication and distinct primary/derived visibility.
3. **Query completeness and readiness contracts.** Confirm existing query/graph APIs expose enough pagination, truncation, and derived-visibility information for exact structural memory operations; extend generic contracts only where necessary.

Do not add hard-coded belief semantics, software-team ontology classes, or memory-specific RL policies to Antfly core.

## Access and correction behavior

Before expanding derived team memory, make the access contract consistent across lookup, explicit filters, graph traversal, summaries, entity inspection, and procedures.

Historical observations in the **Go package**, retained as evidence for native-service authorization tests rather than work to maintain or repair that package:

- [`buildFilterQuery`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf/handler.go#L311) adds team-or-owner filtering by default, but an explicit visibility value takes a separate branch that does not retain that default owner restriction.
- [`queryMemoryInTable`](https://github.com/antflydb/antfly/blob/70fb8dd0ba9b5fd2f6477dd2bc8d91adf4148b3a/go/pkg/memoryaf/handler.go#L454) performs direct-ID lookup without applying the same visibility filter.

These are code-level findings, not an end-to-end exploit assessment; behavior depends on surrounding authentication and Antfly authorization configuration. Test the new native service's lookup/filter/traversal boundaries directly. Fixing or maintaining the retired Go implementation is outside this feature's scope.

Derived summaries must not disclose inaccessible inputs. Removing a source's access or deleting evidence must affect derived recall according to an explicit policy. Source suppression, identity suppression, and forgetting a user's content are different operations and should not be conflated.

## Outcome-based learning

Record retrieval candidates, selected evidence, citations, policy/model versions, token costs, and task outcomes. Learn usefulness separately from truth: a previously successful procedure can become invalid when its preconditions change.

Begin with offline ablations and simple utility-aware reranking. The opt-in `utility_weight` recall boost and the brief's utility term are that first reranking step; they count retained, readable outcomes only. Later investigate memory-operation policies and counterfactual credit using isolated evaluation copies. A cited memory is evidence of use, not proof that it caused success. Do not run destructive credit-assignment interventions against production memory.

Defer parametric consolidation of tenant knowledge until external memory semantics are reliable and editability, attribution, privacy, and deletion tradeoffs are understood.

## Original implementation and evaluation checklist

This preserves the original rollout and qualification plan. The native contracts
and Codex migration sections above describe the implemented service; consumer
cutover and comparative model/product evaluations require separate qualification.

### Phase 1: First-party service contract, spaces, evidence, and identity

- [ ] Define the shared service operation/context contract and `/memory/v1` OpenAPI, SDK, MCP, and direct embedded adapters.
- [ ] Define space database/namespace binding, authorized source/producer ownership, and revisioned effective configuration.
- [ ] Implement model-free defaults and feature-to-capability admission; expose operation and readiness status.
- [ ] Implement one native Zig memory module shared by server and embedded operation; keep transport and server-only dependencies outside it.
- [ ] Map #1186 operations to the native service's engine interface with bounded background work, revision fences, cancellation, and publication status.
- [ ] Specify the removal/cutover of Rust/WASM and Go memory implementations; add a one-time data importer only for an identified need.
- [ ] Define versioned source/evidence and ontology contracts.
- [ ] Add idempotent event ingestion and explicit producer versions.
- [ ] Preserve source versions/spans, speaker attribution, and access scope.
- [ ] Implement the service's entity lifecycle through managed extraction/resolution using #1186, without reproducing the old manual entity-maintenance subsystem.
- [ ] Define source/evidence identity and provenance for the new service independently of legacy memory IDs and layouts.
- [ ] Qualify homonym, alias, and access-control behavior.

### Phase 2: Temporal assertions

- [ ] Implement assertions, modality, validity/recorded time, and lifecycle.
- [ ] Define predicate cardinality and applicability semantics.
- [ ] Implement evidence-backed reconciliation and a current-state view.
- [ ] Record revision-fenced decisions and explicit re-evaluation.
- [ ] Handle out-of-order evidence, source corrections, disputes, and retractions.

### Phase 3: Recall and structural answers

- [ ] Add task-aware, token-budgeted recall with unified reranking.
- [ ] Carry temporal status, citations, uncertainty, and freshness into evidence rendering.
- [ ] Support exact paginated structural queries and explicit completeness semantics.
- [ ] Compare against current memoryaf, simple hybrid RAG, and mem0 under controlled settings.

### Phase 4: Consolidation and learning

- [ ] Add derived episode/thematic summaries with dependency tracking.
- [ ] Add procedures with preconditions and supporting outcome records.
- [ ] Propagate changes beyond finite grouped replay horizons through explicit dependencies.
- [ ] Add offline utility tuning and evaluate learned management only after establishing baselines.
- [ ] Qualify remote and local/Lite execution separately where supported.

### Product cutover and retirement

- [ ] Switch Codex and docsaf consumers to the new service contract and disable their superseded memory paths.
- [ ] Remove `extensions/memoryaf` and `go/pkg/memoryaf` as supported implementations, including memory-specific packaging, standalone servers, fallback paths, and obsolete dependencies.
- [ ] Replace affected examples and documentation with `/memory/v1`, SDK, MCP-adapter, and native embedded usage.
- [ ] If data import is required, execute a bounded import/cutover with no continuing dual-write or synchronization contract.
- [ ] Run the new service acceptance suite without depending on either retired implementation.

## Evaluation plan

Use complementary layers rather than one leaderboard score:

| Layer | Evidence / tests |
| --- | --- |
| Stored-state correctness | FEB-30-style fact trajectories; inspect assertions after every ingestion |
| Retrieval | Supporting-evidence recall/precision, exact identifiers, entity ambiguity, scope compatibility |
| Temporal/context reasoning | LongMemEval-V2, CAME-Bench, current versus historical state |
| Memory use in actions | Mem2ActBench and real coding/operations tasks |
| Lifecycle correctness | Selective forgetting, retraction, source drift, concurrent changes |
| Operational correctness | Restart/replay, stale callbacks, merge/unmerge, derived visibility, deletion without resurrection |
| Efficiency | Ingestion/maintenance cost, inference usage, latency, storage, context tokens |

For comparisons, pin system versions and hold extraction/answer models, token budgets, prompts, and judging rules constant where possible. Record native product configurations separately from controlled comparisons. Include no-memory, full-context where feasible, simple hybrid retrieval, current memoryaf, and incremental feature ablations. Freeze held-out tests before tuning and verify that the memory tool actually executed.

Do not claim that improved QA alone proves correct memory maintenance. Conversely, correct stored assertions do not prove successful retrieval or action grounding.

## Acceptance criteria

- [ ] Exactly one native Zig memory-policy implementation serves HTTP, SDK, MCP, and embedded consumers; neither legacy memory implementation is a supported backend or fallback.
- [ ] Embedded memory runs without an HTTP server, Wasmtime, the Go memory server, or the Rust memory extension package.
- [ ] Codex/docsaf consumers and shipped documentation target the new service; obsolete memory implementations and memory-specific deployment paths are retired.
- [ ] `/memory/v1`, SDK, MCP, and embedded adapters share one policy implementation and equivalent authorization/lifecycle semantics.
- [ ] A minimal space stores evidence/external assertions, supports history and explicit corrections, and performs lexical recall with no model installed or loaded.
- [ ] Enabling a feature validates only the roles required by its admitted producer path; missing/unsupported dependencies return clear configuration errors.
- [ ] One qualified model can fill multiple roles; unused/disabled roles do not impose runtime dependencies.
- [ ] Space inspection exposes effective versioned bindings, capabilities, producer ownership, and readiness without disclosing credentials.
- [ ] External/managed/hybrid modes prevent duplicate authoritative extraction and preserve attributed externally generated claims.
- [ ] Async acceptance, reconciliation completion, and search visibility are distinguishable; retries are idempotent and failures cannot become apparent success/empty recall.
- [ ] Configured fallbacks/cascades report the actual execution path; no silent model substitution or implicit capability downgrade occurs.
- [ ] Binding/policy changes are explicit fenced generations; embedder transitions do not mix vector spaces or silently rewrite historical judgments.
- [ ] The deployment-guidance example yields correct current and historical answers despite late import of old evidence.
- [ ] Proposed/hypothetical statements do not silently become established facts.
- [ ] Predicate cardinality and applicability allow legitimate simultaneous values.
- [ ] Every derived assertion/procedure can identify its supporting evidence and producing policy/version.
- [ ] Source edits, retractions, deletions, and identity corrections reconcile dependent outputs without removing independent support.
- [ ] A source correction outside the grouped horizon invalidates affected long-lived conclusions through explicit dependencies.
- [ ] Concurrent reconciliations cannot silently overwrite newer accepted decisions.
- [ ] Restart/replay reuses committed decisions and cannot resurrect deleted or superseded contributions through stale callbacks.
- [ ] Same-name distinct entities have an explicit safe path; uncertainty is exposed rather than merged away.
- [ ] Structural queries return complete accessible sets or explicitly indicate pagination/truncation/incompleteness.
- [ ] Historical status comes from authoritative version state, not merely the retrieved subset.
- [ ] Private evidence is not exposed through lookup, graph expansion, entity inspection, or derived summaries/procedures.
- [ ] TTL expiration, historical supersession, identity suppression, and explicit forgetting have distinguishable tested semantics.
- [ ] Published comparisons include state correctness, downstream task quality, latency, and total ingestion/maintenance/recall cost.

## Recommended first deliverable

Deliver the native Zig memory module with a model-free space, idempotent external evidence/assertion ingestion, lexical recall, operation/readiness status, and matching `/memory/v1` and direct embedded semantics. Then enable one qualified managed profile and exercise an evidence-backed temporal assertion example through #1186's producers/resolvers using deterministic state-evolution fixtures and the Codex consumer tests. The new service is the sole implementation target; retirement of Rust/WASM and Go memory services is part of product completion.

## Compatibility with the Codex Antfly integration

Related implementation: [antflydb/codex ANTFLY_INTEGRATION.md](https://github.com/antflydb/codex/blob/antfly/integration/ANTFLY_INTEGRATION.md), updated against [pinned revision a2d59cfb01](https://github.com/antflydb/codex/blob/a2d59cfb01/ANTFLY_INTEGRATION.md) and the [October 21 integration review](https://github.com/antflydb/antfly/pull/1227#issuecomment-6327590919). The earlier design investigation used a0793a7b; it is not the current integration baseline. This document contains both an original plan and subsequent as-built findings; prioritize the as-built contracts and verify actual code before migrating.

The Codex integration is a reference implementation and potential first consumer of this memoryaf work. It already implements much of the application-level behavior this issue aims to generalize:

- Antfly-backed relational application state plus document tables for searchable history, approvals, and notes, with embedded and remote backends.
- Turn-based claims with thread/turn/cwd provenance, incremental extraction watermarks, leases, retry budgets, within-thread replacement/retraction, and cross-thread supersession.
- Provisional versus settled claims; active-session claims rank lower and cannot displace settled cross-thread knowledge until settling.
- Canonical concepts, query-time resolution, durable synonym merges, descriptions derived from claims, and concept relations.
- Rationale/lesson/constraint `motivates` links and `rejected_in_favor_of` links for alternatives.
- Hybrid search and graph expansion, personalized PageRank with a fallback, and optional historical retrieval.
- Extraction/decision logs and labeled fixtures for supersession, triage, concept identity, relations, and approvals.

### Component boundary

`codex-rs/ext/antfly` (`codex_antfly_extension`) is a **Codex runtime extension**, distinct from the Antfly-hosted Rust/WASM memoryaf package being retired. Codex becomes a consumer of the native memory service, using direct embedded bindings locally and `/memory/v1` remotely. Its Rust client/runtime adapter remains valid; it must not retain an independent generalized memory-policy engine or depend on the retired memoryaf WASM ABI.

Keep Codex session lifecycle, thread persistence, queue/goals, approval enforcement, and runtime credentials in Codex. Move deliberately generalized memory policy into the shared service with authorized engine access. Start Codex in external or hybrid processing mode rather than requiring a service-side generator for its authenticated extraction calls. Approval outcomes can provide evidence/telemetry, but approval authority and memory confidence are separate contracts.

### Preserve these integration contracts

1. **One owner for each extraction path.** The integration deliberately separates prompt-memory stage 1 from the near-real-time claim pipeline. Stage 1 remains the path to `MEMORY.md`; claims have their own extraction pipeline. Migration must select one authoritative claim producer rather than enabling both Codex and background memoryaf extraction over the same input.
2. **Filesystem note authority.** `AntflyMemoriesBackend` indexes changed notes and removes deleted ones; files remain the source of truth. Memoryaf should preserve source references and reconciliation semantics unless an explicit migration changes ownership. Do not silently take over writing `MEMORY.md`.
3. **Credentials and execution policy.** Current claim extraction uses Codex's authenticated model client. The document explains that ChatGPT-account-backed generation is not a table-background producer or embedded-library credential path. #1186's grouped/stateful producers remove some processing limitations, not this authorization boundary. Support externally produced, attributed claims or an explicitly configured permitted generator; do not forward session credentials into unattended background enrichments.
4. **Evidence selection.** Preserve the current exclusions of reasoning, developer messages, and injected host context from memory extraction, along with secret redaction, tool-output limits, memory-mode gates, and ephemeral-session policy.
5. **Settling is a separate axis.** Retain provisional/settled publication stability separately from active/superseded/retracted truth lifecycle and valid/recorded time. A debounce timer or settled session does not prove an assertion is true.
6. **Forgetting without resurrection.** The integration preserves extraction progress when claims are cleared so old history is not immediately re-extracted. Preserve an equivalent durable suppression/progress contract across backfill, model/policy changes, restart, and migration. Fork/revert lineage requires explicit inherited-evidence and retraction rules.
7. **Retain semantic relationships.** Add `motivates` and `rejected_in_favor_of` to the software-team ontology pack; preserve thread/turn attribution and historical links rather than flattening the existing claim graph.
8. **Embedded/remote qualification.** Qualify equivalent memory semantics through direct native bindings and `/memory/v1`, including SQL/document publication, resolver APIs, and backend capabilities. Do not infer equivalence from matching JSON alone. Core application state remains owned by Codex's existing stores.

### How #1186 changes the integration's open work

- The integration's grouped-history request (#1147) maps directly to #1186's ordered grouped sources. Reuse that processing instead of re-materializing complete turns in each consumer, while keeping the finite replay horizon explicit.
- Its request for generator-backed resolver adjudication and description assets now has corresponding #1186 contracts. Port and rerun the actual concept fixtures before replacing the existing judge; the document reports local typed models near chance on those tasks.
- The integration now has reversible curation, cascade suppression, attributed proposals and reject-with-distinction on #1233. The native external verdict contracts preserve those behaviors rather than replacing them with automatic similarity merges.
- Suppression can help with generic concepts, but identity suppression is different from source-content deletion or forgetting.
- Native derived entity views now follow canonical identity reverse indexes and regenerate from retained assertions. This removes the separate manual description-table rebuild from the service design; Codex must still switch its consumer and explicitly reconsider previously committed identities when appropriate.

### Remaining Codex integration qualification

The native assertion model provides structured subject/predicate/value, explicit scope/applicability, modality and epistemic role, valid/recorded time, source-authority policy, structural queries and dependency-aware procedures. The native service now implements outside-verdict supersession, fork/checkpoint/revert lineage, the change feed, stored evaluations and intake screening described above. The acceptance items below qualify the Codex consumer migration. Bounded similarity retrieval does not guarantee complete conflict detection. Model thresholds measured on the integration's small fixtures are baselines to preserve and expand, not universal precision guarantees.

### Integration acceptance additions

- [ ] Run the existing Codex extraction, supersession, concept-merge/relation, and retrieval fixtures through the proposed memoryaf-backed path before switching writers.
- [ ] Preserve rationale/alternative links, source IDs, turn provenance, provisional behavior, and historical queries through migration.
- [ ] Verify note-file changes/deletions reconcile correctly while files remain authoritative.
- [ ] Verify no duplicate extraction and no resurrection after forgetting, including backfill and restart.
- [ ] Test fork/revert lineage, imported old threads, and later-arriving contradictory evidence.
- [ ] Exercise direct embedded and `/memory/v1` remote integration paths, including model-free external assertions, shared native policy semantics, explicit capability checks, and no HTTP/WASM runtime dependency in the embedded path.
- [ ] Keep the integration's fresh-CODEX_HOME persistence gate and application-state behavior unchanged by the memory migration.


### Main integration and constrained-output follow-up (#1223)

The native memory branch incorporates main through `2aed23bb0e`, including
[#1262](https://github.com/antflydb/antfly/pull/1262)'s unified Apache CLI and
`libantfly` packaging, [#1264](https://github.com/antflydb/antfly/pull/1264)'s CI
and inference updates, and the earlier #1246 inference gateway. Native memory
uses the shared physical engine and first-party API under Apache-2.0.
The original constrained-output integration came through `dd49f55102` and merged
[#1223](https://github.com/antflydb/antfly/pull/1223). Memory continues to use shared
constrained-producer schema admission, exact-number validation, bounded JSON
ownership, and provider qualification; it does not maintain a second schema
validator, prior-artifact scanner, renderer, or credential sanitizer. Memory's
explicit bounded evidence/context plan remains independent of the generic prior
artifact window. Its model bindings contain qualified role identities rather than
arbitrary provider credential/configuration trees. HTTP and embedded request
boundaries preserve numeric tokens before typed native parsing, matching #1223's
lossless numeric contract. HTTP, MCP and embedded adapters serialize dynamic memory
bodies with the shared iterative JSON writer, so deeply nested invalid fields
reach normal typed admission instead of exhausting the serialization stack.
Regressions exercise 6,000 nested levels with an extreme numeric literal through
HTTP and the embedded C ABI.

Main now uses topology versions 36–37 for curation provenance and durable proposal
queues. Native service ownership therefore requires version **38** independently
of resolver-namespace support (37); older peers cannot admit private memory tables.
Memory identity corrections forward authenticated actor, revision and time to
shared curation. Free-text reasons are stored separately in bounded, entity-bound
curation records; identity policy retains decision metadata without reason text.
Source/evidence forgetting and expiry retire a reason when either bound identity
loses its support, while preserving applicable redirect/suppression decisions.
Global forgetting immediately removes identity policy; resumable physical cleanup
removes curation content and legacy inline policy behind the permanent fence.
Forgotten identities reject new curation content, including after restart. Suppressing an identity with absorbed aliases defaults to
`absorbed: reject`; callers explicitly choose `release` or `suppress`. Shared
curation removes the affected redirects. Unsuppressing a target does not silently
reattach or unsuppress its former aliases; restoration is explicit and revision
fenced. These choices share the resolver semantics introduced on main.


MCP must preserve exact JSON numeric tokens at the JSON-RPC ingress, tool argument
and structured-result boundaries, before memory's typed admission. Both HTTP and
standalone JSON-RPC transports use the shared lossless parser and iterative
writer. Integer count/dimension arguments accept exact integral decimal and
exponent forms within bounds; fractional, negative and overflowing values reject
rather than truncate or silently default. Regressions cover values beyond binary64
precision, extreme exponents, deep nesting, exact JSON-RPC IDs, and an actual MCP
memory assertion round trip.


### Bounded cleanup and outcome ownership

Entity admission accepts at most 256 direct evidence references, through the same
native gate for external observations and managed publication. Cleanup evaluates
one artifact atomically within the shared 65,536-unit work budget. If a later
artifact exhausts the remaining budget, it rolls back only that artifact's overlay
and state, commits the completed prefix, and resumes at the prior cursor. Both
full-table scrubbing and dependency propagation use this rule; fixed page sizes
alone do not bound support traversal. Earlier oversized entity rows can therefore
be scrubbed without rejecting every attempt at the same page.

Outcomes are immutable, principal-owned feedback records. An identical retry
preserves the original owner and recorded time; changed content under the same ID
returns `MemoryOutcomeConflict` (HTTP 409 / embedded version conflict). A different
unauthorized principal cannot overwrite a prior outcome. Detail text is UTF-8 and
bounded to 64 KiB. Retiring an outcome records a durable ID fence before removing
its content, so source retirement cannot silently release its identity for reuse.
The global forgetting fence rejects new outcomes, including empty-citation
feedback. Receipt replay remains content-free and cannot recreate retired records.

### Shared native provenance and recorded explanations

The [shared provenance requirements in issue #1211](https://github.com/antflydb/antfly/issues/1211#issuecomment-6307482701)
are implemented as native contracts in `common/provenance.zig`. Memory and ordinary
records share versioned resource references: database, namespace, logical table,
immutable table incarnation, kind, row ID, committed revision, and optional content
digest. The optional storage binding permits server table renames while reads
recheck permission against the current logical table. Recreating a table with the
same name cannot resolve an old reference to new content.

An observation may supply `evidence.resource_selector` with a table, row ID and
optional expected revision. Admission authorizes the ordinary row, captures its
exact JSON, revision and digest, and replaces the selector with an immutable
`resource` reference. Callers can also submit an already pinned reference. Supplied
text must match the authorized snapshot. An ordinary row remains authoritative;
importing evidence is an explicit memory admission operation. Merely storing a
trace never promotes its contents into memory.

Native consequential mutations atomically record a versioned decision alongside
publication and the operation receipt. Decisions distinguish the authenticated
initiator and execution principal from caller-declared agents and approvers.
They capture action, status, times, configuration generation, ontology and policy
versions, target versions, and optional workflow and trace/span origins. Caller
metadata cannot claim authenticated actor assurance. Exact configuration records
preserve model and extractor settings. Normalized target, event and artifact
indexes support bounded traversal without rescanning all decisions.

`POST /memory/v1/spaces/{space}/memories/{id}/explain` explains an assertion;
`POST /memory/v1/spaces/{space}/explain` accepts a resource reference, including an
ordinary record, relationship or trace. `revision`, `known_at` and `valid_at`
separate recorded history from temporal applicability. Explanations traverse typed
`retrieved`, `used`, `supported_by`, `generated_by`, `approved_by`, `supersedes` and
other declared edges without treating retrieval as evidence of use. Native
assertion support alternatives remain separate in the assertion payload. Outcome
usage links select memory as known when the outcome was recorded.

Generated assertion and entity explanations include their conjunctive generation
inputs as `supported_by` edges and exact frozen context revisions as `depends_on`
edges. Verdict-operation explanations use the independent judgment artifact,
including its retained rationale; retired or missing judgment detail marks history
incomplete. New causal edges are deduplicated against factual edges in linear
work. This explains the actual retention dependencies even when the judge omitted
them from factual citations or they arrived in a separate observation.

Every resource edge is authorized separately. Assertion payloads and captured
proposal dependencies apply reference redaction too, so a hidden target cannot
leak through raw support arrays alongside a redacted edge. The HTTP reader checks current
ordinary-table permissions and rejects unsupported row-filter policies; memory
permission alone does not grant business-table access. Embedded reads use the
local database owner's authority. Missing and denied targets share a redacted
edge result. Detailed trace expiration leaves the minimal native admission
decision available, with a missing-detail flag. Changed ordinary rows cannot
silently replace historical evidence: current recall excludes the old support,
while authorized historical explanations can use the admitted exact snapshot.
Deletion retires dependent evidence; loss of access hides it from that reader
immediately. A worker credential denied access cannot erase another principal's
support. Independent support can keep an assertion available. Background checks use the saved execution identity,
scan at most 16 watched sources per quantum, and revisit sources every 30 seconds;
foreground reads recheck source state immediately.

Explanations contain recorded justification only, never a model-generated
reconstruction. Node, depth and encoded-byte limits produce explicit truncation.
Explanation rendering measures each node through an allocation-free JSON counter, maintains
an additive size for the retained prefix, and emits the final graph once into an
exactly sized buffer. Removing nodes never retains discarded graph encodings;
serialization work is linear in visited payload bytes plus the final response.
Deadline/cancellation checks accompany node sizing and truncation. Graph lookup
and authorization remain bounded independently by the node/depth/work limits.
Historical snapshot lookup pages the immutable resource-version index independently
of graph node limits. It examines at most 4096 candidate bindings across the entire
explanation, rechecking access, knowledge time, digest and retention for each.
Rejected payloads use reusable page scratch storage; only a selected capture survives
the page. Lookup budget exhaustion produces a truncated payload and incomplete history,
never a false missing/changed result. Retirement removes the capture's lookup and watch
bindings atomically, and cleanup reclaims legacy orphan bindings.
Ordinary source snapshots retained during traversal are limited to 64 KiB; larger rows report
truncated payload and incomplete history. Transports release temporary row buffers
after each lookup. Admission rejects an oversized source instead of storing a partial
evidence snapshot.
`missing_evidence` and `incomplete_history` prevent an absent source or an ordinary
row without a provenance envelope from appearing to have complete lineage.
Ordinary rows can carry a versioned `provenance` envelope of typed links; it is
labeled source-declared metadata, not a native authenticated attestation. This
service does not invent historical catalog decisions for ordinary tables.

Traces remain ordinary tables using the versioned `TraceEvent` schema. The Python
SDK supplies `resource_reference` and `trace_event` helpers, and the native, HTTP
and SDK memory clients expose explanation. A separate trace service and a full
cross-product Explain UI are outside this implementation's agreed scope.

Retention is distinct from temporary identity suppression. Suppressing an entity
can hide a memory without destroying outcome feedback, so unsuppressing restores
that feedback. Assertion admission checks the same retained, authorized entity
references for subjects and typed objects, including durable forgetting fences
after physical entity cleanup.

### Retention, temporal closure, and integer transport

Persistent writes use a retention projection distinct from the caller's read
projection. Cleanup scrubs rationale and correction provenance only when their
support is irreversibly retired. Temporary entity suppression, source version
changes, or a worker's denied source read can redact a response without erasing
the durable record. The same distinction applies recursively to model decision
inputs and correction evidence. View caches include the retention mode.

`known_at` is enforced throughout explanation traversal, including evidence,
entities, decisions, operation snapshots, configurations, table creation and
outcomes. Future decisions and their edges are omitted. Legacy artifacts whose
observation time cannot be established are reported as incomplete history rather
than presented as known facts. Ordinary rows require a retained admitted snapshot
to establish when memory knew their exact version; a source-declared timestamp
is not an Antfly knowledge timestamp.

Operation status endpoints remain live receipts. Explanation references select
immutable operation snapshots published in the same transaction as each receipt
update. Their reference revision identifies that publication; the receipt's own
revision remains its accepted revision. Each snapshot links the decision that
published it, so later completion cannot rewrite an earlier explanation.

Captured ordinary snapshots are indexed by database, immutable table incarnation,
resource kind, row ID and revision. Logical names and storage routing hints do
not participate in that identity. Reads still authorize the current resource,
and a supplied digest must match the captured digest. Optional digest spelling
and routing metadata therefore cannot hide an otherwise valid historical snapshot.

The TypeScript HTTP and embedded memory clients preserve safe integers as
`number` and decode larger JSON integers as `bigint`. Requests serialize `bigint`
as exact numeric JSON and reject already-rounded unsafe `number` values. The HTTP
SDK exposes typed `memoryApi` routes and `MemorySchemas` with `number | bigint`
numeric fields; its ordinary `api` routes retain their existing numeric types.
Use `stringifyMemoryJSON` when serializing a decoded HTTP memory value outside
the client. This keeps the native wire contract identical for Go, Python, Rust,
HTTP, MCP and embedded callers.


### Outcome retirement, publication coverage, and nullable numbers

Outcome explanations, retries with a new key, and physical cleanup use one
retention gate. Global forgetting and retirement of any used assertion's support
hide feedback immediately, before the cleanup cursor reaches its row. Graph
traversal redacts the same unavailable outcome. Current source authorization is
also required to read feedback; temporary source denial and identity suppression
do not authorize its physical deletion.

Configuration publication counts every durably retained assertion as a coverage
obligation. Temporary source denial pauses the build at its committed cursor and
leaves the serving generation intact. Such a pause does not consume a producer
attempt or discard pending external vectors. Restoring access lets the same build
resume. Irreversibly retired assertions can be omitted. Ontology validation uses
the same coverage rule, so access loss cannot silently exclude retained knowledge
from a configuration migration.

Nullable numeric wire fields preserve presence in generated clients. Epoch zero,
zero retention duration, and zero-valued selectors remain distinct from absent
or null fields. The OpenAPI generator derives this rule from native optional
numeric types, including nested records, rather than maintaining a list of time
field names. List and recall time filters share that contract.


### Live embedded readers and complete operation progress

Embedded ordinary-resource reads resolve their storage owner through the active
handle guard. Inference may release the connection lease and resume on a new
storage generation; no resource reader retains a pointer into the retired one.
The C ABI regression releases that lease, commits a source edit through an independent
native writer, resumes, and verifies that the existing reader sees the new generation.

Managed observations and configuration builds distinguish the source-access
prerequisite from producer failures. `MemorySourceAccessDenied` leaves the
operation pending, queued, and at its committed cursor without spending an
attempt. This applies to both primary and contextual observations. Source expiry,
forgetting, deletion, and revision drift remain terminal cancellation causes.
Restoring access resumes the same admitted operation.

Every completed advance projects phase, readiness, attempts, error code and retry
time from the target operation through one shared function. Cancellation clears
readiness and retry time. The same status reaches the live operation, advance
receipt, immutable operation snapshots and recorded decision; terminal replay
cannot turn cancellation into successful publication.

Native wire schemas publish primitive defaults, signedness, exact integer bounds
and supported 32/64-bit numeric formats. Go bindings retain presence for nullable
scalars, defaulted scalar body fields, and every optional query/header parameter.
Consequently omitted options remain omitted, explicit false overrides true, epoch
zero remains a timestamp, and the full native uint64 domain round-trips. Strict
model schemas retain required fields and bounds without injecting wire defaults.


### Bounded lineage publication and evaluation readiness

Immutable lineage nodes are staged in the transaction arena. Publishing final
roots walks only reachable new nodes, children before parents, and publishes a
shared node once. Intermediate update paths create no durable node, reference or
GC rows. The 128-claim regression caps the final index at 386 nodes rather than
persisting thousands of intermediate paths. Existing snapshot roots remain valid.

Branch-local claim, entity, evidence and history pages seek the corresponding
snapshot root and bulk hydrate record references. They do not scan the space's
primary rows and filter afterward; cursor keys retain primary record identity.
Incomplete legacy lineage retains its migration fallback until its root is ready.

A supersession evaluation may count a present candidate immediately. It may count
absence only when the requested retrieval mode is complete: semantic requires an
indexed generation, and union abstains while configured semantic discovery is not
ready. An explicitly disabled semantic configuration permits lexical-only union.
Unavailable ANN is reported as an abstention rather than a false negative.

### Indexed identity authority

Memory identity corrections and proposal receipts use the shared native resolver
record/index implementation under the space's private `entity-authority/` prefix.
Canonical lookup follows forward records; membership, distinctions and proposal
supersession read only the affected components and incident queue indexes.
Unrelated space-wide corrections are never hydrated for a candidate page.
Namespace and queue totals are not bounded by the old whole-space 4,096-redirect
blob limit; per-operation component, proposal and work budgets still apply.

The first authorized curation or proposal mutation adopts legacy `entity-policy`
state and receipts in its revision-fenced space transaction, writes the control
row's private identity-format fence, and removes the legacy blob. Read-only
legacy spaces remain readable until adoption. Current canonical identity policy
remains space-wide as before; branch snapshots still own entity/assertion views,
and branch curation admission remains unchanged. No process cache or independent
commit can override a lineage root or an external-verdict view fence.

Proposal detail, list, audit and feed paths use point receipt lookups. Open
proposals are indexed by both endpoints, so target changes find their incident
proposals without scanning the queue. Reconciliation publishes component deltas
and queue verdicts atomically with the space revision. Forget-all closes admission
immediately; bounded retention cleanup physically retires native authority rows
and receipt-pointer indexes alongside the existing curation provenance records.


Identity hydration caches immutable indexes per requested component or forward
path within the revision-fenced operation. Visiting a new component does not
serialize or rebuild previously visited components. Membership, canonical lookup
and distinct checks explicitly select the appropriate scope; a changed authority
head or rollback discards the cache. Scale coverage includes hundreds of distinct
scopes in one operation, alongside single-scope reads in a large space.


Canonical execution additionally memoizes each visited identity's canonical
endpoint, redirect distance and endpoint suppression within the operation. New
paths stop at cached tails, and path compression stores one result per identity;
long chains and converging paths share work and storage. Full components remain
separate for membership and distinct checks. Authority changes and rollback
invalidate both caches, preserving the same revision fence and traversal budget.


### Resolver admission and progress cost

The ordinary `/resolvers` entity APIs share the native identity authority.
Entity mutation admission checks destination-table authority before reading
policy, then revalidates the complete, deduplicated seed/absorbed-key mutation
set in one batch before publication. Absorbed aliases never cause individual
catalog authorization RPCs, including aliases repeated across namespaces.

Progress pages seek existing namespace route buckets and individual resolver
rows. Their opaque continuation binds the catalog revision, destination identity,
query key, literal-prefix bucket, route key, active template and last consumer
row. Pages do not reload or sort all matching namespaces. An old offset-based
progress cursor requires restarting pagination; no durable index rebuild is
needed. A 1,000-namespace traversal at limit 37 visits exactly 1,000 route rows
across 28 pages, including transitions between literal-prefix buckets.

Embedded proposal creation uses the enrolled namespace directory and adopted
native heads as its membership proof. It opens source consumers only for cold
namespaces that still require legacy folding. Warm membership captures directory
epoch and namespace revision/fingerprint fences outside the writer lease and
rechecks them at publication. Duplicate proposal receipts remain point reads;
review operations still gather the policy and observations their decisions need.
The mixed warm/cold regression proves that only the cold binding is decoded.


### Indexed resolver query declarations and historical ownership

Metadata publishes a versioned per-source query header, per-resolver execution
records, lightweight routing-group declarations and raw producer declarations
atomically with source DDL. The header pins source identity, schema and the
existing durable source-definition stamp. Query admission reads the selected
resolver and its routing group; unrelated definitions, alias lists, schema JSON
and opaque index values are not decoded. Resolve hydrates every executed sibling
because identity templates may depend on sibling resolution. Render needs the
selected execution record and sibling labels only. Text extraction retains raw
producer declarations so provider defaults and secret references resolve through
the normal runtime providers at execution time.

Final verification reads declaration headers and live destination schema,
incarnation and namespace head proofs. It does not rebuild source JSON or hash
the source definition again. Legacy policy revisions remain dependencies when
no native head exists. Removing or retiring declarations updates their group and
producer rows in the same transaction; a source edit cannot leave stale query
execution records visible. The source-definition stamp also detects an older
writer that did not update the new declaration projection.

Historical proposal-key ownership has forward and reverse compressed radix
indexes. Physical keys use fixed-size digests; labels encode key bytes, including
Unicode, independently of the physical key size. Compressed paths use at most
two nodes per distinct key in each direction. An ownership check seeks the
literal prefix and suffix and examines the smaller matching subtree, applying
the exact namespace predicate before returning true. Exact-key and absent-prefix
queries do not scan historical receipts. Terminal decisions preserve ownership.

Index readiness carries the queue revision and a portable backfill watermark.
New writers index new keys immediately and advance that revision atomically;
an older writer changing only the queue revision invalidates readiness. Owner
maintenance backfills at most 128 historical keys per turn. Old read-only
snapshots remain conservative until the complete index is published. Lite uses
its ordinary fenced maintenance writer; metadata uses digest-fenced leader work.
Polling and rebuilding this optional index preserve the file's existing reader
floor and do not bootstrap an unrelated consumer directory.
Topology protocol 53 and the v10 bootstrap generation cover query declarations,
ownership backfill and ordinary destination query proofs. The v10 marker is
published only after all source descriptors, destination proofs and ownership
indexes are complete; earlier progress rows remain usable during repair.

HTTP duplicate proposal creation checks its point receipt before enumerating
namespace heads or consumer routes. It retains destination authorization and
normal duplicate-intent validation. Membership discovery is needed only when a
new proposal must be admitted.

Scored policy reads use an immutable prepared index keyed by static profile
identity, namespace template and a separate graph fingerprint.
It indexes distinct pairs by their effective canonical endpoints, after native
overrides and removal tombstones are applied. A query looks up only its canonical
components and loads their forward policy paths; unrelated pinned aliases never
become query seeds. Each immutable profile has one leased base containing static maps and node
postings. Native graph versions retain that base and compile only native changes,
pins and the affected static predecessor frontier. Unchanged components resolve
through the base; no profile-sized map is copied for a new graph generation.

The shared cache has 48 MiB for profile bases and graph overlays plus 16 MiB
for component routing and effective-root pin membership, including charged entry
overhead, with
byte-budgeted access-based eviction rather than a fixed entry count. Sixty-four
yielding build-lock stripes coalesce identical cold misses; directory locks cover
only lookup/publication and eviction reclamation runs outside them. Conservative
compilation reservations account for concurrent builds before profile or graph I/O.
A base miss reserves its conservative static estimate before invoking the loader.
When that reservation is denied, an available persistent node adapter serves the
query without decoding or indexing the profile. Admission
reclaims idle LRU entries before denying a reservation. Retention and live payload
charges are separate: evicted contexts remain charged until their final lease
releases them, and their accounting object survives cache teardown. Payload
reclamation remains outside the directory lock. Dependent overlays keep their
base discoverable and alive; its payload is charged once. Reclaiming idle
overlays makes an otherwise unused base eligible for reclamation.
Preparation reads only redirect, removed-alias and distinct records in bounded sequential pages,
inside a read snapshot and outside writer leases. This cold compilation costs
O(static aliases) once per retained profile, then O(native graph + pins +
affected static predecessors) per retained graph version; warm
pages do not rescan or recompile that state. Reference-counted leases keep active
pages valid through eviction; response data is copied out before releasing the
lease. Zero-fingerprint legacy heads cannot qualify a shared composed entry.
No transactions, execution grants, candidate documents or model results are
cached. An atomic derived graph stamp includes a proof of the complete head and
changes its fingerprint only for redirect, removed-alias or distinct edits.
Text suppression, provenance and other non-graph edits retain the compiled index;
every query still captures and validates the complete publication head. Missing
or mismatched stamps after an older writer or restore use conservative full
lineage. No primary record/reader format changes are needed for these optional
derived rows; portable backups validate their typed envelope.

Oversized declarations, uncertain legacy admission hints and unavailable build
budget select pin-directed indexed reads before native graph compilation. Source
enrollment atomically publishes immutable profile-node postings both by node hash
and by static canonical component, with an explicit readiness marker. Native
redirect/removal postings identify which static components can feed a requested
root. A root absent from the static domain and native incoming directory cannot
have other identities feeding it; it skips global edit discovery while still
reading its own pins. A bounded immutable root-to-component routing projection
reuses the edit intersection across pages. Its SHA-256 key includes the profile
and a direction-only native signature, so pin/provenance edits preserve routing.
The optional `query-routing` record is qualified by the complete head; stale or
missing records use full lineage. Routing compilation reserves 12 MiB, uses
8 MiB bounded scratch, and caps raw frozen route data at 1 MiB. Admission or
scratch exhaustion selects the exact indexed join instead of partial routing.
Ordered seeks intersect only those component nodes with propagated native
pin counts. A separate bounded per-static-component projection groups pin-bearing
nodes by their effective roots. Its key includes the profile and qualified graph
fingerprint (redirects, removals and pins); the direction-only routing signature
is insufficient for membership. Warm pages read only their roots' membership,
then use native pin-child postings to discover incident distinct pairs. Projection
builds reuse a 2 MiB cursor/path frame and retain owned canonical memo/membership
entries in the remaining 6 MiB of scratch; frozen data uses the same 1 MiB cap.
Text/provenance edits preserve membership; pin or direction changes invalidate
it. Unavailable capacity uses the exact ordered join, never partial membership.
Unpinned reverse alias branches never become query seeds. Effective forward
qualification preserves native override/removal precedence and handles edges
crossing static components. Only requested and incident forward paths consume the
same traversal allowance as the compiled path, independent of cache state.

Regression qualification retains 5,000 aliases across ten graph versions with
one profile load and 60,584 bytes of combined overlay arenas (the earlier full
context builds used 78,581,860 bytes). A root with its own pin and no incoming
identity takes 31 reads and four seeks at both 100 and 1,000 unrelated edits.
Warm routing takes 12 reads and two seeks at both sizes. Redirect changes
invalidate routing immediately, pin-only changes reuse it, and stale optional
stamps fall back to the complete head. Two hundred randomized valid forests
with 800 compiled/indexed comparisons return identical pin facts.

A dense static component split by a native redirect returns one pair with 42
reads and six seeks at 100, 1,000 and 10,000 pins (the 10k probe uses an
ordered in-memory adapter); the previous warm path used
243/2,043 reads and 107/1,007 seeks. Three pages under 44,040,230 bytes of leased
base pressure load a new 5,000-alias profile zero times instead of three times.

Both adapters share this operation. Routed queries use persistent profile-node
postings. Lite phases capture their active immutable profile-node directory in
a physical read snapshot, retain it only through the phase, and independently
recheck native heads on every page plus source/schema fences before returning.
Older
profiles without the new optional projection use the same in-memory index until
enrollment publishes it. Alias loading verifies the canonical stored definition
hash while skipping unrelated policy fields. A released namespace without a
propagated pin directory streams distinct records and qualifies endpoints until
an authorized writer adopts that directory; it never expands reverse aliases.
Rendering and namespaces without pins retain forward-only reads.

Routed policy pages carry an immutable profile reference when the existing v10
directory is ready. Every page checks the active profile and live logical target;
only cache misses load and verify the full declaration. Protocol 54 qualifies
this private reference contract; older snapshots retain inline compatibility.
Embedded queries prepare once per resolver phase and retain the lease across
pages. Source/schema/incarnation and namespace-head fences remain unchanged.
Text-only pages omit alias/profile inputs and perform only native text policy
lookups, independent of alias and pin population.

The resolver consumer does not rebuild the complete static alias/suppression
indexes after these reads. Both adapters lease the immutable configured profile,
compose requested and incident forward paths with live native facts, and build
only that bounded execution slice. Configured negatives stay borrowed under the
lease; runtime suppression, pins and tombstones remain live. Query phases and
stage restoration explicitly transfer/release their leases. Legacy source-owned
policy retains its full cached semantics, and augmenting callbacks keep their
configured baseline. The execution policy
cache retains 32 MiB with byte-based LRU eviction and coalesced misses, without a
32-profile cutoff. Ten warm phases with 10,000 aliases use 4,640 bytes of request
arenas versus at least 35,984,100 bytes before this attachment shape.

Lite final source verification uses a cached scalar declaration proof scoped to
the selected resolver and overlapping routing siblings. It checks the live
catalog generation under the shared catalog lock; stale proofs rebuild from
matching declarations and structural publication discards their owning lookup.
Warm verification copies no resolver descriptors or unrelated aliases. A 1,000
resolver fixture with 999,000 unrelated aliases performs 1,000 warm checks with
one proof build, replacing 59,848,688 bytes of scratch copies per fence. Only
explicitly tracked legacy names load legacy policy. Independent source/schema,
incarnation, authorization and native-head fences remain in force.

The dense regression has 1,000 configured aliases and 1,000 unrelated pins.
An admitted cold preparation reads those pin records in ten bounded sequential
pages. One hundred prepared negative queries then use 400 point reads and no scans or
unrelated rows. A text-only query uses two reads and no scans. Ten unrelated
text edits then require zero graph rows/scans while old complete heads still
fail validation. Thirty-three tiny profiles across 66 round-robin requests build
33 contexts, rather than 66. The oversized native graph regression performs no primary distinct-record scans
among 4,000 unrelated pairs. The high-degree fixture has 17,000 unpinned aliases
and an unrelated distinct pair: fallback discovery succeeds with ten point reads
and five seeks, instead of failing after 115,922 reads and 32,768 seeks. Embedded
and persistent-node adapters return equal facts through redirects and removals.
Estimated admission reclaims idle entries under a full budget and still denies
builds whose room is occupied by active leases.

Metadata maintains query fingerprints for ordinary destination tables together
with DDL, before native curation is adopted. Their proof explicitly carries
`native: false`; it cannot authorize a native mutation or namespace replay.
Admission and final query verification read these small proofs plus the live
logical binding and incarnation. Older snapshots without a proof retain the
conservative definition hash until digest-fenced leader backfill repairs them.
Schema and index edits update the proof atomically and invalidate older queries.

Query producer projections are serialized once per distinct source artifact,
independent of the number of referring resolvers. Declaration removal retires
unused producer rows in the same transaction. A 1,000-resolver regression shares
one 256 KiB producer within a bounded 64 MiB writer arena.

Native resolver execution now uses topology protocol 55's opt-in complete alias
projection. The owner composes only requested and incident paths through ready
persistent profile nodes, so an oversized alias profile never requires a full
compiled execution index. HTTP and Lite attach the same bounded projection;
Lite key rendering uses the same preparation and final fences. Immutable Lite
declaration leases retain catalog-owned bodies and precomputed SHA-256 identities
across inference and catalog retirement. Warm admission uses 2,296 bytes at
100,000 selected aliases, and the oversized projection regression performs ten
phases without loading the full profile. Existing native-head, schema, binding,
incarnation and authorization checks remain independent of these immutable
lifetimes. See `RESOLUTION.md` for the execution and compatibility contract.

HTTP resolver admission uses protocol 56 and the v11 bootstrap generation to
return compact execution descriptors with owner-qualified static profile IDs.
Ready queries transfer no configured alias body and perform no alias identity
hash in the API layer. Missing native heads, enrollment or node readiness retain
the selected descriptor fallback. Null and explicitly empty profile lists retain
distinct legacy and qualified-inline semantics. In-flight older bootstrap jobs
restart their cursors before v11 readiness can be published. Lite also reuses a
single physical-owner schema digest across requests, qualified by instance,
namespace, core, catalog and schema epochs. These optimizations do not cache
authorization or weaken native-head and binding revalidation.

Resolver query policy uses indexed configured negatives alongside bounded
forward alias paths (see `RESOLUTION.md`). Profile-scoped key and normalized
text lookups replace whole suppression lists in warm HTTP/Lite execution.
Derived readiness is fenced before compact admission; inline declarations
remain the fallback during upgrade. Publication of detached Lite work compares
pinned native metadata-record identities, with exact content checks only for
rewritten records, rather than rebuilding catalog hashes under writer locks.

Supersession candidate byte limits select a maximal ranked prefix before output
allocation. The renderer counts the seed/envelope and each candidate through
the first excluded item with the same JSON writer used for emission, including
escaping and the truncation flag. It emits one exact-size buffer, retaining no
serialized copies of discarded suffixes. Existing retrieval truncation remains
visible; an oversized seed is refused, and cancellation is checked while sizing
and before emission. The 64-candidate, 64 KiB-statement regression fits into a
256 KiB output allocator instead of retaining roughly 191 MB of JSON buffers.

Ready native resolver projections use the same preparation policy in routed and
embedded execution: complete node/seek lookups bypass full-profile graph builds,
independent of cache residency or size estimates. Returned paths and incident
pins remain bounded and head-fenced. Legacy source loading is confined to missing
native readiness or explicit bulk use without a complete lookup; front-door
queries cannot repeatedly rebuild whole alias profiles under cache pressure.

Identity curation collects affected belief groups once per canonical subject,
predicate, scope, environment, task, visibility and private owner. It deduplicates
that group identity before scanning member claims, including when dependency
pages repeat the same subject/object references across aliases. Suppression does
not exclude a group from rebuilding, and private owners remain separate. The
206-claim regression covers 412 dependency entries and seven canonical groups:
14 raw group scans (two identity members per group), followed by the existing
atomic belief rebuild and reconciliation. Collection no longer performs one
whole-group traversal for every dependency. Pairwise belief reconciliation retains
its existing semantics and work limits.

Native resolver candidate-policy reads scope distinct-pin discovery by requested
root. Owner-materialized static and curated profiles use graph-fenced durable
membership postings. Component seeks remain an exact fallback during backfill. The shared reader does not
rebuild a global pin projection when a cache entry exceeds its budget. Native
owner turns bound both posting work and individual path hops. Durable walk
cursors and canonical shortcuts avoid retaining or repeating whole configured
paths. They publish and retire bounded pages, and a changed graph immediately
excludes its previous postings. Metadata replay and Lite maintenance finish that
work before marking the source binding applied. Existing full-path, visibility,
head and final-grant fences remain independent. Legacy profiles keep exact
fallback results while their owner generation is incomplete.

Pin membership maintenance consumes bounded native edit journals. Pin edits repair
only changed boundaries; routing edits repair affected root membership and path
shortcuts. New edits coalesce into persistent repair queues. Unaffected roots can
retain indexed serving under a bounded current-head proof while affected roots
use exact fallback. A single new pair with 6,000 unrelated pins requires 13
owner writes, rather than clearing and rebuilding the entire profile. The shared
metadata/Lite contracts retain source, head, visibility and final grant fences.

Resolver dependency projection follow-up: static consumers use shared projection
format 5. Reverse-parent dependencies scope a leaf correction to its affected
paths. The bounded journal maintains deduplicated key invalidations; compact
full-SHA digests are deduplicated once and sorted before unaffected-root proofs.
Adaptive summaries store small roots inline and larger roots in bounded sorted
fingerprint leaves, with full-SHA verification after every positive. Reference
counts preserve collisions during deletion. Durable ingestion and next-work
queues preserve active repair/walk progress under unrelated edits, with one
scratch decode per event. Configured parent guards cover masked-edge unmerge.
Owner-built coverage includes all configured nodes and only their reachable
native paths. A shared latest-version native-tail index fences newly incoming
paths without copying an entire native namespace into every profile. Unreferenced
native paths are pruned even if native declarations survive. Native memory
identities without static consumers create neither this projection nor its
journal. Membership backfill merge-seeks configured nodes and native pin counts,
with resumable cursors for either sparse direction. Event and per-item lookup
scratch have separate lifetimes, so large canonical keys do not accumulate
throughout an event. Exact native-tail terminals reuse the shared bounded routing
cache under profile, journal-origin and source keys. Edited routing sources are
intersected with published and in-flight profile coverage before walking; all
routing edits remain journaled so later connections through previously flat
edges cannot evade the fence. Cached results retain full-SHA path dependencies
and survive unrelated routing edits after bounded ancestry and changed-key
validation. Actual dependency changes invalidate reuse immediately. Small-root
summaries search the sorted change set instead of probing every changed digest
per root, and every fingerprint hit still requires full-SHA verification.
Fallback canonicalization decodes each hop in resettable scratch and keeps only
bounded digest history, so valid long-key paths work with cached membership or
streaming fallback. Source and final grant fences remain independent. These
changes preserve projection format 5; the new journal contract advances Lite to
reader 29, topology to 68, metadata bootstrap to v21 and Lite enrollment to v9.
See `RESOLUTION.md` for bounded maintenance, measurements and fallback rules.

Recent routing-source discovery intersects a frozen sorted digest set from the
bounded recent journal with profile coverage. It never walks old retained source
versions merely because a small new burst exceeds a point-lookup threshold.
Canonical cache hits can provide validated suffix dependencies to a bounded local
memo; membership probes binary-search the borrowed sorted dependencies without
materializing whole cached paths, including repeated multi-entry pages.
Accepted canonical proofs advance synchronized, compare-checked sequence/graph/
routing checkpoints, so unrelated heads validate the new history suffix without
replaying the entry's lifetime. The immutable paths and dependencies retain their
existing cache ownership and accounting. No root-set, source or grant decision
enters the shared certificate. Failed dependency/ancestry checks and barriers
still force fallback, and older snapshots cannot overwrite newer checkpoints.
The operation-count regressions and concurrency contracts are in `RESOLUTION.md`.

Legacy native namespaces must qualify their complete base content before sharing
native graph data. A bounded owner migration hashes stable record pages, fences
publication on the exact head, and publishes a qualified lineage without changing
the logical curation revision. Ordinary edits preserve an unqualified state;
read-only queries remain exact and perform no migration writes. This also covers
older nonzero fingerprints derived from unknown zero-fingerprint bases. The
qualification marker and resumable work use Lite reader 29, topology 68, metadata
bootstrap v21 and Lite enrollment v9; projection format remains 5.

Immutable invalidation preparation is shared across candidate pages at the same
qualified baseline/current head pair. It uses the existing decoded cache budget
and lease accounting, and keeps root decisions, native masks and grants outside
the cache. Denied admission retains exact streaming behavior. Together with
borrowed sorted suffix dependencies, this removes repeated journal preparation
and path-length memo fills while preserving final source and authorization fences.


Shared resolver routing proofs also reuse immutable sorted full-SHA routing-change
plans, including each source's latest mutation sequence, under the existing
48-MiB decoded-profile budget. Plans are qualified by namespace ancestry and the
exact sequence window. Recent-source discovery borrows them directly; extension
for older terminal checkpoints uses private scratch. Root verdicts, source
coverage, native masks and authorization remain fresh. Cache denial preserves
bounded streaming fallback; no additional cache budget or durable format is added.


Fresh resolver coverage uses adaptive, byte-bounded request-local pages. Dense
intersections reuse up to 128 rows within 1 MiB of existing scratch; sparse gaps
retain galloping seeks. Allocation exhaustion shrinks the page width rather than
truncating matches. Pages are independent of frozen history and event I/O and do
not survive the request. Both native point reads and scan calls are measured:
the 128-event/20-query fixture retains 380 point reads while scans drop from
6,480 to 280, with coverage seeks dropping from 6,340 to 140.


Legacy qualification now preserves progress during continuous edits. A version-2
control row tracks processed records through a bounded Antfly SHA-256 transcript;
mutations behind the cursor fold in full old/new values and exact byte deltas,
while later records are read at their current values. The cursor and fence update
atomically with each native edit, without a foreground namespace scan or an
unbounded catch-up queue. Final publication still fences the exact current head.
Untracked cuts restart safely; historical v1 work is retired rather than trusted.
The 256-record upgrade fixture qualifies in three owner turns under ongoing edits,
instead of repeatedly hashing the same prefix. The durable gates are reader 29,
topology 68, metadata bootstrap v21 and Lite enrollment v9.
