# Enrichments

This is the canonical enrichment architecture note for Antfly. It covers the
cross-cutting contract between public artifact identity, storage-side enrichment
artifacts, derived replay/indexing, and serverless publication.

The shared direction is:

- document and artifact rows are the durable source of truth
- replay carries ordering, changed identities, and coarse hints, not payloads
- derived consumers own their apply/publish durability before advancing
  watermarks
- artifact identity exposed to users is stable and opaque, not an internal
  storage key
- serverless enrichment is asynchronous publication work, not a query-time
  dependency

## Commit Requirements And Visibility Waits

Tracking: [#1681](https://github.com/antflydb/antfly/issues/1681).
This section specifies the admission contract. The engine protocols below record
how each adapter enforces it and which backend capabilities are required.

Write admission and visibility are independent axes:

- `commit_requires: none` commits the source and leaves enrichment work to replay.
- `commit_requires: direct_enrichments` requires eligible document-local producers
  to succeed before admitting the mutation. The source, prepared artifacts,
  provenance and coverage records commit atomically.
- `sync_level` selects the acknowledgment/publication barrier. Its existing
  values remain. It never changes which producer failures reject a write.

For example, `commit_requires: direct_enrichments` with `sync_level: write`
prepares required outputs, durably commits them with the source, and returns
without waiting for downstream indexes. With `sync_level: propose`, preparation
still finishes before proposal acknowledgment. Atomic artifact storage does not
imply immediate search visibility or change read isolation.

### Eligibility And Admission

The pinned enrichment plan must classify eligible producers and explain excluded
ones. Do not expose today's `shouldPrecomputeGeneratedRequest` helper as the
public eligibility contract. Initially, required producers read the resolved
source document directly and can execute without committed graph adjacency,
artifact-source stages, PDF page-image rendering, or protected-table capabilities
unavailable to preparation. Those excluded stages remain replay work.

A table with no configured enrichments has an empty requirement. A table with
configured enrichments but no eligible producers rejects `direct_enrichments`;
it must not silently commit with an ineffective gate. Report gated and excluded
producer identities and reasons using public names, never internal keys. An
engine or mutation surface unable to enforce the requirement rejects it before
admission. Conditional intentional no-output is a successful terminal coverage
decision; an unavailable upstream input is not.

The initial scope is deliberately narrow. A document-local extraction → chunk →
embedding DAG can eventually execute against private intermediate outputs before
commit. Such chains are not intrinsically impossible before commit; expanding
the public scope requires a separately versioned contract.

### Shared Preparation And Engine Adapters

Use the same preparation/materialization primitives across embedded, standalone,
Raft and serverless, with an immutable prepared mutation result:

1. Resolve transforms and coalesce operations against a source snapshot.
2. Pin table identity, schema/enrichment plan generation and producer settings.
3. Prepare required outputs outside serialized write/apply sections.
4. Revalidate source dependencies, catalog generations and ownership at admission.
5. Atomically commit source writes/deletes, artifact writes/deletes, provenance,
   coverage and the thin replay record.
6. Wait independently for the requested visibility frontier.

The result carries source digests, producer/configuration identity, available
model revision, read/version predicates and admission fences. Never invent a
model revision when a provider cannot supply one. Existing artifacts must be
invalidated or replaced with the same source transition; readers must not see
old artifacts attributed to the new source version.

Raft leaders prepare before proposing. Followers and recovery apply recorded
outputs without invoking producers or replanning against newer metadata.
Serverless appends the prepared effects in the same atomic WAL mutation group.
Embedded uses the same result in its primary transaction. Cross-shard writes
retain the existing transaction atomicity: complete required preparation before
acquiring durable participant intents where practical, and publish artifacts
with their source intents. A producer failure rejects the entire transaction,
including its other writes and deletes.

Use bounded preparation workers, provider batching, per-tenant budgets, byte
limits, deadlines and cancellation. Never hold Raft/apply locks across inference.
Revalidate after inference rather than keeping a mutable catalog locked for a
remote call. Cache reuse requires matching source and producer identities and
must respect privacy boundaries. Background replay recognizes committed coverage
instead of regenerating successful outputs.

Initially inline bounded outputs and explicitly reject oversized prepared
commands. Large immutable staged blobs are a later extension requiring durable
availability before committing references, authenticated reads, and collection
of abandoned uploads. Visibility waits join normal publication frontiers rather
than forcing a flush per request.

### Outcomes, Leadership And Retry Identity

| Event | Outcome |
| --- | --- |
| Required producer fails before proposal | Rejected; no source/artifacts committed |
| Commit succeeds, visibility wait expires | Committed/pending with reconciliation information |
| Commit succeeds, downstream terminal failure | `committed_repair_required` |
| Proposal outcome cannot be established | Unknown; reconcile before replay |

Leadership terms fence admission but do not deduplicate retries. Bind a stable
mutation identity to the request and record its outcome durably across terms.
Reusing an identity with different request contents must fail. Retrying a stale
prepared result must revalidate table/plan/source fences. External inference can
run more than once after failure; exactly-once model invocation is not promised.
Producer side effects and charges are outside database rollback.

### Compatibility And Rollout

Preserve omitted-field embedded behavior for a deprecation window, including
both `enrichments` and `full_index`. Explicit `commit_requires: none` immediately
selects wait-only semantics. Preserve omitted versus explicit `none` through
decoders and SDKs; a default inserted by serialization would erase the migration
boundary. Existing server requests without the field retain their behavior.

Update the OpenAPI source, generated SDKs, handwritten wrappers, embedded/C ABI,
HTTP forwarding, SQL and transaction surfaces together. Any temporarily unsupported
surface must reject the gate explicitly before mutation. Mixed-version Raft
admission must negotiate support before proposing the new effect-bearing format.

Validation must cover failed-producer rollback (including deletes), atomic
source/artifact visibility, replay without provider calls, concurrent transforms,
schema changes during inference, leader changes, retry identity collisions,
cross-shard abort/recovery, bounds and cancellation, all eligibility cases and
omitted/explicit-field migration behavior. Benchmark asynchronous ingestion and
gated batching separately, including unrelated-write latency during slow inference.

### Engine Protocols

The optional requirement is carried through batch and transaction codecs and all
SDKs. Omitted and explicit `none` remain distinct. Transaction-level defaults
apply only to tables without an override, including mutation participants added
by foreign-key cascade expansion. The coordinator retains that default through
session cloning, persistence and expansion; explicit table-level `none` remains
an override. Statement coalescing retains the strongest prerequisite selected
for each table and the strongest default needed by later cascade expansion.
Session state stores the explicit table override separately from a monotonic
floor recording previously selected requirements. Strengthening a root default
also strengthens retained implicit tables; a later `none` cannot erase a prior
direct floor. Trusted persistence uses the versioned
`commit-requirements-request-v1` envelope so older readers reject this state
rather than silently discarding its provenance. Public JSON remains unchanged.
Single-shard fast paths and grouped forwarding preserve the optional field. Linear merge does not yet expose
this prerequisite contract and rejects explicit `commit_requires` fields in both
ordinary and scoped requests before mutations.
Requests with explicit requirements bypass the local write coalescer so each
request retains its own preparation and source fences.

For policy-protected relational writes, preparation authorizes the pinned old
row and prepared postimage before invoking a producer. This check briefly holds
the apply lock to validate source/schema fences and evaluate the leased policy
bundle; inference runs after releasing it. Admission repeats policy and source
validation so concurrent changes cannot turn an authorized preparation into an
unauthorized commit. Serverless dense preparation resolves one immutable model
lease for the entire request, shares it across documents and bounded provider
partitions, and revalidates the current generation before admission.
Dense text and grouped-parts execution require a planned callback whenever a
model revision is known. Scalar calls on a pinned provider use the same leased
batch path. Revision-bearing legacy callbacks reject before inference because
alias checks cannot detect A -> B -> A during execution; unversioned providers
retain their legacy execution contract.

Preparation dispatches bounded windows of at most 32 documents and 256 KiB of
source bytes, preserving native dense/sparse and asset provider batching. The
submitted source envelope is checked before digest allocation, coalescing and
plan expansion, including raw transform operations and graph mutations, then
checked again after transforms. A direct plan borrows the
pinned catalog and expands only the current window. Cancellation and monotonic
bookkeeping budgets are checked per producer and consumer before cloning;
target generations are read once per window before batched inference. Receiver
validation uses the same bounded temporary plans. Source mutations,
artifacts, deletes, metadata and replay have an 8 MiB / 16,384-row physical budget.
Provider result contracts and incremental output accounting stop oversized work.
Transaction preparation additionally reserves a conservative bound for commit
metadata, index effects, read guards, retained-source output and existing artifact
retirement before voting yes, including old secondary-index tuples on updates;
that bound can reject a request below the final physical limit. Prepared primary
intents fence background artifact publication, so the retirement footprint cannot
expand after reservation. Workers defer that conflict without terminal failure.

The private `prepared-enrichments-batch-v1` envelope carries normalized source
postimages, source/revision and catalog fences, artifact effects, pending work,
coverage, and successful producer definition digests with available model
revisions. It references each immutable catalog definition instead of repeating
provider configuration for every document. Binary artifact values round-trip
without UTF-8 conversion. Capture has no primary side effects. Receivers validate
the complete eligible producer set and its physical output scopes without model
calls. Native owner ABI 94, storage engine ABI 42, inference host ABI 36 and media compute ABI 5
fence the added interfaces. Request deadlines and cancellation cross the native
owner and extraction boundaries into request-owned provider calls. Acceptance
shares one immutable source image and digest across producers for each document,
and validates its source/TTL bytes once inside the commit. Sparse revision
discovery uses the same controlled provider boundary as foreground inference;
legacy synchronous discovery is rejected when request controls are present.
Sparse preparation also captures an immutable execution generation, partitions
against its batch ceiling, and carries its lease through native and HTTP calls.
The native sparse operation transmits the expected revision and checks the loaded
model before tokenization or broker dispatch. A revision-observing provider that
cannot consume a captured generation fails closed; unversioned providers never
acquire invented revision provenance. Final generation checks use fresh discovery,
so a captured lease cannot validate itself. An alias A → B → A cannot mix B output
into an A-labelled result.

Relational and document preparation both recheck captured source revisions under
the apply lock before consuming speculative effects. Coverage candidates borrow
the pinned producer definition and source envelope, retaining only their filtered
consumer list across windows; configuration JSON is never copied per document.

Raft leaders prepare before acquiring routed admission or the proposal lock.
The all-member durable protocol-30 barrier precedes prepared-effect entries;
older decoders reject their envelope. Every replica commits source, outputs and
receiver-owned acceptance atomically. Acceptance binds the primary position and
producer scope revision, and participates in the normal completion census.
Unrelated producer scopes do not revoke it. Provenance records retain resolved
model revisions where provided. Replaying an applied log identity performs no
inference or second mutation. Certificate retirement has bounded epoch/root and
current-record scans, with exact-record checks protecting concurrent renewal.

Distributed prepare persists the frozen packet with its intent vote and reserves
its retained-source cost. Its request digest binds range guards and document-version semantics as well as
mutations, predicates and integrity commands, rejecting identity collisions; retries
of an accepted participant reuse the durable packet. A non-gated prepare cannot
replace or extend that sealed vote. Commit and abort retire the packet atomically
with intent resolution. Restart and phase two consume recorded effects without
inference. A later catalog publication cannot revoke an irrevocable commit:
historical outputs still commit, while current-catalog coverage stays pending
and replay receives the work hint. Obsolete outputs never certify the new plan.

Serverless uses private WAL mutation kind 5 for a self-contained primary postimage
and its direct pipeline outputs, preserving logical source-byte accounting. One
conditional atomic WAL batch admits all writes and deletes against the captured
catalog epoch, with an operation receipt for exact replay and collision checks.
Blind replacements and deletes have no source read dependency. Transform keys,
including terminal no-op transforms and absent reads, form a bounded read set
against the pre-read WAL cut. At admission, document-index lookups in windows of at most 512 unique keys
and a bounded deferred-tail check reject any change to those keys, including
insert/delete or delete/recreate ABA. Collected or pre-index history fails closed.
Every catalog-fenced WAL writer maintains this index, including tombstones;
unrelated source and background writes do not invalidate prepared inference.
The check uses the immutable HEAD selected for the append CAS. CAS retries
recheck the read set and catalog without recomputing outputs. Validation uses a
reclaimable 64 MiB allocation quota; traversal pages and each window’s results
are released as validation advances. Quota exhaustion fails closed as an oversized
commit requirement.

WAL HEAD format 8 and private mutation kind 6 publish a durable catalog-change
intent before metadata changes. Catalog intents use the same
8 MiB payload limit as batch admission, with a separate recovery allowance for
the complete encoded record/descriptor and decoded-record overhead. Pending intents block fresh gated
admission and recover on the next catalog read; per-record epochs make delayed
recovery harmless. Clearing the intent and admitting prepared sources use HEAD
CAS, so catalog changes during inference cannot admit stale effects.
Catalog fencing is explicitly activated with `--wal-catalog-fences true` (or
`ANTFLY_SERVERLESS_WAL_CATALOG_FENCES=true`) alongside `--indexed-wal true`.
The immutable WAL layout-v3 marker is created only at a pristine/migrated prefix;
existing layout-v1/v2 prefixes reject activation rather than upgrading on a DDL
request. Move WAL and catalog state together during a quiesced cutover, remove
old readers and metadata writers, and configure every new opener for fencing.
Old binaries reject the new marker before serving the prefix. Ordinary DDL on
unactivated prefixes keeps its legacy behavior; direct gates fail closed there.

It is limited to 1,024 mutations and 8 MiB including framing. Legacy backends
without atomic source/catalog fencing reject before inference or source admission.
Each document uses a 64 MiB scratch allocation quota; remaining output limits are
checked between stages and predictable vector amplification is rejected before
inference. Direct stages preserve the complete submitted source postimage and
overlay only the outputs owned by active eligible producers. A separate validated
input projection excludes active derived inputs, including old chunk previews, without
removing unrelated source fields such as transcripts or user-authored vectors.
Terminal no-output clears the active producer's old fields; later stages consume
only fresh intermediates from this attempt (including sparse weights for rerank).
Preserved fields with typed projection names must satisfy the publication reader's
existing shape contract. Preparation and WAL admission validate that projection
before durability, so malformed preserved vectors cannot poison publication.
Source numeric tokens retain their original precision. Vector preflight counts
the retained postimage, including source fields outside the producer input. An
empty pipeline preserves scalar source values too. Empty gated requests still
reach catalog capability validation.
Request-owned provider handles avoid the background runtime's configuration and
publication locks. Serverless inference uses windows of 32 documents / 256 KiB,
with dense chunk and sparse text batches additionally bounded to 32 items / 256 KiB.
A 64 MiB window quota bounds provider results and request-local memoization; caches
are retired between windows and cannot cross attempts or provider generations.
Raw write/delete/transform counts and bytes are checked before source resolution;
transform operations have a 16,384-operation cap. Resolution has its own 64 MiB
scratch quota and checks request cancellation/deadlines between transform operations.
Gated transforms require bounded live point reads; legacy layouts needing a
namespace scan reject before reading source data and require facts migration.
WAL encoding and full projection validation also share a 64 MiB scratch quota.
Media/model-source stages requiring artifact context remain
asynchronous. Prepared completion markers bind the canonical producer catalog;
configuration changes reopen their pending facts and prevent fingerprint reuse
from skipping the replacement work. Available model revisions are recorded and
revalidated before admission. Cancellations and deadline expiry remain control
outcomes even when a model adapter wraps its transport error.

Direct extraction materializes its own units and navigation. Its terminal
failures reject admission even without a consuming index. Artifact-source children
remain replay work: durable `children_pending` state prevents premature fingerprint
reuse, and the replay hint survives materialized visibility waits. A parent's
acceptance never discharges child coverage.

`sync_level` continues to join ordinary publication frontiers after admission.
A committed visibility timeout or downstream failure cannot be reclassified as
rejection. Stable transaction/session or WAL operation identities must be retained
when reconciling an unknown outcome; the gate does not make a new client request
an idempotent retry, and model invocation itself is not exactly once.

## Artifact Identity And Lookup

The [model-aware media chunking](../docs/plans/model-aware-media-chunking.md)
operation returns chunk provenance and optional embeddings together. It maps
into existing chunk and embedding artifact families, retaining source version,
coordinates and plan identity. Fusing inference does not bypass leader ownership,
durable publication or readiness checks; an inference completion record alone
does not certify database coverage. Compatible vectors enter the existing result
cache; ordered media replay binds the retained source, model and plan before the
normal guarded embedding publication. Chunk descriptors remain in `_chunk`
metadata; vectors remain separate embedding artifacts.

This repo has two artifact identity layers:

- Internal storage keys: binary DocStore keys. These are private
  implementation details.
- Public artifact identity: `ArtifactRef` plus an opaque `artifact_id` token.

Public contract:

- `ArtifactRef` is the canonical external artifact identity.
- `artifact_id` is a stable round-trippable convenience token.
- Clients must not parse storage layout out of any internal key bytes.
- Public APIs must not expose `artifact_key` or internal LMDB keys.

`ArtifactRef` currently includes:

- `document_id`
- `name`
- `kind`
- `chunk_id` for chunk artifacts
- `source` for derived embeddings

Transport rules:

- JSON/C API surfaces expose `artifact_ref` directly and base64-encode raw byte
  fields at the transport edge.
- Packed search wire responses intentionally return only opaque hit IDs plus
  scores. Clients that need artifact structure should decode the returned
  `artifact_id` token or use JSON search.

Lookup rules:

- Search hit `id` is the public identifier.
- Primary document hits use the raw document ID.
- Artifact hits use the opaque public `artifact_id`.
- Artifact lookup resolves the public token back to an `ArtifactRef`, then maps
  that to the internal key inside the DB layer.

Current helpers:

- `zig/pkg/antfly-embedded/src/storage/db/artifact_ids.zig` encodes and decodes public artifact IDs and
  reconstructs internal keys from `ArtifactRef`.
- `DB.getArtifact` looks up a stored artifact by public artifact ID.
- `antfly_decode_artifact_id_json` decodes a public artifact ID to
  `artifact_ref`.
- `antfly_db_lookup_artifact_json` loads a stored artifact by public artifact ID
  and returns value plus `artifact_ref`.

## Derived Replay And Indexing Contract

"Derived" means every index or worker that consumes committed
document/artifact changes after the primary write: dense HBC, full-text,
sparse, graph, and generated enrichment.

The public write contract should not depend on derived index work. For
`sync_level=write`, the request should durably commit primary document/artifact
data plus the thin replay/change-journal record, then return. Derived indexes
must catch up from that replay stream in the background.

This boundary applies to more than dense/HBC. Dense made the issue obvious
because HBC publish can spend seconds in split/build/publish work at large
index sizes, but full-text segment building, sparse posting updates, graph
maintenance, and generated enrichment have the same architectural boundary:

- writes produce durable replay debt
- indexes consume replay debt independently
- queries see only durably published index checkpoints; a published checkpoint
  may still have incomplete generation-scoped source coverage
- status reports both accepted target and query-visible/published progress

Without this boundary, background indexing can still behave like foreground
work. It can hold apply/index locks, cause large LSM flush/compaction bursts,
starve health/status/metrics, or make public write latency depend on derived
maintenance.

Every derived consumer should have the same outer contract:

1. The writer commits primary rows and one thin replay record.
2. The writer updates/notifies the derived target sequence.
3. A background derived catch-up scheduler chooses bounded work windows.
4. The index applies replay into private or bounded mutable state.
5. The index publishes atomically at window boundaries.
6. Status is updated from published facts, not by doing live index work.
7. Replay retention follows the minimum persisted applied watermark.

Index-specific work stays behind that interface:

- Dense/HBC may use bulk routing, deferred leaf splits, and atomic root publish.
- Full-text may build bounded segment batches and publish segment manifests.
- Sparse may batch posting-list updates and publish sparse manifests.
- Graph may batch edge updates and publish graph metadata.
- Enrichment may generate artifacts and append downstream replay refs.

Scheduler rules:

- one worker state per managed derived index
- accepted target sequence is cheap to update
- applied/published sequence advances only after an atomic publish
- windows are bounded by records, bytes, elapsed work, and resource-manager
  pressure
- writer and control-plane traffic get priority under pressure
- catch-up can pause or shrink windows without losing durable replay debt
- `.full_index` waits for the relevant published sequences
- `.write` does not wait for derived publish

The current implementation moves catch-up policy out of dense-specific executor
code and applies bounded replay windows through a shared derived-index policy.
Dense keeps its HBC-specific begin/finish implementation, but bounded catch-up
scheduling is no longer dense-only.

Generated replay also bounds source preparation separately from its larger
derived-record window. By default it closes preparation at a source-document
boundary once 64 deferred provider requests have been queued, executes full
provider batches, publishes that partial output
durably, and releases the request/chunk caches before inspecting more source
documents. `ANTFLY_ENRICHMENT_PREPARATION_WINDOW_ITEMS` can tune this quantum.

The derived-record publication window itself defaults to 64 items
(`ANTFLY_ENRICHMENT_WINDOW_ITEMS`), matching the preparation quantum above, so
status (`total_indexed`, coverage) advances within a few seconds instead of
only at the end of one large window. Raise it for throughput-sensitive
deployments that would rather amortize publish overhead over a larger batch
of derived records; the total time to drain a given backlog is unaffected by
this knob, only how often progress becomes visible while draining it.
Deferred asset work retains lightweight request references, not materialized
documents or provider payloads. The execution lane materializes compatible
batches bounded by both item count and retained bytes (including raw documents,
source parts, and state). It may inspect one additional candidate to determine
its size; an oversized source executes alone before the next is materialized.
Retryable batch failures retain their request identity while independent asset
and dense batches continue, so byte-bound flushing does not reintroduce
provider head-of-line blocking.
The separate bound keeps provider batching efficient while making memory and
time to the first queryable publication independent of corpus size. On restart,
a clean partial publication remains searchable from its incarnation-scoped
physical publication certificate; the live artifact target may already be
ahead without invalidating that last safe snapshot. An interrupted unpublished
window is replayed idempotently and exposes fresh preparation activity rather
than blocking startup on a corpus or posting-tree scan.

Each durably published preparation window also advances a replay cursor keyed
by `(base applied sequence, source sequence, document key)`. The base fence
prevents a cursor from crossing a rewind or later replay epoch. On restart the
worker resumes after the exact last published document instead of replaying the
beginning of a large ingestion batch; a missing, stale, or corrupt cursor is
discarded and safely repeats work from the authoritative applied sequence.

### Two-Stream Execution Model

Within one preparation quantum, the asset-producer (extraction, for example
GLiNER2) and dense-embedding (for example Qwen3) producer classes run as two
independent execution lanes instead of one strictly sequential
extract-then-embed pipeline. Each lane:

- keeps its own model resident and issues consecutive provider batches
  without waiting on the other lane's round trip,
- owns a private `GeneratedReplayWindow` so its writes never interleave with
  the sibling lane's writes,
- publishes that window as its own durable batch as soon as its own work is
  ready, and
- checkpoints its own replay cursor scope (`generated.assets` for the asset
  lane, `generated.dense` for the dense lane) immediately after its own
  publish succeeds, independent of the sibling lane's progress.

Both lanes are handed the same document group's classified work and are
dispatched with `Io.concurrent` so their provider round trips overlap. If the
`Io` backend does not support concurrency (for example a deterministic
single-flow VOPR/simulation harness), a lane runs inline instead --
concurrency is a scheduling optimization, not a correctness requirement.

Overlap is not limited to the two lanes within one preparation quantum: each
lane also pipelines *across* quanta. `LanePipeline` dispatches a quantum's
lane work without awaiting it, so the foreground scan can immediately move on
to classifying the next quantum's documents instead of idling until the
slower sibling lane's current quantum finishes. In-flight work is bounded to
exactly one preparation quantum *per lane* (not per pass): dispatching lane
L's next quantum first awaits and frees lane L's previous quantum, but never
waits on the sibling lane, so wall time for a pass approaches
`max(extract_ns, embed_ns)` instead of their sum once both lanes have steady
work. Memory therefore stays bounded to at most two in-flight quanta (one per
lane) at any time, not the whole backlog.

Making a quantum's lane work independent of the calling scan's own state
requires every value the dispatched lane reads to be owned by that lane, not
borrowed from a cache the scan will keep mutating for the next quantum.
`LanePipeline` clones the queued `GeneratedEnrichmentRequest` values (deep
copy, since `request_plan_cache` -- which owns their backing strings -- is
cleared as soon as *both* lanes for a quantum have been dispatched, not once
they finish) and moves the chunk cache wholesale into the dense lane (a move
suffices there since chunk_cache has exactly one reader). A prior attempt at
this pipelining moved the deferred request *lists* out per quantum but left
`request_plan_cache` itself cleared unconditionally underneath them, which
freed the borrowed strings while a dispatched lane could still be reading
them; cloning decouples a dispatched quantum's lifetime from the scan's
caches entirely and closes that gap.

A guard timeout, cancellation, or scan-time error still leaves an
already-dispatched quantum's lane running in the background; the caller of
the foreground scan always drains `LanePipeline` (awaiting and freeing every
in-flight quantum) before returning, so an in-flight future is never
abandoned and a terminal error in one lane still surfaces even if the sibling
lane's quantum is still running. The final `applied_sequence` watermark
still only advances after that drain completes for every quantum in the
pass, preserving the durability contract below.

A stream's cursor is a claim that every request of that stream up to the
checkpointed group is durably published, so only the party that made the
work durable may write it. The lanes checkpoint their own scope after their
own publish. The scanner also publishes a synchronous window mid-scan
(chunk text, sparse embeddings, copy/document-extraction assets) when it
fills, and at that point it checkpoints a stream only if that stream has
nothing outstanding: no requests queued for the lane's next dispatch and no
quantum still in flight in `LanePipeline` (`saveReplayCursorForIdleStreams`).
The historical mid-scan checkpoint advanced both streams unconditionally,
which let a restart skip documents whose extraction was still queued or
still running in a parked asset lane.

Failure identity is per operation, never global, once lanes run
concurrently. The runtime's `active_failure_fingerprint` (which
`shouldYieldRequestError`, `requestAttemptNumber` and the supervisor
boundary consult) belongs to the scanner thread alone. Each lane quantum
carries a `FailureScope` -- the request or provider batch it is attempting
and the first retryable error it deferred with that error's identity -- and
every lane-side helper takes the identity from the scope
(`shouldYieldRequestErrorFor`, `requestAttemptNumberFor`,
`recordIsolatedRequestErrorFor`, `flushGeneratedReplayWindowWithIdentity`,
`noteEmbedBatchStartedFor`). A successful publish credits durable retry
progress to the scope's request, unless that request is the one that
deferred a retry, so a sibling's success cannot clear another request's
debt. A retry durably parked in the scoped workset yields a successful lane
outcome with outstanding document debt. Other deferred errors and their
identities travel together in a `LaneOutcome`. Every place that
finishes lane work -- a dispatch draining a lane's previous quantum or
running one inline, and the end-of-pass drain -- first selects which of the
two lanes' outcomes the supervisor will see (`selectLaneOutcome`, asset
before dense) and only then installs that outcome's identity as the runtime's
active retry identity on the scanner thread. Installing identities as lanes
are drained would let the dense lane's identity overwrite the asset lane's
while the asset error is the one returned; a scan-time error keeps the
scanner's own identity untouched.

Shared runtime sets touched from both lanes and the scanner
(`published_generated_artifacts`, `isolated_failed_indexes`,
`isolated_failed_sources`) are accessed only through helpers that hold
`shared_sets_mutex`; the rest of the retry-episode state
(`retry_failure_fingerprint`, attempt counts, embedding activity) was
already behind the runtime mutex.

Request retries use a durable scoped workset, separate from discovery and the
contiguous `applied_sequence`. A failed producer parks its document/source
identity, normalized producer definition, attempt budget and full retry deadline.
Independent producers and newer documents remain eligible; dependents of a
parked producer wait without being marked terminal. Physical provider rebatching
and derived replay notifications do not reset logical retry budgets. Batches
with different attempt/wait budgets are dispatched separately so an exhausted
member cannot terminalize a fresh source. Unattempted batches stopped behind a
provider-key failure inherit its deadline without consuming attempts. Changed
producer definitions or primary inputs start a new episode. Deleted primaries
retire their tickets even though enrichment replay omits deletion groups.

The workset holds at most 128 document tickets, 1024 producer budgets per ticket,
and 16 MiB of serialized metadata. A compile-time bound covers the Cartesian
product of maximum document keys, producer budgets, source identities, and the
partial cursor. Versioned binary ticket records and a small manifest replace
the legacy whole-queue JSON blob; legacy clocks migrate without being reset.
Each atomic save writes only dirty tickets, deletes retired slots, and updates
the manifest. It retains no document payloads or credentials.

Source validation uses document incarnation, mutation revision, and the existing
primary-content authority digest in one read snapshot. Unchanged queued sources
do not require reading, materializing, or hashing their primary bodies. Derived
writes may advance the revision while preserving primary content. Older rows
without qualified content metadata use a primary-read fallback. A nonzero
mutation revision caches that fallback until the next mutation; unversioned
rows remain on the conservative read path. Relational logical inputs are
materialized when needed to capture a failed request. Deletion and reinsertion start a new source episode
even when the bytes are identical.
A discovery cursor includes a document key when a single atomic journal record
exceeds available slots. Capacity backpressure bounds admission; newly notified
primary revisions still receive one bounded maintenance pass when the workset
is full, allowing deletions and replacements to free slots without polling in a
busy loop. Successful publications remain reusable through their normal source
guards. Full
`Retry-After` clocks survive restart; scheduler wakeups are bounded independently
and never shorten those clocks. No provider lease is held during the delay.

Workset writes validate the live ownership/catalog publication fence inside
the same write transaction as the ticket records and manifest, and precede
watermark advancement. Completion tokens retire only the producer revision
actually attempted, preserving other clocks and failures scheduled during the
pass. The contiguous applied watermark stays behind the earliest deferred
source, retaining its journal history while healthy discovery advances. Legacy
per-lane cursors cannot certify completion during scoped replay. If a metadata
commit fails, the runtime retains the bounded uncommitted state with its
originating lease epoch and flushes it before invoking another provider in that
same tenure. A new tenure discards that volatile snapshot and reloads the durable
queue, preserving a successor's slot ownership, clocks, budgets, and scan cursor.
A fresh lease fence cannot authorize a snapshot from an older epoch. Artifact
source guards keep crash replay idempotent; volatile publication receipts are
cleared after each durable scan.

One behavior changed deliberately from the historical strictly-sequential
implementation: a fatal (non-retryable) error in one lane no longer aborts
the sibling lane's attempt within the same quantum. Previously, a fatal
asset-producer error skipped the dense-embedding stage entirely for that
quantum; now both lanes still run to completion (each independently safe
and crash-idempotent) before the fatal error propagates to the replay pass.
Each producer remains an independent availability domain, and a retryable
failure in one lane never
discards the sibling lane's successful, durably published output.

Model residency across the two lanes relies on the embedded inference node
being configured with an unbounded model cache (`max_loaded_models = 0` for
Lite's `createEmbeddedInferenceNode`, see `standalone/inference_provider.zig`)
specifically so an interleaved/concurrent extract+embed workload does not
evict and reload either model between batches. The worker-subprocess RPC
transport (`pkg/inference/src/host/worker.zig`,
`pkg/inference/src/host/worker_rpc.zig`)
already multiplexes concurrent in-flight requests by request ID over one
pipe pair, so the two lanes' provider calls can be genuinely in flight at
the same time without any transport-level change.

Follow-up (out of this slice's ownership): per-batch measurements on the
dogfood corpus showed embed/extract batches taking roughly 1.6-2x their
direct-call-baseline time at the same batch size, pointing at fixed
per-call overhead inside the linked inference runtime invocation path
(`zig/pkg/inference/**`) rather than in the enrichment runtime or the RPC
transport. Closing that gap on top of this concurrency change is likely
necessary to fully reach the direct-call baseline wall time on large
corpora; see the handoff note left for that ownership area.

Lazy HBC posting centroid and quantized-payload freshness is a separate,
bounded maintenance concern. Dirty posting caches remain exactly searchable by
falling back to member scoring/recomputation and drain through the background
maintenance lane. They must be observable in diagnostics, but must not become
readiness blockers, startup rebuild intents, or repair admission gates. Actual
generation corruption and incomplete physical publication remain fail-closed.

It also separates dense bulk-session deferral from non-dense executor progress.
When an external dense bulk session is open, weak sync levels defer dense worker
notification but still wake full-text, sparse, graph, and enrichment-derived
workers. `.full_text` remains target-specific and does not wait behind dense
bulk work.

### Embeddings Lifecycle Status

Managed embeddings expose three independent status dimensions. They must not be
collapsed into one generic progress percentage:

- Serving authority is incarnation-scoped and comes from the immutable
  published snapshot used by query admission. It alone determines
  `milestones.queryable`.
- Convergence authority proves that coverage and publication targets were
  observed after the latest accepted table target. A commit clears that proof;
  the runtime owner restores it in its next atomic status publication. A
  cache-local monotonic target revision prevents an observation captured before
  the commit from racing in afterward and restoring the proof.
- Activity freshness describes only whether the current owner heartbeat is
  recent. Losing it sets `activity` to `null` without changing serving or
  convergence facts.

- `source_coverage` is generation-scoped durable outcome accounting. `total` is
  the source-document population; every source is exactly one of `pending`,
  `covered`, `skipped`, or `failed` once the observation is complete. A missing
  generated artifact remains `pending` until the enrichment worker records a
  terminal produced, intentional-skip, or non-retryable-failure decision.
- `searchable_vectors` is the number of physical dense or sparse entries in the
  query-visible publication. It can exceed source coverage when one source
  produces multiple chunks, and it may lag generated work until publication.
- Dense status exposes `publication.target_vectors` as the durable physical
  target for the current incarnation and `publication.searchable_vectors` as
  the visible count; `publication.complete` requires exact equality. The
  object is absent for sparse indexes or when its distributed proof is
  unavailable, so completion fails closed without a scan on the status path.
- `activity` is volatile, per-index and per-incarnation work telemetry:
  `chunks_created`, `embedding_batches_completed`, `embeddings_computed`,
  `active_batch_size`, and `last_progress_at`. Its opaque `epoch` changes when
  the worker process or index incarnation changes. Rates are meaningful only
  between samples carrying the same epoch. The `waiting_retry` phase means the
  enrichment supervisor owns a scheduled retry for that exact index; a failed
  synchronous request or an unscheduled provider error does not imply it.
  `activity` is `null` when no current-incarnation owner heartbeat exists; an
  absent observation is never synthesized as idle or embedding.

Readiness is expressed as explicit `queryable` and `complete` milestones with
milestone-specific blockers. Only durable coverage, publication, repair,
incarnation, topology, and failure facts participate in those milestones.
Activity explains why counters are moving; it never proves readiness or
failure, and losing volatile activity state on restart must not make an index
less queryable.

A terminal failure for one source is coverage health, not query-admission
failure. It can prevent `complete` under the configured coverage policy, but an
exact, already published snapshot remains queryable and can satisfy a
`searchable-artifacts` threshold. Only an incarnation-wide runtime/load failure
or a query-blocking repair fence revokes that serving proof.

Status HTTP reads clone the immutable cache and never inspect the resident DB
or acquire its writer-cache mutex. While convergence is awaiting the next owner
publication, the last safe incarnation and counts remain visible and
queryable; `complete` is blocked by `target_observation` in addition to any
coverage/publication debt.

Observing an accepted target is distinct from applying its deletion or source
replacement. Target and reducing commit watermarks merge independently, including
out-of-order notifications. Serving and coverage carry separate owner-issued
publication stamps and applied prefixes; retaining a payload retains its stamp
even if the replay progress overlay advances. A newer authoritative publication
can decrease counts, including intermediate progress before the latest accepted
delete is applied. The cache does not use cardinality maxima or callback timing
to order stamped observations. Unknown/status-only observations cannot fabricate
owner authority. See `STATUS.md` for successor recovery and reporter fencing.

Full-text publication and cleanup share the same source-consumption predicate,
including chunks implicitly routed through `full_text_index`. Internal control
records remain excluded; deleting a consumed chunk schedules the same exact
index through both live and replay target discovery.

Initial materialization and corruption recovery share a crash-resumable,
bounded generation scheduler, but remain distinct durable work classes. A
normal initial build is exposed through backfill, coverage, publication, and
activity; it must not manufacture `repair` or `ArtifactRepairRequired`
diagnostics. Those are reserved for damaged or operator-rebuilt generations.
Before the first safe publication, query admission still fails closed.

Plain dense embedding backoff is scoped to the exact provider/config work key.
A retryable failure yields that key for the current quantum while independent
index keys continue and publish their successful artifacts. The durable source
prefix does not advance past the failed request, so replay retries it after
bounded backoff without losing ordering, idempotence, or crash recovery. This
prevents one throttled embeddings index from head-of-line blocking live
activation of another index in the same group.

Live index activation is a control-plane handoff, not a request to drain the
current corpus window. Once consensus commits the definition, a provisioned
request acknowledges an incarnation-fenced activation job; it never joins an
in-flight inference call. That job owns its repair-scheduler cancellation lease
from enqueue through final runtime acknowledgement. Leases are reference-counted
per group so overlapping activations cannot release one another. The repair
scheduler checks the lease before opening the resident writer, retains its
durable cursor, and resumes after activation releases the lease. Remote template
HTTP/S3 fetches and embedding transports also receive cooperative cancellation,
while native model kernels observe it at safe operation boundaries rather than
being unsafely preempted. Runtime shutdown closes admission first and then
drains the authoritative single-flight replay owner before destroying provider
or allocator state; a non-preemptible native kernel may therefore delay
teardown, but can never outlive it. The structural owner installs the new
producer runtime paused, commits the exact index incarnation and durable build intent,
then starts that replacement once. This makes API latency independent of corpus
size and native or remote inference latency, avoids starting and immediately
stopping a replacement worker, and preserves any previously published serving
generation while the new incarnation begins backfill. Embedded/manual owners
without a background activation lane retain their synchronous installation
contract.

`index wait` exposes outcome predicates instead of treating the internal
`queryable` safety milestone as proof that useful results exist. It prints
`source_coverage`, `publication`, `searchable_vectors`, and optional activity/chunk counters; it does not emit a
generic `progress` percentage that could read as complete while publication is
still pending. Blockers are labeled for the milestone they gate
(`queryable_blockers` or `complete_blockers`). `--until searchable-artifacts=N`
normalizes each index type's published result-bearing unit (vectors/chunks for
embeddings and query-visible documents for document indexes), and requires
query admission for the same incarnation. `--until source-covered=N%` uses
`covered / (source_total - skipped)`: skips are excluded, while pending and
failed sources remain in the denominator. Pending sources are conservatively
included until their outcomes are known. An all-skipped index cannot satisfy a
positive source-coverage target; use `--until complete` to wait for processing
to finish regardless of whether any source produced embeddings.
When dense publication exposes an exact target, the coverage threshold also
waits for that target to be query-visible.

The work owner, rather than coverage debt, controls the activity phase:
claim/preparation sets `preparing`, a provider batch sets `embedding`, durable
artifact publication sets `publishing`, a supervised retry sets
`waiting_retry`, and releasing the last owned operation sets `idle`. Aggregation
uses `waiting_retry > embedding > publishing > preparing > idle` only across
observed owners. Each observation's reported phase is authoritative and is
reduced independently of its counters, so an active batch on one shard cannot
mask a retry owned by another. Counters sum, timestamps take the maximum, and
rates require a stable epoch.

Activity heartbeat protocol v2 is separate from durable runtime status. Each
owner report and each per-index sample has its own monotonic sequence, while
durable status generation advances only when a durable fact changes. Data nodes
coalesce counter updates to at most once per second while reporting phase edges
promptly. The metadata leader keeps matching store/index-incarnation
observations for 90 seconds. A cached liveness heartbeat carries no activity
observation and therefore cannot refresh that TTL. Independent report and
sample fences reject reordered activity-only reports even though they
intentionally do not advance durable Raft state;
the local DB status adapter applies the same retention rule, so one contended
best-effort sample cannot erase a fresh owner observation in standalone mode.
Retained local samples are not forwarded as fresh observations and therefore
cannot extend the metadata cache's TTL.
An authoritative owner/incarnation change clears immediately, and leadership
changes still make activity temporarily unavailable without changing
readiness. Shared enrichment
producers may fan one completed batch out to every exact consumer index, but
activity from an unrelated index, table, or stale incarnation must never be
attributed to the requested index.

Coverage decisions are committed by the component that owns the terminal
result. Synchronous precompute records its produced/skipped/failed decision in
the same primary transaction as the document and artifacts. For a materialized
source chain, absence is not terminal: precompute consumes the work only when
the upstream manifest proves intentional no-output or permanent failure;
otherwise the request remains durable replay debt. This prevents an unfinished
upstream producer from being projected as `skipped` and makes `full_index` an
exact coverage fence.

The durable runtime-status codec has two negotiated profiles, not a numeric
feature ladder. It reads and writes the exact v12 profile released by v0.2.0,
and reads and writes current v15. Every other numeric version is an unreleased
development artifact and is rejected. Reporter fences, repair state,
artifact-source replay/failure facts, native-generation restore identity, and
the group convergence-authority watermark form one mandatory v15 admission-
safety profile and wait until every current metadata voter supports v15.
Activity never enters that codec.

## Context Sources And Dependency Tracking

Asset enrichments whose producer consumes prompt text may declare named
`context_sources` (#1634): one referenced document (`document`) or the bounded
matching set of a parameterized equality query (`query`, including the empty
set). Producers receive one documented input contract appended to their
rendered source: `[context sha256:<fingerprint>]` followed by
`{"context":{<name>:{"key","value"}|null|{"count","members":[...]}}}`. Members
are ordered by key and values are canonical projections of the declared
`fields`, so equivalent inputs fingerprint identically and the block is part of
the producer skip state.

Code map (`zig/pkg/antfly-embedded/src/storage/db/`):

- `enrichment/context_sources.zig`: grammar, typed `$source` bindings,
  canonical projection/rendering, fingerprints, subscription tuples, and the
  row-change to touched-tuple function.
- `enrichment/context_dependency_store.zig`: durable state and planners.
- `enrichment/context_resolution.zig`: reads through a host `Reader`,
  recall-safe prefilter plus exact re-verification, budgets, lineage capture.
- `enrichment/context_notices.zig`: source-side shadows, outbox notices, and
  dependent-side indexed invalidation.
- `context_dependency_db.zig`, `context_source_db_reader.zig`: DB glue.
- `capi/context_dependencies.zig`: multi-table Lite host and C ABI.

### Which queries can be tracked live

A live `query` source takes Antfly's own `filter_query` shape: `bool`
(`must`, `filter`, `should`, `must_not`, `minimum_should_match`, with the
storage engine's filter-context semantics), `conjuncts`, `disjuncts`, and
leaves, with `$source` bindings in place of literals. Native leaves (`term`,
`terms`, ranges, `prefix`, `match`, `match_phrase`, `similar`) are evaluated
by context resolution; the members of the top-level conjunction index
subscriptions as described below. Every other row-decidable leaf (wildcard,
regexp, fuzzy, date and IP ranges, geo, bool fields, `exists`, doc ids,
`equals`/`contains`/`matches`) is lowered once at admission, by the same
normalization queries use, into the storage engine's per-document filter.
That filter is stored with the declaration and evaluated for every changed
row on the dependent side (`PreparedPatternFilter`), and pushed into the
resolution scan. Everything outside the top-level conjunction is a residual
tree evaluated per subscriber, so negations and disjunctions stay exact. The
public form of the declaration is kept verbatim for reads.

A `query` with any ranking clause (`full_text_search`, `semantic_search`,
`embeddings`, `indexes`, `merge_config`, `reranker`, `exclusion_query`,
`limit`, `cypher`, `sql`, the `text`/`vector` shorthands, or `graph_queries`
beyond one plain bounded traverse) is a ranked
retrieval: the whole query is a public `QueryRequest` with `$source` bindings
anywhere, run by the host's query engine; members render in rank order. Its
membership depends on the whole corpus, so it is a snapshot and publishes
`unverified`. Internally it is stored as the `search` source kind, which is not
public grammar.

Graph traversal is a `query` too. One `graph_queries` entry holding a plain
`traverse` (from the dependent row or a `$source`-bound start key, with only
`edge_types`, `direction`, `max_depth` up to 3, and the context options
`max_fanout` and `include_generated`) is tracked live: the dependent watches
every visited node's adjacency and every reached row, and members render with
depth, edge type, and direction. A `filter_query` beside it narrows the reached
rows (equality conjuncts against bound values, then the residual, per row) and
stays live, because every reached row is watched whether it matched or not.
Anything the walk cannot follow exactly (edge filters or weights, result
limits, metric ordering, `match`, shortest paths, deeper traversals) runs in
the query engine as a snapshot. Internally a live traversal is stored as the
`graph` source kind, which is not public grammar.

A `query` can also hold `cypher: {graph, query, parameters}`: a read-only
Cypher statement against a graph, with `$source` bindings in its parameters
(only `limit` may sit beside it). It runs as the principal that declared the
enrichment. At admission the server stores that principal beside the
statement with a MAC keyed by the credential's verifier over the dependent
table's id, the graph, the statement, and the parameter template, replacing
anything the client sent. Each run verifies the MAC, checks that the bound
parameters differ from the template only at bindings, and rebuilds the
principal's current permissions and row policies, so a grant copied into
another declaration does not verify and a revoked credential stops rebuilds.
Members are the nodes of the source `table` the result returns (bare, or
inside paths, lists, and maps), in result order, each once, read back as
stored rows. A statement's result depends on rows it does not return, so a
Cypher source is a snapshot (reported with reason `cypher`). Writes and
`EXPLAIN` are rejected at admission and again at execution.

A `query` can likewise hold `sql: {statement, parameters, database,
namespace}`: one read-only `SELECT` with positional parameters that may be
`$source` bindings. It runs as the declarer under the same sealed grant
(scoped to the database and namespace instead of a graph), so the
declarer's table permissions and row policies apply. Members are the rows of
the source `table` named by the result's `_id` column, which every table
exposes as its document key; alias another key column `AS _id` when joining.
The result is admitted up to 4096 rows and a larger one fails instead of
truncating, so bound it with `LIMIT`; members are then capped at the
source's `limit`. Any statement other than a `SELECT` is rejected at
admission and at execution. A SQL source is a snapshot with reason `sql`.

Cypher writes are ordinary writes for context tracking. A `SET` on a row,
or a relationship `CREATE`/`DELETE` that changes a node's adjacency, emits
the same source notices as a document or graph-edge write, so live filters
and traversals over the graph's tables stay exact.

`tracking` is the second knob. Left out, each source gets the strongest
guarantee it supports (`live` for filters, `snapshot` for ranked queries) and
registration reports the effective tracking per source, naming the ranking
clause that made a snapshot one. Declaring `tracking: live` asserts the
guarantee: a ranked query is then rejected (`context_source_requires_snapshot`)
instead of silently losing it, so an edit that adds a ranking clause cannot
quietly turn a `require_current` source into a snapshot. Declaring
`tracking: snapshot` opts a filter out of live tracking. The dependency report
lists every source with its effective tracking.

A predicate is admitted for live tracking only when a single row's
membership can be decided from that row alone, so a changed row's previous
and next values determine exactly which dependents change:

| Source | Live | Mechanism |
| --- | --- | --- |
| `term`, `terms` | yes | equality values form the indexed subscription tuple |
| `range`, `prefix` | yes | dyadic interval blocks subscribed per dependent, exact residual test at block edges; numeric bounds pushed into the storage scan filter |
| `match` (filter mode) | yes | token-indexed subscriptions, exact residual test with the pinned `antfly.context.simple.v1` analyzer (part of the source identity) |
| `similar` (threshold) | yes | cosine: pivot-distance blocks, exact residual test; dot: spec-wide tuple filtered per subscriber. The vector is read from a document field; `model` names the embedding space and is part of the source identity |
| `order_by` top-N | yes | interval blocks from the recorded boundary; relevant only if the row ranks at or above it (ties by key) |
| `graph_queries` traverse, depth 1-3 (optionally with a `filter_query` on reached rows) | yes | adjacency tuple per visited node plus document tuple per member; generated and field-derived edges with `include_generated` |
| `_artifacts.<name>` fields and predicates | yes | logical rows include generated artifacts; generated records stage notices |
| `bool`/`should`/`must_not`/`disjuncts` | yes | residual tree evaluated per subscriber on the previous and next row |
| wildcard, regexp, fuzzy, date/IP ranges, geo, bool fields, `exists`, doc ids, `equals`/`contains`/`matches` | yes | lowered at admission to the storage per-row filter; evaluated per subscriber and pushed into resolution scans |
| scored full-text, `query_string`, `multi_match`, nearest-k, hybrid, reranked | snapshot only (a ranking clause in the `query`) | membership is relative to the corpus |

Equality conjuncts build the tuple a dependent subscribes to. Every other
conjunct is *residual*: the dependent's resolved parameters (range bounds,
prefix, query tokens, query vector, top-N boundary) are stored as the value of
its subscription row. Source tables ship the row's previous and next
projection of the relevant fields with each notice, and the dependent side
evaluates both against each subscriber, so a change entirely outside one
dependent's window, below its top-N boundary, or under its similarity
threshold invalidates nothing.

Range, prefix, and top-N conjuncts are also *indexed*, not only filtered.
Values map to an order-preserving 64-bit key (IEEE sign-flipped numbers, the
first eight bytes of strings, booleans), and a dependent subscribes to the
dyadic blocks covering its interval: at most 16 blocks per equality tuple,
coarsened outward (never narrower) when the exact cover would be larger. A
changed row touches only the 65 blocks containing its old and new values, and
one notice per row change carries every touched block, so a write outside
every window reaches nobody and a write inside one reaches only dependents
whose block contains it; the stored residual still decides exactly at the
block edges. Prefix conjuncts index the prefix's key interval; top-N
dependents subscribe to `[boundary, max]` (descending) or `[min, boundary]`
(ascending) once the result is full.

`match` is token-indexed: with `operator: and` every satisfying row contains
each query token, so a dependent subscribes to one of them (the longest);
with `or`, to each query token (up to 64, else the spec-wide tuple). A
changed row touches one tuple per distinct analyzed token of its field.

Cosine `similar` is bucketed by distance to pivots, exactly rather than by
LSH. For unit vectors `cos(q, x) >= t` means `|x - q| <= r = sqrt(2 - 2t)`,
so by the triangle inequality every satisfying row lies within `r` of the
query's distance to any pivot. Pivots are unit vectors stored per spec in the
dependent table's dependency store, append-only, taken from dependents' own
queries when no existing pivot is within their radius (at most 8). A
dependent subscribes to the dyadic cover (fixed-point distance keys) of its
window around its nearest pivot. The source table ships one carrier tuple per
equality value with the row's vectors in the notice, and the dependent table
expands it into the row's distance blocks on every pivot before and after the
change. A notice that cannot be expanded (unknown previous vector, missing
declaration) falls back to the spec-wide fan-out. On clustered 256-dimension
test data this leaves 54%, 100%, and 89% of non-matching rows reaching no
subscriber at thresholds 0.5, 0.8, and 0.95. `dot` has no norm bound and
keeps the spec-wide tuple, filtered per subscriber.

Reads push predicates into storage. With a full-text index, string equality
is served as an index prefilter; otherwise, and for range-only queries, the
resolver hands the scan a storage-evaluated filter (`terms` for string
equality, `numeric_range` for numeric bounds) so relational tables prune
columnar blocks and other tables skip non-matching rows before decoding into
the resolver. Every candidate is still verified against the exact predicate.
Residual and ordered queries examine at most `max_candidates` rows after the
pushed-down filter and fail explicitly beyond it.

Graph traversal discovers its subscriptions while reading. The runtime
registers the bound tuples, reads, registers what the traversal discovered,
re-reads, and publishes only if both reads render identically; afterwards
every change finds a registration and advances the fenced generation.
Field-derived and generated edges are traversed only with
`include_generated`; their edge artifacts drive adjacency notices. Admission
also rejects a context source reading a table that this table's
resolvers promote into from the enrichment's own output (directly or through
downstream artifacts).

Snapshot sources (every ranked query, and any source declared
`tracking: snapshot`) register no subscriptions. Their dependents publish with freshness
`unverified` and `validated_at_ms`, rebuild on `refresh_interval` through the
due-ordered refresh queue or manually, and keep full lineage, so audit and
impact analysis still work.

### Generated data as context input

Context sources can consume what other enrichments produced, as long as they
are strictly downstream of it:

- `_artifacts.<artifact>[.<path>]` exposes a row's generated output in
  projections and predicates: an asset renders as parsed JSON (or text), a
  chunk stream as the array of its chunk payloads, and a document embedding as
  its vector (so `similar` can run over generated embeddings).
- Graph sources with `include_generated` also traverse field-derived and
  enrichment-generated edges.

On the source side the shadow and every notice row are *logical rows*: the
document fields plus `_artifacts` for the artifacts dependents read. A
document write reads the current artifacts; a generated record (the runtime's
publication of new artifact bytes or graph edge artifacts) stages notices for
the artifacts and edges it changed, using the shadow's fields with the new
artifact values substituted. A durable marker is written before such a record
and cleared when its notices are staged; a leftover marker after a crash runs a
bounded, resumable reconcile that compares every row's logical value with its
shadow and stages exactly the differences. Field-derived edge artifacts staged
by ordinary commits are routed the same way. Freshness converges: a dependent
that read an artifact before it was regenerated is invalidated when the new
bytes publish.

Admission rejects feedback: an artifact (or a graph index's generated edge
source) is readable only if it does not depend on the consuming enrichment
through upstream artifact streams, other enrichments' context sources, or
promotion into the read table. The embedded Lite host checks the same across
tables before admitting a declaration.

### Indexed invalidation

A dependent subscribes to the digests of its bound predicate tuples
(`spec || bound values`); a document source subscribes to the referenced key.
Every table read by some context source keeps a per-row *shadow* (the
canonical projection of only the declared predicate and projected fields).
Inside the primary commit batch, each write or delete compares shadow and new
row, computes the tuples it leaves, enters, or changes, updates the shadow, and
stages compact notices in a durable outbox. Unchanged projections and rows
matching no tuple stage nothing, so unrelated tenants and unconsumed fields
never reach dependents. Dependents resolve notices with a prefix lookup on
`(spec, tuple)`; no write scans dependent artifacts. Rows written before a
declaration existed have no covering shadow and notify spec-wide (safe
over-invalidation) until the bounded, resumable shadow backfill completes.

### Lost-change protocol and fencing

1. Bind the source row and **register** the subscriptions (unioned with any
   previous binding) durably, capturing the dependency generation.
2. Read and render the context.
3. Publish the artifact, state record, and lineage in **one guarded batch**
   that re-checks the captured generation under the dependency lock.

Any input change committed after the read is applied after the registration
and therefore finds it; applying a notice advances the generation, so the
superseded computation fails its fence (`EnrichmentSourceChanged`) and the
re-queued rebuild publishes instead. A changed declaration is itself an
invalidation. Rebinding keeps old tuples until the new publication replaces
them. Notice application and publication serialize on a per-DB dependency
lock, which keeps the fence linearizable on stores whose batches are not
serializable transactions.

### Durable state

Authoritative records are document scoped and move with the row through
splits, restore, and replication:

- one state record per `(document, artifact)`: generation, freshness
  (`pending`, `current`, `stale`, `failed`), queued rebuild, input
  fingerprint, configuration digest, opaque frontier vector (one position per
  source table identity, never a scalar across tables), registered tuples, and
  bounded, coalesced invalidation reasons;
- immutable lineage manifests per published version (consumed input
  identities and projected-content revisions, query identity and membership
  fingerprint, absent optional references, producer recipe, frontier), pruned
  beyond `retain_versions`.

Global subscription, impact, and debounce rows are *verified hints*: they are
only acted on after the authoritative record confirms them, stale hints are
collected lazily, and split preparation copies the moved range's hints so a
destination never misses invalidation. Deleting a dependent row retires its
live subscriptions and its lineage.

### Delivery and scheduling

The outbox is drained after each commit (and on demand). Own-table notices
apply locally; foreign ones go to the host dispatcher. An entry is deleted only
after the dependent applied it, so delivery survives crashes, restarts, and
unavailable dependents. Rebuilds become ordinary generated-enrichment replay
refs (the native work journal). `refresh.mode = manual` only reports
staleness; `refresh.debounce` defers the rebuild through a due-ordered queue
while staleness is reported immediately. Large fan-out is paged
(512 dependents per step) with a durable continuation.

Budgets fail explicitly: `max_documents`, `max_bytes`, a bounded prefilter scan,
and missing `required` documents record a request failure and mark freshness
`failed` while the last successful artifact stays retained (not current).

### Lineage and impact

Reverse queries read impact hints by `(input table, key[, revision])`,
confirm each against its retained manifest (so retention racing a lookup can
only omit a pruned version, never fabricate one), distinguish historical
versions from the current one, and optionally follow same-document artifact
chains transitively as live rebuild *candidates*. Results are bounded and
report `complete=false` whenever a budget stopped them. A dependency
establishes possible impact, not that regenerated output differs, and it is
not a decision explanation.

### Capability by runtime

| Runtime | Context sources |
| --- | --- |
| Embedded single DB | own-table document and query sources: live filters (all live predicates, top-N), live traversals with filters, and ranked snapshots |
| Embedded Lite (multi-table) | cross-table sources, `cypher` sources over the handle's graph catalog, `sql` sources, `lite:<id>` identities, persisted inbound topology, C ABI inspection/impact/refresh |
| Ordered (Raft) publication | dependency state commits with the artifact through replicated publish intents |
| Distributed server tables | document and query sources (live filters with all predicates and top-N, live traversals with filters, `_artifacts` fields, ranked queries without `semantic_search`, `cypher` and `sql` sources run as the declarer), own table and across tables; declared through the enrichment endpoint; HTTP dependency state, `require_current` barrier, and impact |

### Distributed tables

A distributed table is many Raft groups, each a replicated embedded DB, so
context dependencies follow two rules: every replica holds byte-identical
dependency state, and only a group's leader plans changes to it.

- Table identities are `srv:<table_id>`, the immutable metadata incarnation;
  the enrichment endpoint resolves names, lowers storage-evaluated filters,
  and rejects generated-input cycles across tables against the catalog.
- The leader plans each dependency-store change against a recording reader
  and proposes a private `context_dependency` command (data Raft batch
  protocol 31) with the exact effects and a digest of everything it read.
  Every replica validates the read set at the same log position and applies
  the effects verbatim, or applies nothing (the leader re-plans). Replicas
  never plan, so planning needs no determinism.
- Source rows stage notices in the commit itself, on every replica, from a
  replicated topology (the table's identity and its inbound dependents).
  The leader fetches the topology from the host and proposes it when it
  changes; a newly inbound dependent receives one spec-wide notice in the
  same commit, so a dependent that read the table before its declaration was
  live is rebuilt.
- Only the leader delivers outbox notices, to every group of the dependent
  table (own table included), as idempotent inbox appends keyed by notice
  digest; it acknowledges by content so every replica deletes the same
  entries whatever their local keys. The leader applies its inbox through a
  plan that consumes the entries it applied.
- Enrichments publish through ordered artifact publication; the dependency
  publication (freshness, subscriptions, lineage) is recorded as a
  replicated intent for the exact output digest and promoted inside the
  publication's commit on every replica.
- Automatic post-commit drains are disabled on replicated owners (they would
  run on the apply path); the data server runs one bounded, leader-only
  maintenance job per control round instead.
- Resolution reads every table, the own one included, through the routed
  read path: point lookups; key-cursor scans with the storage filter
  evaluated by every group and documents hydrated in exact-ID batches of 64
  (a continuation resumes after the previous page's last key, never
  re-scanning); graph adjacency and generated-artifact values from the
  group owning the key (a group-local `context_read`); and ranked retrieval
  as a `QueryRequest` (the `text` and `vector` shorthands become a
  `full_text_search` match and a precomputed `embeddings` entry).
- Leader maintenance plans inside the owner call but never proposes there:
  the owner returns its plans and pending deliveries, and the data server
  proposes them, delivers, and acknowledges by content outside any owner
  call (plans that went stale meanwhile are no-ops and are re-planned).
- Range merges bring the donor's context state for the merged documents
  with their rows and artifacts: per-document dependency state, lineage
  history and change shadows, their subscription, impact and debounce hints
  and publish intents, every unapplied inbox notice and spec-wide pivot,
  unjournaled rebuild intents, and generated-record crash markers. The donor
  keeps and delivers its own outbox. If the donor's shadows were not complete
  for the receiver's field set, the receiver drops its completion marker and
  notifies spec-wide until backfill covers the merged rows.
- Splits carry the replicated topology, the shadow-completion marker,
  generated-record crash intents, the delivered-notice inbox (each group
  applies a notice to the dependents in its own range), and publish
  intents for the moved documents; the source keeps and delivers its own
  outbox.

### Freshness reads, impact, and the read barrier

Distributed tables expose the dependency state over HTTP:

- `GET /tables/{t}/documents/{key}/artifacts/{a}/dependencies` returns the
  freshness, live subscription count, and retained lineage manifests of one
  artifact (requires read permission and a visible source document).
- `freshness=require_current&wait_timeout_ms=N` adds a read barrier and
  answers 409 `artifact_not_current` (with what is still pending) if it does
  not clear in time. The barrier reads, at read-index consistency, every
  group of every table the enrichment reads and asks whether its outbox
  still holds a notice for this table (or a generated record whose notices
  are not staged yet), then this group's inbox and the artifact's state.
  Because a source group acknowledges a notice only after the dependent
  group applied the inbox append, an empty outbox means every source change
  committed before the barrier reached this table; an empty inbox and a
  `current` state then mean none of them invalidated the artifact since it
  was built. No scalar frontier is involved: replicated tables report no
  `validated_through` position (each replica numbers its derived records
  independently).
- `POST /tables/{t}/dependencies/impact` returns reverse lineage for one
  source key from every group of every table that reads `t` (rows from
  tables the caller may not read, or rows its row policies hide, are omitted
  and mark the answer incomplete). `traversal: transitive` follows every
  dependent output onward, through same-document consumers and into rows of
  any table whose declarations read it as `_artifacts.<name>` (reported with
  `via`), up to `max_depth` hops.

### Execution identity

Context reads run in the background with no caller, so they execute as the
principal that declared the enrichment. At admission the declarer must be
able to read every source table, and its effective row filter on each
source table is conjoined into query sources (filters, traversals, and ranked
queries) in the stored declaration (so it is part of the subscription
identity, is evaluated on every resolution, and drives invalidation). Document
sources read one row by key, ranked graph operations return graph results the
filter does not narrow, and the `text`/`vector` shorthands carry no filter:
they are refused on tables where the declarer has one. The filter is captured at
declaration: after the principal's policies change, re-declare the
enrichment (`PUT .../enrichment`) to re-capture it; retained artifacts keep
the content they were built from until rebuilt. Anyone who can read the
dependent table reads generated output derived from what the declarer could
read, like a definer-rights view.

### Robustness notes

- A replicated command carries at most 4096 effects and 4096 read-set
  entries. Inbox apply stops before a notice that might not fit, one
  notice's fan-out counts every hint it examines and tuple it scans, and
  reconcile and backfill pages retry a shorter prefix rather than propose a
  command every replica would reject.
- Outbox acknowledgements name the notice's replicated identity and the
  pending count the leader observed; a duplicate (a retried proposal, or a
  redelivery planned before the first acknowledgement applied) finds one
  fewer and changes nothing.
- Admission rejects generated-input cycles, also those closed through a
  derived enrichment's `source_artifact`. Two concurrent declarations on
  different tables can still each pass against a catalog without the other;
  maintenance drops every declaration on a cycle from source topologies, so
  such a loop never drives rebuilds.
- After a restart the data server sweeps every led group once before it
  goes idle, so topologies left behind by removed declarations are cleared.

### Remaining work

- Distributed tables: context sources are declared through the enrichment
  endpoint, not inline at table creation (resolution needs the table's
  catalog identity).
- Row filters are captured at declaration; revocation applies on
  re-declaration, not automatically. There are no field-level policies to
  apply.
- TTL: expiry notifies when TTL cleanup deletes the row, not at the
  expiry instant; until then an artifact built from the expired row stays
  `current`.
- Graph selectors (#1635).
- Fan-out benchmarks (invalidation latency, rebuild latency, producer calls,
  subscription storage, bulk-update work).
- `similar` with `metric: dot` still fans out to every dependent of the
  declaration (no norm bound to bucket by); declare `cosine` where the
  embedding space allows it.

## Full-Text Routing From Enrichments

Generated lexical content is configured at the enrichment level. Full-text
indexes consume document rows and artifact rows; they do not own chunking,
OCR, transcription, reader, or other model-producing work directly.

The routing contract is:

- `full_text_index: true` is valid on `chunk` and `asset` enrichments.
- `full_text_index: true` is invalid on `embedding` enrichments; embeddings are
  vector artifacts, not lexical full-text sources.
- A chunk enrichment with `full_text_index: true` routes generated chunk text
  into the table's default full-text index in addition to any artifact-specific
  full-text index configured with `artifact_name` or `chunk_name`.
- An asset enrichment with `full_text_index: true` routes the produced asset
  value into the table's default full-text index. This is the path for
  caption-like text, OCR text, transcriptions, reader output, extraction
  summaries, and similar generated textual assets.
- The existing full-text index template/schema still decides how row fields are
  indexed. The enrichment flag only adds generated artifact text as an input
  source for that full-text index.

This keeps the ownership boundary clear:

```text
enrichment config
  -> produces asset/chunk artifacts
  -> optionally emits full-text derived documents for those artifacts
  -> full-text index publishes searchable state from committed rows/artifacts
```

Full-text sync must not trigger enrichment generation. `sync_level=full_text`
waits for full-text derived indexes to apply and publish the document/artifact
changes already present in the committed stream. It must not call readers,
transcribers, OCR, chunkers, embedders, or other enrichment producers merely
because an enrichment is configured as a full-text source.

The sync boundary is:

- `write` and `propose`: commit primary rows and replay debt only.
- `full_text`: wait for full-text index publication only.
- `enrichments`: wait for generated enrichment artifacts to be produced.
- `full_index`: drain enrichment work and downstream derived index publication
  until stable.

These levels fence work caused by the write being acknowledged; they do not
change the lifecycle of an independently created index. In particular,
`sync_level=full_index` proves that the write's enrichment and configured
derived-index fences have published. It does not, by itself, mean that an
initial corpus-wide backfill for a newly admitted index is complete. Index
readiness and source coverage are separate, generation-scoped observations.

Consequently, `sync_level=write` provides durable source visibility with
eventual derived-index consistency. Search may use the newest safely published
checkpoint while later replay remains outstanding. Callers that need a write's
derived effects before continuing use `full_index`; callers coordinating index
creation use the index readiness waiter. The publication policies, readiness
states, and managed-admission proofs are defined in
[DB.md](DB.md#publication-policy-and-readiness).

This means a write with `sync_level=full_text` may return before a newly
configured OCR/transcription/chunk enrichment has produced text. After
`sync_level=enrichments` or `sync_level=full_index` produces the artifact, the
full-text index consumes the resulting artifact replay and makes that generated
text searchable through normal derived-index catch-up.

The next cuts should:

1. Replace writer-cache driven dense auto-bulk finish with coordinator-owned
   catch-up windows.
2. Add elapsed-time/resource-pressure checks between windows, not just record
   and byte limits.
3. Move full-text segment publish behind the same begin/apply/finish lifecycle.
4. Make status expose per-index accepted/applied/published progress from the
   coordinator.
5. Add guardrails proving health/status/metrics remain responsive during 1M
   writes and catch-up.

## Serverless Publication Model

Async enrichers fit the serverless model well. Synchronous enrichers fight the
model. Enrichment should be modeled as background publication work, not a
query-time dependency.

The serverless path assumes:

- writes land in WAL first
- publication happens later
- published state is immutable
- newer namespace versions replace older visible versions

That matches async enrichment naturally:

1. append raw document mutation to WAL
2. make base state publishable without waiting on external enrichment
3. run enrichment jobs asynchronously
4. publish a newer manifest version containing the enriched result

This keeps ingest latency low and keeps external dependencies out of the query
critical path.

Current staged enrichment path:

- `lexical_sparse`: may use a configured sparse model, or fall back to
  deterministic lexical sparse derivation
- `chunk_preview`: deterministic only
- `chunk_embeddings`: may use a configured dense model, or fall back to
  deterministic chunk embeddings
- `rerank_terms`: deterministic only

Model-backed stages have explicit per-namespace policy:

- `deterministic_only`
- `prefer_model`
- `require_model`

The runtime has explicit failure behavior:

- `skip_document`
- `fail_stage`

The intended contract is:

- `prefer_model` uses the configured model when available and falls back when
  the model is missing or the model call fails.
- `require_model` does not silently degrade and surfaces a stage error instead.
- `skip_document` keeps stage progress moving around bad documents.
- `fail_stage` stops the stage for that maintenance tick and surfaces the
  failure.

This is important for operator behavior, because it lets one namespace tolerate
fallback while another namespace insists on model-backed outputs.

Enrichers must not:

- block query execution
- block head publication on slow third-party calls
- mutate local worker-owned state directly
- rely on shard ownership or replica-local transactions
- require distributed synchronous transactions for correctness

Recommended enrichment model:

- Use enrichment as a background build stage.
- Base publish should produce raw document state, basic searchable
  representation, and enough metadata for the document to exist immediately.
- Enrichment workers should consume namespace, WAL range or source document
  version, and enrichment policy/pipeline config.
- Enrichment workers should produce derived fields, chunks, embeddings,
  extracted metadata, and normalization outputs.
- Those results should publish as a later namespace version.

The safest first serverless representation is:

- `enrichment output -> derived mutation events`

That means enrichers append derived updates back into the same logical
namespace-change stream instead of inventing a second visibility model. This
keeps one replay model, one publication model, one consistency surface for
readers, and simpler idempotency/retry behavior.

Later, if needed, the system can move toward separate derived artifact streams,
explicit enrichment generations, and dependency-aware manifest composition. That
should come after the simpler model works.

The architecture should make it explicit that documents may be:

- base-published
- enriched-published

Readers should not infer enrichment completeness from mere document existence.

Recommended API-level framing:

- `published`: latest visible manifest only
- `latest`: published manifest plus bounded WAL overlay

If enrichment is eventually consistent, those views should make it clear that a
document may be queryable before enrichment completes, and a later publish may
improve that document's searchable/enriched shape.

Async enrichment only works well if repeated work is safe. Enrichment jobs
should be idempotent with respect to:

- namespace
- source version or source WAL range
- enrichment pipeline version
- document identity

That way duplicate workers are wasteful but not corrupting, retries after
crashes are safe, and publish races remain controlled by manifest/progress CAS.

The maintenance runtime tracks:

- enriched documents
- WAL appends from enrichment
- model-backed enrichment documents
- fallback documents
- failed documents
- stage failures

Those signals are first-class operator inputs. A namespace with persistent
fallback or repeated stage failures is not healthy in the same way as a
namespace whose configured model-backed pipeline is completing as expected.

Today the serverless path still publishes:

- mutation segments
- document snapshots

See:

- `pkg/antfly/src/serverless/build/builder.zig`
- `pkg/antfly/src/serverless/query/runtime.zig`
- `pkg/antfly/src/serverless/query/materializer.zig`

That is enough to prove publication mechanics, but it is not yet the final
steady state for enrichment-heavy retrieval.

Before enrichers become a major runtime feature, the serverless path should
gain:

1. real indexed query execution
2. local query cache
3. compaction into optimized published artifacts
4. stronger multi-process publish/prune hardening

Recommended next serverless enrichment steps:

1. Keep enrichers asynchronous and publication-driven.
2. Model first enrichment outputs as derived mutation events.
3. Batch enrichment publication rather than publishing every single enriched
   delta immediately.
4. Add explicit enrichment freshness/completeness semantics to query results
   only after the indexed read path exists.
5. Revisit separate derived artifact streams only once the base query/cache and
   compaction model is stable.

## Storage DB Enrichment Artifacts

This tracks the storage-side enrichment work under `storage/db/enrichment/`.
The target behavior should match the Go implementation's shape for chunks and
vectors: one Pebble/LSM row per enrichment artifact, with the row value carrying
the source hash needed to skip unchanged work.

## Current Gap

Zig now persists source hashes for dense and sparse embedding artifacts and
uses them to skip unchanged whole-document and chunked embedding work in the
async enrichment path. Stale async chunk cleanup deletes stale artifact rows and
emits dense/sparse index deletes for stale chunk vector identities. The
remaining gap is broader coverage: chunk artifacts are still JSON rows, the
synchronous precompute path still needs the same targeted cleanup/skip behavior
as the async worker, and we still need metrics around skip/provider behavior and
artifact bytes by kind.

There is also still a rebuild-source mismatch on reopen/startup: the current
dense "rebuild from stored embedding artifacts" path scans the full primary
docstore keyspace and then filters down to artifact keys. That is not the
intended architecture. Rebuild/catch-up for enrichment-backed indexes must scan
only the prefix ranges for the artifact families they own.

## Better Replay Architecture

The better long-term shape for this codebase is:

- `DocStore` is the only durable source of truth for document and artifact data
- a dedicated thin replay stream carries ordering plus changed identities only
- per-consumer applied watermarks drive replay and retention
- primary-store scans are reserved for backfill/rebuild/bootstrap, not
  steady-state replay

The replay stream must not become a second payload store. It should carry only:

- `sequence`
- `target_hints`
- changed document keys
- deleted document keys
- changed artifact keys

Derived workers then rehydrate the current concrete input from `DocStore` at
apply time.

The core problem with the current primary-replay-row direction is that it makes
steady-state derived catch-up depend on generic primary-store iteration. That
is the wrong hot path. The hot path should be:

- append thin replay record
- consume replay in sequence order
- point-read the touched docs/artifacts from `DocStore`

It should not be:

- scan primary-store replay rows as if the primary KV were the replay system
- or rescan the primary store outside explicit backfill/rebuild/bootstrap flows

### Why We Are Doing This

We need replay to look more like a Pebble/LSM iterator and less like a WAL
scanner.

The practical benefits are:

- replay consumers can `SeekGE(applied_sequence + 1)` and scan forward
- replay becomes block-cache friendly and ordered
- unrelated target kinds are skipped by key order, not by payload parsing
- catch-up windows stay bounded in memory without paying raw-log scan cost
- retention becomes explicit and consumer-driven

This applies to more than dense indexes. The same replay layer should support:

- enrichment workers
- dense indexes
- sparse indexes
- full-text
- graph
- any future derived consumer

### Correct Boundary

The correct steady-state boundary is:

1. primary write commits document/artifact data into `DocStore`
2. the same write appends one thin replay record to the replay stream
3. derived consumers read that replay stream in sequence order
4. derived consumers fetch current rows/artifacts from `DocStore` by identity
5. replay retention follows the minimum applied watermark across consumers

Primary-store scanning should happen only when:

- a new index is created
- an index is rebuilt or repaired
- a shard/bootstrap/split/restore flow needs a full durable scan

That boundary is stricter than the current tree. The primary store may still
carry compatibility replay rows during migration, but they are not the target
steady-state replay surface.

### Rollout Plan

1. Make the thin replay log authoritative again for steady-state replay.
   - enrichment
   - dense
   - sparse
   - full-text
   - graph

2. Restrict primary-store replay/state scans to backfill-style work only.
   - new index creation
   - rebuild/repair
   - bootstrap/split/restore

3. Add explicit replay-floor accounting per consumer.
   - Retain replay records until every interested consumer has advanced past
     them.

4. Delete compatibility replay surfaces once cutover is complete.
   - No duplicate steady-state replay path in the primary KV.

Go avoids that by storing a hash with each enrichment output:

- Dense embedding row: `[hashID:uint64][vector]`.
- Sparse embedding row: `[hashID:uint64][sparse_vector]`.
- Chunk row: `[hashID:uint64][chunk_json]`.
- Asset artifact row: `[hashID:uint64][payload]`.

Before generating new output, Go renders/extracts the source prompt, computes
the prompt hash, reads the existing enrichment row, and skips the operation when
the stored hash matches.

## Target Semantics

- One row per enrichment/embedding artifact.
- The artifact key remains the stable document-adjacent enrichment identity.
- The artifact value is binary for vectors and versioned for every enrichment
  kind that needs source-hash skip behavior.
- The stored hash is computed from the actual text/prompt/content that feeds the
  enrichment stage, not from the whole document unless the whole document is the
  configured source.
- A write that does not change the configured source hash must not call the
  embedder/chunker and must not rewrite downstream dense/sparse/full-text state.
  Under ordered authority the whole-row source digest still changes, so the
  stored output is republished unchanged under the new source receipt.
- The hash covers the provider's model revision when the provider reports one,
  so a new model behind the same alias re-embeds. Multimodal template parts hash
  their rendered bytes; parts holding an unfetched URL have no hash and re-embed.
- Ordinary document updates must keep existing enrichment artifact rows long
  enough for the worker to compare source hashes. If the write path deletes the
  artifact before the worker runs, unchanged-source updates are forced to
  re-enrich.
- Document deletes still delete all enrichment artifact rows for that document
  and emit derived deletes for downstream indexes.
- Chunked vectors keep parent-delete semantics: deleting the parent document
  deletes chunk artifacts and their embedding artifacts.
- Normal dense vector `doc_key` remains the vector identity. Chunked vectors use
  the chunk artifact key as the vector identity.

## Generated Replay Shape

The current Zig storage shape still has a separate derived replay log, but it
should behave much closer to the Go design:

- Primary document and artifact rows are the source of truth.
- The derived replay stream should carry thin output identities, not full
  documents, chunk payloads, or embedding payloads.
- Replay-time workers should rebuild the concrete generation request from the
  committed document plus the current index/enrichment catalog.
- If the document was deleted or the current catalog no longer wants that
  generated output, the replay ref should no-op.

The intended end state is stronger than the current thin-log slice:

- one durable primary commit path,
- per-index applied sequence watermarks,
- derived workers consuming committed sequence ranges,
- no second payload-heavy replay system.

The first migration slice implemented here is narrower:

- the derived log still exists,
- generated enrichment entries are now thin refs:
  - `kind`
  - `index_name`
  - `artifact_name`
  - `embedding_name`
  - `doc_key`
- the enrichment worker reloads the committed document and calls
  `planGeneratedEnrichments(...)` to reconstruct the current concrete request
  before doing chunk/dense/sparse work.

This keeps replay bounded to stable identities and removes the previous
"second payload store" behavior for generated chunk/dense/sparse work.

The reconstructed request carries an explicit embedding input contract:
`document`, `inline_chunks`, or `materialized_chunks`. The catalog planner owns
that classification because it can distinguish an embedding output name from a
registered chunk producer and a durable upstream artifact. Runtime, retry, and
precompute paths must not infer chunk semantics from a non-empty
`artifact_name`; that field names an output for document embeddings and an
input for chunk-backed embeddings.

Managed index admission also keeps corpus discovery out of the structural DDL
critical section. A durable repair intent pages the primary document range,
appends generated replay debt, and checkpoints a separate source-replay cursor
after each bounded page. Its final replay target is the producer fence before
the artifact-scoped shadow build begins. A crash may repeat an idempotent page,
but cannot skip source rows; an exact page-sized corpus may require one final
empty page to certify completion.

Tradeoff in this migration slice:

- replay reconstruction uses the current catalog, not a historical snapshot of
  generator config at write time.
- In practice that means removed/changed generator config naturally drains or
  no-ops old pending refs instead of replaying stale work. That matches the
  direction we want, but it is not yet the full sequence/watermark model.

## Artifact-Scoped Rebuild Contract

A semantic replacement blocked by existing consumers returns HTTP 409
`artifact_producer_in_use` with `retryable=false`. Stage a sibling producer,
advance a durable incomplete-selection job and qualify the published output
before attaching the new indexes. Execution-only policy updates preserve the
recipe. See [pipeline migrations](../docs/design/artifact-pipeline-migrations.md).

Any rebuild or reopen repair path for enrichment-backed indexes must enumerate
only the artifact/chunk prefixes relevant to that derived index family. It must
not scan the full primary document keyspace and then decode/filter unrelated
rows.

That applies to:

- dense embedding indexes: scan dense embedding artifact rows only
- sparse embedding indexes: scan sparse embedding artifact rows only
- chunk-backed enrichments: scan chunk artifact rows only
- graph or other enrichment-derived indexes: scan only their durable derived
  artifact/state prefix, if they have one

The embedder/chunker side should follow the same rule:

- chunk rebuild should enumerate chunk artifact prefixes, not whole documents
- dense rebuild should enumerate embedding artifact prefixes, not whole
  documents
- sparse rebuild should enumerate sparse artifact prefixes, not whole documents

Fallback to document-key scans is only acceptable for index families that do
not yet have a durable artifact/state source. That fallback should be explicit
and temporary, not hidden behind artifact-oriented method names.

### Required Follow-Up

1. Add internal-key range helpers for artifact families.
   - Lower/upper bounds for embedding, chunk, asset, and any other
     enrichment-owned artifact namespaces.

2. Add docstore/store scan APIs that enumerate those artifact ranges directly.
   - Rebuild should consume artifact-only scans, not `documentRangeLowerAlloc("")`.

3. Convert dense rebuild to true artifact-prefix enumeration.
   - The current `rebuildDenseIndexesFromStoredEmbeddingArtifacts*` path still
     scans the full store and filters artifact rows afterward. Fix that first.

4. Convert sparse/chunk/other enrichment-backed rebuilds onto the same pattern.
   - Keep one shared artifact-range abstraction instead of one-off scan logic
     per index type.

5. Add contract tests for each family.
   - Dense rebuild does not touch unrelated document rows.
   - Chunk rebuild enumerates chunk rows only.
   - Sparse rebuild enumerates sparse artifact rows only.
   - Startup/reopen status reports the actual artifact-backed rebuild phase and
     progress against that source.

## Longer-Term Generated Replay Plan

The current replay rows are already thin on disk, but the producer side still
does too much work before it appends them. We still materialize a full
`DerivedBatch` on the request path even when `.write`/`.propose` only needs:

- primary durability
- a replay sequence
- a thin replay record for async consumers

That is the main remaining architectural gap with the Go path.

### Replay-Thinning Task List

1. Producer fast path for non-blocking index sync levels.
   - For `.propose` and `.write`, stop building a full
     `DerivedBatch` when the request will only append replay and return.
   - Append a thin replay record directly from the extracted write/artifact
     state instead.
   - Status: implemented

2. Keep stronger sync levels on the full materialized path.
   - `.full_text`, `.enrichments`, and `.full_index` still need the existing
     richer `DerivedBatch` path until their wait/apply semantics are split out.
   - Status: implemented for the first replay-thinning slice

3. Split replay producers by consumer cost.
   - Dense/full-text/graph/enrichment should not all require the same request
     time shaping.
   - Build the minimum replay envelope needed for each target family.
   - Status: implemented for the indexed replay-row producer. The all-lane
     row keeps the canonical record, but hint lanes now store consumer-specific
     records: enrichment gets doc identities, full-text gets doc/delete keys,
     dense/sparse get doc/delete keys plus embedding artifacts, and graph gets
     delete keys plus graph artifacts.

4. Move more hydration to replay consumers.
   - Replay records should carry identities and hints.
   - Consumers should load current docs/artifacts when applying instead of
     expecting a fully precomputed request-time payload.
   - Status: implemented for the current replay-thinning slice. Full-text
     replay windows drop artifact identities before building their apply batch,
     while dense/sparse/graph retain only the artifact families they can
     hydrate. Replay document hydration uses the current-tip probe transaction
     instead of a cloned read snapshot.

5. Split apply ownership by index.
   - Keep DB-global coordination for shared metadata only.
   - Derived apply and replay watermarking should live in per-index domains.
   - Status: implemented for the current runtime shape. Each derived worker
     tracks its own applied and persisted sequence, metadata persistence is
     coalesced by index name, and replay retention uses the minimum persisted
     per-index sequence. The DB-global coordination that remains is limited to
     shared coalescing/truncation metadata, not index apply ownership.

6. Re-measure the HTTP path after each slice.
   - Guardrail:
     - provisioned ingest bench should not regress
   - Product:
     - `50k` HTTP load should close the gap to the Go public path
   - Status: storage guardrail remeasured at about 73.7us/doc for `50k`
     1536-dimensional dense writes. The product `50k` HTTP load still needs a
     fresh run after this slice.

## Derived Checkpoint Durability Boundary

Applied replay checkpoints are progress metadata, not an index durability
primitive.

The durable contract is:

1. The index apply/publish path owns durability for its own index state.
   - full-text segment apply/merge publishes durable full-text state
   - dense/HBC apply publishes durable node/leaf/quantized state
   - sparse apply publishes durable sparse state
   - graph apply publishes durable graph state
2. Only after that index-local apply/publish succeeds may the derived runtime
   record `applied_sequence(index) = N`.
3. Replay retention/truncation follows the minimum persisted applied checkpoint
   across all derived consumers.

The checkpoint path must not call back into index replay sync on every
watermark save. Doing so turns a tiny metadata update into a hidden
index-specific flush/sync, and it couples all derived consumers to the worst
storage behavior of whichever index is being checkpointed.

The checkpoint writer is allowed to:

- coalesce pending watermarks by index name
- persist one small applied-sequence checkpoint per changed index
- wake query/status visibility caches after the checkpoint is saved

The checkpoint writer is not allowed to:

- flush HBC/LSM replay state
- compact full-text segments
- rebuild sparse/graph state
- load or cold-open index structures
- make `.write` request latency depend on derived checkpoint durability

### Applied-Sequence Checkpoint File

Applied watermarks should not be ordinary hot-path LSM rows. They are monotonic
recovery checkpoints:

```text
index_name -> max_applied_sequence
```

The production shape is a per-table checkpoint file beside the table store:

- maintain the latest watermarks in memory for live status and sync waits
- coalesce pending updates by index name
- periodically or forcefully write a complete checkpoint file containing only
  the latest sequence, incarnation/config identity, lifecycle status, and any
  physical publication certificate per derived consumer
- write to a temp file, fsync the file, then atomically rename it over the old
  checkpoint
- on open, read the checkpoint file and fall back to the legacy LSM metadata row
  if the file or entry is missing
- if the checkpoint is stale after a crash, replay starts from the older
  sequence; duplicate replay is safe, fabricated progress is not

This intentionally avoids an append-only watermark WAL for the first production
slice. An append-only file would still need checkpoint/compaction. Rewriting
the complete file is simpler and remains O(number of derived consumers), not
O(number of documents, vectors, postings, or LSM tables).

The checkpoint file must remain outside the index durability contract. It may
only advance after the owning index has durably published the corresponding
state. A physical certificate is valid only at that exact sequence and
incarnation; advancing either without a replacement certificate clears it.
Losing the latest checkpoint can increase restart replay; it must never cause
replay to skip unpublished index work.

Stronger sync levels still wait for derived visibility through the derived
runtime, but the index kind remains responsible for making its own state
publishable before the runtime advances the applied checkpoint.

The next architectural step is to stop treating generated replay as thousands
of tiny independent downstream publishes. The thin-ref migration removed the
payload duplication, but the worker still turns each pending ref into one or
more tiny `DerivedBatch` appends. That leaves too much tail work in deferred
catch-up and still behaves like a second replay subsystem.

The staged target shape is:

1. Primary commit remains the only durable source of truth for documents and
   artifacts.
2. Generated replay consumes committed identities and sequence ranges, not
   payload-heavy replay batches.
3. Each derived consumer advances an explicit `applied_seq` watermark.
4. Sync waits on `applied_seq >= commit_seq`, not on a second payload log
   draining one tiny publish at a time.

### Stage 1: Windowed Generated Replay

This is the first implementation slice after thin refs:

- Collect pending generated refs from `(applied_sequence, target_sequence]`.
- Materialize requests from committed primary state.
- Process requests in windows instead of appending one downstream batch per
  request.
- Publish far fewer `DerivedBatch` units per window:
  - chunk text docs/deletes batched together
  - dense chunk/whole-doc writes batched together
  - sparse chunk/whole-doc writes batched together
- Keep the current thin derived log as the transport, but make the worker emit
  larger, fewer downstream apply batches.

Operational goal:

- request-path remains cheap
- enrichment tail drain scales with windows, not with one append per generated
  ref
- dense replay reaches the existing outer HBC/LSM catch-up bulk session in
  larger units

Current status:

- thin generated refs are implemented
- worker-side chunk reuse is implemented
- windowed generated replay batching is the active migration slice
- enrichment replay now scans the thin change journal by `(applied_seq, target_seq]`
  and rebuilds generated work from committed documents instead of decoding
  `DerivedBatch` payloads
- dense, sparse, and full-text catch-up now consume thin journal windows and
  rebuild apply batches from committed state plus journal identities
- derived and enrichment workers now obtain replay windows through a replay-source
  abstraction, so direct primary-sequence/WAL enumeration can replace the journal
  implementation later without reworking worker logic again
- the remaining architectural correction is to move steady-state replay back to
  the thin replay log and treat primary-store replay rows, if kept at all, as
  compatibility-only migration state
- primary-store scanning remains valid for rebuild/backfill/bootstrap flows, but
  not for ordinary write-driven derived catch-up

### Stage 5: Backend-Neutral Commit Enumeration

The final replay collapse should not let DB replay parse backend WAL layouts
directly. The right boundary is a backend-neutral committed-change primitive
that the storage layer exposes and replay consumes through `ReplaySource`.

Task list:

1. Define a storage-level committed-change API below DB replay.
   - Status: implemented as the first migration slice.
   - The active seam now sits at the erased runtime-store layer and is surfaced
     through `DocStore`.
   - `DocStore` now exposes:
     - `lastReplaySequence(...)`
     - `nextReplaySequence(...)`
     - `appendReplayOpaque(...)`
     - `iterateReplayFrom(...)`
     - `truncateReplayUpTo(...)`
   - `backend_erased.Store` now also exposes the committed-change read/append/
     truncate capability for runtime-backed stores.
   - Replay/runtime code now depends on the storage API instead of the DB-local
     replay-stream helpers.

2. Keep the replay log in the same storage commit domain as the primary write.
   - LMDB shape: separate DBI, same write txn.
   - LSM shape: dedicated replay namespace/log structure, same write batch/WAL
     commit.
   - Do not append to a separate durable sidecar after the primary write has
     committed.

3. Keep backend-native commit machinery below the replay boundary.
   - WAL/commit backends remain durability and crash-recovery machinery.
   - The DB-level replay API should consume the thin replay log, not generic
     primary-store scans and not backend WAL parsing.

4. Reserve sequence numbers outside expensive request preparation.
   - Replay sequencing should not require a large mutex around:
     - `buildDerivedBatch`
     - replay payload encoding
     - inline/shadow preparation
     - sync-target collection
   - Reserve the next replay sequence cheaply, then do the expensive work
     outside the commit critical section.
   - Sequence gaps are acceptable; missing committed replay records are not.

5. Keep primary-store scanning limited to rebuild/backfill/bootstrap flows.
   - `DocStore` remains authoritative for data lookups.
   - Replay remains authoritative for steady-state sequence/order/hints.

### Stage 2: Applied-Sequence Watermark Contract

- Persist explicit per-consumer applied sequence state.
- Treat `applied_sequence` as the contract for sync/visibility.
- Wait on generated/full-text/dense/sparse `applied_sequence` instead of
  “derived replay drained”.
- Keep replay state conservative: stale is acceptable, fabricated progress is
  not.

This stage still allows a thin change journal to exist, but the sequence
watermark becomes the real correctness boundary.

### Stage 3: Thin Change Journal, Not Payload Replay

- Reduce the remaining derived replay stream to sequence + changed identities +
  lightweight hints.
- No full documents, vectors, sparse arrays, chunk payloads, or generated
  requests in the replay path.
- Workers rebuild concrete work from committed primary/artifact rows plus the
  current catalog.

At this point the journal is metadata for catch-up, not a second source of
truth.

### Stage 4: Primary-Sequence-Driven Replay

- Replace the separate generated replay dependency with committed primary change
  ranges plus per-consumer watermarks.
- Workers consume committed primary changes directly or through a very thin
  change journal.
- Generated replay becomes “derive from committed state up to sequence N”.

That is the clean end state for this architecture.

## Concrete Cutover Steps

The concrete implementation order from the current tree is:

1. Keep one backend-native thin replay record per committed sequence.
   - Commit it atomically with the primary write.
   - Keep it metadata-only and separate from document/artifact payload storage.
2. Move the enrichment worker to scan sequence windows from the thin replay log.
   - Do not decode `DerivedBatch` payloads for generated replay.
   - Rebuild concrete requests from committed primary/artifact rows.
   - Current status: implemented for generated enrichment replay.
3. Move dense/text/sparse/graph catch-up to the same sequence-window model.
   - Each consumer reads `(applied_seq, target_seq]`.
   - Each consumer rebuilds work from committed state plus thin journal hints.
   - Current status: implemented for dense, sparse, full-text, and graph.
4. Make sync entirely watermark-based.
   - `.enrichments`, `.full_text`, and `.full_index` wait only on
     per-consumer `applied_seq`.
   - No sync path should depend on payload-log drain semantics.
   - Current status: implemented for the active journal-window path.
5. Keep sequence reservation cheap and the commit critical section narrow.
   - Sequence reservation should happen before expensive payload construction.
   - The critical section should contain only the backend commit that stages
     primary mutations plus the thin replay record.
6. Remove payload replay and any sidecar replay surface from steady-state use.
   - `DerivedBatch` durability is not part of the long-term steady-state path.
   - The backend-native thin replay log is the only replay authority for new
     traffic.

## Graph Artifact Model

Graph should follow the same primary-store artifact model as embeddings rather
than staying as a replay-only payload shape.

The clean target is:

- one primary-store row per graph edge artifact
- stable edge artifact identity under the owning document/index namespace
- graph catch-up driven by changed artifact keys plus deleted document keys
- no steady-state dependence on `graph_writes` / `graph_deletes` payload replay

### Why

The current thin journal is enough for:

- documents
- full text
- dense embeddings
- sparse embeddings

because those can be rebuilt from committed document/artifact state.

Graph uses the same artifact/replay contract: direct and generated edges are
primary artifacts, and replay tracks changed artifact keys so exact edge
deletes and updates can be reconstructed from committed state:

- generated graph edges are materialized as graph artifacts
- direct graph API writes/deletes also write/delete graph artifacts
- graph indexing/catch-up consumes changed graph artifact keys and rebuilds from
  committed state

### Target Shape

Each edge should have one stable artifact row, for example conceptually:

- `graph/<index>/<owner-doc>/<edge-type>/<target-doc>`

with a value carrying:

- codec/version
- source doc / target doc / edge type
- weight
- metadata
- source hash when the edge is generated from document content

The exact key layout can follow the existing internal-key conventions, but the
important property is one durable row per edge identity.

### Direct vs Generated Graph

Both graph sources should converge on the same artifact format:

1. Generated graph edges
   - enrichment computes desired edges from document state
   - writes graph edge artifacts
   - stores source hash/version so unchanged input can skip recompute

2. Direct graph writes/deletes
   - request path translates graph mutations into graph artifact upserts or
     tombstones in the main committed batch
   - direct graph deletes delete/tombstone the specific edge artifact row

That removes the distinction at replay time. Replay sees changed graph artifact
keys, not a special graph payload stream.

### Recommended Ordering

Do this before trying to finish graph on top of the current payload-style
journal-window model.

Reason:

- extending the thin journal to carry explicit graph mutation payloads would
  preserve a graph-specific replay mechanism we do not want long term
- graph-as-artifact is the architecture we actually want
- once edges are artifacts, the remaining graph journal-window work becomes the
  same style as dense/sparse/full-text: scan thin journal windows, reload
  committed artifact rows, apply

So the next implementation order should be:

1. define graph edge artifact key/value codec
2. translate direct graph writes/deletes into primary artifact writes/deletes
3. materialize generated graph edges as artifacts too
4. move graph catch-up onto thin journal windows over changed artifact keys
5. remove graph payload replay from the steady-state path

Current status:

- 1-4 are implemented.
- 5 is implemented for new traffic: graph request apply and journal catch-up
  both prefer changed graph artifact keys and rebuild graph mutations from
  committed artifact rows, and newly built `DerivedBatch` records no longer
  duplicate `graph_writes` / `graph_deletes` payloads.
- Payload graph fields still exist in `DerivedBatch` and the payload codec only
  as migration/compatibility for old records that may still be replayed.

## Thin Replay Slice

Current status:

- one record per committed sequence
- new traffic should replay from thin sequence windows plus committed
  store/artifact state
- replay build/commit failures must fail the write atomically
- replay backlog accounting follows primary replay bytes
- replay-stream sequence is now the authoritative replay clock for new
  traffic, maintenance, and sync/watermark waits
- the target storage shape is one backend commit that stages:
  - document/artifact mutations
  - one thin replay record
- replay must not be appended in a second durable step after the primary write
- the steady-state replay path must not depend on a sidecar journal in a
  separate failure domain
- `derived_log` is not part of the long-term steady-state replay path

The thin journal record should contain:

- `sequence`
- `changed_doc_keys`
- `deleted_doc_keys`
- `overwritten_doc_keys`
- `changed_artifact_keys`
- coarse `target_hints`

Target hints are intentionally broad:

- `enrichment`
- `full_text`
- `dense_vector`
- `sparse_vector`
- `graph`

This is enough to let future consumers skip unrelated sequence ranges without
reintroducing payload duplication.

## Versioned Codec

The new format should carry an explicit codec version in the value header. Do
not rely on implicit length or payload shape.

Initial header:

```text
magic[8]        = "AFENRCH\0"
codec_version  = u16 little-endian
kind           = u8
flags          = u8
source_hash    = u64 little-endian
payload_len    = u32 little-endian
payload        = kind-specific bytes
```

Initial kind values:

- `1`: chunk JSON payload.
- `2`: dense embedding, `u32 dims` followed by `dims` little-endian `f32`
  values.
- `3`: sparse embedding, encoded sparse vector payload.
- `4`: asset payload.

Initial flags:

- `0x01`: source hash is present and valid.

Version rules:

- `codec_version = 1` for the first binary format.
- Any incompatible payload layout change increments `codec_version`.
- Decoders should validate magic, version, kind, payload length, and vector dims.
- No legacy JSON artifact compatibility is required for this migration.

## Implementation Task List

1. Add `artifact_codec.zig` under `storage/db/enrichment/`.
   - Encode/decode the versioned header.
   - Encode/decode dense embedding vectors as little-endian binary floats.
   - Encode/decode sparse embedding vectors as little-endian binary term/value
     pairs.
   - Encode/decode chunk JSON payloads with the same header.
   - Expose `sourceHash(value)` without decoding the full payload.
   - Status: dense and sparse codecs implemented. Chunk JSON remains unwrapped
     for now.
2. Store generated dense embedding artifacts with the new codec.
   - Replace JSON float-array payloads in `db.zig`,
     `catalog/index_manager.zig`, and `enrichment_runtime.zig`.
   - Include the source hash used for skip checks.
   - Status: done for generated and explicit dense artifacts.
3. Store generated chunk artifacts with the new codec.
   - Keep one row per chunk artifact.
   - Preserve full-text/chunk lookup projection by decoding the payload at read
     time.
   - Status: intentionally deferred. Chunk rows can stay JSON for now while
     embedding payload bytes and stale chunk cleanup are the bigger immediate
     wins.
4. Add source-hash skip checks before expensive enrichment.
   - For whole-document dense/sparse embeddings, compare the existing artifact
     hash before calling the embedder.
   - For chunked embeddings, compare the chunk artifact hash or the chunk
     embedding artifact hash, depending on which source feeds the embedder.
   - For chunks, compare the rendered source hash before re-chunking.
   - Do not blanket-delete enrichment artifacts during ordinary document
     updates. Deletes should remain eager; update cleanup should be based on the
     final desired artifact keys after regeneration.
  - Status: async whole-document dense/sparse skip is implemented. Async
    chunked dense/sparse skip is implemented from the chunk text hash.
    Ordinary updates keep artifacts, and async chunk replacement deletes stale
    chunk/embedding rows and stale chunk vector index entries after computing
    the desired chunk keys.
5. Update lookup/search projection.
   - Decode binary chunk and embedding artifacts into the existing public JSON
     result shape.
   - Keep C/API artifact retrieval opaque unless a public decoded endpoint is
     explicitly added.
   - Status: dense embedding projection decodes the binary codec. Chunk
     projection still reads JSON chunk rows.
6. Add tests matching Go behavior.
   - Rewriting a document with unchanged source text does not call the embedder.
   - Rewriting unrelated fields does not rewrite embedding artifacts. Under
     ordered authority it republishes the same artifact bytes.
   - Changing the source text updates the hash and regenerates output.
   - Chunk artifacts carry source hash and codec version.
   - Dense embedding artifacts carry source hash, codec version, dims, and
     binary vector bytes.
   - Document updates with unchanged source keep the existing artifact row and
     skip the embedder.
   - Document deletes remove existing chunk/embedding artifact rows.
7. Add metrics.
   - Count enrichment skip-by-hash events.
   - Count codec decode failures by kind/version.
   - Track artifact bytes written by kind so disk-amplification benchmarks can
     distinguish document, chunk, and embedding bytes.
   - Status: runtime/status counters now expose total skip-by-hash events,
     codec decode failures, dense artifact bytes, sparse artifact bytes, chunk
     artifact bytes, and total artifact bytes. Decode failures are currently
   totalized rather than split by kind/version.
8. Move generated replay fully to watermark-driven primary change consumption.
   - Keep the current thin refs as the intermediate step.
   - Replace the separate derived replay log with committed primary change
     ranges plus per-index applied sequence watermarks.
   - Status: thin generated refs are implemented. Windowed generated replay is
     the current in-flight migration slice. Full watermark-driven replay is
     still pending.

## Relationship To LSM Write Amplification

This work is part of the write-amplification fix, not just a storage-format
cleanup:

- JSON float arrays are far larger than binary `f32` vectors.
- Missing hash checks force unnecessary embedder calls and artifact rewrites.
- Unnecessary artifact rewrites feed dense/sparse/full-text derived indexes,
  which then amplify into HBC node/quantized writes and LSM table bytes.

After this lands, the write benchmark should show lower primary/artifact table
bytes and fewer derived dense apply operations on updates that do not change the
embedding source.

## Current Implementation Notes

- The dense embedding artifact value now uses the versioned codec for generated
  and explicit embedding artifacts.
- The HBC dense vector loader reads vectors from the artifact codec instead of a
  JSON float array.
- Lookup/search projection decodes binary dense embedding artifacts back into
  the existing public `_embeddings` JSON shape.
- Async whole-document dense enrichment compares the stored source hash before
  calling the embedder and returns early when the hash matches.
- Async chunked dense enrichment compares each chunk embedding artifact's stored
  source hash before calling the embedder. Unchanged chunks are kept in place;
  changed chunks get new embedding artifacts.
- Async chunk replacement computes the desired chunk keys first, then deletes
  stale chunk rows, stale derived chunk embedding rows, and stale chunk vector
  index entries. This preserves parent-delete semantics without forcing
  unchanged-source re-embedding.
- Generated dense and sparse embeddings both support chunked sources. Dense
  indexes and sparse indexes now remember the chunk artifact name, so vector
  search over chunk vectors uses the chunk-backed parent grouping/hydration path
  by default.
- Generated sparse embedding artifacts now use the versioned codec and source
  hash in the async path. The sparse index itself still consumes the existing
  derived sparse writes; the artifact row exists for locality, skip checks, and
  storage/accounting parity with Go.
- The DB write path no longer deletes all enrichment artifacts on ordinary
  document updates. This is required for the hash comparison to work.
- Delete paths still remove document-scoped enrichment artifacts.
- HBC no longer requires a persisted duplicate raw-vector row for
  skip-vector-store mutations. Bulk builds cache raw vectors when vector storage
  is skipped, HBC vector loads consult the cache before falling back to the
  legacy `.vecs` raw-vector namespace, and the DB index manager wires an
  external vector provider that reads row-adjacent embedding artifacts after
  reopen.
- Reopen coverage now verifies that chunked generated dense indexes can shrink
  a document after restart and delete stale HBC vectors through the artifact
  loader without re-embedding unchanged chunks.

Still needed:

- Keep chunk rows JSON for now and rely on source-hash sidecars/embedding
  artifact hashes for skip behavior. A chunk codec envelope is a later option,
  not the immediate migration target.
- Bring the synchronous precompute path to parity with async cleanup/skip
  behavior for chunk updates.
- Add provider miss/error counters so restart-time HBC vector loads distinguish
  missing artifacts, codec failures, dimension mismatches, and primary-document
  field fallbacks.
- Split codec failure counters by kind/version once codec failures become common
  enough to need finer triage.

## Compression Direction

Chunks can stay JSON in the immediate binary-embedding migration. The near-term
storage win is binary dense/sparse artifacts plus LSM table-block compression,
not wrapping every document-like value in a row codec.

Near-term order:

1. Keep dense and sparse embedding artifacts binary.
2. Add enrichment source-hash/projection sidecars so unchanged sources skip
   expensive generation and downstream index rewrites.
3. Add adaptive LSM table-block compression so JSON/text rows, metadata rows,
   and small derived rows compress without changing every public document
   payload shape.
4. Use simdjson-style/on-demand extraction during enrichment source rendering
   where it avoids full JSON materialization, but do not depend on repeated
   full-document parsing for skip decisions.

MAYBE/later:

- Add primary document and chunk codec envelopes. Small JSON/text values can
  remain raw; larger JSON/text values can be zstd/lz4-compressed behind an
  explicit versioned header.
- Add value separation for very large documents or artifacts if table-block
  compression still leaves high compaction rewrite cost.
- Query and lookup paths must continue returning the public JSON shape after
  any transparent decompression.

## Execution policy and selective regeneration

Extraction recipe identity and execution policy are separate. Model revision,
prompt, sampling, rendering/preprocessing, routing rules and native-text quality
policy can change the produced content. Keep them in the producer recipe.
`execution` controls how a producer is invoked and is excluded from artifact and
catalog semantic hashes. Its `max_output_tokens_per_item` overrides the reader or
generator `max_tokens` only for an invocation, including document-extraction OCR
pages. Discovery, memory admission and execution see the same effective budget;
node and provider ceilings still apply. Batching and document-page admission
limits retain their existing non-semantic behavior.

An increase does not invalidate an accepted complete result. A decrease also
applies prospectively: it is not an instruction to reject or regenerate older
accepted output. Explicit regeneration is a separate operation. Extraction
manifests record the declared execution policy for newly produced generations;
older manifests do not establish the budget that produced them.

For existing tables, retain the original producer JSON byte-for-byte, including
any existing `max_tokens`, and set the override under `execution`. Removing the
legacy recipe field would itself change its fingerprint. `PUT` of an existing
same-kind enrichment preserves omitted write-only `producer_json`/`producer`
fields, so an operator can round-trip the public descriptor without recovering
credentials or reconstructing its old recipe. Explicit producer fields still
replace the recipe. Preserve the descriptor's other source and projection fields.

The existing APIs express three distinct scopes:

| Scope | Operation | Accepted complete output |
| --- | --- | --- |
| Future invocations | Update `execution` only | Retained; no regeneration submission |
| Incomplete work | Reprocess range/job with `selection: incomplete` | Skipped |
| Regenerate selected range | Reprocess with `selection: all` | Explicitly regenerated |

For compatibility, omitted reprocess selection remains `all`; operators should
name the selection explicitly. `incomplete` is supported for
`document_extraction` assets (PDFs, images, text and transcripts). Other producer
kinds reject it. Missing manifests, errors, non-converged publication, and failed
or incomplete units qualify. Publication convergence alone is not completion:
failed OCR pages must be retried even when embedded text was published. Selection
is checked again during mutation preparation; generation-fenced submission
protects concurrent publication. Cursor continuations and durable job transitions
retain the selection, including after restart. All API coordinators and data owners must support the
new selector before using it in a mixed-version deployment; do not resume such
jobs on an older coordinator after rollback; unsupported request
fields fail admission rather than silently selecting all.

Selection is at source-record/artifact granularity. Reprocessing an incomplete
multi-page record can redo pages within that record; this API does not promise
page-only retries. It does preserve complete artifacts in other source records.
A 202 response and a finished submission job certify acceptance, not successful
inference. Verify the artifact generation, per-unit failure counts, and the
readiness of every consumer index afterwards.

Secret-value rotation behind an unchanged reference and node scheduling,
concurrency, timeout/retry, queue and memory-policy changes do not require OCR.
Changing a secret reference, endpoint or source locator inside a stored recipe
is not automatically an identity-preserving migration. Source relocation reuse
requires verified content identity and unchanged routing predicates. Chunking,
embeddings, summaries and graph projections can consume existing text but must
rebuild their own changed artifacts. Native-text thresholds may select additional
pages for OCR; DPI, sampling, model and prompt changes remain semantic.

### Operational persistence and upgrade

Policy-only producer updates persist in the versioned
`__metadata__:enrichment_execution` overlay, scoped to the complete semantic
producer definition. They leave the frozen publication catalog, its exact byte
digest, authority epoch and accepted causal receipts unchanged. Write plans
retain that frozen catalog while planning requests with the effective policy;
reopening the owner reapplies the overlay. A changed model or source recipe
cannot inherit an unrelated overlay. Structural catalog reconciliation compares
semantic producer definitions and preserves current operational overrides.

Standalone publication witnesses use a policy-neutral recipe. Before replacing
a legacy catalog, its old policy-dependent recipe is linked to the neutral
recipe in the same transaction. Compatibility requires exact parent and output
digests, never just a matching artifact body. This creates records per historical
producer policy, rather than walking the corpus or rewriting document receipts.
Existing immutable catalog commands can validate their original semantic digest;
new commands and transfer compatibility use the policy-neutral definition.

Incomplete-only preparation reads coverage and generation from the same manifest
snapshot. A durable target is that snapshot's next generation; a concurrent
completion can fulfill it without a second OCR run. Synchronous preparation
likewise respects an already fulfilled target. Range selection reads only the
manifest, with a typed header decoder that skips child-range and operation payloads,
without constructing public descriptors or loading saved extraction state.
