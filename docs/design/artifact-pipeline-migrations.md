# Migrating a document extraction pipeline

An extraction recipe defines the meaning of a page. Replacing a renderer, reader,
recovery model or upstream producer can change its text, positions and descendants.
Keep the original source keys and store the new results under separate artifact
names in the same table. Each physical consumer reads one version. An index alias
provides a single switch for serving text and navigating the pages that produced it.

## Identity and cost

A producer name identifies a stream, a generation identifies one publication
within it, and an index incarnation identifies a physical consumer. Generations
from two producers have no ordering relationship. Compare immutable source
identity, document key, page range and PDF digest across versions. A token
budget, batch size or region cap can change without replacing a compatible
recipe. Increasing those limits leaves successful output alone. Use an explicit
retry for incomplete pages. Use a new producer when all pages must share
one model revision. A compatible reader replacement can keep the existing
publications and their provenance.

Reserve space for both sets of artifacts, postings and merge work until rollback
expires. No source copy is required. During overlap, new writes may feed both
pipelines. Restrict catalog mutations to one operator while staging. Each producer
registration uses `If-None-Match: *` on the catalog snapshot used for the write.
An existing declaration returns 412. The two writes are separate. Upgrade the
API before staging and ensure intermediaries forward the conditional header.
After an interrupted stage, inspect both definitions and finish the missing
registration or choose a fresh suffix. Never silently overwrite a partial stage.

## Replacing a model in place

Use `PATCH /tables/{tableName}/artifacts/{artifactName}/enrichment` when a
provider retires a model and existing output remains useful. The target
is one installed model role on an existing asset producer. It requires table
administration rights. A request without replay might look like this.

```json
{
  "provider": "antfly",
  "model": "lightonai/LightOnOCR-3-0.8B:safetensors",
  "revision": "36d8636925327c671bd8e479c517a004f7566bd9"
}
```

`role` defaults to `reader`. Use `recovery` to replace the installed recovery
model independently. A plain name follows the installation or provider.
To pin an Antfly registry model, use an inline pin or a separate immutable
revision. A hosted reader accepts its provider-native model ID. Keep the same provider, endpoint and credentials. Moving pages to
another provider is an explicit recipe and data access decision.

The execution policy stores the active binding. The model embedded in the
original producer continues to identify the recipe. A budget-only PUT that
omits the producer retains the binding. A full producer PUT is a recipe
replacement. On ordered shards, installing a different recipe starts a
new catalog epoch and can regenerate existing documents independently
of a model replay. New invocations use the active binding. Published results keep
the original model attribution. Running calls can finish on the previous
binding. To enforce a uniform model across a release, use the separate
generation and alias procedure below. Embedding spaces still require their
own index migration.

Upgrade API servers, shard replicas and hot standbys before the first
replacement. Raft checks that every member can read artifact effect
protocol 29 when installing the catalog. The batch protocol
version alone cannot establish that capability. Wait for the rolling
upgrade to finish before retrying a blocked installation. Standalone
servers enforcing continuous HA reject model PATCH requests, including
those without replay.

Adding an index or changing the schema can also start a new catalog epoch.
On ordered shards, a complete extraction with a versioned source can keep
its existing pages, generation and model attribution. Antfly checks the
source, recipe, replay input and selected directory before renewing the
publication. A pending repair or a comparison against another live
publication requires a fresh check. Renewal requires artifact effect
protocol 30. Upgrade every applying replica and hot standby before using it.

### Choosing existing work

`reprocess` is an instruction on the change request. It is consumed once
and never becomes a standing trigger. The default is safe during startup,
catalog refresh and routine replacement of a deprecated model.

| Selection | Existing work |
| --- | --- |
| omitted or `none` | Keep published output. Create no job. |
| `incomplete` | Use the normal missing and incomplete artifact retry, including failed PDF pages. |
| `needs_review` | Revisit eligible flagged pages. Optional `reasons` match any listed reason. |
| `previous_model` | Revisit outputs attributable to the outgoing role and model. Skip unknown provenance. |
| `all` | Request a full pass, including successful machine output. |

For example, attach the following fields to a replacement request to revisit
a subset of the review queue.

```json
{
  "role": "recovery",
  "provider": "antfly",
  "model": "lightonai/LightOnOCR-3-4B:safetensors@b71010f095dc3735de7ee6b9969bff8f8f50b39a",
  "reprocess": {
    "selection": "needs_review",
    "reasons": ["table_fragment", "uncovered_text_regions", "low_confidence"],
    "limit": 20
  }
}
```

A 200 response means no job was created, including when the requested model
is already active. A 202 response includes the queued job. Inspect its ID,
then POST to `/tables/{tableName}/artifacts/{artifactName}/reprocess-jobs/{jobId}/advance`
for each bounded pass. Each shard scans at most `limit` source records
per advance. A job can cover the whole table. Dropping the table makes the job
inaccessible even after recreating it under the same name.
Use the existing status and cancel routes.
Cancellation stops subsequent admission. It leaves the model installed.
Check actual page results and publication receipts before promotion.

Catalog replacement and job creation commit separately. On a standalone
server, PATCH also waits for active local publishers to load the new
policy before creating a job. Replacing an existing producer with PUT
or removing one with DELETE also waits for active publishers. A 503
reporting pending local projection means the catalog changed and the
server could not confirm that all active publishers had caught up.
Repeating the PATCH checks them again.
A 503 reporting job creation failure can also leave the model installed.

Save the job ID from a 202 response so you can inspect or resume the job
on the accepting API server. With persistent storage, that server recovers
queued jobs and their cursors on restart. Distributed job IDs and history
are local to the accepting server. Each gateway starts its durable counter
at an independently chosen offset within the safe integer range for JSON
clients. Route subsequent calls back to the accepting gateway.
If the response was lost, check the provenance of a fresh output
before deciding which work remains. Repeating the same change does not
create another job or reveal the first ID. The public catalog omits the
private binding.

A later model change invalidates the earlier selection at the next admission, even if
a rollback restores the same model names. Each change records a private
generation in the execution policy. Budget edits keep it. A replica that
has received replay work ahead of its policy waits for that generation
before invoking a provider.

### Model roles and ownership

Use the same policy for every compatible inference role. The owner of
stored output also owns the scan and the decision to publish a replacement.
One PATCH changes one role. A model name alone cannot change the schema,
prompt, credentials, endpoint, connection, or authority to publish.

| Target | Role and behavior |
| --- | --- |
| PDF extraction | `reader`, `generator` for a generator-backed read, `recovery`, or `detector`. The other selectors stay unchanged. |
| Visual descriptions | `captioner` changes the installed caption model. A hosted captioner accepts an optional deployment `revision`. |
| Direct assets | `reader`, `generator`, `extractor`, or `transcriber` selects the matching adapter. A generator-backed extractor keeps its schema. |
| Classification | `classifier` selects the model of a decision producer or its generator. Embedding-based and ambiguous cascaded decisions need a new recipe. |
| Stored suggestions | `reviewer` or `captioner` names an existing reader or generator. Review suggestions belong in a separate artifact. They confer no reviewer identity or approval. |
| Media extraction | `transcriber` changes the transcription adapter. The document manifest does not prove a particular transcription model, so it cannot select `previous_model`. |
| Query-time scoring and advice | Replace a named reranker, generator or other provider in configuration. These calls have no stored results to replay. |
| Embedding | Build a compatible vector index generation, backfill, qualify retrieval and switch the alias. Never mix vector spaces through model replacement. |

A replacement stores exactly the requested selector. It never copies a discovered
revision into configuration or triggers replay when a provider changes weights.
Record reported execution provenance separately. A previous-model scan requires
attributable output. A name can identify the configured invocation but cannot
distinguish two installations of the same name. Missing evidence, seeds and
human corrections cannot be used as execution receipts.

For embeddings, a plain name is an operator guarantee that document and query
encoders remain compatible. An explicit pin still selects that revision.
A cache key includes the effective endpoint, credentials, model, input settings,
task and dimensions. A planned document batch derives that shared identity once,
then hashes each exact input. A published revision partitions the cache even if
a legacy endpoint cannot enforce it. In that case it is only an observation.
Never send a cache digest as a model pin. A known change invalidates reuse across
generations. Equal dimensions alone do not establish compatibility. For an
incompatible change, build a replacement index and backfill it with the matching
encoder, validate retrieval, then switch the alias and retain the old index
for rollback. Automatic embedding-space migration is tracked in #2353.

For example, the following change revisits only suggestions attributable to
the outgoing reviewer on a separate machine-generated advice artifact.

```json
{
  "role": "reviewer",
  "provider": "antfly",
  "model": "acme/reviewer",
  "revision": "0123456789abcdef0123456789abcdef01234567",
  "reprocess": {"selection": "previous_model", "limit": 25}
}
```

Only PDF workflows have a page review queue and reason filters. On direct
assets, `incomplete` selects missing outputs. A local direct producer retains
the original input digest and attaches the model and output digests to it.
An identical source can reuse the result after a replacement. Manual edits,
old input-only receipts and unproven results cannot establish model identity.
Ordered execution records the dispatched model and a digest of the rendered
input on fresh direct results once the catalog has activated effect
protocol 29. Earlier proofs have no model
digest, even on a new cluster using an older catalog protocol. The first
replacement can therefore skip those results with `previous_model`. Use
`all` if those machine outputs need a fresh invocation.
The selection checks the outgoing binding before replay. A model digest
identifies the configured dispatch, without attesting to provider internals.
Never infer the historical model from the current configuration.

A seed or correction can change the output without advancing the source
version. Local replay checks both revisions and the selected provenance
under the write lock. A reader named on an operator repair does not prove
model execution. A stale proof cannot select a document.

For a local direct asset, a model job journals one bounded page per shard.
It leaves document versions and expiry times intact. The worker checks
the selected model, source revision, output and receipt before calling
the provider and again before publishing. Readers can continue to use
the prior output while inference is pending. An intervening source edit,
model change or manual replacement can supersede the work.

For a replicated direct asset, each shard submits the selected IDs and
their source, output and model digests in one ordered request per page.
The scanner releases its snapshot before submission. Each voter appends
the work and its acceptance receipt together. Only the current owner can
invoke the provider. It checks the binding and the source and output
revisions again before dispatch. A later edit can supersede the work.
Dependents refresh from accepted output.

On both paths, a successful advance reports admission. The job's
`reprocessed` count includes work still awaiting inference or publication.
Verify published content separately.

Reprocess pages stop at the requested limit or a 512 KiB budget for IDs,
producer names and digests. One longer ID can fill a page by itself.
Continue until the job finishes, even when a page is short or skipped
every document.

For extraction, a source write can overtake a replay after admission. Inspect the
artifact's reprocess status to distinguish a published result from a
superseded request. The new source uses ordinary extraction rules under
the active model and may reuse unchanged output. The raw manifest can
retain the prior sequence as a publication fence with
`reprocess_superseded: true`. An already published replay keeps its
published status on later source edits. Removing and recreating a producer
retires an outstanding model replay even if the recipe is identical.

A model replay, including `all`, leaves a fully seeded extraction or
caller-owned direct asset alone. Partial PDF seeds and reviewed pages stay
bound while eligible machine pages can change. The ordered path carries
a full-pass request with publication preconditions so a concurrent repair
cannot turn it into an unconditional overwrite. A conflicting `keep` or
identical seed preserves the existing producer receipt. For a direct
asset, the seed must match the producer input. Validation can compare
a new input with the recorded digest without fetching an old URL again.
An accepted replacement changes ownership.

### Named inference providers

A deployment can replace query-time models as part of loading its next
configuration. Key `model_replacements` by registry and name. For example,
with the provider entries already present in the same configuration file,

```json
{
  "model_replacements": {
    "rerankers/search": {"model": "rank-2026"},
    "generators/advisor": {"provider": "antfly", "model": "acme/advisor@0123456789abcdef0123456789abcdef01234567"}
  }
}
```

The registry resolves each override at configuration load. A reader,
transcriber, Jev decider or reranker can start with its provider default.
Use the same `model` override for speech synthesis. It selects the ElevenLabs
`model_id` and preserves the voice. Vertex speech selects only a voice and
rejects model overrides.

To roll back, remove the override and reload the original configuration. Supplying `provider` or
`connection` asserts the existing value. Unknown targets, credential changes,
embedding roles, changes to a connection embedded in the model ID,
and replay selections other than `none` are configuration
errors. For a stored artifact use its PATCH and job lifecycle even if it
shares a connection with a named provider. Review any provider or data
boundary change separately before sending content.

## Operating sequence

1. Inventory the live indexes, their sources, aliases and downstream readers.
   Bind serving reads to the original physical stream or a stable alias before
   adding another producer. Upgrade all query coordinators and workers first.
   An older worker may reject the concrete unit selector.
2. Register the new extraction and chunk producers in dependency order.
   Registration can process incoming writes immediately. On standalone
   tables, defer consumer creation to avoid starting a full index backfill
   before the pilot. On ordered shards, pilot on a separate small table.
   Registering a producer can start historical work across the whole table
   before the first job advance, even without an attached consumer.
3. Start a durable artifact reprocess job with `advance=false` and
   `selection=incomplete`. Missing output qualifies, so an empty candidate
   receives a full pass. Test a small key interval first. Each explicit advance
   scans at most the configured rows **per shard**. Document count does not
   bound pages, tokens or inference charges. Pause between advances, check the
   stored job after ambiguous responses and cancel at pass boundaries.
4. Observe actual publication independently of job success. Inspect unresolved
   pages and repair issues. Revisit incomplete ranges after fixing causes.
   Catch up with writes, then freeze source and catalog changes and verify the
   sealed inventory. The Grepstein command streams the publication with four
   workers and checks the complete source index count. It requires unique
   publication keys and a source-only table. Extra graph or unrelated rows
   block automatic promotion. The scan is not a transaction with the alias PUT.
5. Attach physical unit and chunk text indexes to the qualified producers.
   Require both aggregate and shard readiness. Compare search results,
   provenance, OCR differences, page order and representative dense tables.
   A complete index alone cannot establish extraction quality.
6. Promote the chunk text alias with the exact previous physical name, a fresh
   idempotency key and complete readiness. The server validates the target
   against a catalog cut. Reuse that key only to reconcile the same request.
   The CLI reads back the current binding to catch replay after rollback.
   Competing expected targets fail. An A → B → A sequence can satisfy an old
   name comparison, so serialize promotions. Retain the physical targets.
7. Validate new searches and a fresh page traversal. Roll back with a reverse
   conditional alias update. The original serving index may be queryable with
   known gaps. Restoring it explicitly accepts those gaps. Resume writes after
   validation. Retire old consumers only after checking every binding, queued
   job and retained reader. Remove dependencies in reverse order. No automatic
   deletion or garbage collection runs as part of promotion.

## Retiring default text sources

An artifact with `full_text_index: true` feeds every full-text index that
has no explicit artifact sources. This includes the automatically created
`full_text_index_v0`. A chunker's inline full-text configuration also opts in,
including when an embedding index owns the chunker. In that case dropping
the embedding index also removes a text source.

Keep the route enabled when adjusting chunk size or reprocessing existing
documents. The catalog returns HTTP 409 if a request removes the producer
or disables the route while a dependent index remains. To withdraw the
route, move serving reads to a replacement with explicit sources, retire
each dependent index, then update the producer. Recreate any default
indexes still needed and wait for backfill before switching reads back.

## Creating indexes on a populated table

On ordered shards the catalog establishes obligations for every producer
on historical documents. Budget for other producers in the same catalog,
including those outside the new index's dependency graph. Key bounds and
pausing a reprocess job control only the work requested by that job.

On standalone tables, managed admission records one resumable source
scan for each new consumer.
Each scan selects the requested page or chunk outputs and their transitive
inputs. The journal preserves that selection across restart. A page index
does not request every chunk, embedding or caption derived from the page.
If a row arrived between page and chunk registration, the chunk scan can
build its missing output from the verified stored pages. It preserves the
page payloads and existing chunk sets. Adding chunks advances the manifest
generation, so restart any traversal pinned to the previous generation.
The worker may create missing outputs and check existing fingerprints as
usual. Attaching an index can therefore process **all** missing sources for
that index. Finish a bounded pilot before attaching either consumer.

The worker batches disjoint documents. If another build selects a document
already in the batch, the worker ends the batch before the new selection.
Each parked retry can then recover its exact scope from one journal entry.
A new consumer that depends on a delayed producer shares its retry deadline.

An index scan may encounter an already published PDF with failed pages.
For the same source and execution configuration, reuse a converged
publication when its inventory accounts for every terminal failure.
An unresolved reading or invalid visual description requires an explicit
nonretryable result. A truncated diagnostic sample cannot establish that
all failures are terminal. Retain failure status, repair visibility and
the option to retry explicitly. Index completion alone cannot qualify OCR.

When a background retry does need inference for the same bound PDF,
resume incomplete pages. Check the PDF digest, source fingerprint,
descriptors and page sequence before replacing the publication. Reuse
successful siblings, including native pages and reviewed text. Check
failed pages against any existing fallback text before publication.
Reject a broken binding or evidence regression. A changed source or
explicit full reprocess follows its own extraction policy.

An explicit reprocess also includes the requested producer's
downstream consumers. An ordinary source mutation still runs the full plan.
Opening the table after a catalog change does not start a second scan.
For a new text consumer, a current replay cursor and producer receipts do
not prove that historical units or chunks were indexed. A reused producer
can settle without emitting a new text write. The bounded snapshot build
and catch-up must publish the new projection before it can serve. The
alias keeps routing searches to the previously qualified generation.

## Startup and missing receipts

A local text or graph consumer may have a published projection but lack the
current per-source completion records. Startup checks bounded pages of primary
keys. It skips live rows with current receipts for the index generation, recipe
and primary revision. Each remaining journal entry combines the missing producers
and their prerequisites for a document. An ordinary write still runs the
normal plan. Previously queued journal entries without this information
retain their original behavior.

Upgrade workers before relying on scoped recovery. A worker that predates
producer selections can still read the document keys and may run the full
plan for those rows. Current workers read both the earlier per-output
selections and the grouped lists, including after a Lite database reopens.

When a document extraction already exists, receipt recovery checks the source
and recipe fingerprint, publication identity, saved unit descriptors and
navigation summary. A receipt check alone leaves saved state and navigation
blocks intact. A newly selected chunker can run from these verified pages.
The extraction state records each completed chunker definition, including
one that legitimately returned no chunks. An empty result keeps the current
navigation generation. Existing chunks from a different definition, or
older chunks with no saved definition, cannot prove a missing receipt.
Recovery preserves those chunks and requests an explicit reprocess for the
affected consumer.

Source templates run locally for this check. A conditional branch that
needs a remote helper requires an explicit reprocess.
If it cannot prove reuse locally, it preserves the output and
records `ExtractionReprocessRequired` in the repair inventory. Compare the
source and the published text before requesting an explicit reprocess. A
missing output can still require inference. Strict drains report unresolved
requests even while a published projection remains available.

A clean, installed full-text projection can continue to serve its published
cut during local receipt recovery. The checkpoint must belong to this
configuration and be covered by the resident applied sequence. A new catalog
build, damaged projection, active rebuild cursor or unvalidated replacement
cannot use this exception. Queryability requires admission on every shard.
Completion additionally requires the source and consumer checkpoints to
converge. Keep the alias pinned until qualification succeeds.

## Read boundary

Use `hierarchy.children.artifact` for pinned comparisons and
`hierarchy.children.index_alias` for serving. The coordinator follows declared
artifact inputs to a unique document extraction root and forwards the physical
name with the index incarnation fence. Missing, ambiguous and cyclic alias
lineages fail closed. Storage skips unrelated manifests before reading navigation
blocks. A missing explicit stream returns no pages. Unscoped requests retain the
combined view for compatibility and may show multiple versions of a page.
Restart on `hierarchy_cursor_stale`. To keep separate requests on one generation
during a cutover, pin a physical target and producer together.

For ordered artifact members, the first page pins the primary data and
catalog that contain the published member keys and payloads. Source admission
and subsequent pages use the same retained generation. A plain member read
can proceed while unrelated indexes rebuild or have outstanding repairs.
It does not advance producer checkpoints or certify extraction coverage.

A retained member cursor binds this selection to its physical ranges.
Requests with filters, row restrictions or literal index hints keep the
full index snapshot. Restart pagination if the required selection changes
or a coordinator cannot resume the cursor. Older full snapshots retain
their original selection. Ranked searches and backups keep their usual
readiness checks.

An alias switches one index. Independent grep bindings, embedding indexes,
materialized graphs and external caches have their own publication boundaries.
Validate and switch each separately. Keep graph reconciliation serialized.
A transaction spanning several unrelated aliases or a continuously changing
corpus would require a shared publication revision and write watermark. The
current operating sequence uses a sealed input and a brief write freeze instead.

See the [Grepstein commands](../../examples/grepstein/README.md#versioned-pdf-migration)
and [qualification evidence](inference/grepstein-release-qualification.md).

## PDF evidence and coverage

See [PDF page evidence and partial search](pdf-page-evidence.md) for independent OCR and caption results, bounded recovery, and the publication and search gates.
