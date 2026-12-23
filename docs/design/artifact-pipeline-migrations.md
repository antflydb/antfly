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
retry for incomplete pages. Changing the model requires a new extraction pass
even if the original pages all succeeded.

Reserve space for both sets of artifacts, postings and merge work until rollback
expires. No source copy is required. During overlap, new writes may feed both
pipelines. Restrict catalog mutations to one operator while staging. Each producer
registration uses `If-None-Match: *` on the catalog snapshot used for the write.
An existing declaration returns 412. The two writes are separate. Upgrade the
API before staging and ensure intermediaries forward the conditional header.
After an interrupted stage, inspect both definitions and finish the missing
registration or choose a fresh suffix. Never silently overwrite a partial stage.

## Operating sequence

1. Inventory the live indexes, their sources, aliases and downstream readers.
   Bind serving reads to the original physical stream or a stable alias before
   adding another producer. Upgrade all query coordinators and workers first.
   An older worker may reject the concrete unit selector.
2. Register the new extraction and chunk producers in dependency order. Defer
   consumer creation so index backfill cannot start a corpus-wide extraction
   before the pilot. Registration can process incoming writes immediately.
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

## Creating indexes on a populated table

Managed admission records one resumable source scan for each new consumer.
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
