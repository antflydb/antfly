# Artifact model provenance

An artifact should identify the inputs and model executions that contributed
to the published output of a specific generation. Grepstein uses this data to
explain which reader produced a searchable match, even after an alias changes
or an inference trace expires.

For whole-page OCR, `/read` returns `reader_attribution` when the serving
runtime can identify the installed revision or the accepted candidate came
from an immutable Antfly reader binding. The model includes the concrete variant.
The evidence level is `verified_installation` for a verified serving receipt and
`configured` for attribution from a binding. Grepstein uses managed model
selectors, so the published revision comes from execution when available.
The caller can use the page's `model` field to display the configured alias.
The OCR writer transfers the concrete model and revision into the existing
unit provenance fields only when it publishes the matching, complete OCR text.
Nested coordinators carry the accepted leaf forward. If a region replaces
part of the page, the page carries the retained reader as the default and
the accepted region carries its own contributor and source evidence.

The OCR writer validates each override against the UTF-8 bytes of the
published text. Its `reader_provenance_json` records the original text length,
the default reader and evidence, and ordered span overrides from outer regions
to inner regions. An override with unknown reader identity masks the default.
Each override can carry its own evidence, including the configured identity of
an independent verifier. The unit fingerprint authenticates this metadata
along with the text. Legacy responses and unsupported attribution shapes can
still publish text. For a replicated shard, the first structured provenance
publication requests artifact effect protocol 22. Text continues to publish in the installed
unit format while the catalog waits for the all-replica decoder barrier.
Later writes can include the structured provenance once the new floor is
active. A shard that has activated the new floor requires a binary that
can read v10 units.

When full-page recovery joins several accepted crops, each crop’s proof is
clipped to the bytes retained from it and shifted into the assembled text.
A partial recovery keeps the producer of the original text. A hybrid result
that appends PDF-native numeric rows keeps the reader proof on its OCR prefix.

## Structured extraction

A direct `/extract` response can provide one `model_attribution` for the
batch. A composed extraction records `extraction_provenance` on each accepted
row. The row identifies the leaf that produced its fields, entities and
relations. Its verifier list records the independent executions that agreed
with that row. A rejected primary result contributes no published attribution.
The durable extraction checkpoint preserves the same producer and verifiers
when a run resumes.

A managed Antfly extractor can report the concrete installed model, variant,
and verified revision. Direct extraction uses the bound installation receipt
as its execution identity. It reads attribution from that receipt without
revalidating the model weights after inference. An adapter without revision
evidence leaves the revision absent. Gateway routing can preserve the
requested alias while returning the
execution identity reported by the selected backend. Stored extraction rows
carry that identity after the responses are split into individual artifacts.
Existing indexed evidence still identifies the source text supporting individual
values. If extraction consumes composed OCR, the source segments preserve the
OCR reader attribution and evidence alongside those text spans.

Graph mappings can project the extractor identity into edge metadata through
`_artifact.value.extraction_provenance.producer`. Existing artifacts remain
readable with unknown attribution. When an extractor artifact is seeded,
Antfly records supplied revision and identity evidence as `user_declared`
for the producer and each verifier. This also applies to batch envelopes.
Seeds without attribution remain unknown.

## Reuse by consumers

The unit fingerprint still covers the complete published unit. A change to
reader evidence therefore advances the unit revision and remains visible to
consumers that read the evidence. Text embeddings identify their computation
by the exact input text, embedding recipe, provider revision and reprocess
generation. An unchanged computation can publish the existing vector under
the new causal receipt. An externally stored vector is loaded only after
its metadata matches the computation. Its exact key-bound digest must match
the reference captured with the publication guard.

Full-text publication still produces a current source revision and coverage
obligation. Both prepared and streaming publication can reuse cached
contributions for identical text and analyzer settings. The bounded cache
admits repeated inputs and rebuilds contributions on misses. A mapping that
indexes provenance can consume the updated fields through the ordinary
publication path.

## Shared contract

- A model reference identifies the provider, concrete model, variant,
  revision and execution configuration digest. Keep the alias as a display
  label. Distinguish configured revisions, locally verified installations,
  provider attestations and user declarations.
- A contributor points to a model reference and the output it produced.
  Text can use UTF-8 ranges, regions or audio time ranges. Structured fields
  can use field paths, and vectors can use the vector output identity.
  Retained source text remains a native contributor.
- Evidence records the accepted contributor it supports. Record whether it
  came from source text, an independent visual verifier or a user review.
  A verifier that corroborates a transcript is evidence for that transcript.
- Bind contribution and evidence to the accepted publication transaction.
  A region repair replaces attribution for the affected span and preserves
  the other spans. Repeated model references belong in a bounded dictionary
  scoped to the artifact generation.
- Apply the contract to OCR, transcription, captioning, structured extraction,
  embedding and artifact seeding. Seeded model identities carry the
  user-declared evidence level. Legacy artifacts can carry unknown attribution
  without a rewrite or a new inference invocation.
- Keep rejected candidates, retries and timing in the run diagnostics.
  An optional run identifier links the published provenance to those details.
  Redact credential and endpoint material from both surfaces.

## Inference model replacement

A recipe can outlive the provider model that first served it. Resolve a
[replacement binding](../artifact-pipeline-migrations.md#replacing-a-model-in-place)
at invocation time. Retain the original model, revision and source evidence
on carried pages. The installed model describes the next dispatch. It cannot
supply missing provenance for an earlier page. Recovery attempt identity is
independent of the selected literal transcript and of a reviewer decision.

For a direct asset, bind the dispatched adapter model to the exact output.
A legacy receipt, cache hit or reviewer submission cannot acquire a model
identity retroactively. A query-time reranker has no publication proof to
migrate. Deployment changes affect subsequent calls. The storage and
configuration boundaries are defined in the [role matrix](../artifact-pipeline-migrations.md#model-roles-and-ownership).
