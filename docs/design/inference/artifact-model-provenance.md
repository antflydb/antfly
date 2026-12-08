# Artifact model provenance

An artifact should identify the inputs and model executions that contributed
to the published output of a specific generation. Grepstein uses this data to
explain which reader produced a searchable match, even after an alias changes
or an inference trace expires.

For whole-page OCR, `/read` returns `reader_attribution` when the accepted
candidate came from an immutable Antfly reader binding. The model includes
the configured variant and the revision has the evidence level `configured`.
The caller can use the page's `model` field to display the configured alias.
The OCR writer transfers the concrete model and revision into the existing
unit provenance fields only when it publishes the matching, complete OCR text.
Legacy responses and unsupported attribution shapes can still publish text.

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
