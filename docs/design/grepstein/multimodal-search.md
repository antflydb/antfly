# Search across media

Configure one PDF collection and up to three additional collections. Each has
a stable public ID and a private table with the corresponding processing
profile. Reserve all for combined search, pdf for the native PDF binding and
grepstein for its client name. A collection becomes discoverable only after
the operator adds its approved binding. The same content access rules apply
to Explorer and GrepAF.

Explorer returns ranked passages. Each collection competes within its own
ranking because scores across media are incomparable. Numbered pages
redistribute unused slots across the remaining collections. Live updates can
move results. GrepAF uses retained snapshots per table for text traversal.

Use the original PDF page, audio segment timing or image original to verify
a citation. Generated descriptions can contain errors. Text matches can
include analyzer highlights on hierarchy children. Apply offsets to their
own UTF-8 source before cropping. Older servers and passages without offsets
may show unmarked text. Semantic similarity
does not establish a literal match.

Before activation test an empty collection, uneven rankings, changing aliases,
a missing original, a range read and a complete scan across every configured
profile. See [service contracts](../../../examples/grepstein/SURFACES.md).

## PDF evidence and coverage

See [PDF page evidence and partial search](../pdf-page-evidence.md) for independent OCR and caption results, bounded recovery, and the publication and search gates.
