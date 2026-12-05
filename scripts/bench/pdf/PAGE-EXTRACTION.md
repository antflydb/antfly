# PDF page extraction qualification

## Lookup cost

The benchmark opens the document and extracts all pages. Every page has its own content stream, resource dictionary and font. The padded layout places 32,768 unreferenced objects before the first page. The sparse layout leaves holes between page object groups. Each binary also dumps source-order page text. Both dumps must equal the hand-generated page sequence byte for byte. Each timed run must report the output rate expected for that sequence across all iterations.

On an Apple M4 Max, macOS arm64, Zig 0.17.0, the table shows median milliseconds per document for merged #1979 (8e4a44088b) and this change. Each cell uses five alternating process pairs, five extractions per process after one warm-up, with the PDF bytes in memory. Other work ran on the host. Small differences on the dense and sparse inputs are within the range of the repeated runs.

| Pages | Dense, before → after | Padded, before → after | Sparse, before → after |
| ---: | ---: | ---: | ---: |
| 32 | 2.53 → 2.54 | 6.09 → 4.26 | 2.54 → 2.53 |
| 128 | 11.08 → 11.07 | 19.96 → 12.80 | 11.26 → 11.04 |
| 512 | 58.22 → 57.25 | 90.01 → 58.71 | 57.04 → 56.18 |

A separate padded 512-page run measured peak process RSS of 42.3 MiB before and 40.2 MiB after. Wall time includes parsing and native text extraction. OCR, network, indexing and database publication are outside this measurement.

Build the isolated benchmark in each worktree with `cd zig && zig build lib-pdf-bench`. From the candidate repository root, run the comparison with Python 3.12. The JSON includes input hashes and all timed observations.

```sh
python3 scripts/bench/pdf/bench_page_lookup.py "$BASELINE_BIN" zig/zig-out/bin/lib-pdf-bench /tmp/antfly-page-perf
```

## When does extra OCR recover text?

The database test exercises the default auto policy, a loopback reader and the published manifest. Separate experiments use the native page analysis to evaluate two additional routing signals. The glyph candidate requires at least eight unresolved glyphs and a loss ratio of at least 10%. The visual candidate examines a single axis-aligned image occupying at least 40% of the page with no overlapping text run. Both thresholds are experimental. Eligibility for either candidate adds a call only when the existing policy would retain native text.

| Synthetic page | Current auto attempts | Trial signal | Reviewed result |
| --- | ---: | --- | --- |
| Digital invoice | 0 | None | Exact native amount retained |
| Short title | 1 | None | No additional call |
| Readable heading over scanned invoice body | 0 | Image | OCR of native pixels recovered “Orchard delivery 391.62” alongside the native 1042.75 |
| Same body with invisible OCR text | 0 | None | Both amounts already searchable |
| Same area occupied by decoration | 0 | Image | One additional call without any text gain |
| Unmapped codes emitted as replacement characters | 1 | Glyph loss | Existing policy already called OCR |
| Unmapped codes silently dropped behind readable text | 0 | Glyph loss | Eighteen missing codes detected. Their original characters have no independent transcription |
| Intentionally empty ActualText replacement | 0 | None | Suppressed content stays suppressed |

The trial would add three calls on these eight fixtures. One recovered a reviewed body, one was unnecessary, and the third detected genuine mapping loss whose recoverability remains unknown. A hidden run overlapping an image is only weak evidence that a whole image is covered. Keep these signals observational until labeled real pages measure missed regions, unnecessary calls, recognition quality and exact-number retention with the deployment reader.

The optional recognition check uses Tesseract 5.5.4 on Antfly's 150 DPI auto-sampled PNGs. The database test uses a fixture reader to measure routing. Neither measurement predicts hosted LightOn throughput.

## Tagged order and composite fonts

The development trial admits direct heading and paragraph leaves with unique page-local MCIDs, consistent parent-tree entries and native runs that match each text operand in paint order. On the two-column fixture the native page order joined the two headings. The tagged candidate kept each heading with its balance. Every emitted UTF-8 byte span slices the corresponding run and retains the same bounding box. Sparse, duplicate, dangling or swapped owners, loose text, repeated forms, page rotation, marked artifacts, remapped text operands, malformed trees, structure-level replacements, empty replacements and a cross-page paragraph all use the original native page analysis. The tests compare the whole fallback object, including geometry. No default reads the experimental order.

Embedded CID encoding CMaps can now inherit another embedded CMap through the PDF's UseCMap reference. The vertical fixture compares an inherited recipe against a flattened one using the same embedded font, independent CID-to-glyph and ToUnicode mappings, and identical native pixels. Both emit the Unicode sequence “fi漢”. Unit tests cover indirect CMap names, exact final-byte budgets across stream filters, a child override mapping to CID zero, an adjacent inherited CID, mixed code widths, cycle rejection, mismatched names and the cumulative stream budget. Unsupported external CMap names still require a separately qualified mapping resource.

Run the page trials from the repository root.

```sh
uv run --python 3.12 --with pypdf==7.2.0 --with Pillow==13.0.0 python scripts/bench/pdf/qualify_pages.py zig/zig-out/bin/lib-pdf-bench /tmp/antfly-pages
```

To exercise recognition, add `--with tesserocr==2.13.0` before `python` and `--tessdata /path/to/tessdata_fast` after the output directory. The runner verifies the SHA-256 of the English tessdata_fast 4.1.0 model. To regenerate the small checked-in PDFs, use the same Pillow version and run `page_fixtures.py zig/lib/pdf/testdata/page-quality --quality-suite`. The other fixtures are generated at runtime.

## Independent extraction and searchable repair

The optional Apache runner checks version-pinned JAR hashes and runs only generated PDFs. It preserves per-page output and tool stderr, evaluates text and numeric tokens against reviewed expectations, and records source hashes, executable identity and elapsed time. A JDK compiles a small PDFBox adapter once. Each fixture runs in a fresh JVM and traverses the physical page tree once in each of stream and positional order, retaining independent page counts and empty pages. Tika extracts the document to XHTML in one process with OCR disabled. The PDFBox time covers both orders in one JVM, including startup. A stale page-tree count fixture checks that both orders retain exactly the two physical pages, including a trailing blank. Tika uses PDFBox for PDF parsing, so their agreement is one reference family. [Tika PDF parser](https://tika.apache.org/3.2.3/formats.html#Portable_Document_Format) · [PDFBox CLI](https://pdfbox.apache.org/3.0/commandline.html)

```sh
uv run --python 3.12 --with Pillow==13.0.0 python scripts/bench/pdf/compare_apache_pages.py zig/zig-out/bin/lib-pdf-bench /tmp/antfly-apache-pages --pdfbox /path/to/pdfbox-app-3.0.5.jar --tika /path/to/tika-app-3.2.3.jar
```

For a paired render comparison, add the pypdf and tesserocr dependencies above and pass the same `--tessdata` directory to the Apache runner. It renders the same page with Antfly and PDFBox at 150 DPI and scores the recognized text on each image. On the mixed and hidden-text fixtures, both renderers preserved the line “Orchard delivery 391.62” and the native 1042.75. The decorative plate produced no extra text in either rendering.

All three tools passed the reviewed assertions on classic, stream, hybrid and incremental xrefs, a three-page document, a mixed scanned page, and a tagged page with a loose footnote. The report retains each engine's original text. The reference suite records normalized comparison separately from pinned engine behavior. It also checks exact native Unicode and byte spans, including a mixed-direction line and two marked overlays.

The public API and grep test publishes a three-page PDF with an invalid middle content stream. A match on the last page must cite page three. An absent term must return exit 2 with complete scanning and partial coverage. Correcting the source under the same key restores the middle match, preserves the three page IDs, and makes an absent term a complete no-match with exit 1. Run the tests against locally built binaries.

```sh
cd zig
zig build antfly grep
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_GREP_BIN="$PWD/zig-out/bin/antfly-grep" uv run --project e2e/antfly pytest -q e2e/antfly/test_pdf_xref_publication.py
```

## Labeled LightOn and retrieval trials

The reader trial uses two Grepstein ledger pages from dataset 12 and three
redistributable controls. The controls cover a scanned invoice body below a
digital heading, the same body with a hidden OCR layer, and an equally large
decoration. The corpus pages have independently checked headings and footer
identifiers. The labels file pins raster hashes and crop coordinates in source
pixels. A crop uses the same scale as its full-page counterpart.

On an M4 Max, the local Antfly v0.3.8-rc.6 executable ran LightOnOCR-3-0.8B
revision `36d8636925327c671bd8e479c517a004f7566bd9` on Metal at 60% of the
150-DPI raster dimensions with a 256-token cap. Each request started its own
process. The GPU column sums the reader's Metal decoder frame counter. Vision
encoding, model loading and host work are outside that counter.

| Arm, five pages | Reviewed labels recovered | Exact numeric tokens or IDs | Duplicate reviewed labels | Reader calls | Decoder GPU seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| Automatic selection with measured reader outputs | 8/9 | 8/9 | 0 | 2 | 0.637 |
| Native text | 8/9 | 8/9 | 0 | 0 | 0 |
| Full-page LightOn | 9/9 | 9/9 | 0 | 5 | 1.500 |
| LightOn on selected regions | 6/9 | 6/9 | 0 | 7 | 0.980 |
| Native text followed by regional output | 9/9 | 9/9 | 5 | 7 | 0.980 |

The local database selected full-page OCR for both sparse ledger pages and native
text for all three controls. The automatic arm uses that observed decision and
the measured reader output. The additional recovered amount came from the
synthetic invoice. Both corpus
pages already contained every reviewed label. Blindly appending crops repeated
four labels on those pages and one on the hidden-text control. The decorative
crop used a model call without improving recall. These observations support
keeping region selection experimental. A deployment decision still needs
positive examples of missing body text from real documents, more layouts, and
throughput measurements on the intended service.

The same five pages ran on a DGX Spark (GB10, CUDA) with the 4B reader at
revision `b71010f095dc3735de7ee6b9969bff8f8f50b39a`, using the same binary
release, input scale and 256-token ceiling. Both full ledger pages returned
`ReadOutputTruncated`. The other three full-page calls recovered all five
control labels. Seven regional calls completed and recovered 6/9 labels.
Appending their output to native text recovered 9/9 with five duplicates.
Wall time across the five full-page invocations was 175.2 seconds, including
the two truncations. The seven regional invocations took 216.8 seconds.
These times include a fresh process and model load per call and Nsight tracing.
Only two of the twelve child processes yielded usable kernel timelines, so
the run does not establish aggregate CUDA device time or warm service throughput.
A separate unprofiled full-page retry at 8,192 tokens on each ledger image
reached the 180-second per-request deadline twice. Neither produced a scored
result. The trial cannot establish whether a longer deadline would recover
more text.

To reproduce, copy `reader-route-pages.json` into a private working directory.
For the numeric IDs, verify the local source window against `window_sha256`
and extract `window_page` with `pdfseparate`. Use the resulting single page as
the row's `pdf`. The remaining PDFs are in `zig/lib/pdf/testdata/page-quality`.
For each page run `lib-pdf-bench dump-text INPUT NATIVE_TEXT page` and
`lib-pdf-bench sampling-report INPUT 150 1 PREFIX`. Use the row's ID as the
prefix and keep its auto PNG. The runner verifies its digest before inference.
The public API test checks the automatic route with a local reader fixture.
The local LightOn runner measures recognition separately.

```sh
uv run --python 3.12 --with Pillow==13.0.0 python scripts/bench/pdf/qualify_reader_routes.py \
  "$PRIVATE_DIR/reader-route-pages.json" "$PRIVATE_DIR/work" "$ANTFLY_BIN" "$LIGHTON_MODEL" --backend metal
```

The retrieval trial indexes the same pairs of adjacent runs under both page
order and candidate tagged order. It queries for each account heading and its
own balance and checks the returned page and regions. A second trial uses
the public blank 2024 Form 1040. It checks that fallback on both real pages
preserves indexed phrase hits and citations. The Unicode fixture also checks
literal grep of a mixed Hebrew, Arabic and Latin line, an amount across a
spaced row, and semantic replacements over an accent and double-painted bold.
Its ToUnicode mapping uses synthetic character codes to exercise extraction.
[IRS 2024 Form 1040](https://www.irs.gov/pub/irs-prior/f1040--2024.pdf)

Run all qualification cases with a locally built database and CLI.

```sh
cd zig
ANTFLY_BIN="$PWD/zig-out/bin/antfly" ANTFLY_GREP_BIN="$PWD/zig-out/bin/antfly-grep" \
ANTFLY_PDF_BENCH_BIN="$PWD/zig-out/bin/lib-pdf-bench" \
ANTFLY_PDF_TAGGED_1040="$PRIVATE_DIR/form1040-2024.pdf" \
ANTFLY_PDF_ROUTE_MANIFEST="$PRIVATE_DIR/reader-route-pages.json" \
uv run --project e2e/antfly --with pypdf==7.2.0 pytest -q e2e/antfly/test_pdf_xref_publication.py
```

### Follow-up on independently labeled pages

The two National Archives scans have no native text. Separate controls add one
invisible session heading to the same JPEG without re-encoding its pixels. A
database test verified that automatic OCR sent all four pages to the reader.
The comparison below used the original scan pixels and manually selected crops
on a warm M4 Max Metal service running LightOnOCR-3-0.8B, Antfly 0.3.8-rc.6,
with 2,048 output tokens per request. Labels and regions were fixed before
reading. GPU time covers decoder frames only. Each row is one observation.

| Page | Reader input | Calls | Phrases | Exact numbers | Wall seconds | Decoder GPU seconds |
|---|---|---:|---:|---:|---:|---:|
| Civil Rights Act | Full page | 1 | Truncated | Truncated | 23.73 | 12.10 |
| Civil Rights Act | Two regions | 2 | 2/2 | 2/3 | 1.62 | 0.71 |
| Voting Rights Act | Full page | 1 | 1/2 | 2/3 | 6.89 | 3.72 |
| Voting Rights Act | Two regions | 2 | 2/2 | 3/3 | 2.16 | 1.09 |

At 512 output tokens both full pages truncated. The regional reads succeeded
with the same label counts. Each pair of regions recovered its labels without
duplicating a phrase. Appending both regions to the control's partial native
text duplicated its session heading on both pages. The measured benefit applies
to selected regions; a production region selector still needs to demonstrate
coverage of the rest of each page and suppress overlaps by location.

Use the National Archives scans as `civil-rights.jpg` and `voting-rights.jpg`
in a local directory. The runner checks both SHA-256 digests. The source pages
provide the transcripts used to check the labels.
[Civil Rights Act](https://www.archives.gov/milestone-documents/civil-rights-act) ·
[Voting Rights Act](https://www.archives.gov/milestone-documents/voting-rights-act)

```sh
curl -fL https://www.archives.gov/files/milestone-documents/images/doc-097-big.jpg -o "$DIR/civil-rights.jpg"
curl -fL https://www.archives.gov/files/milestone-documents/images/doc-100-big.jpg -o "$DIR/voting-rights.jpg"
uv run --python 3.12 --with Pillow==13.0.0 python scripts/bench/pdf/archive_reader_trial.py "$DIR" --prepare-pdfs
# Start a dedicated warm local reader with ANTFLY_BENCH_LIGHTONOCR3=1 and capture stderr in READER_LOG.
uv run --python 3.12 --with Pillow==13.0.0 python scripts/bench/pdf/archive_reader_trial.py \
  "$DIR" --port "$PORT" --server-log "$READER_LOG" --cap 2048
```

### Tagged retrieval and reference rendering

The optional integration test uses a pinned, single-page W3C tagged document.
It checks the nested heading, list and paragraph structure against parent-tree
entries, text-show operands, native run bytes and citation spans. The candidate
goes into a partial document-unit seed alongside the original PDF. The real
chunker and full-text index retrieve a numbered item, and the published unit
retains its right-column boxes. An account fixture compares both orders using
the same 40-character chunk size. Only the tagged order keeps the account
heading with its balance. A loose footnote exercises native fallback.
This qualifies the experiment; native tagged reading order remains opt-in to
the development runner.
[W3C PDF reading-order example](https://www.w3.org/WAI/WCAG22/working-examples/pdf-reading-order/reading-order-2cols-word.pdf)

Set `ANTFLY_PDF_TAGGED_WORD` to the downloaded W3C PDF and
`ANTFLY_PDF_ROUTE_MANIFEST="$DIR/routes.json"` alongside the binary paths in
the pytest command above. A digest check guards the real tagged example.

The manual **Offline PDF reference comparison** workflow verifies both Apache
JARs, disables networking for the comparison, and limits it to five minutes
and 2 GiB. Its artifact contains per-page engine text and expected text,
per-case wall time and, on Linux, peak process RSS. The geometry control checks
a thin rule, adjacent whitespace, an inverted image, a nonzero crop origin and
a quarter-turn against fixed page coordinates in both PDFBox and Antfly. The
text suite also distinguishes genuinely overpainted bold from two identical
labels in separate cells and checks a separately positioned combining accent.
Tika duplicates the untagged bold label under the pinned settings.

### Predefined CMaps, secondary content and damaged files

Run `inventory_pdf_evidence.py BINARY FILE...` with pypdf 7.2.0 on selected
local PDFs. It records named CMap dependencies in page and form resources
alongside native mapping diagnostics. A resource declaration alone does not
show that a failed glyph used that font. Unknown coverage is reported as null.

We inspected nine pages from seven PDFs: two Grepstein pages with previously
incomplete OCR, the two Archives scans, the W3C page, NASA's two-page SM3A
report and the two-page 2024 Form 1040. None declared an external non-Identity
CMap. The tax form had unknown glyph coverage, XFA, and 141 widget references.
Those observations support keeping form values, attachments and annotation
contents outside ordinary page search. An opt-in secondary-content producer
would need its own provenance, access controls, recursion and size budgets.
Require a real missing search term tied to a named map before bundling that
map. For broader xref repair, require a failing original, a known current
revision, a bounded recovery cost and tests excluding superseded or deleted
objects before enabling a new repair rule.
