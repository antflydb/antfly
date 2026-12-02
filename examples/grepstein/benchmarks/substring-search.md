# Grepstein substring index comparison

Measured on macOS arm64 on 2026-12-02 with a local server containing Antfly
#1942. Two bounded read-only queries retrieved 64 nonempty published PDF page
texts and three transcript segment texts from Grepstein. Each string became
one independent member row in a fresh local database. A single named index
selected `text`; this isolates posting cost from OCR, permissions, audio
decoding and artifact traversal. The data sample is ordered by member ID and
is not a random sample of the corpus.

| Measurement | Lexical | Lexical + substring |
|---|---:|---:|
| Selected-index bytes across local generation directories, counting hard links once | 32,198 | 162,183–162,184 |
| Time from index creation through visible inventory, two trials | 5,330 / 162 ms | 233 / 161 ms |
| Peak sampled server RSS during that interval | 344 / 368 MiB | 380 / 385 MiB |
| First-query members verified, rare / common / absent literal | 67 / 67 / 67 | 1 / 7 / 0 |
| Median warm request latency across six repetitions per query, range across queries and trials | 10.0–11.6 ms | 10.7–15.0 ms |

The two modes returned the same exact member IDs for every query, including the
miss. Each comparison used a full-text inventory and an independent source scan
at the same retained snapshot. The indexed variant disallowed scans. Trials ran
in lexical, substring, substring, lexical order. Build time includes scheduling
and readiness polling; the first lexical run took much longer. RSS is sampled
process memory. These two trials per mode cannot establish a build speedup or
an incremental per-index RAM requirement. The most repeatable differences
were the named index size and the number of members verified.

To repeat, supply a private JSON array of 1–100 nonempty member texts, a local
Antfly binary with #1942, and the Python dependencies in `zig/e2e/antfly`.
The script prints aggregate results. Sample text is not checked in.

```sh
python examples/grepstein/benchmark_substring.py /path/to/antfly /path/to/texts.json
```

## Native artifact grep and schema migration

A second local trial exercised the CLI, native document extraction, and two
full-text indexes selecting the same field on units and chunks. The 67 source
strings above were published as private text documents using their existing
text. The database rebuilt the two populated indexes after a conditional schema
update. A private loopback proxy counted all HTTP bodies for each CLI
invocation, including readiness. The checks compared stdout and exit codes for
the exhaustive regex and case-sensitive fixed-string forms on each repetition.

| Probe, 67 sources after migration | Exhaustive response bytes | Fixed-string response bytes | HTTP requests, either mode | Median CLI ms, exhaustive / fixed |
|---|---:|---:|---:|---:|
| Rare literal | 387,131 | 45,119 | 4 | 233 / 189 |
| Common literal | 387,135 | 97,247 | 4 | 241 / 190 |
| Absent literal | 387,135 | 38,293 | 4 | 178 / 157 |

These are local debug builds and three launches per query. Parent discovery and
coverage still run for the whole search. Server-side projected-text filtering
also reduced transferred bytes on a lexical-only table. The byte reductions
measure the full CLI path. A separate trace on the migrated local database
confirmed that member traversal reached the physical substring field, then
fell back at the physical projection seal check. Thus these CLI timings measure
projected-text filtering. Both named indexes separately served direct
`contains` queries with scan fallback disabled. To skip nonmatching published
members via postings, the retained owner needs a seal proving that this index
incarnation covers the source frontier at that cut. An equal status watermark
alone cannot certify an exhaustive miss.

| Migration measurement (bytes) | 67 separate sources | Same sample joined into one long source |
|---|---:|---:|
| Published units / chunks | 67 / 76 | 1 / 20 |
| Unit text / chunk text, UTF-8 | 8,834 / 9,284 | 8,900 / 9,850 |
| Units index, lexical → lexical + substring | 50,903 → 172,267 | 22,168 → 163,819 |
| Chunks index, lexical → lexical + substring | 56,030 → 184,761 | 38,399 → 193,426 |
| Whole database before / sampled peak / after | 2,284,203 / 2,505,744 / 664,558 | 348,331 / 476,143 / 476,143 |

The joined fixture inserts spaces between adjacent samples and uses the same
512-character chunks with 50-character overlap. Direct retained-cut traversal
counts published members, including their repeated text. File sizes count hard
links once. The peak is sampled every 50 ms and can miss short-lived files.
Background compaction can make the final database smaller than it was before
the migration. For Grepstein, page-level grep searches the units. Give chunks
substring postings when the workload also searches chunks directly. Today
the native table field mapping applies to both selected indexes.

Run the following from the repository root with the Python dependencies in
`zig/e2e/antfly`. Each invocation creates and removes its own local database.

```sh
python examples/grepstein/benchmark_artifact_grep.py /path/to/antfly /path/to/antfly-grep /path/to/texts.json
python examples/grepstein/benchmark_artifact_grep.py /path/to/antfly /path/to/antfly-grep /path/to/texts.json --join-members 67
```

Use `--previous-server /path/to/affected/antfly` to reproduce the prior named
index load failure, reopen the same database using the supplied fixed binary,
and check both indexes with scan fallback disabled. The local immediate-restart
trial recovered both indexes automatically and returned the same grep output
as exhaustive matching. On the affected startup path, maintenance reported
zero repair runs even though the runtime knew the old generation needed a
rebuild. The new scheduler starts periodic bounded discovery after its first
configured interval even if the initial repair notification was missed.
