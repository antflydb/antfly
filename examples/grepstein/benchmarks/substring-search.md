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
