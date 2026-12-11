# Native KV compaction

Antfly's numerical KV compaction engine fits a smaller attention cache and
exports a portable binary checkpoint tied to the same model revision. It uses
native Zig/CUDA and the existing grammar engine. Structured text memory is a
separate context-management feature.

The bounded production qualification covers Gemma 4 E4B Q4_0 on NVIDIA L4
with f16 base KV and eager CUDA execution. FP16, FP8 disk encoding and rotated4
compressed CUDA checkpoints passed the scoped quality, serving, reliability
and latency gates below. This qualification applies to the recorded model
revision and runtime configuration; it is not a guarantee for arbitrary inputs.

The opt-in `ANTFLY_INFERENCE_CUDA_E4B_SHARED_KV_PREFILL=1` optimization
uses E4B's 24 KV-producing layers for every prompt row, then evaluates its 18
shared-KV layers only for the final output row. Intermediate KV-only chunks
omit that suffix. This follows the same model dependency used by
[vLLM's shared-KV fast prefill](https://github.com/vllm-project/vllm/blob/6d1909a1f23e62d38ad25c029dd43a71106a3990/vllm/model_executor/models/gemma4.py#L1229).
Checkpoint preparation/restoration, query capture, hidden-state consumers and
unsupported request shapes retain the full path. This optimization remains
default-off; the recorded full-replay comparison enables it.

## Qwen4 retain-all FP8 CUDA cache

The GB10 resident Qwen4-35B-A3B generator accepts `"cache_dtype":"fp8"`
on `/ai/v1/generate` and `--cache-dtype fp8` in local chat with either
Q4_K_M GGUF or RadixArk ModelOpt NVFP4 weights. Each request owns
its cache. The default F16 route supports 2,048 positions. FP8 supports 32,768
processed positions, including prefill and decode. An explicit cache dtype
bypasses the worker's attention-matching and SnapKV policies. Use one KV policy
selector per FP8 request.

The ten global attention layers store every key and value directly as E4M3
with one F16 scale per 64 channels. At each query the checkpoint's four
index heads rank completed four-token blocks. The indexer averages the raw
key projections, applies learned RMS normalization and RoPE at the first
position of each block, then stores its E4M3 vector and F32 scale. It applies
the same normalization and query-position RoPE to each index query head.
The ranking uses the sum of rectified head dot products with F32 accumulation.
Decode reads up to 512 selected blocks and the incomplete causal tail.
A block omitted by one query remains available to the next. Q4_K_M prefill uses
256-row chunks. NVFP4 can group up to 2,048 rows when the request scratch
budget allows it. Both carry the raw tail, recurrent state and convolution
history across chunk boundaries. For eight or more prefill rows, a CUDA block
expands a physical KV head once for all eight query heads. The warp distributes
the eight score reductions across four lanes per head. The five reduction
stages retain the same FP32 addition order. Shorter tails and
single-token decode use one block per query head. Both schedules retain the
key order and F32 partial sums.

| Context capacity | F16 global KV | FP8 global KV including pooled index and tail |
| ---: | ---: | ---: |
| 2,048 | 40 MiB | 20.625 MiB |
| 8,192 | 160 MiB | 85.10 MiB |
| 32,768 | 640 MiB | 340.33 MiB |

The F16 figures above 2,048 are storage equivalents. The table excludes
recurrent state, model weights and request scratch. The checkpoint's indexer
weights add 25.01 MiB to the resident model. To verify the CUDA image against
the independent CPU reference, run
`OPENBLAS_NUM_THREADS=1 python3 zig/pkg/inference/scripts/check_cuda_retained_fp8.py`
on a GB10 with NumPy installed.

On GB10 the oracle measured a maximum absolute attention error of 2.95e-8
against FP64 attention on the stored values. The 32K synthetic index test
matched the CPU reference selection on the stored values. Its top-512 overlap
with the unquantized reference averaged 97.19% across 13 queries. CUDA
memcheck, initcheck and racecheck passed.

With the released checkpoint, the FP8 path retrieved a phrase at the start of
repeated-filler prompts of 8,204 and 32,704 tokens. It also retrieved a
tracking phrase from the middle of a varied 7,844-token parcel register
through both local chat and the HTTP worker.
A 2,020-token prompt generated 128 tokens across the first sparse decode
step and followed the requested repeating sequence. For the repeated-filler
prompts, time to first streamed text was 6.30 s and 24.59 s respectively on single runs. On a 2,000-token
prompt, F16 and FP8 produced the same first 12 token IDs. First text took
1.08 s with F16 and 1.62 s with FP8. The HTTP worker produced the same
complete 15-token answer with either dtype. These single-request timings include
graph capture and exclude model loading. To run either dtype against a prompt
file, build `inference-qualify-resident-decode-build` with CUDA and run
`qualify-resident-decode cache qwen4 "$MODEL_DIR" "$PROMPT_FILE" 12 fp8`.

## Resident CUDA compaction for Qwen4 and Inkling 2 Mini

Set `ANTFLY_INFERENCE_RESIDENT_ATTENTION_MATCH=auto` on the CUDA worker or
local CUDA chat for either model to compact eligible text requests at the end
of prefill. With the variable unset, both models default to exact KV.
On the scalar generate endpoint,
`"kv_cache":{"mode":"exact_hybrid"}` selects exact KV even on an opted-in
worker. The modes `pairs` and `fp8` exercise each guarded candidate separately.
The experimental `snapkv` mode evicts rows once at prefill and uses the shorter
cache for every subsequent decode step.
The compact cache belongs to one generation request. Gemma's portable
checkpoint preparation and restore remain model-specific.

| Model | History eligible for fitting | State preserved exactly |
| --- | --- | --- |
| Qwen4-35B-A3B Q4_K_M | Ten global grouped-query layers, F16 keys and values, 256 channels per head | Thirty recurrent layers, PLE convolution, first 16 rows, last 128 rows plus the 24 calibration positions |
| Inkling 2 Mini | Eight global KV visits, BF16 keys and values, 128 channels per head | Sliding KV, convolution history, first 16 rows, the 1,024-position learned relative-score horizon plus the 24 calibration positions |

The fitter uses 16 normalized prefill queries per query head. Within blocks of
32 old rows it pairs rows with similar training logits across the grouped query
heads, fits a key against the pair's log attention mass, and fits a value to
its average attended output. It ranks the pairs by their training attention
mass times the difference between their two logits. The highest-scoring
quarter keep both original keys and values. A duplicated representative contributes the
pair's two units of attention mass to the existing decoder. FP8 E4M3 is a
second candidate that preserves each position. Both candidates are tested
after storage rounding on eight separate prefill query positions. A head
must stay within 5% relative attention-mass error and 5% relative attended
output error on every held-out query over the eligible history. Automatic
mode tries fitted pairs, then FP8, then exact KV for each head.

The runtime compares the actual allocations for the candidate and its shared
decode workspace with the original global bank. It releases the original
only when the replacement is smaller. Short requests skip fitting when even
perfect fits could not cover that workspace. Requests reserve memory for
both representations during preparation. Decode materializes each global
visit on the shared workspace, so resident savings alone do not establish a
latency or concurrency gain. The Qwen4 fitting and eviction paths have a 2,048-position serving limit.
The Inkling experiment covers text generation without speculative decoding
and caps the page-rounded request capacity at 8,192 positions.

In SnapKV mode each KV head sums votes from its grouped query heads over the
last 16 normalized prefill queries. A width-five mean pool precedes top-k
selection. The softmax runs over the eligible old history. The packer retains
the leading and recent protected spans, keeps selected rows in chronological
order and removes half the eligible rows rounded down to whole 16-row pages.
Qwen keeps the logical position for RoPE and recurrent state and uses the
physical position for reading the compact cache. Inkling preserves every row
inside its learned relative-bias horizon and compacts only global pages. The
eviction policy uses a memory admission check and has no per-head quality
fallback. It requires an explicit opt-in. [SnapKV](https://arxiv.org/html/2404.14469v2)

The same prompt-length eligibility check gates fitting and SnapKV.
Fused prefill can coexist with this SnapKV implementation. A separate kernel
scores 16 query rows against eligible keys after prefill, so the transient
probability buffer grows linearly with history length. Expected Attention
scores keys from query means and covariances and dispenses with that observation
softmax altogether. Its Qwen implementation in the evaluator accounts for the
model's partial RoPE. [Expected Attention](https://arxiv.org/abs/2510.00636),
[reference implementation](https://github.com/NVIDIA/kvpress/blob/main/kvpress/presses/expected_attention_press.py)

### Checkpoint results on NVIDIA GB10

The native generation pipeline ran four greedy phrase-retrieval prompts per
model with a 12-token output budget. Exact, pairs-only, FP8-only and automatic
mode returned the same answers and completion lengths on all eight prompts.
Two fixtures use weather reports as filler. A third repeats one token between
the phrase and the question. A fourth hides a phrase in the middle of a
numbered parcel register. These cases measure retrieval on synthetic text.
The sustained decode and reasoning-trace experiments below cover different workloads.

The standalone CUDA server reproduced all eight exact/auto comparisons through
`/ai/v1/generate`. Its logs reported the same per-head decisions and byte
counts as the native pipeline. CUDA memcheck and racecheck passed on both
head geometries. The existing 32K, 48-visit BF16 paged-cache test also passed.

| Model | Prompt tokens | Heads passing in auto (pairs / FP8) | Exact global bytes | Auto global bytes, including workspace | Pairs-only savings | FP8-only savings | Auto savings |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Qwen4 | 659 | 2 / 8 | 13,721,600 | 12,710,088 | 0.0% | 6.5% | 7.4% |
| Qwen4 | 1,089 | 4 / 6 | 22,528,000 | 20,541,640 | 0.0% | 6.7% | 8.8% |
| Qwen4 | 1,487 | 1 / 6 | 30,679,040 | 29,191,368 | 0.0% | 3.2% | 4.8% |
| Qwen4 | 1,711 | 6 / 6 | 35,266,560 | 30,499,016 | 0.1% | 7.9% | 13.5% |
| Inkling 2 Mini | 1,914 | 6 / 28 | 63,438,848 | 63,438,848 | 0.0% | 0.0% | 0.0% |
| Inkling 2 Mini | 2,897 | 7 / 37 | 95,420,416 | 87,533,600 | 0.0% | 8.1% | 8.3% |
| Inkling 2 Mini | 3,305 | 22 / 25 | 109,051,904 | 98,886,176 | 0.0% | 7.0% | 9.3% |
| Inkling 2 Mini | 6,107 | 19 / 19 | 200,802,304 | 182,983,200 | 0.0% | 7.4% | 8.9% |

On the 1,914-token Inkling case, the validated heads saved fewer bytes than
the shared workspace cost, so all modes kept the exact bank. In an earlier
trial, fitting every pair in a head failed validation on the weather and
repeated-token fixtures. Keeping the high-impact pairs exact allowed both models to publish
fitted heads under the original error thresholds.

### Native decoding and candidate selection on GB10, 2026-12-06

SnapKV reproduced the exact answers and completion lengths on all eight
retrieval fixtures in both the native pipeline and the final worker through
`/ai/v1/generate`. The worker reported four compacted requests per model.
CUDA memcheck and racecheck passed on both geometries, as did the 32K
48-visit paged-cache regression and the compact multi-page append/abort/retry
regression. The following sizes count all resident global K/V and its
decode workspace, including newly generated-token capacity. Sliding KV, model
weights and temporary prefill storage are outside this measurement.

| Model | Prompt tokens | Exact global bytes | SnapKV global bytes | Reduction |
| --- | ---: | ---: | ---: | ---: |
| Qwen4 | 659 | 13,721,600 | 10,178,564 | 25.8% |
| Qwen4 | 1,089 | 22,528,000 | 15,605,764 | 30.7% |
| Qwen4 | 1,487 | 30,679,040 | 20,312,068 | 33.8% |
| Qwen4 | 1,711 | 35,266,560 | 23,064,580 | 34.6% |
| Inkling 2 Mini | 1,914 | 63,438,848 | 49,807,360 | 21.5% |
| Inkling 2 Mini | 2,897 | 95,420,416 | 65,536,000 | 31.3% |
| Inkling 2 Mini | 3,305 | 109,051,904 | 72,351,744 | 33.7% |
| Inkling 2 Mini | 6,107 | 200,802,304 | 118,489,088 | 41.0% |

#### Sustained native decoding

The five-mode run used Nix Zig 0.17.0 ReleaseFast on SM121. Each resident
model generated 128 tokens per request with greedy decoding, one warmup per
mode and three measured requests in rotated order. All completion-token
hashes matched exact for each prompt. Decode throughput counts the 127
intervals between the first and last text callback. The first-callback timer
begins after prompt tokenization, with the model already loaded.

| Model and prompt tokens | Exact tok/s | Auto tok/s | Pairs tok/s | FP8 tok/s | SnapKV tok/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Qwen4, 697 | 46.8 | 58.4 | 53.0 | 62.7 | 49.4 |
| Qwen4, 1,525 | 57.5 | 60.6 | 61.0 | 60.6 | 62.8 |
| Inkling, 1,952 | 34.2 | 31.9 | 34.0 | 32.9 | 31.8 |
| Inkling, 6,145 | 29.2 | 33.5 | 35.3 | 33.2 | 34.0 |

These are shared-device medians. The GPU process sampler recorded other
compute jobs during the matrix, which prevents attributing the differences
to compaction. This timing runner predates the final non-finite rank and
aborted-page handling changes. The paired runner uses the final numerical
kernels. It alternates exact and SnapKV, waits for an idle GPU before releasing
each request, samples compute process IDs approximately four times per second,
and requires three clean decode samples per mode with matching completion
hashes.

| Model and prompt tokens | Exact tok/s | SnapKV tok/s | Change |
| --- | ---: | ---: | ---: |
| Qwen4, 1,525 | 61.29 | 62.53 | +2.0% |
| Inkling, 1,952 | 34.84 | 34.98 | +0.4% |

The first paced Inkling run obtained one clean exact sample and three clean
SnapKV samples before its occupancy wait expired. The table uses the repeat
campaign, which met the same three-sample criterion for each mode. All six
samples used in each comparison were clear of other observed compute PIDs
through both prefill and decode. The Inkling difference was 0.14 tok/s.

#### Held-out reasoning queries

Each model generated one greedy high-effort trajectory on a modular-arithmetic
problem. We replayed its exact token IDs and captured normalized queries and
K/V at global visits 0, 3 and the last visit. The cut was at 656 tokens for
Qwen4 and 2,495 for Inkling. These include 316 and 1,336 generated tokens,
respectively. The untouched suffix supplies 64 future query positions on
Qwen4 and 63 on Inkling, whose prefill consumes all but the final input
token. The reference includes causal masking, GQA, Inkling's learned distance
bias and zero-valued attention sink. All candidates see identical old rows.

* **KVzip** uses a separate native replay of the prefix, a repeat instruction
  and the teacher-forced prefix. It ranks keys by their maximum normalized
  attention across the reconstruction pass, including the instruction, with
  uniform budgets per KV head. These short traces use a single reconstructed
  prefix. The evaluator scores it in 64-query blocks. [KVzip](https://arxiv.org/html/2505.23416v2)
* **Expected Attention** uses the full per-query-head covariance, mean future
  rotation across 512 positions on Qwen, no rotation on Inkling and value
  norms. The first four rows are excluded from the moment estimate.
* **TAM** uses 64 preceding queries, double-newline boundaries with a 32-token
  minimum, and protects pivotal rows above three times the mean importance.
  The remaining budgets scale with the square root of segment size times
  attention mass. Per-segment top-attention keys feed a global nonnegative
  mass fit and a regularized value fit, rounded to the model's storage dtype.
  Our experiment fits eligible history, keeps each model's native protected
  tail and compacts once. The unsegmented AM control uses the same solver.
  The two traces yielded two and four compactable segments respectively.
  [TAM](https://arxiv.org/html/2608.12331v1)

The entries count KV heads whose worst relative error stayed within 5% on
**both** eligible attention mass and the full pre-gate attended output, on
every future position and every grouped query head. Each entry lists passing
heads on Qwen4 (out of 6) and Inkling (out of 24). The sweep evicts whole pages
of *eligible* rows. For nominal 50% eviction this retains 248 of 488 rows on
Qwen and 726 of 1,430 on Inkling.

| Candidate | 10% eviction (Qwen / Inkling) | 25% eviction | 50% eviction |
| --- | ---: | ---: | ---: |
| SnapKV | 1 / 13 | 0 / 2 | 0 / 0 |
| KVzip | 1 / 12 | 0 / 4 | 0 / 0 |
| Expected Attention | 1 / 14 | 0 / 3 | 0 / 0 |
| Unsegmented attention matching | 2 / 22 | 0 / 10 | 0 / 1 |
| TAM | 3 / 20 | 0 / 9 | 0 / 2 |

At half eviction, mean full-output errors for KVzip were 3.70% on Qwen and
2.67% on Inkling, while worst errors reached 46.73% and 41.42%. TAM's mean
errors were 2.21% and 1.45% and its worst errors reached 80.13% and 330.11%.
TAM and unsegmented AM trade places at lighter budgets. This experiment
measures a single attention layer at a time on exact future states. It does
not measure end-to-end math accuracy, periodic compaction, multi-query reuse
or serving throughput for the three offline methods. Exact remains the
default, and automatic mode retains the existing per-head pairs/FP8 policy.

We also ran the **production CUDA pair/FP8 fitter** on these same traces,
using its 16 training and eight calibration positions. Its own gate compares
the mass and attended value of the eligible block. On Qwen, it selected FP8
for two heads and exact for four. Both FP8 heads exceeded 5% on a later
query. On Inkling it selected two pairs heads, six FP8 heads and 16 exact
heads. Both pairs heads and two FP8 heads stayed within 5% on every future
query. This audit isolates the per-head choice before the worker's whole-bank
memory check. A successful prompt-side check gives limited evidence about a
later reasoning step. The FP8 sampler exceeded the mass threshold by up to
3.38 percentage points on Qwen and 6.77 points on Inkling.

Local evidence is under `.benchmark-results/decode-qualification/`. Files named
`*-study-{10,25,50}.json` contain the per-head results, `*-auto-future.jsonl`
records production per-head decisions and `*-paced.json` includes timing samples
and concurrent GPU process observations. The verified serving binary SHA-256 is
`3210fa865b432360c5b33ca61cb1c84269ea8de650254b21147194dee8b26816`.

The JSON reports also evaluate every research selector on the production
eligible-block metric using the same held-out queries. At half eviction the
pass counts match the table. With 10% eviction on Inkling, SnapKV passed
10 of 24, KVzip 11, Expected Attention 11, unsegmented AM 18 and TAM 18.
The difference comes from including the exact protected spans and sink in
the full attended output.

#### Integration on upstream main, 2026-12-07

The GB10 integration run used upstream commit `e2bc3bd870` and the pinned
Zig 0.17.0 release compiler. Both models generated the high-effort reasoning
trajectory again. All 20 Qwen4 trace files and all 32 Inkling trace files
matched the December 6 captures byte for byte. All five offline selectors
reproduced their per-head pass/fail results at 10%, 25% and 50% eviction.
The production CUDA fitter also reproduced all 30 per-head format choices
and future-query pass/fail results. Recompiling the kernel produced the
checked-in PTX byte for byte. Memcheck, racecheck, the 32K paged-cache test
and the multi-page abort/retry test passed on SM121.

On the 1,525-token Qwen4 prompt and the 1,952-token Inkling prompt, exact,
pairs, FP8, auto and SnapKV each emitted the same 128-token sequence as the
other modes for that model. The throughput estimates above come from the
December 6 paced runs.

The freshly built HTTP worker served 16 exact-versus-candidate comparisons
across the eight retrieval prompts. Both auto and SnapKV matched every
expected phrase and exact completion length. The worker recorded the same
resident byte counts as the earlier runs. SnapKV compacted all eight prompts.
Auto compacted seven and kept the exact bank for the 1,914-token Inkling case.
The native Qwen4 chat CLI also retrieved the exact phrase from the 659-token
fixture with SnapKV active. Local results are in
`.benchmark-results/compaction-integration/`. The
HTTP worker SHA-256 was
`b4f504c6a9e3da274bd1319c00e1ea031515144246ec7a27477c1a634277e4dd`.

Reproduce the native study with the pinned Zig toolchain and NumPy. Run the
Qwen commands from the worktree root with `MODEL_DIR` set to the checkpoint
directory containing its tokenizer. For Inkling use `inkling2-mini` and a
1,400-token study budget. Use a separate output directory for each model.

```sh
(cd zig && zig build inference-qualify-resident-decode-build -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast)
out=.benchmark-results/resident-qwen
python3 zig/pkg/inference/scripts/qualify_resident_kv.py --geometry qwen4 --write-prompts "$out"
mkdir -p "$out/trace"
bench=zig/zig-out/bin/qualify-resident-decode
"$bench" study qwen4 "$MODEL_DIR" "$out/study.txt" 380 "$out/trace"
for pct in 10 25 50; do
  OPENBLAS_NUM_THREADS=3 python3 zig/pkg/inference/scripts/compare_resident_kv_traces.py \
    "$out/trace" "$out/study-$pct.json" --eviction-percent "$pct"
done
for size in medium long; do
  "$bench" bench qwen4 "$MODEL_DIR" "$out/$size.txt" 128 3
done
python3 zig/pkg/inference/scripts/qualify_resident_decode_timing.py \
  --geometry qwen4 --model-dir "$MODEL_DIR" --prompt "$out/long.txt" --output "$out/paired.json"
```

To compare retrieval on a running worker, use its served model name and URL.
The runner issues the same prompt with explicit exact KV and with the worker
default, checks the answers and prints token counts. The worker log reports
how many heads passed and the bytes retained after the publication decision.

```sh
python3 zig/pkg/inference/scripts/qualify_resident_kv.py \
  --geometry qwen4 --model qwen/Qwen4-35B-A3B-Q4_K_M
python3 zig/pkg/inference/scripts/qualify_resident_kv.py \
  --geometry inkling2-mini --model thinkingmachines/Inkling-2-Mini
```

The standalone CUDA regression checks both storage types, difficult held-out
queries, nonadjacent matching, FP8 packing, logical expansion and appending
with a device position. These commands rebuild the embedded PTX and check the
kernel on a GB10 from the worktree root.

```sh
/usr/local/cuda-13.0/bin/nvcc -O3 -ptx -arch=compute_80 -std=c++17 \
  zig/pkg/inference/src/ops/cuda/kernels/attention_match_pairs.cu \
  -o zig/pkg/inference/src/ops/cuda/attention_match_pairs.ptx
nvcc -std=c++17 -O2 -arch=sm_121 zig/pkg/inference/scripts/qualify_attention_match_pairs.cu \
  -o zig/zig-out/bin/qualify_attention_match_pairs
compute-sanitizer --tool memcheck --error-exitcode 1 zig/zig-out/bin/qualify_attention_match_pairs
compute-sanitizer --tool racecheck --error-exitcode 1 zig/zig-out/bin/qualify_attention_match_pairs
# Audit the production selector on the saved Qwen trajectory.
zig/zig-out/bin/qualify_attention_match_pairs --trace "$out/trace" qwen4 656
(cd zig && zig build inference-test-cuda-hybrid-kv -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast)
```

## Preparation and restore

1. Ingest the exact prompt and preserve its tokens and next-token logits.
2. Clone the live KV prefix into an isolated CUDA owner. For long prefixes,
   build a 512-token self-study sequence from four historical 64-token windows
   ranked by token rarity, in their original order, followed by the latest 256
   tokens. Append this sequence to the clone in 256-token chunks, collecting
   320 post-RoPE queries per global consumer: 256 training and 64 held out.
   Capture every shared consumer's query heads. The authoritative history stays
   unchanged, future questions are excluded, and cached keys never substitute
   for queries.
3. Preserve local sliding-window donors, the first 128 global positions and
   the most recent 2,048 global positions exactly. Fit older global history in
   1,024-row chunks, targeting one retained row per four eligible rows. Shared
   donors are fitted once for their consumers.
4. Use residual key selection, nonnegative attention-mass fitting and
   regularized value fitting. Store mass adjustments as attention-logit biases.
   Validate complete heads after rounding to serving precision, requiring
   relative mass error and normalized output RMSE at most 0.05.
5. On numerical rejection, retry the affected head from its immutable source at
   3:1 and then 2:1 eligible-row retention. The error limits stay unchanged; use
   the first accepted fit and preserve the original head if all attempts fail.
   OOM, cancellation and invalid inputs never trigger a retention retry. Accept the complete
   candidate only if actual global device bytes, including metadata, improve
   by at least 1.5x. Otherwise export the original exact state with the explicit
   outcome `unchanged_insufficient_savings`. Cancellation, OOM and invalid
   inputs remain errors.
6. Export wire-version-3 state by default (legacy V2 remains available): model/tokenizer/template/layout identities,
   tokens, logical positions, donor mappings, exact and fitted KV, coverage,
   biases and continuation logits. Resume validates the complete transfer and
   exact rendered-token prefix, uploads independently owned state, and evaluates
   only appended input. An unchanged prompt uses saved next-token logits.

The V3 disk codec stores exact f16 K/V by default, retaining f32 biases/logits
and full integer metadata. Explicit `X-Antfly-KV-Encoding: fp8` requests try
E4M3FN with separate power-of-two key/value scales for each fitted historical
head range. The fitter tests dequantized values against the original whole head
on held-out consumer queries, with the same 5% mass/output limits. Only accepted
ranges replace the candidate values; failures retain the validated f16 fit.
Protected prefix/recent rows, local windows and insufficient-savings fallbacks
remain exact. This storage optimization does not change resident GPU precision
or global-device savings. Fresh-question answer-quality checks include actual
FP8 ranges in every category of the bounded suite. V1/V2 decoding remains supported;
`f32` export selects V2 for older clients. Decoding budgets expanded host state
independently of compressed wire bytes and publishes only after checksum and
semantic validation.

The checkpoint stays immutable and supports a fresh process with matching
identity. Physical compaction preserves logical positions; it does not enlarge
the 32,768-token context window. Appended prompt input is bounded to 8,192 tokens,
and the full prompt plus reserved output must fit the window.

The fitting planner and HTTP admission use the same geometry-derived allocation
bound: original state, worst-case candidate, task metadata and the largest
workspace for each admitted fit worker, including the largest 2:1 retry.
Up to four workers fit concurrently; the planner reduces this to three at
32K on the designated model. Fitting has a 3,840 MiB host ceiling,
with 128 MiB additional preparation allowance. Whole-head validation is limited
to one worker at a time. The reservation is recomputed from geometry, including per-head codec metadata;
this allocation bound is separate from measured RSS.

During upload, admission reserves bounded host memory before acquiring GPU
execution resources. Transfer ownership holds that lease through destruction.
Candidate publication checks owner revision, logical invariants, completed
device work and cancellation before replacing live state. Terminal responses
follow resource release. Ordinary generation can proceed while a partial
checkpoint upload is held; only one native checkpoint operation is admitted.

## Code and public interface

| Responsibility | Location under `zig/pkg/inference/src/` |
| --- | --- |
| Numerical reference and bounded fitting | `runtime/kv/attention_match.zig`, `attention_match_engine.zig` |
| Query collection, snapshot and identity | `runtime/kv/attention_match_queries.zig`, `attention_match_snapshot.zig`, `attention_match_identity.zig` |
| Portable state and transactional ownership | `runtime/kv/attention_match_checkpoint.zig`, `attention_match_resume.zig`, `attention_match_transaction.zig` |
| CUDA fitting, storage and fitted attention | `ops/cuda/attention_match_fit.zig`, `attention_match_storage.zig`, `attention_match_decode.zig` |
| Model integration and admission | `pipelines/generation.zig`, `server/server.zig`, `server/native_kv_wire.zig` |

Public endpoints are `POST /ai/v1/generate/context/checkpoint` and
`POST /ai/v1/generate/context/resume`. The Python SDK provides streaming file
helpers; JSON and SSE continuations use the same checkpoint contract.
See [API usage and supported configurations](../../../zig/pkg/inference/OPENAI.md#portable-native-kv-checkpoints)
and [SDK usage](../../../py/packages/sdk/README.md#native-kv-checkpoints).
The legacy compaction/selected-KV paths are separate and do not qualify this engine.

## Rotated4 resident encoding

Explicit `X-Antfly-KV-Encoding: rotated4` exports V4. Newly fitted old rows use
seeded signed Hadamard rotations, 4-bit keys and int8 values. The highest-risk
quarter of eligible rows remains FP16, selected using training queries. The
combined fitting and quantization error must still pass the original whole-head
held-out limits; rejected heads retain their validated FP16 fit. Publication
requires the FP16 fitted geometry to meet the savings gate before new codec
savings are counted, so quantization cannot bypass insufficient-savings fallback.
Protected prefix/recent rows and local windows stay exact.

CUDA scores compressed keys and accumulates decoded values directly, preserving
compressed history through append, clone, grow and rollback. This reduces both
wire and resident KV storage. FP8 and rotated4 are alternative encodings; FP16
remains the default. No experimental process switch is required for rotated4.
This is a TurboQuant-inspired MSE codec, not the paper's full Haar/QJL algorithm.
See [representation and CUDA ownership](../../../zig/pkg/inference/TURBOQUANT.md#attention-matched-caches-rotated4-checkpoints-and-cuda).

## Bounded qualification, 2026-10-23

The frozen suite contains synthetic multi-step facts, instruction priority,
code reasoning and typed tool calls. Sixteen critical cases were selected before
execution, four per category, at each context length. Checkpoint preparation
sees the archive only; the question is appended after export. Every restore must
attest saved-prefix reuse and equal prompt token accounting.

| Quality observation | 8K | 32K |
| --- | ---: | ---: |
| Cases per encoding | 16 | 16 |
| Correct with full KV / FP16 / FP8 / rotated4 | 13 / 13 / 13 / 13 | 13 / 13 / 13 / 13 |
| New compaction or codec failures | 0 | 0 |
| Actually compacted cases per encoding | 10 | 16 |
| Unchanged insufficient-savings fallbacks | 6 | 0 |
| Categories with actual FP8 and rotated4 coverage | 4/4 | 4/4 |

The shared model failures are `v2-code-01`, `v2-code-03` and
`v2-instruction-03`; they are not counted as compaction successes. Fallbacks
never count as quantization coverage. These synthetic cases establish the
approved bounded gate, not universal answer preservation or an external benchmark.
The 8K and 32K manifest SHA-256 values are respectively
`11b587964826b3e84a90881363b845964e5d857294ec148d2bf799a12dd8a14e` and
`8b52a176ebca0fc3ab49465ad03e6f747fb0e3d36eff605885e00bc4b21ba8f4`.

The final query-selection fix addresses a real 32K tool-argument regression:
two historical calibration windows had both selected tool declarations and
missed an identifier. Four rarity-ranked historical windows plus recent context
preserved the answer with real compaction. The total 512-token study budget,
1,024-row fit blocks, 5% numerical limits and savings gates were unchanged.
A smaller-fit-block alternative was rejected because it only preserved the
answer through unchanged-cache fallback and increased preparation time.

### Final public standalone measurements

These are the designated public fact fixtures, distinct from the quality-suite
latency case. Warm portable restore includes transfer, validation, upload and
a short continuation. Each encoding uses five warmups and 20 measured samples
in an independent warmed process; these are not interleaved pairs.

| Prefix | Encoding | File MiB | Global-KV savings | Warm restore p50 / p95 (s) | Initial prepare/export (s) | Peak host / GPU GiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 8,189 | f16 | 94.32 | 1.755x | 1.872 / 2.029 | 84.88 | 5.46 / 11.30 |
| 8,189 | fp8 | 83.06 | 1.755x | 1.924 / 1.970 | 85.93 | 5.46 / 11.74 |
| 8,189 | rotated4 | 87.50 | 1.937x | 1.972 / 1.999 | 85.32 | 5.46 / 11.74 |
| 32,752 | f16 | 226.74 | 2.494x | 4.255 / 4.514 | 134.46 | 7.45 / 12.46 |
| 32,752 | fp8 | 179.45 | 2.494x | 4.438 / 4.513 | 140.50 | 7.45 / 12.46 |
| 32,752 | rotated4 | 203.60 | 2.811x | 4.578 / 4.671 | 137.11 | 7.47 / 12.46 |

The 8K FP16 fixture with a 1,437-token appended suffix resumed in 6.91 s,
versus 2.87 s for warm full replay of that complete conversation. These are
single functional-test observations, not percentile qualification. Native
checkpoint append retains the full model path, whereas ordinary E4B replay
uses shared-KV fast prefill. Compaction therefore does not guarantee a latency
win on appended input; its memory savings remain a separate benefit.

Initial preparation includes prompt ingestion, cold model-identity work, fitting
and export; it is not warm restore latency. Historical 10 s/30 s preparation
targets were accepted as nonblocking. Global-KV savings do not describe total
GPU memory or whole-file savings. In the compacted quality cases, FP8 reduces
whole-file size versus FP16 by a median 8.87% at 8K and 15.27% at 32K;
protected/exact ranges and metadata prevent a blanket 50% saving.

Both codecs passed the relative restore limits against FP16: p50 at most 1.25x
and p95 at most 1.5x for total, first-content and remaining-decode latency.
Separately, the quality campaign's interleaved FP16/rotated4 measurements passed
those same six limits at both sizes. Final exact-token full replay also passed
the p50/p95 limits against llama.cpp at both sizes. Full replay and portable
restore are different operations; the restore table does not establish
llama.cpp speedup.

Public checks cover fresh-process restore, byte-identical repeat export,
JSON/SSE continuation, appended multi-chunk input, unchanged fallback,
checksum/prefix rejection, 32K context-limit rejection and recovery. FP8 and
rotated4 each passed physical OOM/recovery, cancellation during upload/prefill/
fitting/export, competing-upload admission, SSE abort and terminal cleanup.
The physical OOM check covers checkpoint restore on the same loaded worker;
it does not qualify live-cache replacement under physical GPU OOM.
Each also passed 100 mixed requests with 10 fresh actual compactions, the hard
8 GiB combined listener/worker RSS and 18 GiB GPU caps, and the 128 MiB
quiescent-growth diagnostic. Request overlap is bounded; GPU execution is serial.
The 20 successive real-model compaction cycles were explicitly deferred.

### Chat-to-chat full replay

The corrected benchmark sends the same chat messages to both servers and checks
identical rendered token IDs against the qualified checkpoint. Timings include
JSON serialization, server formatting/tokenization, and streaming through
`[DONE]`. Both use the same E4B Q4_0 GGUF and FP16 KV cache, with prefix reuse
disabled, five warmups and 20 measured requests. The saved qualified Antfly
binary uses eager CUDA; pinned llama.cpp b11669 uses its graph-enabled serving
path. These are current serving configurations, not identical implementations.

| Prefix tokens | Antfly p50 / p95 (s) | llama.cpp p50 / p95 (s) | Antfly / llama.cpp p50 |
| --- | ---: | ---: | ---: |
| 8,189 | 2.130 / 2.150 | 2.048 / 2.059 | 1.040x |
| 32,752 | 11.233 / 11.305 | 10.751 / 10.768 | 1.045x |

These runs still favor llama.cpp. The initial chat-based 8K llama measurement
was 1.992 s median; a brief harness test overlapped that campaign. The entire
reference was repeated after all tests, with the repeat selected in advance
regardless of its result. Both reports are retained. The difference between
passes also shows why small speedup claims need repeated isolated comparisons.
These five-content-token responses establish short-answer request latency, not
sustained decode throughput. No inference implementation changed in this audit.

Reports are retained under the performance worktree's
`.cache/e4b-latency/chat-baseline/`; `final-comparison.json` identifies the primary
8K/32K comparisons and their hashes. This remeasures the saved qualified binary,
not the newly built main-integration executable.

### Historical full replay measurements

The same model and exact prompt tokens are replayed from scratch, with five
warmups and 20 samples per runtime. The designated answer has five content
tokens; the comparator reconciles Gemma turn-token accounting explicitly.
These recorded wall times used different input representations: Antfly received
chat text, while llama.cpp received pretokenized IDs. They therefore do not
establish an end-to-end latency gap, despite matching model tokens and answers.

| Prefix tokens | Antfly full replay p50 / p95 (s) | llama.cpp p50 / p95 (s) | Antfly / llama.cpp p50 |
| --- | ---: | ---: | ---: |
| 8,189 | 2.125 / 2.177 | 1.975 / 1.999 | 1.076x |
| 32,752 | 11.248 / 11.494 | 10.586 / 10.625 | 1.063x |

New comparisons require chat input on both servers, including server-side
formatting and tokenization in the timed interval. The llama runner defaults to
`--input-mode chat` and checks rendered token IDs against the checkpoint before
timing. It verifies raw output and EOS in an untimed preflight, then requires
the same answer, output count and zero cached tokens in every streamed request.
Both timers include serialization through `[DONE]`. The comparator rejects old
unlabeled reports and `--input-mode token_ids` diagnostics. Five-token answers
measure first-content and total request latency, not sustained decode throughput.

### Provenance and scope

The loaded-model weights identity is
`fd904d45d8efe0c9c71bc74586f43b6f48334c65c164bdcc0b4963b4a6707987`
(the native domain-separated identity, not the raw GGUF file hash).

The final standalone binary SHA-256 is
`be249c4fbebcd50a33b4a60b4302283eab7e12ae4007a4f67b5faa8fd65f5402`;
its frozen source snapshot is
`c409206ce0b2fc4f5d63de729ecb5c76e50f057e21fd32c9b89a8bd2575394bc`.
The full numerical quality suites ran on focused inference-server binary
`632d4e4ed1f340f7e915aeb6a29cb9cb5bdc9a14589ad98f012de5b4cc9c6306`.
The final public candidate retains all 409 recorded numerical/runtime source
hashes; the intervening changes expose the qualified codec through the public
API/SDK and regenerate their schemas. The final standalone then ran the public,
reliability and latency matrix. Documentation-only qualification updates are
recorded separately from the tested runtime snapshot.

Final candidate SDK checks passed: Python 363 tests, Go SDK tests, TypeScript
493 tests with one skip plus typecheck, and checkpoint harness 70 tests with
450 subtests. Generated OpenAPI and Python SDK consistency checks passed.
Kernel correctness and CUDA memcheck/racecheck evidence covers the unchanged
fitted-attention implementation.

Evidence is retained locally under
`.cache/turboquant-selective/e4b-compaction-readiness/`:
`final-qualification.json` hashes all contributing artifacts;
`study-balanced-{quality,fp8-quality}-{8k,32k}.json` record quality;
`final-http-*`, `final-restore-*`, `final-stress-*` and
`final-replay-comparison-*` record standalone behavior and timing.
Earlier rejected fits, fallback-only pilots and publication-policy regressions
remain historical evidence under `.cache/turboquant-selective/` and
`.cache/fp8-readiness/`; they are not passing release evidence.

Use the [serving configuration](../../../zig/pkg/inference/OPENAI.md#portable-native-kv-checkpoints)
including its tuning flags and memory budgets. Other model revisions, devices,
graph replay, continuous batching, automatic mid-generation compaction and
legacy `polar4`/`turbo3` require separate qualification. Extended 64-case quality,
100-sample latency and 1,000-request stress profiles remain available; this
bounded record does not claim those larger campaigns passed.

## Reproducing checks

Run from the repository worktree root. Keep generated suites, model data,
checkpoints, logs and build outputs out of Git, under `.cache/`, `.models/` and
`zig/zig-out/`. Use fresh evidence paths and run hardware campaigns serially on
an idle GPU after compilation finishes.

```sh
py/packages/sdk/.venv/bin/python -m unittest discover \
  -s zig/pkg/inference/scripts/gemma4 -p 'test_*quality*.py'
bash zig/pkg/inference/scripts/regen-attention-match-fit.sh --check
bash zig/pkg/inference/scripts/regen-attention-match-decode.sh --check

python3 zig/pkg/inference/scripts/gemma4/prepare_native_quality_suite.py \
  --output .cache/native-compaction/native-quality-suite-v2.jsonl
py/packages/sdk/.venv/bin/python \
  zig/pkg/inference/scripts/gemma4/qualify_native_checkpoint_quality.py \
  --server zig/zig-out/bin/antfly --server-kind standalone --models-dir .models \
  --suite .cache/native-compaction/native-quality-suite-v2.jsonl \
  --quality-profile bounded --size 8k --encoding fp8 \
  --cases v2-fact-00 v2-instruction-00 v2-code-00 v2-tool_call-00 \
          v2-fact-01 v2-instruction-01 v2-code-01 v2-tool_call-01 \
          v2-fact-02 v2-instruction-02 v2-code-02 v2-tool_call-02 \
          v2-fact-03 v2-instruction-03 v2-code-03 v2-tool_call-03 \
  --output zig/zig-out/qualification/context-cuda/quality.json \
  --checkpoint .cache/native-compaction/quality-current.kv
```

For the 32K quality suite, generate with `--lines 2900` and qualify with
`--size 32k`. The designated public 32,752-token latency fixture instead uses
`--padding-lines 2975`. Rotated4 whole-system qualification uses
`qualify_rotated4_checkpoint.py --quality-profile bounded --require-full-kv-preservation`
with the same cases, and `--samples 20 --warmups 5` for paired latency.
Do not treat unchanged fallbacks as actual codec coverage.

Retained entry points under `zig/pkg/inference/scripts/gemma4/`:

| Purpose | Runner |
| --- | --- |
| Full-model rotated4 quality and paired latency | `qualify_rotated4_checkpoint.py` |
| Public export, SDK roundtrip and fresh-process restore | `qualify_native_checkpoint_http.py` |
| Prepare-phase sampling; terminal ownership and resume sampling | `qualify_native_prepare_sampling.py`; `qualify_completion.py` |
| Cancellation, physical OOM, upload overlap, SSE abort | `qualify_native_cancellation.py`, `qualify_native_checkpoint_oom.py`, `qualify_native_concurrency.py`, `qualify_native_sse_abort.py` |
| Sustained native requests | `qualify_native_stress.py` |
| Matched exact-token replay measurements and comparison | `qualify_matched_antfly.py`, `qualify_matched_llama.py`, `compare_matched_latency.py` |
| Private query, fit, restore and repeated-cycle diagnostics | `qualify_attention_match_queries.py` |
| Structured-memory/window API checks | `qualify_context_management.py`, `stress_context_cuda.py` |

Use each runner's `--help` for its required reference/checkpoint inputs.
Private diagnostics do not qualify the public API. Kernel-level CUDA oracles
are retained for the production fitter, fitted attention, repeat attention and
staged Q4 projection (`qualify_attention_match_fit.{cu,py}`,
`qualify_attention_match_decode.cu`, `qualify_repeat_attention{,_kernel}.cu`,
`qualify_q4_bf16_staged.cu`). The repeat `_kernel` file supplies the independent
chronological trace oracle; it is not a spare prototype. CUDA regeneration
scripts and shipped artifacts remain required.
