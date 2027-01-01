# Plan execution: results and tracking through 5d7a12d0be

The description of PR #2105 (closes #2106) as it stood at `5d7a12d0be` on 2026-12-25, kept verbatim when the description was cut down to a status table and a remaining-work list. Dated results here are superseded wherever `docs/design/inference/plan-execution.md` or the current PR description disagree. Every gate line run on this branch is under "Routed experts, kernel descriptions and batching" (the `Checks at` lines) and in the Test plan.

## Summary

This PR has three parts, plus two merged branches:

1. TransNet V2 shot-boundary detection in the native inference runtime, connected to video chunking.
2. The plan layer from #2106 (closes it): `PlanCompute` over any `ComputeBackend`, on by default for TransNet V2, Nemotron 3, Sortformer and Parakeet, and used for Whisper and GPT decode steps.
3. Decode speed on plans. GPT decode on Metal went from 14 to 336–338 tokens per second on Qwen3-0.6B Q4_K_M (llama.cpp: 349–356), and Qwen3-0.6B on CUDA (GB10) went from 16.9 to 86.9 at 2048 tokens.

#2240 (prompt lookup decoding for Qwen4, Inkling 2 Mini and Gemma 4 E2B), #2115 (Qwen4 and Inkling 2 Mini LoRA training on CUDA), #2107 (GLiDE-27B image and vision-encoder training) and #2160 (unified inference and fine-tuning graph execution, native multi-GPU CUDA training) are merged in, along with `main`.

The design doc is `docs/design/inference/plan-execution.md`.

## Remaining work

**Bar.** Every tier 1 model and modality at least as fast as `main` and as the fastest reference runtime (llama.cpp, whisper.cpp, PyTorch or vLLM, whichever is fastest for it), with identical or reference-validated outputs, running on the `ComputeBackend` ops path under plan execution with kernels as mechanism-named `zig/lib/tile` descriptions. Tier 1: GLiNER2.5, LightOnOCR-3 (0.8B, 4B), Whisper, Parakeet and the Nemotron 3 diarizer, EmbeddingGemma 2, the Decider series, Gemma 4 (E2B, E4B, A4B, DiffusionGemma), Inkling 2. Tier 2: Qwen3, Qwen4.

**How a row gets ticked.** Warm server, release build, median of 10 after 3 warm-ups, ours and the reference alternated twice on the same host with load noted; outputs compared with the reference and with the switch off; device memory next to the reference's when a change adds resident weights; then one full unit gate per backend before the push. Where this list and an older section below disagree, this list is current.

**Memory is part of the bar.** Device memory within about 10–15% of the reference runtime, the way llama.cpp gets there: one quantized weight copy with matmuls run directly on it (no dequantized mirrors), activations bounded by a fixed batch with buffers reused by liveness, and lookup-only tables kept on the host. A memory-hungry fast path stays only as an explicit opt-in.

- [x] CUDA device memory against llama.cpp on Gemma 4 (GB10, MiB after a 3,481-token request): E4B 14,600 → 3,509 against 3,305 (+6%), E2B 6,987 → 1,968 against 1,783 (+10%), A4B 18,983 → 15,556 against 14,673 (+6%). Multi-row Q4_0 projections run on the quantized weights through int8 activation tiles (`lib/tile` `dense_q4_0_i8_projection`), so the BF16 mirrors and tensor-core packs are gone; the per-layer table is a host copy; idle prefill chunks are 1,024 rows on E2B/E4B. `ANTFLY_INFERENCE_CUDA_Q4_0_I8_TILES=0` restores the old path. Scripts in `zig/pkg/inference/scripts/gemma4/cuda_reference`
- [ ] Agreement with llama.cpp moved with the tiles (64 greedy tokens, exact matches, before → now): E4B long 10 → 7 of 13, E4B short 5 → 5 of 16, E2B long 6 → 5, E2B short 5 → 8, A4B long 2 → 3, A4B short 10 → 10. Flips are at margins of 0.02–0.16 and first-token top-1 is unchanged. Decide whether that count is acceptable or find the rounding that recovers it. Oracle TVD: A4B settled (above); E2B tiles 0.0446 against llama.cpp 0.0437 (same top-1, 245/256); E4B still to measure
- [ ] Per-layer table on unified memory: the host copy is pinned, and on the GB10 host and device are the same RAM, so the saving is not physical there. Only a host gather frees the pages
- [x] A4B below 128 rows takes the int8 tiles too: against the BF16 oracle (16 short prompts, 256 teacher-forced positions) the tiles and the tensor-core kernel are equally close (mean TVD 0.0452 against 0.0448, paired interval −0.0011 to +0.0021; llama.cpp 0.0446). The tensor-core route, its 787 MiB pack and `ANTFLY_INFERENCE_CUDA_A4B_Q4_0_I8_TILES_MIN_ROWS` are gone; 35 tokens 88.4 → 77.5 ms (llama.cpp 95.3), device peak 15,099 → 14,289 MiB (llama.cpp 14,667)
- [ ] Prefill chunks: each costs 8–11 ms beyond its rows, which is what blocks 512-row chunks (E4B 464–474 ms against llama.cpp's 471, E2B 198–204 against 180); temporaries are an exact-size cache, not a liveness plan (510 MiB idle on E4B)
- [ ] The host-table default has only run on the GB10, not on a discrete GPU
- [ ] CUDA: the same check for the other models. None has Q4_0 mirrors; Qwen3 0.6B holds 176 MiB of Q4_K tensor-core packs (1,001 MiB against llama.cpp's 1,502), LightOnOCR-3 0.8B about 45 MB, Qwen4 about 150 MB of Q8_0 packs (device total not measured); Inkling 2, Gemmarilla and Memorilla not checked. Removing the packs needs a K-quant member of the tile family
- [x] Metal process memory, steady state: E4B 6,079 → 1,790 MB against llama.cpp's 1,587 (+13%), E2B 1,690 → 1,167 against 1,478, A4B 2,924 against 3,065; EmbeddingGemma 2, GLiNER2.5, Parakeet, the diarizer and LightOnOCR-3 are all well under PyTorch (table in `plan-execution.md`, "Process memory against the reference runtimes on Metal"; scripts in `zig/pkg/inference/scripts/metal_memory`). The Q4_0 tiled projection now reads the mapped weights instead of a retained F16 copy; E4B long requests cost 4.7% for it and stay ahead of llama.cpp by 0.4%
- [x] Whisper Small on Metal, steady: 717–868 MB against whisper.cpp's 703–849. A pack of model-lifetime Q/K/V slots is now their only device copy (the slots are views into it), and float16 conversions return their pages
- [ ] Whisper Small peak: 971–991 MB against whisper.cpp's 838–849 (+14–17%; was 1,233). Encoder Q/K/V packs are made at load and float32 linear weights are read from the checkpoint at their element alignment (5 s clip 103 ms against 106, 30 s 270 against 293). Still private: 48 float16 FFN matrices of 4.5 MiB, the 76 MiB output head, the packs; each request adds 137 MiB of K/V planes and 53 MiB of encoder scratch
- [x] E4B and E2B process peak on Metal: E2B 1,504–1,513 MB against llama.cpp's 1,582 (under), E4B 2,133–2,140 against 1,894 (+13%). Idle prefill chunks are 1,024 rows on E2B and 1,536 on E4B (`ANTFLY_INFERENCE_METAL_IDLE_PREFILL_ROWS`); E4B at 1,024 only ties llama.cpp on the long row
- [ ] E4B long at 1,536 rows is a thin lead (2,400–2,450 ms against 2,416–2,460, one disturbed pass behind by 35 ms) and was measured through the override, not a binary with the final default: re-time
- [x] A4B on Metal after an image: 2,962–3,200 MB (peak 3,319–3,354) against llama.cpp's 3,457 (3,606–3,667); was 3,964–4,243. The vision tower's BF16 matrices (about 1,040 MiB of private copies) are read from the mapped file; the first image after load takes 1,034 ms instead of 4,481 (`ANTFLY_METAL_DISABLE_MAPPED_BF16_LINEARS=1` restores the copies)
- [x] The A4B pass that ran at half speed with a 5 GB peak and one differing response had loaded streamed rather than resident (the host was short of memory at load). All three effects reproduce on the previous build in that lane; with 121 short responses per arm, every body is identical across mapped weights on, off and the previous build, in both lanes
- [ ] The streamed A4B lane picks a different token than the resident lane on one of ten short prompts (existing behaviour): trace it
- [ ] Mapped vision pages with an image admitted in the resident lane under memory pressure: not exercised (the ballast that creates the pressure gets the image refused)
- [ ] The load lease still charges the A4B projector's file bytes although they are now read from the mapping
- [x] (Rechecked on the pushed code: three consecutive long requests, 200 each, identical output, 2.1 GB credited on the second and third.) A4B on Metal refused a second long request with 503: admission asked the host for the run's full 2.8 GB again while the runtime still held 2.1 GB of KV and plan buffers from the previous run. Each Metal session now records what its runtime keeps between runs and the live-host check does not reserve those bytes again; policy limits still charge every run in full. Under the memory condition where the old build answers 200, 503, 503, this one answers 200, 200, 200 with identical output and a flat footprint
- [ ] Admission credit limits: long requests queued behind each other are each still charged in full; the long A4B estimate is 712 MB above what the runtime holds; batch generation, OCR epochs and the CLI get no credit
- [ ] The tiled Q4_0 projection route is now speed-neutral against the row kernels: remove it or the row kernels

Where the memory was before this work (device MiB on the GB10 after a 3,480-token request, llama.cpp v1.2.0 with `-c 8192 -np 1`):

| | E2B | llama.cpp | E4B | llama.cpp | A4B | llama.cpp |
|---|---|---|---|---|---|---|
| Process total | 6,987 | 1,783 | 14,600 | 3,305 | 18,983 | 14,673 |
| Q4_0 dense weights | 1,000 | 1,000 | 2,117 | 2,117 | 883 | 883 |
| Routed experts | – | – | – | – | 12,251 | 12,251 |
| BF16 mirrors | 1,053 | 0 | 4,300 | 0 | 3,138 | 0 |
| Per-layer embedding table (Q6_K) | 1,838 | host | 2,205 | host | none | none |
| Token table | 315 | 315 | 525 | 525 | 578 | 578 |
| Other weight copies, not yet itemized | ~1,025 | ~28 | ~2,170 | ~55 | ~975 | ~44 |
| Idle activation cache | 1,166 | – | 1,560 | – | 649 | – |
| Outside our ledger | ~540 | – | ~1,590 | – | ~430 | – |
| llama.cpp KV, compute and context | | ~440 | | ~610 | | ~920 |

llama.cpp keeps the token table on the device (the output head shares it) and only Gemma's per-layer table on the host (`llama-model.cpp`: the input layer always stays on the CPU). Order of work: name and remove the unexplained copies (`ANTFLY_INFERENCE_CUDA_GEMMA4_MEMORY_STATS` prints the per-role inventory); leave the per-layer table in the file mapping (the existing `ANTFLY_INFERENCE_CUDA_GEMMA4_PLE_HOST` opt-in pins a host copy, which on the GB10 is the same physical memory); bound prefill activations by batch and drop the 512 MiB scratch reserve; replace the mirrors with an integer Q4_0 kernel in `lib/tile`. That kernel beats the vendor GEMM at 32 rows (0.048 against 0.259 ms on 2,560→10,240) and is 20–43% behind at 2,048 rows, bounded by weight loads rather than the multiply. Targets at llama.cpp plus 15%: E2B about 2,050, E4B 3,800, A4B 16,870.

### Metal — AJ

- [ ] **Maximum context.** Measured on Metal for E2B and E4B up to the limit the server admits (130,901 prompt tokens plus 64 generated; `max_position_embeddings` minus `max_tokens` sets it). CUDA rows are under the CUDA heading. Whole request, ms (ours / llama.cpp), then decode ms a token:

  | Prompt tokens | E2B request | E2B decode | E4B request | E4B decode |
  | ---: | --- | --- | --- | --- |
  | 7,996 | 1,659 / 1,743 | 8.05 / 7.84 | 4,622 / 4,775 | 13.0 / 12.63 |
  | 15,975 | 3,089 / 3,438 | 8.23 / 8.42 | 8,736 / 9,288 | 13.3 / 13.31 |
  | 31,934 | 6,913 / 8,184 | 9.83 / 9.63 | 19,107 / 20,519 | 14.9 / 14.97 |
  | 63,849 | 18,594 / 23,053 | 13.2 / 11.94 | 44,798 / 49,483 | 18.9 / 17.15 |
  | 127,680 | 56,696 / 74,869 | 19.7 / 16.43 | 120,059 / 144,075 | 26.1 / 23.31 |
  | 130,901 | 59,004 / 77,927 | 20.0 / 17.00 | 125,064 / 142,753 | 26.5 / 23.65 |

  - [x] Whole requests and prefill are ahead at every depth (E2B 5–24%, E4B 3–17%)
  - [x] From 8,192 keys the split attention stage runs four SIMD groups a head and split (E2B decode at 127,680 keys 27.1 → 19.7 ms, E4B 33.0 → 26.1), and a request's full-history KV planes are sized once for its known length (peak at 127,680: E2B 2,596 → 1,787 MB, E4B 5,909 → 3,612)
  - [x] A4B is served to its limit (261,946 prompt tokens; was refused past about 4,300): its windowed layers keep a ring, admission charges each layer its own size, and the KV cap on unified memory follows the pool. All seven depth rows give llama.cpp's response. Ours / llama.cpp:

    | Prompt tokens | Request s | Decode ms a token | Peak MB |
    | ---: | --- | --- | --- |
    | 8,000 | 7.69 / 7.25 | 10.8 / 10.56 | 1,764 / 6,906 |
    | 31,938 | 37.4 / 35.9 | 12.5 / 13.00 | 2,219 / 7,484 |
    | 127,684 | 299.8 / 280.1 | 21.6 / 22.69 | 4,061 / 6,404 |
    | 261,946 | 1,069 / 988 | 32.3 / 39.16 | 6,737 / 6,791 |

  - [ ] A4B prefill at depth is 5.0–8.3% behind llama.cpp on every row (whole request 3.9–8.2%). A fit puts it in the global layers' prefill attention (about 9% slower than llama.cpp's, where the same kernel is about 31% faster on E2B); cause not found
  - [ ] A sampled or grammar-constrained A4B request does not take the ring and still holds full history (about 8,500 tokens fit)
  - [ ] The ring predicate is shared, so it now also holds for A4B on CUDA: A4B, E2B and E4B give the same 64 ids there with and without it, replay on and off, on ten prompts. One interleaved run read A4B decode slower with it (14.25 against 13.01 ms at 81 tokens, 16.46 against 14.40 at 3,485); a swapped-order repeat is pending
  - [x] Decode at depth is ahead of llama.cpp on every E2B and E4B row from 16k (E2B 12–18%, E4B 5–9%): the wide stage reads a key head's rows once for two query heads, bit-identical to before (E2B at 127,680 keys 19.7 → 13.8 ms against 16.8; E4B 26.1 → 21.3 against 23.4)
  - [ ] Peak memory at the limit is 30% (E2B) and 33% (E4B) above llama.cpp. Traced: the KV planes match; the excess is the greedy head screen's Q4_0 proxy (216 / 360 MB) and the prefill chunk workspace held through decode (194 / 419 MB). Releasing the workspace needs an idle boundary between prefill and decode
  - [ ] Agreement: eleven of twelve E2B and E4B depth rows give llama.cpp's response. E2B at 63,849 tokens diverges at the ninth token, where the two candidates tie (22.4177 each on the single-group stage; 22.4181 against 22.4180 on the four-group stage). Matching that row means the single-group stage past 8,192 keys at about twice the deep decode cost (27.1 ms a token at 127,680 keys against 13.8). Decide
  - [ ] The one-block attention dispatch floor (14 µs) and a decode step longer than its parts (reproduced on A4B: 6.77 + 3.25 ms alone, 11.04 together) are still unexplained
  - [ ] A4B at 3,480 tokens against llama.cpp by kernel family (prefill device ms, ours / llama.cpp): K/V pair 382 / 126–167, dense q, o and shared FFN 907 / 729–820, experts 1,054 / 954–1,103, norms 163 / 60–257. The K/V pair is most of the gap; A4B long reads 5.3% behind in this session (3,590 against 3,404–3,411)

Whole requests on Metal at `bd54e4eb52` (a second M4 Max that ran about 4% slower all day, llama.cpp included; release build, warm servers, median of 20, order base / new / llama.cpp / llama.cpp / new / base; ms):

| Row | Before | Now | llama.cpp | |
|---|---|---|---|---|
| E4B short | 812–816 | 761–762 | 778–779 | 2.2% ahead |
| E4B image | 692–694 | 668 | 685 | 2.5% ahead |
| E4B long | 2,447–2,450 | 2,400 | 2,459 | 2.4% ahead |
| E2B short | 423–425 | 411–412 | 474–476 | 13% ahead |
| E2B image | 424–425 | 415–416 | 423–425 | 2.0% ahead |
| E2B long | 959–960 | 940–941 | 976 | 3.6% ahead |
| A4B short | 686–689 | 677–691 | 693 | level |
| A4B image | 984 | 985 | 1,064 | 7.4% ahead |
| A4B long | 3,562–3,611 | 3,529–3,533 | 3,410 | 3.5% behind |

The E4B decode step dropped about 0.78 ms a token (12.1 → 11.3 by the server timer). A kernel-by-kernel comparison with an instrumented llama.cpp showed the weight rows cost the same in both (6.4 ms ours, 6.7 theirs) and our head is cheaper; the gap was the norms. Three of four one-row norm kernels a layer reduced with a halving tree in threadgroup memory (168 trees a token, eight barriers each) where llama.cpp uses one SIMD-group sum. They now reduce by SIMD group, in the same order as prefill, and the split attention stage runs one SIMD group a head and key split with no threadgroup memory. Agreement with llama.cpp is unchanged on all three models (E4B 10/13 and 12/16 exact, E2B 10/13 and 14/16, A4B 4/13 and 12/16), no buffer was added, and response hashes are the same before and after on every served row. Still open: A4B long and short; an attention stage dispatch costs 14 µs against 4.5 for a norm; our step is 0.8 ms longer than its parts run apart (llama.cpp's is additive). Qwen4 ops also takes the SIMD norms and was not run.

Earlier: whole requests on Metal at `2257577c49` (one M4 Max, release build, warm servers, median of the last 10 of 13, order ours / llama.cpp / llama.cpp / ours; ms, then process footprint / peak in MB):

| Row | Ours | llama.cpp | | Ours MB | llama.cpp MB |
|---|---|---|---|---|---|
| E4B short (20 tokens in, 64 out) | 775–776 | 750–751 | 3.4% behind | 827 / 1,077 | 1,538 |
| E4B long (3,483 in, 61 out) | 2,409–2,413 | 2,460–2,461 | 2.0% ahead | 1,499 / 2,000 | 3,031 |
| E4B image (287 in, 32 out) | 683–684 | 676 | 1.1% behind | 1,766 / 2,148 | 3,174 |
| E2B short | 409–412 | 446 | 8.0% ahead | 859 / 862 | 1,376 |
| E2B long | 927–928 | 972–975 | 4.7% ahead | 1,120 / 1,271 | 1,909 |
| E2B image | 420 | 414–417 | 1.1% behind | 1,140 / 1,522 | 1,993 |
| A4B short | 660–661 | 673–674 | 1.9% ahead | 654 / 656 | 2,123 / 2,259 |
| A4B long | 3,602–3,605 | 3,469–3,488 fast, 3,695–3,715 median | 3.5% behind its fast state | 3,113 / 3,207 | about 10,000 |
| A4B image | 973–974 | 1,068 | 8.8% ahead | 3,122 / 3,283 | about 10,000 |

llama-server's footprint here includes its host prompt cache after 13 requests; with one prompt served it is lower (see the memory items above). E4B decode by wall clock is 11.69–11.85 ms a token against 11.33–11.35 (3.0–4.5% behind). Token ids are identical to the build before this work on short, 815-, 3,482-token and image prompts for all three models.

Gemma 4
- [x] E2B text, image, audio: time to first token and decode ahead of llama.cpp
- [x] E4B text: level or ahead (79.4 against 79.9 tok/s decode)
- [ ] E4B text decode: clearly ahead, not level
- [ ] E4B image and audio: measure against llama.cpp, then close any gap
- [x] A4B text at 29, 100, 800 and 3,000 tokens and decode; A4B image
- [ ] A4B text prefill at about 195 tokens: 218 ms against 216 (16-row expert tail tiles took 7.6 ms off); the three rows past a 32-row band cost 8.6 ms, and short-row kernels, a 16-row dense tile and 64-row bands were each measured and lost
- [x] Whole requests with about 64 generated tokens, warm servers, both orders (ms, before → now against llama.cpp): E2B short 445 → 408–412 against 448–450; E2B long 936–942 → 913–916 against 971–973; A4B short 677–685 → 653–661 against 670–678; A4B image 985 → 972–976 against 1,064–1,083. Token ids unchanged. The KV pool reuses the lowest free block first (E2B short requests alternated between two kernels), a pipelined decode step commits its first four layers behind the frame in flight (0.3–0.4 ms of device idle per token gone), and E2B's vision tower layers queue back to back
- [ ] E4B whole requests (ms, before → now against llama.cpp): short 804–807 → 777 against 750–755 (3% behind); image 727–729 → 681–685 against 674–675 (1% behind); long ahead. Decode is 11.3–11.45 ms a token against 11.14–11.18 and no bit-identical gain was found: the step is a dependency chain (577 barriers for 583 dispatches under a conflict analysis), the row kernels read at 228–336 GB/s, two dispatch folds built bit-identical moved the frame by 0.02 and 0.01 ms, a 3-bit head proxy screens worse than the Q4_0 one (these checkpoints sit on a Q4_0 grid), and a rotated truncated proxy would rescore the whole table (the head's spectrum is flat). Untried: folding norms into the weight rows they feed, which changes the last bit of a scale and needs requalifying
- [ ] E2B image whole request: 406.5–408.5 against llama.cpp's 407 (level; was 1.5% behind). The tower's first frame now carries the ten setup buffers and its last layer and projection stay in flight under the host's next steps (`ANTFLY_METAL_GEMMA4_VISION_LEAD_FRAME`, `ANTFLY_METAL_GEMMA4_VISION_DEFER_WAIT`). Left: 2.8 ms between tower end and prefill start (in progress), 5.3 ms of host decode and resize; the deferred tail needs its own test and a check on video batches
- [ ] Between the image tower and the prefill frame (rerun on stinkbug, 20 requests a server): E2B image 423–424 against 423–424 (level), E4B image 692–693 against 685 (1% behind), A4B image 962–986 against 1,064. Committing the token lookup, scale and row copy behind the tower's last frame moved the prefill commit 0.4 ms and no row, so it was dropped (kept on local branch `plan-2106-a4blong-unwaited-embeddings`). What is left is 1.85 ms of idle device, which needs a frame in flight to cross the boundary between media preparation and prefill; the operation contract rules that out today. E4B image and E4B short (814–816 against 779) are decode-bound: 11.7–11.85 ms a token against 11.33. Video requests give the same ids with the deferred tower tail on and off. The llama.cpp agreement check is in `zig/pkg/inference/scripts/gemma4/metal_reference/`
- [ ] A4B long whole request: 3,570–3,605 against llama.cpp's 3,374–3,488 fast state (3.5–6% behind). Three quarters of the gap is prefill, where only the K/V pair runs below llama.cpp's rate. An F32-tile K/V pair takes 170 ms off (about 1.5% behind) but failed qualification by one prompt: against llama.cpp on 13 long prompts, exact matches 4 → 3 and exact-or-to-end 8 → 7 (a 3,477-token prompt diverging at token 9, margin 0.068), logit error 0.280 → 0.267. It stays opt-in (`ANTFLY_INFERENCE_METAL_Q4_PAIR_F32_TILE=1`) pending a decision. An 8-row ordered pair (bit-identical) was 110 ms slower; decode attention at 3,486 keys already reads K/V in one pass
- [x] A prefill frame planned with its tail picks the first token itself (about 2 ms of device idle gone after each prefill), with a test
- [ ] `ANTFLY_METAL_DISABLE_PLANNED_ENCODER_COALESCING=1` fails on Gemma with RingKvRequiresPagedAttention (a LightOnOCR-3 check script still uses it): fix or remove with that script's mode
- [ ] The model-explorer kernel list (`ts/apps/model-explorer`) cannot be regenerated: its curated Gemma 4 content names environment flags that no longer exist
- [x] Sampled requests with `top_p` and no `top_k` on E2B returned garbage: the in-frame sampler read stale prefill logits (since 2026-11-30). It now reads the logits its frame's head wrote, with a device test
- [x] The decode-step head under `temperature`/`top_k`/`top_p`/repetition penalty, 1–3 token limits, end of sequence as first and second token, client disconnects mid-stream and concurrent requests: identical output with the head on and off, no aborts. True random sampling was not compared (no seed in the API or CLI)
- [ ] A4B image answer text differs from llama.cpp (it uses non-causal image attention for A4B): find out which is right
- [ ] A4B half-precision K/V pair (about 180 ms off a long prefill, changes ids): decide, requalify against llama.cpp if taken
- [ ] A4B resident load under real memory pressure and the residency keep-alive under concurrency: test
- [x] DiffusionGemma reference: vLLM (mainline, same checkpoint, Google's sampler); llama.cpp support is only in open PRs (#24423, the branch Unsloth's GGUFs use, and #24427)

Speech
- [x] Whisper Small 5 s and 30 s: ahead of PyTorch MPS and whisper.cpp (101.7 against 108.9 and 266.8 against 283.6 on one M4 Max)
- [x] Whisper Small 5 s rerun on a quiet host: 104 ms against whisper.cpp's 112 (30 s: 278 against 315); the 132 ms reading was host load
- [x] Whisper Small, all clips ahead of or level with both references (ms, ours / whisper.cpp / PyTorch MPS): 5 s 108–110 / 109 / 112, 30 s 283–284 / 298–299 / 289, 3 min 2,207 / 2,289–2,298 / 2,753 (3 min was 8,621–8,900). Each conditioned window prefills 90–99 prompt rows whose cross attention over 1,500 encoder rows fell to the generic kernel past 32 query rows; cross attention now takes the split kernels for every query row, and a block of query rows is one stage launch and one reduce launch (prompt prefill over the clip 6,420 → 138 ms)
- [x] Whisper float16 checkpoints (large-v3, large-v3-turbo) answer: on the base commit the real turbo checkpoint returns HTTP 400 `AssignedDenseRegionDispatchFailed` on every clip, because the encoder's Q/K/V packs filled the 256 MiB pack cache and a full cache counted as a failed dispatch. `qualifiedMetalSmall` is gone: encoder slots and Q/K/V packs apply to every size
- [x] `antfly inference pull openai/whisper-*` without a task hint wrote a reader manifest, so every audio request failed with `DocumentCapabilityMismatch`; a speech model is now a transcriber
- [x] Whisper tiny with the real checkpoint: 5 s 26–28 ms against whisper.cpp 31–32 and PyTorch 27.9; 3 min 600 against 868 and 1,194 (was 87.7 and 1,849). Transcripts match both references at 5 s and 30 s
- [x] Whisper float16 checkpoints decode pipelined: the device token lookup reads the 16-bit table in place and pipelining is offered after the first free step that returns device statistics (turbo decode 1.66–1.82 → 1.41 ms a step, PyTorch float16 1.4). An inline recording is lifted out of the request body before the JSON parse (parse 0.11 ms at 30 s)
- [ ] Whisper large-v3-turbo (ours / whisper.cpp / PyTorch float16): 5 s 287–288 / 305 / 262; 30 s 390 / 442 / 347; 3 min 2,771–2,773 / 3,738 / 2,978. Ahead of whisper.cpp on every clip and of PyTorch at 3 min; 10–13% behind PyTorch float16 on short clips (the window is about 240 ms against 224: vendor Q/K/V and stem products 43 ms and a separate GELU pass remain)
- [ ] Whisper large-v3: 5 s 488–492 / 504 / 412; 30 s 1,073–1,076 / 1,184 / 893; 3 min 8,091–8,122 / 11,679 / 6,986 (whisper.cpp answers 704 words there against 492 and 495, so its row is not the same text). Ahead of whisper.cpp on every clip; 16–21% behind PyTorch float16; decode 8.3–9.7 ms a step against 7.6
- [x] Whisper encoder attention runs on the packed half TensorOps kernel LightOnOCR's tower uses, which now serves a declared caller at any head count: attention per window 65 → 44 ms on turbo and large-v3, 14.9 → 9.9 on Small, 5.0 → 3.3 on tiny; transcripts unchanged; 3–15 MB added to each peak. `ANTFLY_METAL_DISABLE_SDPA_PACKED_TENSOR=1` restores the old kernel
- [ ] Whisper tiny and Small after the encoder change (ours / whisper.cpp / PyTorch): tiny 5 s 25–26 / 31 / 28, 30 s 35 / 47.5 / 34.9 (level; PyTorch read 33.6 in an earlier session), 3 min 575–578 / 856 / 1,201; Small 101–102 / 109 / 110, 271–272 / 301 / 287, 2,141–2,149 / 2,311 / 2,734
- [ ] Whisper peaks against whisper.cpp: tiny +16–20% and Small +15–16% on short clips (over the bar); turbo +7–8%, large-v3 +9–10%. Tiny's excess is the kernel catalog's program variants and library images, retained allocator pages and encoder window activations
- [ ] Whisper base and medium: not downloaded or measured
- [ ] Whisper float16 prompt: four prompt rows cost 5–6 steps (large-v3 48–49 ms a window, turbo 7–8) because float16 has no dense schedule for the multi-row prompt
- [ ] Whisper shared decode attention route: no longer faster than the default; being removed
- [x] Parakeet 10 s, 60 s, 180 s: ahead of PyTorch MPS
- [ ] Parakeet 10 s margin is about 7%: widen (predictor layer-0 memo, warm-runtime manifest path)
- [ ] Parakeet 180 s drifts to 745–780 ms in some sessions: find the trigger
- [ ] Parakeet with truly fresh window lengths on multi-window audio: measure with different recordings
- [x] Nemotron 3 diarizer 60 s and 180 s: ahead of PyTorch MPS
- [x] Nemotron 3 diarizer 10 s: 9.6 ms against PyTorch's 10.3–10.4 in the same session (peak 606 MB against 960); 60 s 62.0 against 66.0; 180 s with 4 speakers 182.1 against 195.2. The earlier 14.9 ms matches the GPU's slow clock state after idle gaps (inferred, not reproduced). Of a served 10 s request's 9.5 ms, the step forward is 6.2; F32 tile projections are 66% of its GPU time, so fusing the small ops would save under a tenth
- [ ] Nemotron 3 diarizer between short requests: keep the GPU in its fast clock state; move the 0.8 ms model/output resolution and the 0.5 ms close-time speaker-plan checkpoint off the request path
- [x] Parakeet on recorded speech (LibriSpeech test-clean), ms (ours / PyTorch MPS / whisper.cpp): 4.8 s 39.8 / 43.7 / 40.0 (level); 29.4 s 149 / 182 / 187; 164 s 520 / 1,021 / 1,199; 5 min 846 / 1,628 (chunked) / 2,807; 60 min 14,836 / 20,838 (chunked) / 21,196. Transcripts equal the reference at 5 s and 30 s; no length is refused. Peaks are under PyTorch everywhere but 40–80% over whisper.cpp, which runs float16 (our quantizer has no float16 export for this checkpoint)
- [ ] Whisper on dense single windows: one query row now splits its keys across thread groups from 32 keys (was 256): tiny 420 wpm 30 s 222 → 190 ms, Small 775 → 677, turbo 648 → 623, large-v3 2,864 → 2,577, same transcripts. Small is 7% ahead of PyTorch there, tiny 5% behind, large-v3 23–24% behind PyTorch float16. The threshold applies to every head-width-64 one-row attention on that path; only Whisper was timed
- [x] Whisper large-v3 on dense speech that trips the temperature retry: 35.9 s and 7.29 GB → 7.3 s and 4.08 GB (whisper.cpp 16.4 s and 3.67 GB, PyTorch float16 7.7 s and 4.10 GB). Each retry had prepared its own decoder until the prepared-slot tables ran out and layers fell to the host; a window's attempts now share one decoder, rewind to the end of the prompt, and draw sampled tokens on the device
- [x] Whisper audio over about 16 minutes is served: the recording is decoded block by block into one mono copy at the target rate and admission is charged for its samples. One hour (ours / whisper.cpp / PyTorch, s): tiny 11.7 / 17.9 / 24.6, Small 41.2 / 46.8 / 54.5, turbo 51.4 / 77.1 / 59.3, large-v3 150.9 / 271.4 / 138.2 (9% behind PyTorch float16); peaks under whisper.cpp or within 5%. The 10 MiB body default and 100 MiB media cap stay, so an hour needs a raised body limit and a compressed container; an over-limit body now gets a readable 413 instead of a closed connection
- [x] Whisper concurrent requests are served in turn (a FIFO lane bounded by `--max-concurrent-requests`, each request charged for the recording it holds): four 30 s requests take 1,110 ms on Small against whisper.cpp's 1,215 and 1,541 on turbo against 1,780. PyTorch batching four is faster (547 and 1,029); we do not batch across requests yet
- [ ] Whisper concurrent requests overlapped: putting Whisper on the pipelined lane gave one of four requests a retryable 503 every round (the device provider's fail-fast path, and run admission at depth 4); it needs a batched decode step and a fix to that path
- [ ] Whisper request options measured on Small and turbo (30 s / 3 min, ours / whisper.cpp / PyTorch): language detection costs 16–23 ms and we stay ahead (Small 301 against 373 and 338 at 30 s); segment timestamps with context on in all three, 3 min: Small 2,259 / 2,398 / 2,723, turbo 2,837 / 4,038 / 2,970; FLAC input gives the WAV text (Small 285 / 2,208); AAC changes Small's 30 s text at the same word count.
- [x] Whisper timestamped transcripts no longer drop the phrase a window cuts (Small 3 min 466 → 493 words, 2,214 ms against whisper.cpp 2,398 and PyTorch 2,723); the long transcription resumes from the cut mark as the references do
- [x] Whisper takes an initial prompt (up to 224 tokens) on the read route
- [ ] Whisper Small without timestamps on a 600 wpm 60 s clip answers 23–96 words (403 before this round; whisper.cpp 25, PyTorch 400): the greedy attempt ends after 4 tokens and all retries fail the guards. With timestamps it answers 595
- [ ] Whisper features the references have and we do not: word-level timestamps, beam search, translate, batching across requests. The dictation route still refuses long audio
- [ ] Whisper rows still not made: AAC against whisper.cpp, MP3 and Opus input, Q8_0 exports, base and medium
- [x] Parakeet timestamps: each phrase and word is timed by its own tokens' frames (it returned one segment per 30 s window); boundaries equal the reference at 5 s and 30 s and are within 36 / 49 ms at 164 s; no measurable cost
- [x] Parakeet concurrent requests overlap (three admitted at once; one encodes while others decode; two host decoders over the same mapped weights, +20 MB): four 30 s requests 588 → 381 ms against a PyTorch MPS batch of four in 387 (peak 3,027 MB against 4,875); every transcript identical to the single-request one
- [ ] Parakeet eight concurrent requests: 1,185 → 707 ms against PyTorch's batch of eight in 664. Requests finish 71 ms apart, the encoder forward, whose command buffer waits on 55 ms of host encoding for 37.6 ms of kernels: batch the forward across equal-length windows or cut the per-call host cost
- [x] Device log-mel front end: the DFT is hop-wide matrix products instead of a 513-tap strided convolution (5.9 of the 9.2 ms frame); 0 of 2,400 diarizer frames cross the 0.5 threshold; `ANTFLY_LOG_MEL_BLOCK_DFT=0` restores the convolution
- [x] Parakeet AAC input: 164 s 975 → 750 ms (an MP4 recording is now sized from its track header, not a second decode)
- [x] Nemotron 3 diarizer by length (ours / PyTorch, ms): 60 s 61 / 65, 10 min 620 / 667, 30 min 1,854 / 2,007; peak memory under 1 GB against 1.1–4.8 GB. Speaker counts 1, 4, 8 and 9 (over the maximum): ours has the lower error rate
- [x] Nemotron 3 diarizer with 2 speakers: the default keeps the profile's 750 ms pause merge (turns don't fragment at breaths, as meeting transcripts are annotated); a new optional `min_silence_ms` on every diarization config (0 = strict) reports in-turn pauses as silence for benchmarks that score them. Served error with it at 0: 0.80 / 0.43 / 2.87% against PyTorch's 0.70 / 0.26 / 2.74% at 0 / 10 / 30% overlap (default 1.55 / 1.68 / 3.82); better than PyTorch at 4 speakers and up in both settings. Analyses under different values never share a cache entry; existing identities are unchanged
- [x] A ninth speaker folded into the 8 slots is reported: `speakers_dropped` on chunk outputs, read results, transcription responses and the CLI (true on all three 9-speaker mixes, false on every other; thresholds from six read-speech mixes, not meetings). Speaker algorithm v2, so cached analyses are recomputed
- [x] Transcription with diarization in one request: words attributed to the right speaker 44–76% → 83–100%, at 713 ms against PyTorch's two models at 3,091

Encoders and OCR
- [x] GLiNER2.5 sentence, paragraph, passage: ahead of PyTorch MPS
- [ ] GLiNER2.5 passage with 100 ms idle between requests: 76 ms against 74
- [x] GLiNER2.5 at maximum input (4,095 words, 16,384 subword tokens, 128 labels): ahead on every row, 0.49–0.86x the reference's time; at the limit with 4 / 32 / 128 labels 3,027 / 3,139 / 3,399 ms against 4,529 / 4,653 / 5,038. Identical entity sets; peak 2.2 GB against 22.5 GB
- [x] EmbeddingGemma 2 text (16 / 128 / 512 tokens, batch 1 / 8 / 32) and image: ahead of PyTorch MPS
- [x] EmbeddingGemma 2 at maximum input (8,192 tokens, batch 64, 32 Mi image pixels, 30 s audio): ahead on every text row, ms ours / PyTorch MPS: 2,048 x1 136 / 337, 4,096 x1 304 / 1,184, 8,192 x1 750 / 4,377, 8,192 x8 5,964 / 40,773, 8,192 x32 23,858 / reference out of memory; 30 s audio 107 / 142; a mixed group at exactly 8,192 tokens 929 / 4,533. Cosine 1.000000 on every row; peak 4.3 GB against up to 34.8 GB
- [x] EmbeddingGemma 2 failures at depth fixed: a text of 1,366–4,096 tokens alone was refused (`ResourceLimitExceeded`, undeclared host table slices); a group at the token limit was refused by a 2 GiB scratch cap (now a quarter of the unified pool); audio over 30 s answered 500/400 and a flat text over the limit `INVALID_REQUEST` (both now 413 with their own codes)
- [ ] EmbeddingGemma 2 5,600² image: 309 ms against 272 (14% behind), the larger PNG's decode and resize (inferred)
- [x] LightOnOCR-3 invoice first token and all full-generation rows: ahead of PyTorch MPS
- [x] LightOnOCR-3 full-page first token: 0.8B 714 ms against 753, 4B 2,787 against 2,936
- [x] LightOnOCR-3 at maximum input (4,096 vision rows, 8,192 output tokens): ahead on every row on both sizes. 0.8B: 4,096 rows 19.7 s against 24.8, 16,384-row page (resized) 27.5 against 58.8, 8 pages 50.0 against 89.2. 4B: 4,096 rows 76.8 against 88.1, dense page 202 against 233, 8 pages 132 against 319. Text identical on all 4B rows but one (0.02%); peak 3.6 / 11.3–13.3 GB against 4.4–8.1 / 18.4
- [x] LightOnOCR-3 30.7 Mpx inline page on the read route was refused (`IMAGE_BATCH_TOO_LARGE`: admission reserved a 100 MiB download beside an inline source); inline images now reserve only their bytes
- [ ] LightOnOCR-3 0.8B repeats at long outputs: 2 of 4 dense 4,096-row pages run to 8,192 tokens where the reference stops at about 7,200, and the longer text page repeats lines (11.54% from the reference). Deterministic, in the decoder (host vision gives the same text); next is the first divergent token against the float32 reference
- [ ] LightOnOCR-3 pages above 4,096 vision rows are resized to the projector's safety cap where the reference encodes up to 16,398 (the 0.8B loses 1.01% on a 16 Mpx page); the generate route asks 13.9 GB scratch for a dense 4,096-row page the read route serves; concurrent requests not measured
- [ ] LightOnOCR-3 throughput profile (`ANTFLY_LIGHTONOCR3_THROUGHPUT=1`): runs again, but its text differs from the default profile on 8 of 44 pages; qualify its output or remove it
- [x] Decider on Metal: not applicable; our loader serves it on CUDA only (`UnsupportedGlideBackend`), so no checkpoint was downloaded to a Mac
- [x] Inkling 2 Metal prefill ahead of llama.cpp v1.2.0 (the server's safetensors load now takes the tuned matrix and packed-expert schedules; MXFP8 routed tiles decode E4M3 quartets): 136 tok 1,608 → 337 ms against 487; 3,859 44,120 → 8,447 against 9,915; 35k 469 → 100 s against 133; 132k served (725 s with load) where llama.cpp ran out of memory. Decode ahead from 3,859 (34.6 against 43.5 ms; 35k 37.7 against 98.1). Ids against vLLM teacher-forced 54/55 to 57/59, every miss within 0.55 nats
- [ ] Inkling 2 Metal decode at 136 tokens: 32.0 → 27.9 ms against llama.cpp's recorded 27.7 (within 1%, not shown ahead); ahead from 3,859 (30.5 against 43.5). Attention projections and the vocabulary head are Q8 blocks (the GGUF Q8_0 layout, one copy; `ANTFLY_INKLING2_LOSSLESS_ATTENTION=1` / `ANTFLY_INKLING2_METAL_BF16_HEAD=1` restore BF16). Footprint 18,435 MiB against 18,369. Ids against vLLM 54/56 to 64/64; llama.cpp ids on Metal not re-run (no quiet same-session llama.cpp row: the laptop was loaded by other sessions)

Tier 2
- [ ] Qwen3 prefill: 628 ms against 534
- [ ] Qwen3 0.6B on CUDA: behind llama.cpp at every prompt length in the memory bench (28 / 57 / 75 / 268 ms against 6.8 / 16.3 / 51.7 / 226)
- [ ] Qwen4: measure against llama.cpp

### CUDA — AJ

Gemma 4
- [ ] **Maximum context on CUDA (GB10).** No refusals or wrong outputs remain at any depth (A4B to 262,005 tokens, E2B and E4B to 130,901); speed past about 31k tokens and memory at the window are behind. The table below is from the first round (before the window store and flash fetch); Another tenant held 30–90% of the device during these runs, so read the ratio inside a row. Ours / llama.cpp after the two fixes below:

  | Model | Prompt tokens | Prefill s | Decode ms a token | Device MiB peak |
  | --- | ---: | --- | --- | --- |
  | E2B | 7,943 | 0.39 / 0.40 | 9.1 / 9.3 | 2,434 / 2,623 |
  | E2B | 31,771 | 5.98 / 4.55 | 27.1 / 25.6 | 3,013 / 2,623 |
  | E2B | 130,901 | 67.4 / 39.0 | 54.3 / 40.0 | 4,568 / 2,623 |
  | E4B | 7,943 | 2.15 / 2.33 | 36.0 / 37.5 | 4,738 / 5,345 |
  | E4B | 31,771 | 11.9 / 10.7 | 45.0 / 44.8 | 6,189 / 5,345 |
  | E4B | 130,901 | 104.6 / 72.3 | 81.0 / 71.8 | 11,403 / 5,345 |
  | A4B | 7,947 | 17.4 / 5.75 | 34.9 / 36.5 | 17,380 / 19,881 |
  | A4B | 15,905 | 69.8 / 9.01 | 46.2 / 27.9 | 19,100 / 19,881 |

  - [x] Decode at depth now ahead of llama.cpp on all three models without cuDNN (staged KV-group stage one: each key/value row read once per KV head, 237–254 GB/s standalone; `ANTFLY_INFERENCE_CUDA_F16_STAGED_GROUP_DECODE=0` turns it off). ms a token, ours / llama.cpp: A4B 262,005 37.3 / 38.2 (was 56.4), 130,905 25.0 / 26.1; E2B 130,901 16.5 / 16.9; E4B 130,901 30.7 / 34.7. Device memory unchanged. One A4B id moved on a 0.22 margin at 130,897; E4B at 391 now matches all 64
  - [ ] Gemma 4 CUDA prefill at depth: 1.03–1.14x behind llama.cpp, not started
  - [x] Decode no longer falls off graph replay past 4,096 total tokens (the cap follows the context window); decode is ahead to about 8k tokens on all three models, with the same ids replay on and off at nine depths
  - [x] The host KV mirror is demand-paged instead of cleared per page: resident memory at 130,901 tokens 11,476 → 2,474 MiB on E2B and 24,406 → 2,859 on E4B, below llama.cpp at every depth
  - [x] A4B served to 262,005 tokens (sliding-window layers keep only the window's rows on the device, admission budgets each layer's own geometry, decode attention partitioned by key range): 263 s against llama.cpp's 240 for the whole request, device 21,699 MiB against 19,881; ids match llama.cpp to token 58 at 130,897 and 261,997 tokens, then the turn ends; replay on and off identical
  - [x] The flash prefill kernel fetches K/V tiles while it computes and its 16-head instance serves 262,144 keys: validated against an F64 reference over shuffled pages at every depth (max error 3.0e-6 to 7.3e-6 on sliding layers, 1.1e-4 to 1.5e-3 on global layers, not growing past 4,096 keys)
  - [x] The A4B ring decode slowdown was test order: alternating three rounds, the two builds are within 0.6% a token and both ahead of llama.cpp to 3,485 tokens (12.41–13.74 against 12.85–14.57 ms)
  - [ ] Prefill at depth 1.03–1.14x behind llama.cpp (E2B 130,901 20.1 against 17.6 s; E4B 34.4 against 32.1; A4B 262k 259 against 238); the same one-query-head-per-block re-read
  - [ ] Device memory at the window 1.30x llama.cpp on E2B (3,421 against 2,623 MiB) and 1.28x on E4B, cause not found; answers past 1,024 rows on requests over 16 windows run step by step instead of replayed
  - [ ] Decode at depth: 1.09–1.45x llama.cpp past 31k (A4B 262k 56.0 against 38.8 ms; E2B 130,901 23.4 against 17.2; E4B 34.0 against 31.3). The decode attention runs one block per query head, re-reading each K/V row 8 times on A4B and E2B (about 128 GB/s). A grouped tensor-core kernel (one read per row) measured 1.12x at 262k but lost on E4B and rounds to F16; a warp-per-head kernel halved throughput; neither shipped. The grouped read needs about 210 GB/s (staged K/V tiles, fewer barriers)
  - [ ] Agreement at depth (64 greedy tokens): eight of nine prompts give llama.cpp's ids to the end or to where we stop; E4B at 130,893 tokens differs at token 53 (margin 0.174)
- [x] A4B text prefill at 35, 202, 805 and 3,485 tokens and decode: ahead of llama.cpp with one copy of the experts (15.6 GB device memory against llama.cpp's 14.7 GB)
- [x] E2B and E4B prefill to 800 tokens and decode: ahead
- [x] E2B and E4B at 3,481 tokens: E4B 415–418 ms against 471–475, E2B 172 against 180–182, with the tiles and 1,024-row chunks and no extra activation cache
- [x] E4B at 31 tokens: 36.5 against 45
- [x] A4B at 3,485 tokens, clean rerun: 940–945 against 1,200–1,220
- [ ] E4B planned prefill still launches separate query/key/value projections and an unfused feed-forward in the CLI path
- [x] Re-timed on a release build of `35335e0ae2`: token ids identical on all twelve baseline prompts, device memory identical to the MiB, prefill and decode within about 1% of the figures above and every row ahead. A4B at 3,485 tokens in the first run order read 993–1,055 ms under host load (the older binary was equally disturbed); the reverse order gave 948–968 against llama.cpp's 1,230–1,260
- [x] A4B image prompt: against the BF16 oracle (3 images, 48 teacher-forced positions) our sliding-layer image attention is as close as llama.cpp's (TVD 0.067 against 0.065; causal 0.100), and the compact BF16 tower weights lose nothing (F32 tower 0.069); accepted, and the image spans now apply on every backend. Video has no oracle yet (no video decoder for transformers on the GB10); compact against F32 tower at the first position: TVD 0.005 to 0.008
- [ ] E2B, E4B, A4B image, audio and video time to first token against llama.cpp: measure and close
- [x] DiffusionGemma's server takes the resident BF16 path the CLI uses (one qualification rule for both) and serves every depth vLLM serves: 122 tokens 122,386 → 4,472 ms; 3,480, 31,770 and 119,630 tokens were refused and are served (long prompts prefill in 8,192-row chunks with attention in query blocks of at most 4 GiB; the 270 GB scratch estimate came from building every row's score matrix at once). The integrated-device scratch cap follows the unified pool
- [x] DiffusionGemma's empty text at 119,630 tokens: the model generated `<|channel>thought<channel|><channel|>The history…` (no newline, close committed twice; vLLM's text also lacks the newline) and the Gemma 4 channel projection hid the whole turn. An early or repeated `<channel|>` now opens the answer (shared with Gemma 4 serving); served output matches the earlier summary and vLLM
- [ ] DiffusionGemma against vLLM, whole 512-token request: 4,472 against 3,409 ms at 122 tokens (1.3x); the text prompt now runs on the sixteen-head flash prefill kernels (`ANTFLY_DIFFUSIONGEMMA_CUDA_FLASH_TEXT_ATTENTION=0` turns it off): 8.4 against 3.3 s at 3,480 (was 17.7), 57 against 24 s at 31,770 (was 164), 320 against 93 s at 119,630 (was 1,728). The refinement passes' canvas attention is still materialized; short rows are bound by 300–400 ms refinement passes. Device memory 5% under vLLM's derived use at 122 tokens, +14% at 31,770, +17% at 119,630. An opt-in 8 GiB CUDA temporary cache halves prefill at 3,480 (cuMemAlloc/cuMemFree churn) but costs up to 17 GB, so it is not the default. Chunked prefill: layer 1 differs by 1.7e-4 relative RMS, growing on random tokens (near-tied routes, inferred); 262,144 not run
- [ ] Planned batching above two owners with wide rows: 30–45% faster but rounds differently from one-row kernels; requalify or keep opt-in

Gemmarilla and Memorilla
- [x] #2254 merged here at 422ab06348; both gates pass at ce9ee54fcc after a test fix
- [ ] Gemmarilla and Memorilla: qualify speed, outputs and device memory on this branch

Speech, encoders and OCR (no reference comparison exists yet on CUDA)
- [ ] Whisper Small, tiny, large against whisper.cpp CUDA and PyTorch CUDA
- [ ] Parakeet against PyTorch CUDA
- [ ] Nemotron 3 diarizer against PyTorch CUDA
- [ ] GLiNER2.5 against PyTorch CUDA
- [ ] EmbeddingGemma 2 text and image against PyTorch CUDA
- [ ] LightOnOCR-3 0.8B and 4B against vLLM
- [ ] Decider against the PyTorch CUDA graph (0 option flips everywhere; device memory under PyTorch's at every length): ahead to 8,192 tokens with cuDNN (1,222 against 1,234 ms; long segments now stay one grouped call so cuDNN's flash graph takes them). Without cuDNN an unmasked width-256 flash kernel (65 TFLOPS against cuDNN's 37; `ANTFLY_GLIDE_CUDA_FLASH_ATTENTION=0` turns it off) is ahead at 8,192 (1,140 against 1,228) and behind past it: 16,384 3,615 against 2,644, 38,912 19,266 against 7,391; at 38,912 a forward is 3.2 s flash, 3.7 s cuBLASLt over about 24,000 launches and about 8 s outside kernels (unattributed). Earlier: 16,384 3,722 against 2,589 (5,300 without cuDNN), 32,768 17,121 against 5,871, 38,912 20,983 against 7,345. The GB10 has no system cuDNN (rows name the PyTorch wheel's copy) and cuDNN picks an SM80 kernel there; a flash attention family in lib/tile for SM 12.1 would serve both this and DiffusionGemma. Still refused past 40,000 tokens: raising it fails with InvalidTensorShape at 65,536 after admission, cause not found (the cap is `default_decoder_max_len` in glide.zig; the delta workspace also refuses past 65,535; not the attention entry, the FFN, gated_delta_core or the dense tiles)
- [x] Inkling 2 CUDA prefill ahead of vLLM and llama.cpp at every depth (every batched prompt prefills in 2,304-row chunks from its first token): 136 tok 680 → 185 ms against 204 / 330; 3,859 19,928 → 1,075 against 1,390 / 3,173; 132k 48.7 s against 61.7 / 206.5, served with no budget flags. The wide schedule reproduces vLLM's greedy run on a 3,855-token prompt (48/48)
- [x] Inkling 2 CUDA decode level with llama.cpp and ahead of vLLM at short depth (attention projections as Q8 blocks, one copy; decode attention shares each key across its query heads from 256 keys; graph replay from the 1,024-token window): 136 tok 24.1 → 21.3 ms against 21.4 / vLLM 25.9; 3,859 28.8 → 22.9 against 22.9 / 27.2. Device memory down 1.5 GB, under llama.cpp to 3,859 tokens (20,042 against 21,813 MiB). Ids against vLLM 58/61 to 63/64, every miss within 0.7 nats
- [x] Inkling 2 Q8 attention blocks stay the default (decided): KL against BF16 on wikitext-2 (40 x 512, llama.cpp's positions) is 0.00301 on CUDA and 0.00313 on Metal, 97.7% same top token, perplexity within 0.006; llama.cpp reports 0.0030 for its Q8_0. `ANTFLY_INKLING2_LOSSLESS_ATTENTION=1` restores BF16
- [ ] Inkling 2 block-scaled expert activations (batched prefill) cost KL 0.0118 against BF16 decode (perplexity 6.741 -> 6.778), four times the Q8 attention cost; the ~0.01 spread between Antfly, vLLM and llama.cpp BF16 is untraced; Q8 vs BF16 not yet scored at depth or on prefill
- [ ] Inkling 2 CUDA decode at depth: 35k 27.5 against llama.cpp's 27.1 (vLLM 31.4); 132k 42.7 against 41.7 (vLLM 44.5); about 1 ms a token unattributed at 132k. Memory 18% over llama.cpp at 132k (25,711 against 21,823 MiB; vLLM about 28,500 from its log), part of it the vision tower llama.cpp's text server doesn't load (607 MiB) and the 2,304-row prefill workspace. 510k not re-measured

Tier 2
- [ ] Qwen3: measure against llama.cpp and close
- [ ] Qwen4 NVFP4 on ops: 32 tok/s against 40–44 for the hand-built graph and ids differ; port the 16-byte-load vector kernel and graph capture, then delete the hand-built graph
- [ ] Qwen4 multimodal

Health
- [ ] Two native-CPU unit tests fail on the GB10: "Native tiled paged prefill selects strict F32 or a smaller workspace when required", "Native aligned source F32 linear borrows weights with unchanged blocked output"
- [ ] Stale evidence receipts

### Both backends — whoever is in the code

- [ ] Tier 1 encoders on plans by default: `plan_safe_architectures` is empty; planned BERT on Metal is 2.1x slower warm because each request records and compiles its plan again; GLiNER2.5's extractor dispatch prints no plan stats
- [ ] Gemma 4 off the live whole-model executor on Metal, then decide whether the executor goes
- [ ] Remove paths that reached parity: the dedicated decoders and replay runtimes once their models run planned steps at equal speed; the remaining `cb.kind()` branches in `gpt.zig`
- [ ] The unchecked no-copy BF16 weight buffers on Metal over unaligned mappings (worked around for projector slots only)
- [ ] `lib-scraping-test` and `lib-readers-test` are not in either gate
- [ ] End-to-end `pull transnetv2` plus a chunk request against a running server
- [ ] Qwen 3.5 generators: marked incompatible; no checkpoint on a test host
- [ ] Refresh the "Not done" section below against this list

### Outside this PR

- [ ] #2222 (verify models at pull only, v0.3.x backport): CI
- [x] #2211 and #2212: both merged

## Shot boundaries

- **Model.** TransNet V2 (Souček & Lokoč 2020, MIT) is loaded directly from the pinned ONNX export: `edgetools/transnetv2`, `transnetv2.onnx` at revision `4b2cef0e…`, 31 MB f32. Batch norm is folded into the temporal convolutions at load time.
- **Shared ops, no new kernels.** The forward pass runs on `ComputeBackend`:
  - Each (2+1)D dilated convolution is split in two. The spatial part is `conv2d` with the frames as the batch. The temporal part shifts rows by the dilation, concatenates them, and applies a pointwise `conv2d`.
  - Average pooling is a depthwise `conv2d`. The similarity and classifier heads are `linear` layers.
  - The frame-similarity bands and color histograms are computed on the host.
  - CPU, Metal and CUDA all use this one implementation (`architectures/transnetv2.zig`).
- **Windowing.** `pipelines/shot_boundaries.zig` follows the reference protocol: 100-frame windows with a stride of 50, keeping the middle 50 predictions, with the first and last frames repeated at the edges. It produces a cut timeline from the predictions.
- **Frame sampling.** `native_transnetv2.zig` samples MP4/WebM frames at 48×27 every 40 ms using the existing video sampler. Its `Analysis` decodes only as far as each window-placement question needs.
- **Chunking.** `policy.video_shot_cuts` closes each video window at the first cut at least one `step_ns` after the window start. `window_ns` still caps the length.
  - Combined with `audio_speaker_turns`, a window closes at whichever boundary comes first. Speakers are still stamped only from turns.
  - The model's SHA-256 enters plan identity. The option is off by default, so existing plans keep their IDs.
  - Video read through an unbuffered transport keeps fixed placement, as speaker turns do when the soundtrack can't be analyzed.
- **Server.** The server loads the model once per installed publication, admitted as host weights. A missing model returns `422 ShotModelUnavailable` ("pull transnetv2").
- **API.** `video_shot_cuts` is added to `ChunkPolicy` in `specs/openapi/shared/chunking.yaml`. I regenerated `openapi.yaml`, the Zig modules, the Go, Python and TypeScript SDKs, and the Rust spec copy, and allowed the field in the public index contract. There is also a new `transnetv2` registry alias.
- **CLI.** `antfly-inference shots <video>... --model <transnetv2.onnx|dir> [--backend native|metal|cuda] [--threshold] [--step-ms]` prints the cuts and shots as JSON.
- **Diarize CLI.** Recordings are diarized as a stream, with no whole-file read and no 100 MB cap.
- **Docs.** A shot-boundaries section in `docs/guides/media-pass.mdx` and a design note under Video in `docs/design/audio/speaker-diarization.md`.

## Plan execution

Closes #2106.

- **`PlanCompute`** (`zig/pkg/inference/src/plan/`) wraps any `ComputeBackend`, so an eager forward becomes a graph builder, as in llama.cpp. The wrapper vtable is generated at comptime; each call is one node.
- **Guide cache.** A forward keyed by model and input shape records its call sequence, and later forwards reuse recorded answers of optional operators instead of ending a segment. A wrong answer raises `PlanDiverged` and `Session` reruns.
- **Executor.** Dead-node removal, frees after the last consumer, shared fusion rules, and per-backend rewrite rules over small subgraphs.
- **Frames.**
  - On CUDA a segment is a stream capture launched as a graph (`ops/cuda/plan_frame.zig`). A frame whose recordings agree keeps its executable and is relaunched without making any call.
  - On Metal a segment is one command frame, streamed in command buffers while the host is still encoding so the GPU does not clock down.
  - On WebGPU and WASM a segment is one command batch.
  - Upload nodes run before the frame opens. A segment whose capture fails reruns unframed after three failures.
- **Arenas.** `plan/layout.zig` records a forward's allocations and replays them at planned offsets, for the host `Arena` and for a CUDA device arena (`ops/cuda/plan_arena.zig`). Captured segments then never call `cuMemAlloc`.
- **Cache ops.** `cacheWrite` and attention over a cache are plan entries, with grouped key heads. A decode step is one keyed forward per step width, with the KV length as a dynamic input. The paged KV sits behind the same ops on Metal and CUDA.
- **Backend traits.** Encoders and the GPT step ask `cb.traits()` instead of branching on `cb.kind()`. About 120 backend-context casts that checked only `kind()` now check for the backend itself, since a plan reports the kind of the backend it wraps.
- **Shared path.** Plans run per request on the shared execution path with shared guides. A forward that calls a region the plan cannot represent reruns eagerly.
- **Browser.** Diarization and Parakeet plans in the WASM/WebGPU runtime, with plan statistics exports.
- **Default.** Plans are on for TransNet V2, Nemotron 3, Sortformer and Parakeet. `ANTFLY_INFERENCE_PLAN=0`, or `{ plans: false }` in the browser, runs them eagerly.

Converted so far:

| Model | What runs under a plan |
|---|---|
| TransNet V2 | the whole forward, one plan per window length |
| Nemotron 3, Sortformer | embedding from raw audio (log-mel on the backend) and the step |
| Parakeet | front end, subsampling and encoder; the TDT prediction network as a relaunched step, with a window of frames per joint call; greedy CTC argmax on the device |
| BERT family (resident encoders) | the encoder, through a per-request plan |
| Whisper | decode steps, where no dense decoder schedule drives them (CUDA, WASM) |
| GPT (`gpt.plainKvServes`) | decode steps over a plain or paged KV cache, on native and Metal |

Measured, against native eager:

| Backend | Nemotron 3 | Sortformer | Parakeet | TransNet V2 |
|---|---|---|---|---|
| Metal | 0/6400 decisions differ | 0/3200 | same transcript | ≤ 4e-7 |
| CUDA (GB10) | 0/6400 | 0/3200 | same transcript | 4.2e-7 |
| WebGPU (Chrome) | 100% of frames agree | — | same transcript | — |

- **CUDA graphs.** With the arena, Nemotron 3 runs 20 of 24 segments as graphs and Parakeet 75 of 156, with no declines.
- **Metal frames.** Nemotron 3 embed and step over 800 frames: 103–105 ms eager, 13.5–13.7 ms planned with segment frames.
- **CUDA speed is neutral** for these encoders: 41.7 ms eager, 41.8 ms planned.
- **Memory.** On CPU, 885 MB of Parakeet allocations come from a 26.9 MB arena.

## Decode speed

The planned GPT step on Metal started at 14 tokens per second. Five changes brought it to within about 2% of llama.cpp on SmolLM2-135M and about 4% on Qwen3-0.6B. All new kernels are generated families under `src/tile/families/native/`.

- **Streamed frames.** An Apple GPU clocks down after sub-millisecond idle gaps. A plan frame now commits command buffers while the host encodes the rest.
- **Wide decode attention** (`attention.decode_wide`). The old single-query kernel walked a head's keys in a loop on every thread. The new one gives each thread its own keys. Past 3072 keys it takes chunked variants that join 3072-key chunks with an online softmax, so it has no context limit.
- **Row projections** (`quant_metal.row_gemv`, and `quant_metal.dense_gemv` for float weights). Two output rows per SIMD group for Q4_K, Q6_K, Q4_0 and the Q4_K pair that shares an input.
- **Staged readback.** The readback that ends a step is copied inside the frame, which removes a second command buffer and a wait.
- **Head norm and RoPE as one kernel** (rewrite rule `head-norm-rope`). The per-head RMS norm and rotation of one row run as one dispatch, which takes 56 dispatches out of each Qwen3-0.6B step. Same tokens; 336–338 tokens per second against 334–337 without the rule. A step still encodes about 350 dispatches, and the rest of the gap is spread over them rather than sitting in one kernel.

Greedy decode of 128 tokens, release builds on an idle Apple M4 Max, against `llama-bench -p 0 -n 128` on the same machine:

| Model | Weights | Tokens per second | llama.cpp |
|---|---|---|---|
| SmolLM2-135M | F16 GGUF | 400–416 | 411–423 |
| SmolLM2-135M | BF16 safetensors | 394–410 | — |
| Qwen3-0.6B | Q4_K_M GGUF | 336–338 | 349–356 |
| Qwen3-0.6B | BF16 safetensors | 187–188 | — |
| Gemma 4 E2B | Q4_0 GGUF (live executor) | 138–140 | 113–119 |

Longer decodes from the same prompt, tokens per second over the whole decode:

| Tokens decoded | SmolLM2-135M BF16 | Qwen3-0.6B BF16 | Qwen3-0.6B Q4_K_M |
|---|---|---|---|
| 3000 | 306–307 | 156 | 241–246 |
| 4300 | 267 | 144 | 215–216 |
| 6500 | 223 | 129 | 182 |

Before the chunked variants a cache past 4096 keys fell to the general paged kernel, and SmolLM2-135M did not finish 4300 tokens in six minutes.

- **Routing.** Qwen3 text on Metal was served by the live whole-model executor at 7–8 tokens per second. It now takes planned steps, with the same tokens. `ANTFLY_GPT_PLAIN_KV` is now one switch: unset follows the backend's `planned_decode` trait, `1` forces planned steps, `0` forces the old loop.
- **Gemma 4 on the planned step.** The planned step now pipelines for every model: a step whose forward was still unguided used to turn pipelining off for the whole sequence, and quantized embedding tables could not take a token chosen on the device. E2B, E4B and A4B give the same tokens on the planned step as on their default paths (three prompts each). E4B is faster there (78.9–79.3 against 78.5–78.8 tokens per second); E2B trails (137.6–137.9 against 143.5–144.3) by a one-frame stall at each 16-token KV page boundary, so Gemma 4 keeps its default route. Reserving the next page earlier makes every later step slower on Metal (E2B 129), because the slot attention path does not yet accept reserved, unwritten pages.
- **A4B.** The routed-expert Q4_0 projections on Metal are one templated family instead of four hand-shaped kernels. A Metal A4B request without a memory budget now gets the resident envelope on machines with at least 32 GiB, and the high-memory kernel bundle is marked on that model's runtime, not on the process, so other models loaded in the same server keep their own kernels (E2B gives the same hash and speed before and after A4B loads). Kernel choices for its decode are shape rules: four Q4_0 outputs per SIMD group from 2048 outputs (each output's sum is independent of the row count); shared decode attention below 1024 keys for sixteen-head geometries; the fused Q/K/V head kernel writing K and V straight into the paged cache. Greedy text matches llama.cpp on four prompts. The bundle's trait is named for what it means, every routed expert resident (`gpt.Config.resident_experts`); of its shape properties, only the parallel few-row RMS norm reduce pays on dense models (E2B +2.7%, E4B +1%, same tokens), and Gemma 4 now declares it per model (`MetalPolicy.parallel_row_norms`). M4 Max:

| A4B route | main | This branch | llama.cpp |
|---|---|---|---|
| CLI decode, short prompt | 7.3 | 91.9 | 105.0 |
| CLI decode, ~1.1k keys | — | 82.1 | 97.8 |
| CLI decode, ~3k keys | — | 79.0 | 93.7 |
| Server decode, text | 7.6 | 92.8 | — |

  On CUDA (GB10) A4B decodes at 80.5 from the CLI against llama.cpp's 81.2. Served requests decoded at 64–70: the decode graph replay admitted only output lengths 16, 128 and 512 with 17–32-token prompts (the CLI's defaults), and no output over 512 tokens for any Gemma 4 model. Replay now admits every request up to 4096 tokens in all. Served A4B decode is 73–80 tokens per second at 64–512 output tokens and 62–78 at 513–2048, the same tokens as without replay (llama.cpp 80.1 at 512). Past 512 output tokens E2B goes from 92 to 106 and E4B from 55 to 62. Their replay was already its own route below 512, and long outputs now take it too.

  A4B also runs on the planned step: routing stays on the device (`moeSelectRoutesTensor`, `moeRoutedExperts`), MoE decode no longer forces an evaluation every twelve layers, and the CLI's prepared-runtime pools keep no host KV mirror (which read rows a frame had not run yet). Same tokens as its prepared runtime, 90.3–90.5 against 91.0–91.3 tokens per second. These numbers come from a session where the machine was slower overall (e14a8caeb3 itself measured 96.4–96.9 earlier and 91.4 here, while llama.cpp held at 105.3).
- **Shared kernel descriptions.** `lib/tile/src/row_gemv.zig` and `lib/tile/src/qkv_heads.zig` render the single-row quantized projection and the fused head norm for Metal and CUDA; the Metal output is bit-identical to the kernels they replace. The CUDA dialects are checked against an f64 reference but not dispatched: CUDA's q8_1 integer-dot projections beat the F32 row schedule on all thirteen Gemma 4 shapes measured (3-13%). `lib/tile/src/q4_q8_projection.zig` describes that q8_1 algorithm for Q4_0 weights. It renders the plain column-tile entries, the column partial and warp store, the pair and pair-activation impls, the multi-row impl, and the column, pair, multi-row and Q/K/V phases, byte for byte. The regenerated PTX, fatbin and sm89 cubin match the checked-in ones.

- **Recurrent layers (Qwen 3.5, LightOnOCR-3, Qwen4).** `ComputeBackend.gatedDeltaStep` advances Gated DeltaNet state from one slot into another, so a re-run planned step is idempotent; `lib/tile/src/gated_delta_step.zig` renders the step for Metal and CUDA (grouped or tiled heads, SiLU or sigmoid gate). Qwen 3.5's planned step is now the Metal default: LightOnOCR-3-0.8B decodes 155 tokens per second against the eager decode's 144, same tokens on text and image prompts. Recurrent state types are named for the mechanism (`RecurrentLayerState`, `RecurrentStateCache`).
- **Qwen4 on Metal.** `architectures/qwen4_ops.zig` writes Qwen4's step on backend ops (`antfly-inference-dev qwen4-ops`). Routed experts run as one routed row GEMV per projection over packed Q4_K/Q6_K views of the mapped checkpoint, routes stay on the device, and each step encodes into frames. On a 36 GB M4 Max (the 34 GB checkpoint is not resident) it went from 1.5 to about 40 tokens per second (frames streamed per layer, split-K BF16 projections); the per-kernel trace found a one-thread route selector, one-thread-per-row norms and one-thread-per-output linears. llama.cpp decodes 68; "What is the capital of France?" gives the same answer as llama.cpp.
- **Long context.** Our decode timer holds the prefill's GPU tail, so the marginal rate between 128 and 640 decoded tokens is the fair comparison. Qwen3-0.6B Q4_K_M on an M4 Max: 125 tokens per second at 14.4k against llama.cpp's 122 at 16k, 77 at 28.8k against 84 at 28k. The attention combine now issues its loads ahead of the FMAs (same order).

**CUDA.** The same serial-over-keys shape was in CUDA's decode attention: one block per head walking the keys in a loop, about 1 µs per key per layer. The generated `attention.gqa_decode_wide` family scores one key per warp, in 2048-key chunks joined online. It has a dense F32 variant and a paged variant for the generation cache (block table, polar4 or F16 keys, any stored value format), and is the default for the shapes the serial kernels served; `ANTFLY_CUDA_DISABLE_WIDE_GQA_DECODE=1` restores them.

Qwen3-0.6B (safetensors) greedy decode on a GB10, release build, back to back, tokens per second. The tokens are identical at every length.

| Tokens | Serial kernel | Wide family |
|---|---|---|
| 32 | 102.6–102.9 | 111.9 |
| 128 | 82.2 | 108.8–109.0 |
| 256 | 65.2–65.3 | 106.6–107.2 |
| 512 | 46.3–46.4 | 103.5–103.6 |
| 1024 | 29.4 | 97.2–97.6 |
| 2048 | 16.9 | 86.9 |

Under graph replay the same model goes from 92.0 to 127.5 at 128 tokens and from 49.4 to 120.6 at 512. Gemma 4 E2B is unchanged (113.6–113.9 at 128 tokens, same tokens): its head widths go to their own split routes.

## Multimodal

Chat takes media inline as ordered content parts: a path (quoted or backslash-escaped, as terminals paste them) or data URI inside a message stays where the user put it, each attachment is echoed, and media the model has no encoder for is refused when attached. `/image`, `/audio`, `--image` and `--audio` attach explicitly, and a leading backslash keeps a path as text. The server accepts `input_audio` parts.

Gemma 4 E2B and E4B image and audio prompts and LightOnOCR-3 0.8B and 4B reads give the same text on this branch as on its base, on Metal and CUDA, with unchanged decode speed. On Metal they also got faster:

- **Media prefill.** Image and audio prompts now prefill the shared-KV layers for the last row only, as text prompts already did. E2B and E4B attend causally over media rows (llama.cpp treats them the same way), so the result is exact. E4B media prompts had skipped this route entirely.
- **Vision and audio towers.** BF16 projections take the four-wide load variant (same F32 math). Norm rows are reduced across a SIMD group instead of one row per lane: 48 ms down to about 7 ms per image, 54 down to 2.5 ms per audio clip. Vision attention stages K and V four elements at a time (69 down to 52 ms).
- **Frames read their environment switches once,** not on every dispatch.
- **MPP tensor-op vision projections.** The towers' BF16 projections take the tensor-op tiles LightOnOCR uses (F32 activations and accumulation): E2B 297 to 269 ms, E4B 422 to 395 ms, the same text over 96 tokens (`ANTFLY_METAL_GEMMA4_VISION_MPP=0` turns them off).

Time to first token for a 270-token image on a warm server (the image is sized so both engines make 270 tokens):

| | Before | After | llama.cpp |
|---|---|---|---|
| Metal, Gemma 4 E2B | 485 ms | 269 ms | ~197 ms |
| Metal, Gemma 4 E4B | 630 ms | 395 ms | ~308 ms |
| CUDA (GB10), Gemma 4 E2B | — | 120 ms | 284–356 ms |
| CUDA (GB10), Gemma 4 E4B | — | ~340 ms | ~284 ms |

**Gemma 4 E2B and E4B on CUDA.** Two kernel changes close most of the gap to llama.cpp, both as tile descriptions and both bit-identical to the kernels they replace:

- Single-row Q4_0 × q8_1 projections take one output per workgroup and prefetch the next stride's weight blocks into L2, as llama.cpp's mmvq does (`q4_q8_projection.zig` row entries, Q/K/V included). Lanes, block dot, warp sums and fold order are the column entries', so the same warp count gives the same bits.
- The Q6_K vocabulary head copies each eight-column tile, one contiguous 16-byte-aligned span, into shared memory with 16-byte loads before computing (`q6_q8_head.zig`). The blocks inside are only 2-byte aligned, which held the direct kernel to about 185 GB/s.

Chat prompt, GB10, same tokens with and without (`ANTFLY_INFERENCE_CUDA_Q4_0_Q8_1_ROW=0`, `ANTFLY_INFERENCE_CUDA_Q6_K_LM_HEAD_STAGED=0`):

| Model | Before | After | llama.cpp |
|---|---|---|---|
| Gemma 4 E2B | 106.6–107.4 tok/s | 116.7–117.6 | 125.3–126.0 |
| Gemma 4 E4B | 61.7–62.0 | 69.7–70.5 | 69.8–70.1 |

The norm that feeds each projection now writes the q8_1 activations itself (`lib/tile/src/rms_q8_1.zig`, weighted RMS norm with a q8_1 epilogue and its reduction order declared; it renders the CUDA text the family embedded, byte for byte). It is on by default: at 256 tokens E2B goes from 116.9 to 126.6 and E4B from 69.7 to 70.0, same tokens (`ANTFLY_INFERENCE_CUDA_RMS_Q8_1_MIRROR=0` turns it off).

E2B launches about 827 kernels a decode token (242 norms, 197 projections, about 300 small elementwise and quantize kernels); the remaining 7% is that count, not projection bandwidth.

## Merged branches

- **#2115.** Qwen4 vocabulary-head LoRA training and native CUDA adapter merging for Qwen4 and Inkling 2 Mini, without Python or PyTorch. Inkling 2 Mini trains the head alone or the head and all 96 attention projections.
- **#2107.** GLiDE-27B fine-tuning accepts image rows, and `"target": "vision"` trains LoRA adapters in the vision encoder through the frozen decoder.
- **#2160.** One graph execution path for inference and fine-tuning, and native multi-GPU CUDA training.
- **#2211.** CUDA inference and fine-tuning for Perplexity Decider v1.2.
- **#2212.** Q8_0 and Q4_K quantization-aware LoRA training. Merging it here needed two fixes: the public finetune root now exports `gliner2_qat` and `moe_qat`, and the GLiNER2 integration test is imported by one module root.

Their descriptions and results are on those PRs.

## Diarization qualification

CAM++ (last build before removal, CPU) against Nemotron 3 (CUDA), harness in `zig/pkg/inference/scripts/diarization`, recorded in `docs/design/audio/speaker-diarization.md`:

| Corpus | CAM++ DER | Nemotron 3 DER | Nemotron 3 missed |
|---|---|---|---|
| VoxConverse test (232 files) | 17.6% | 7.2% | 1.4% |
| AMI SDM test (16 meetings) | 83.8% | 13.1% | 10.6% |
| AISHELL-4 test (20 Mandarin meetings) | 50.1% | 7.6% | 1.5% |

Both at a 0.25 s collar. Nemotron 3 passes the design's gate.

## Routed experts, kernel descriptions and batching

- **One routed-experts op.** `moeSelectRoutesTensor` and `moeRoutedExperts` serve packed Q4_0, Q4_K and Q6_K experts on Metal and CUDA:
  - route selection (softmax or biased sigmoid) and the route reduction are `lib/tile` descriptions;
  - gate, up and down run through `row_gemv`'s routed form below 16 tokens and through grouped matrix tiles above.

  A4B's tuned schedules stay in front where their contract applies (`ANTFLY_INFERENCE_MOE_TUNED_SCHEDULES=0` forces the generic path). On Metal the generic path gives A4B's tokens and text, with a 3000-token prefill of 6.8 s against the schedule's 6.0 s and decode at 92.1 against 92.4 tokens per second. On CUDA its tokens differ from the schedule's, so CUDA keeps the schedule.
- **Block-scaled experts.** Inkling 2's NVFP4 and MXFP8 experts with capped SwiGLU are a variant of the same request (`block_scaled`). Inkling 2's sessions still call those stages directly.
- **New `lib/tile` descriptions:**
  - route selection and reduction;
  - quantized matrix tiles (Metal simdgroup and CUDA WMMA, dense and grouped);
  - prefill attention (row-owned for head widths 64–128, split head dimension for 256 and 512);
  - K-quant q8_1 GEMV;
  - q8_1 quantization. The hand-written quantize impl and `q8_1_zero_sum_store.cuh` are gone; the CUDA images were regenerated and the evidence is strict-equal.
- **CUDA prefill attention.** Models without a qualified prefill route ran the one-query decode kernel over every prompt row. They now take the MMA tiles. Qwen3 0.6B on a 3600-token prompt goes from 32.6 s to 5.1 s with the same ids, and its continuation matches llama.cpp's.
- **CUDA prompt-sized Q4_K pairs.** A prompt-sized gate/up pair ran the fused per-value pair kernel, which was 4.3 s of that 5.1 s. It now runs as two `quant_matmul` projections: 1.6 s with the same ids (llama.cpp takes 0.2 s; attention at about 0.6 s and the FFN at about 0.4 s are the largest remaining stages). `quant_matmul` also gains plane entries that dequantize a K-quant matrix to F16 for a cuBLASLt GEMM (`ANTFLY_INFERENCE_CUDA_KQUANT_PLANE_MIN_ROWS`; see the next item).
- **CUDA prefill tiles and plane GEMM.** A per-kernel profile showed prompt-sized Q4_K projections still ran encoder-shaped tensor-core tiles at 2 ms a call, and the paged F16 prefill kernel used 16-row tiles at about 10 ms a layer. Projections of 256 rows or more now dequantize to a transient F16 plane for a cuBLASLt GEMM by default (`ANTFLY_INFERENCE_CUDA_KQUANT_PLANE_MIN_ROWS=0` turns it off). `lib/tile` describes causal paged tiles of 128 query-head rows by 64 keys whose group heads share the staged keys and values (`ANTFLY_INFERENCE_CUDA_PAGED_CAUSAL_TILES=0` restores the old kernel); a layer takes about 0.5 ms. The 3600-token Qwen3 0.6B prompt prefills in 0.62 s with the same ids (0.98 s without the plane, 1.09 s without the tiles; llama.cpp 0.2 s). E2B, E4B and A4B outputs are unchanged. At head dimension 256 the new entry matches the existing 64-row image but is slower (1.28 against 1.05 ms), so that image keeps the shape.

- **CUDA one-row Q4_K projections.** With a stream synchronize after every launch, 7 of the 12 ms a Qwen3-0.6B Q4_K_M token took on a GB10 sat in 70 one-row projections that used the encoders' tensor-core kernel, which unpacks the whole matrix for one row. One row now stays on the per-row tile kernels unless `ANTFLY_CUDA_QMATMUL_VARIANT` names a variant: 84 to 172 tokens per second on a short prompt and 69 to 116 after a 3600-token prompt, same ids (llama.cpp: 350). The same profile then put the gate/up pair tile kernel first (59 µs a call against 10 for the q8_1 row GEMV), so a one-row Q4_K pair whose input carries the norm's q8_1 copy runs as two row GEMVs (`ANTFLY_INFERENCE_CUDA_KQUANT_PAIR_Q8_1=0` keeps the pair kernel): 205 against 173 tokens per second, and 127 against 114 after the 3600-token prompt with the same ids. On the short prompt the greedy text changes at token 63 of 200; llama.cpp's own CUDA and CPU builds part from each other by token 12 on that prompt, so it does not settle which is right.

- **A4B long prefill on Metal.** The long-prefill lane now also runs when `--mode` is unset. On a quiet M4 Max a 3000-token prompt prefills in 4.3 s against 5.3 s and a 2460-token prose prompt in 3.6 s against 4.3 s, with the same ids and decode at 84 against 80 tokens per second (llama.cpp prefill: 2.3 s). The lane's fused split-head KV write is off by default (`ANTFLY_METAL_PREFILL_SPLIT_HEADS_PAGES=1` restores it): on prompts of three or more 896-row chunks it gave a different continuation from the separate head transforms, which match llama.cpp, and it measured no faster. The cause is not found.

- **Qwen4 multi-row prefill.** `qwen4-ops` prefills several rows a step (`--prefill-chunk`, default 64), with the per-layer embedding and Gated DeltaNet state advancing row by row inside the chunk. On a GB10 a 1025-token prompt goes from 14.1 to 50.5 tokens per second with the same ids. Loading takes about 128 s, 71 s reading the file and 53 s first touch of the mapped pages; the upload is under 2 s.

- **Inkling 2 planned step and load.** `inkling2-ops --plan` runs the ops step through a plan with the same ids as the eager step on Metal and CUDA. Plans gained what it needed: nested plain structs hash field by field (so a position inside a query struct takes a dynamic slot), a write that answers `bool` defers like a `void` write and diverges the forward if the backend later declines it, and `elementView` defers. The rolling conv history and KV page-id tensors are adopted by role. Replay is still partial (3 of 52 forwards guided on CUDA, 29 of 58 on Metal on short prompts); `ANTFLY_INFERENCE_PLAN_STATS=1` logs the first diverging op of each forward. Its weight load now reads the mapped checkpoint with sequential readahead: 1263 s to 109 s for 18 GB on a GB10.
- **Server.** On Metal, a second request with a different prompt failed with `KvCapacityTooSmall`. This is fixed: a run-ahead row may land in a reserved page, and the cached plain-KV step is now keyed by request.
- **Server decode on Metal.** The server picked Metal's live whole-model executor for every model it supports, while the CLI keeps it for the families it is tuned for. Both now share `metal_executor.liveExecutorServes`. A lone server request also claims the scheduler's decode turn for each planned step. On Qwen3-0.6B, four sequential 64-token requests go from 16.8 s to 1.32 s and four concurrent ones from 19.3 s to 1.30 s, with the same text.
- **Batching (Metal, on by default; `ANTFLY_INFERENCE_PLANNED_BATCH=0` turns it off).** Cooperative requests share one session-owned `MetalCompute`, up to four a step, and give the same text. The batched step was slow because 2–4-row K-quant projections fell to the multi-row matrix kernels (108 µs a call against 8.6 µs for the row GEMV). `lib/tile`'s Metal row GEMV entries now take the input row from the grid's y, so up to 8 rows are one launch with the same bits per row (`ANTFLY_METAL_DISABLE_ROW_GEMV_BATCH=1` restores the old routing); the vocabulary head runs as single-row launches. Qwen3-0.6B, M4 Max, 64 tokens a request, same output hash in every mode: four concurrent requests 0.95–0.98 s against 1.30–1.32 s turn-taking (2.82–2.89 s before), eight 1.92–1.94 s against 2.60–2.63 s (5.64–5.71 s before), one 0.33 s against 0.34 s.
- **Metal prefill.** A scheduled prefill-only step is one command frame (`ANTFLY_METAL_PREFILL_FRAME=0` turns it off). Qwen3-0.6B's 3000-token prefill goes from 1414 to about 850 ms of frame GPU time with the same ids: the dense Q6_K high-row kernel stages half tiles (581 to 110 ms) and prefill's row RMS norm takes the SIMD-group reduction (461 to 41 µs a call). llama.cpp takes 416 ms; attention and the Q4_K matrix kernel are what remains. Staging K/V once per threadgroup, as llama.cpp's flash attention does, measured about 48% slower in this kernel and was not taken. The grouped expert product kernel is dispatched indirectly over the tiles the layout kernel actually filled (Qwen4: 179 of 320 in a 512-row chunk; prefill +1–5%, same ids on Qwen4 and A4B).
- **Narrow grouped tile (Metal).** The grouped Q4_K product kernel has a 32-row tile the host picks from the route and expert counts (`ANTFLY_METAL_DISABLE_ROUTE_GROUP_NARROW_TILE=1` turns it off): Qwen4 prefill 419 to 455 tokens per second over four alternating pairs, same ids on Qwen4 and A4B.
- **More sources in `lib/tile`.** The Metal row RMS to BF16 and Q4_0 tiled F16 projection kernels (generated text unchanged), and the CUDA routed block-scaled dot behind the NVFP4 and MXFP8 projections (zero changed instructions, same Qwen4 and Inkling 2 ids).
- **Six more Metal sources in `lib/tile`.** The 72-wide F32 attention, the BF16 patch transformer, the gated delta recurrence, the grouped Q4_0 projection, the dense BF16 projection and the sequence training kernels (`sdpa_f32_hd72.zig`, `patch_transformer_bf16.zig`, `gated_delta_recurrence.zig`, `grouped_q4_0_projection.zig`, `dense_bf16_projection.zig`, `sequence_training.zig`) are now descriptions there. The generated Metal text is byte-identical, and both suites ran on this head: Metal 10,520 selected, 9,517 passed, 1,003 skipped; CUDA 10,497 selected, 9,124 passed, 1,371 skipped, the same 2 native-CPU failures.
- **More CUDA sources in `lib/tile`.** The routed block-scaled route selection, row quantizers, route reduction and activation entries, and the softcapped sparse cross-entropy kernels (`block_scaled.zig`, `cross_entropy.zig`). Zero changed instructions on sm_80; Qwen4 and Inkling 2 ids unchanged.
- **Batching follow-ups measured and not kept (Metal, Q4_K_M GGUF).** Step GPU time grows almost in proportion to rows (6.6 ms for four, 12.1 ms for eight). A limit of eight requests a step is 8–9% slower at 8 and 16 requests; reading back only argmax ids is no faster than reading logits; decode attention is 14% of step GPU time, so one launch across sequences was not built. `ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY=1` prints each planned step's wall time, GPU-busy time, rows and gap.
- **Agent guidance.** `zig/pkg/inference/AGENTS.md` states that models run on the `ComputeBackend` ops path, lists the tier 1 and tier 2 models, and sets the speed bar: `main` and the fastest of llama.cpp, whisper.cpp, vLLM and PyTorch.
- **Metal prefill against llama.cpp (M4 Max).** A lone prefill projects only its last row through the output head (`ANTFLY_METAL_PREFILL_LAST_ROW_HEAD=0` restores all rows), multi-row slot attention joins the active frame, and three `lib/tile` kernels keep their accumulation order while running wider: SIMD-group prefill attention with constant strides and batched tile loads, the ordered row RMS staged across a SIMD group (also for A4B's packed form at any row count), and the F16 projection pack at four values per thread. Token ids are unchanged on every prompt.
  - Gemma 4 E2B and E4B, warm servers, time to first token against `llama-server`: E2B 18.9/38.9/109.4/384.5 ms against 19.5/42.8/126.6/436.2 at 15/191/805/2,995 prompt tokens; E4B 37.5/102.8/364.8/1,285 against 37.3/123.1/411.6/1,467. Decode: E2B 135 against 128 tokens per second, E4B 79.4 against 79.9.
  - Gemma 4 A4B, 2,990 tokens: 4.3 s to 3.7 s (llama.cpp 2.3 s). Still behind. The scalar Q4_0 K/V pair kernel is 808 ms of 3,353 ms of GPU time; putting it on the SIMD-group matmul gives 2.75 s but rounds activations to F16 and changes the ids, so it is not adopted.
  - Qwen3-0.6B, 3,616 tokens: about 1,130 ms to 628 ms (llama.cpp 534 ms measured on the same host).
- **Whisper Small on Metal against whisper.cpp v1.9.6 (M4 Max, warm servers, greedy, same transcripts and segment times).** A 2.5 s clip takes 129 ms against 142–146 (was 362–367); a 71.5 s three-window fixture takes 401–418 ms against 343–384 (was 1,065–1,082), so multi-window audio is still about 1.17x behind. The encoder and decoder projections, the token head and the unfolded convolutions are published once as charged model slots (791 MB for Small) instead of being prepared per audio window; one-row layer norms take the threaded reduction; cross K/V runs the MPS matrix product; schedule norm slots use host-visible storage; and a warm single-directory checkpoint's manifest and sessions are reused when the cold load recorded that layout. Each has a kill switch. What remains is the per-window decoder schedule and the decode step (3.3 against 2.38 ms).
- **EmbeddingGemma 2 on Metal against PyTorch MPS** needed no change: text 46–47 against 52 ms, 64x96 image 170 against 179, 768x1024 image 188–190 against 182, audio 12 s 63 against 67 and 30 s 135 against 144, with cosine 0.9999997 or better.
- **CUDA planned batching, three or more requests.** The `InvalidBatchDecodeState` failure was an admission cohort capped at two owners; a planned step now sizes it by its rows and keeps prefill chunks out of decode steps. A planned CUDA step runs its rows one at a time, because wide rows take a different K-quant kernel and change greedy tokens. That is token-identical to the default at 1–16 requests but 30–45% slower, so it stays opt-in (`ANTFLY_INFERENCE_PLANNED_BATCH_CUDA=1`).
- **Whisper decode step (Metal).** The decoder's exactly representable projections are published as F16 (a weight goes to F16 only if every value round-trips), decoder frames use the parallel row kernels and are streamed to the device every two layers. Whisper Small's decode step is 2.17 ms against whisper.cpp's 2.38; with the shared `lib/tile` decode attention as well, the three-window fixture measured 347–350 ms against 337–339 and the short clip 113–115 against 140–142. That shared attention schedule is opt-in (`ANTFLY_WHISPER_METAL_SHARED_DECODE_ATTENTION=1`), costing about 13 ms on the long fixture: 77 of 81 audio fixtures, every speech file among them, are byte-identical in all modes, but with it on, three one-second tone files give a different hallucinated transcript. Callers ask for the shared schedule through the attention binding; Florence-2 and T5 keep the split kernels.
- **A4B prefill K/V pair (Metal).** The Q4_0 K/V pair was a scalar one-row kernel, 808 ms of a 2,990-token prefill. `lib/tile`'s `q4_0_f32_ordered_pair_4x32` keeps F32 activations and replays the scalar kernel's two fused chains per block in order, four rows a thread (`ANTFLY_METAL_DISABLE_Q4_ORDERED_PAIR=1` restores the scalar kernel). It is byte-identical in a harness and a unit test, all three A4B id hashes are unchanged, and prefill GPU time goes from about 3,285 to about 2,530 ms. Warm server against `llama-server` on an M4 Max, time to first token: 98 against 67 ms at 19 tokens, 281 against 215 at 195, 811 against 873 at 809 and 3,151 against 2,594 at 2,999; decode 102.5 against 98–106 tokens per second. About 620–720 ms of the long served prefill is wall time with the GPU idle. The encoder timing trace no longer scales a frame by stale samples (the earlier 570 ms of "unattributed" GPU time was that), and `ANTFLY_METAL_TRACE_ENCODER_TIMING_GAPS=1` reports the gap before each kernel.
- **A4B served prefill (Metal).** A served prefill ran a frame per layer per chunk, and each frame's activation scratch was freed and reallocated, so the kernel wired fresh pages before the device could start (about 620–720 ms idle on a 3,000-token prompt). Each single-sequence chunk now runs the whole stack as one frame, committed layer by layer; a runtime with resident experts keeps up to 512 MiB of released scratch between frames; and a timer renews the resident model's residency request for 180 s after the last command buffer. Each is a name in `ANTFLY_A4B_SCHEDULE_OFF` (`prefill_stack_frame`, `prefill_stream_layers`, `frame_scratch_retain`, `residency_keep_alive`). Warm server against `llama-server`, time to first token, ids unchanged: 57.7 against 67.2 ms at 19 tokens, 101 against 122 at 57, 223 against 215 at 195, 673 against 684 at 809, 2,623 against 2,517–2,677 at 2,999, and 96 against 115–121 ms for a request 3 s after the last; decode 96–98 against 93–95.5 tokens per second. The Zig-side `ANTFLY_A4B_SCHEDULE_OFF` switches shared one cached answer and are fixed.
- **A4B load on 36 GiB Macs.** The branch made the 16 GiB resident envelope the Metal default at 32 GiB and above, which needs about 70% of a 36 GiB machine free, so a load could be refused where `main` (2 GiB streamed) loads. A request that names neither a budget nor a placement now takes the resident envelope only if live admission would, and otherwise loads streamed with a warning (no override; the former `ANTFLY_A4B_METAL_RESIDENT_LIVE_FALLBACK` switch is deleted). The choice is made once per process.
- **LightOnOCR-3 on Metal against `main`.** A main-versus-head sweep found the 0.8B warm read 10–11% slower on the branch (and 4B about 5%): the planned decode step these requests now take rebuilt Qwen 3.5's offset head-norm weight on the host every token, forcing 12 synchronous uploads behind the frame in flight, and ran 72 recurrent-state copies per request as their own command buffers. A host norm weight without a model identity now keeps one device copy by value (`ANTFLY_METAL_DISABLE_HOST_NORM_WEIGHT_DEVICE_CACHE=1`), and the state copies run in one frame each way (`ANTFLY_GPT_PLAIN_RECURRENT_COPY_FRAME=0`). Release on an M4 Max, same output: 0.8B 295 against 302 ms on `main` (365 against 372 at 1440 px), 4B 1,142 against 1,144 (1,421 against 1,421).
- **Gemma 4 prefill on CUDA against llama.cpp (GB10, warm servers, GPU idle, same ids).** A one-KV-head prefill takes the wide flash kernel past 512 keys (`ANTFLY_INFERENCE_CUDA_SINGLE_KV_FLASH_MIN_KEYS=8192` restores the MMA tiles), and A4B's routed expert tiles serve packets from 64 rows instead of only full 256-row ones (`ANTFLY_INFERENCE_CUDA_ROUTED_TILE_MIN_ROWS=256`). Time to first token: E2B 19.3 against 22.4 ms at 31 tokens, 49.5 against 60.1 at 801, 205 against 179 at 3,481 (was 442); E4B 44.2 against 44.7, 131.5 against 142.6, 530 against 472; A4B 120 against 101 at 35 tokens, 152 against 157 at 202, 635 against 385 at 805 and 2,697 against 1,202 at 3,485. A4B's long prefill is routed expert tiles (about 1.0 s), two-stage attention over the quantized KV (0.8 s) and dense products with a per-packet dequantization (0.65 s). Decode is ahead or level for all three.
- **CUDA plan frame.** `keepLog` returned a null graph executable wrapped as present, so the first recording of a frame was launched with a null handle, failed with `CUDA_ERROR_INVALID_VALUE`, logged, and reran without a frame. It returns no executable now.
- **A4B image prompt on CUDA.** On one image prompt the branch's greedy tokens 1–4 differ from `main` and from llama.cpp (the rest of the 64 tokens is the same text); the vendor-GEMM vision attention and the dense Q4_0 vendor-GEMM prefill each cause it, and the second is also what halves A4B text prefill. Defaults are unchanged.
- **Request-path work done once per media request.** A media request validated its base64 payload four times, parsed the JSON body three times and loaded the model's listing manifest six times. The data URI is now validated once and carried as a validated value (`data_uri.Validated`, `downloadValidatedDataUriAlloc`, `readers.audioSource`), the base64 scan is vectorised, and listing manifests are cached per publication generation (16 entries, `ANTFLY_INFERENCE_DISABLE_LISTING_MANIFEST_CACHE=1`). Warm server on Metal: an EmbeddingGemma 2 image embedding 219.9 → 184.3 ms, a Gemma 4 E2B image generation 327.7 → 293.5 ms, Whisper Small 106.7 ms against whisper.cpp's 143.3 on the short clip and 343.0 against 377.3 on the long one. Eighteen malformed and oversize requests return the same status and body as before.
- **Gemma 4 image and audio on Metal against llama.cpp (M4 Max, warm servers, one release build).** Time to first token: E2B text 21.1 against 47.1 ms, E2B image (287 tokens) 226.8 against 298.6, E2B audio 44.5 against 86.0, A4B text 70.4 against 85.2, A4B image (291 tokens) 682.1 against 776.4, down from about 1,460. Greedy ids are unchanged on all five prompts. Four changes, each with an off switch: the model-owned projector binds the tower's BF16 matrices under one source identity each so the provider keeps their prepared slots between requests (each image request copied about 1.2 GB and prepared 190 slots; `ANTFLY_INFERENCE_METAL_PROJECTOR_PROVIDER_SLOTS=0`); the 1152- and 4304-wide projections take the tensor-operation tile (`ANTFLY_METAL_DISABLE_MPP_H1152_VISION_SHAPES=1`); a new shared tile `attention.sdpa_f32_tensor` serves head dimension 72 (`ANTFLY_METAL_DISABLE_SDPA_TENSOR=1`); and the patch embedding is one dense product (`ANTFLY_GEMMA4_PATCH_EMBED_CONV=1`). The kept slots snapshot their weights to the device (a no-copy buffer over the unaligned mapping left neighbouring pages unreadable in a test and aliased a mapping the model closes first) and are charged to the model's load lease, which grows by the projector's size. The release figures predate the snapshot commit; warm Debug GPU time is the same with it.
- **Diarization and Parakeet on Metal.** Served Nemotron 3 requests of 60 s and longer were refused: admission read the step's row count as a batch and sized a rows-by-rows workspace. The served diarizer now runs the model's planned `embed` and `stepLogits`, takes the F32 query-tile attention past 256 rows (`ANTFLY_DIARIZATION_TILE_ATTENTION=0`), steps 1,024 spectrogram frames at a time (`ANTFLY_SPEAKER_WIDE_STEPS=0`) and splits long log-mel ranges over up to four threads (`ANTFLY_LOG_MEL_THREADS=1`): 79.7 → 17.2 ms at 10 s, 94.8 ms at 60 s and 287.6 ms at 180 s, against PyTorch MPS at 10.4, 65.0 and 191.2. Parakeet's host TDT window starts at one row and doubles over blanks (`ANTFLY_PARAKEET_TDT_ADAPTIVE_WINDOW=0`): 117.8 → 91.4, 541.2 → 454.2 and 1,548.8 → 1,301.3 ms, against PyTorch MPS at 69.3, 323.3 and 1,110.2. Output hashes are the same with every switch on or off. Both are still behind the reference; that work continues.
- **A4B prefill chunk size on CUDA.** Prefill admission halves a chunk until its scratch estimate fits the runtime's reserve; the resident-expert request carried the 64 MiB default against 433 MiB for 2,048 rows, so every served A4B prompt above 256 tokens ran as 256-row chunks. The device-sized request now grows the reserve to 512 MiB when the device has room beside the KV cache (`ANTFLY_INFERENCE_CUDA_A4B_PREFILL_SCRATCH_MB=0`). Warm server, same ids: 805 tokens 635 → 378 ms against llama.cpp's 383; 3,485 tokens 2,693 → 1,990 against 1,198. A4B at 35 and 3,485 tokens and E2B/E4B at 3,481 are still behind; that work continues.
- **Parakeet on Metal ahead of PyTorch MPS (M4 Max, warm server, identical transcripts).** 10 s 64.0 ms against 68.9, 60 s 243.5 against 334.1, 180 s 580.0 against 1,140.4 (before: 91.4, 454.2, 1,301.3). The next window's encoder forward runs while the current one decodes on the host (`ANTFLY_PARAKEET_ENCODE_AHEAD=0`); the relative-position probabilities are a single-tensor entry the plan can defer, where they broke the frame 24 times per forward (`ANTFLY_RELATIVE_SCORE_PROBABILITIES=0`); the subsampling ReLU runs on a 2-D view instead of reading back (`ANTFLY_PARAKEET_FLAT_RELU=0`); the 1x1 subsampling convolutions are linears over channel-last rows (`ANTFLY_PARAKEET_POINTWISE_LINEAR=0`); and a plan recorded for a new window length keeps its segments through residency checks (`ANTFLY_PARAKEET_DEFERRED_RESIDENCY=0`), which took a fresh-length 10 s clip from 146.5 to 64.5 ms. The 10 s margin is about 7% and moves with host load.
- **GLiNER2.5 and the Nemotron 3 diarizer on Metal against PyTorch MPS (M4 Max, warm server, identical served outputs).** GLiNER2.5 sentence 6.4 ms against 9.1–9.7, paragraph 9.4 against 12.4–13.0, passage 41.6 against 51.4–52.0 (before: 11.1, 14.7, 48.4). Diarizer 60 s 62.6 against 66.4, 180 s 182 against 195 (before: 90.0, 272.5). The 10 s diarizer row is ahead only once the device has reached its fast state (9.8 against 10.4 after 20 warm-ups; 9.9–13.2 against 10.1 after 3): a freshly loaded model runs the same frame at 11.4 ms for about seven requests. What changed: F32 tensor-operation tiles on Metal (linear 16x64, row attention, dense conv1d, product tile, GELU and residual epilogues; `ANTFLY_METAL_DISABLE_F32_ENCODER_MPP`, `…_SDPA_F32_TENSOR_ROWS`, `…_DENSE_CONV1D`, `…_F32_PRODUCT_TILE`, `…_F32_AFFINE_EPILOGUES`), GLiNER boundary frames streamed in segments with staged downloads and a recycled product workspace, a tabled power-of-two log-mel transform with up to 8 workers, a ≥64 KiB pure-base64 media string lifted past the JSON scanner (`ANTFLY_DISABLE_REQUEST_STRING_LIFT=1`; every other body takes the whole-body parse), disk speaker checkpoints at most every 250 ms (`ANTFLY_SPEAKER_CHECKPOINT_INTERVAL_MS=0`), and unwaited small uploads as a per-runtime opt-in that only the diarizer takes, with a failed copy surfacing at the next wait, read or command buffer. Outputs of 20 cases across Gemma 4, Qwen3, SmolLM2, Whisper, EmbeddingGemma 2, MiniLM, LightOnOCR-3, Parakeet, GLiNER and the diarizer are identical with every new switch on and off.
- **A4B prefill on CUDA requalified against llama.cpp and ahead at every length (GB10, warm servers).** Flash attention for chunks of 512 rows and BF16 dense mirrors are A4B defaults where the device has room; new Q4_0 K16 register tiles (`dense_bf16_projection`, standalone image, `ANTFLY_INFERENCE_CUDA_Q4_0_K16_TILES=0`) keep the staged kernel's sums at 256 rows and below; expert block projections run the plane arithmetic on the packed banks the row kernels already read. Time to first token: 35 tokens 87.3 ms against 95.0, 202 tokens 108.3 against 160.9, 805 tokens 244.2 against 395.6, 3,485 tokens 1,005 against 1,215. Ids change on the 797- and 3,477-token baselines (`c64ceeef9343`, `88657f42bdf6`) and are unchanged on short, 194-token and image prompts; on 13 prompts from 28 to 3,477 tokens old and new match llama.cpp on the same count and every flip is a near tie (largest logit margin 0.47). The main CUDA image was rebuilt and the four Q4 evidence receipts re-bound. That layout held the expert planes as a second 12 GB weight form; see the single-copy default below. E2B and E4B at 3,481 tokens (202 against 178 ms, 507 against 470) and E4B at 31 (45 against 43) are still behind.
- **Weight stores.** `WeightStore.prefetch` defaulted to undefined memory and every weight lookup takes its lock; a store that never installed a queue read stack bytes as the lock word and could park forever (the Metal unit binary hung at one test once enough tests ran before it). The default is an uninstalled queue with initialised locks.
- **A4B on CUDA holds one copy of the experts by default.** llama.cpp's server uses 14,673 MiB of device memory for A4B on the GB10; the plane layout used 31,230. Expert block projections on the packed banks plus the BF16 dense mirrors are now the default (18,983 MiB), with the planes opt-in (`ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES=both`). The block kernels read GGUF blocks as aligned words in bursts and take a one-tile form under 768 rows; they are bit-identical to the planes and A4B ids are unchanged. Time to first token against llama.cpp: 35 tokens 84.8 against 95.5 ms, 202 tokens 122.2 against 156.4, 805 tokens 222.9 against 387.7, 3,485 tokens 949 against 1,218. The main image changed; the two fatbin receipts were re-bound.
- **EmbeddingGemma 2, Whisper Small and LightOnOCR-3 on Metal against their references (M4 Max, warm server, outputs match).** EmbeddingGemma 2 text is ahead of PyTorch MPS on all nine rows (16 tokens: 7.9 / 10.4 / 25.4 ms at batch 1 / 8 / 32 against 9.6 / 12.9 / 29.4; 128 tokens: 11.3 / 51.2 / 205.6 against 14.6 / 57.7 / 223.3; 512 tokens: 30.8 / 222.9 / 906.1 against 42.8 / 309.5 / 1,313) and on both image rows (170.4 and 178.1 against 180.9 and 187.4): a request's texts ran four to a forward and now run up to 32 (`ANTFLY_EMBEDDINGGEMMA2_TEXT_COHORT`; an embedding moves by at most 2.24e-7 in a 32-text cohort, bounded by a test), and frames reach the device while the host encodes. Whisper Small: 5 s 101.7 ms against PyTorch MPS 108.9 and whisper.cpp 108.2; 30 s 266.8 against 283.6 and 298.8 — the encoder frame streams per layer, decoder setup overlaps it, pipelined decode is the default with each step handed to the device behind the running one, and log-mel transforms only frames that hold samples. LightOnOCR-3 is ahead on six of eight rows (0.8B invoice first token 134 against 155, full 262 against 335; 4B invoice 504 against 534, full 1,088 against 1,180; page full generation 4.4 s against 5.4 s and 17.5 s against 19.1 s) and behind on the two full-page first-token rows (0.8B 797 against 759, 4B 3,060 against 2,942). A Metal frame whose wait was deferred is now awaited by operation quiesce and backend teardown (teardown released caches under a running command buffer).
- **LightOnOCR-3 full-page first token on Metal (M4 Max, warm server, median of 10, identical text).** Both page rows are now ahead of PyTorch MPS: 0.8B 714 ms against 753, 4B 2,787 against 2,936; the other six rows stay ahead by 9–21% (0.8B invoice 117 against 143 first token and 258 against 327 full, page full 4,235 against 5,308; 4B invoice 487 against 535 and 1,043 against 1,187, page full 16,876 against 19,104). A full page is 2,094 prompt rows and several fast prefill paths stopped at 2,048: the tensor-op projections and the recurrent core's gate, norm and recurrence schedules now run to 4,096 rows (`ANTFLY_METAL_DISABLE_LIGHTONOCR3_LONG_PREFILL_PROJECTIONS`, `…_LONG_PREFILL_CORE_NORM`, `…_LONG_PREFILL_RECURRENCE`; recurrent core per layer 3.17 to 1.87 ms on 0.8B, 6.15 to 3.26 ms on 4B), with a two-group 32x64 tile, a token-table residency set, device patch embedding, the last vision frame carrying the final norm and merge, a banded resize, and Metal KV host mirrors mapped on demand instead of cleared per request. Text is identical with every switch on and off over 23 images and 14 long pages (up to 3,671 prompt rows) on both models. The throughput profile failed every page (a prefill frame opened ahead of a step that must own its frame) and exceeded the queue's 32 residency sets on 4B; both are fixed, but that profile's text differs from the default on 8 of 44 pages and is not qualified.
Checks at `5d7a12d0be` (Gemma 4 channel projection fix): Metal 10,860 selected / 9,837 passed / 1,023 skipped, EmbeddingGemma 2 exit 0; CUDA 10,836 / 9,398 / 1,436 plus the 2 known native-CPU failures; static checks rc 0.
Checks at `bbdb436b0a` (GB10 attention at depth): Metal 10,860 selected / 9,837 passed / 1,023 skipped, EmbeddingGemma 2 exit 0; CUDA 10,836 / 9,398 / 1,436 plus the 2 known native-CPU failures; static checks rc 0.
Checks at `1b7b6c23ed` (Inkling 2 KL tooling and docs): Metal 10,854 selected / 9,834 passed / 1,020 skipped, EmbeddingGemma 2 exit 0; CUDA 10,830 / 9,392 / 1,436 plus the 2 known native-CPU failures; static checks rc 0.
- **Checks at `606b6e09bc`** (Inkling 2 decode and memory: Q8 attention blocks, shared decode attention): static checks rc 0. Metal: 10,854 selected, 9,834 passed, 1,020 skipped. CUDA: 10,830 selected, 9,392 passed, 1,436 skipped, the same 2 native-CPU failures.
- **Checks at `920974eb32`** (Decider and DiffusionGemma at depth): static checks rc 0. Metal: 10,852 selected, 9,832 passed, 1,020 skipped. CUDA: 10,828 selected, 9,390 passed, 1,436 skipped, the same 2 native-CPU failures.
- **Checks at `7b0d7552f8`** (Gemma 4 on CUDA at maximum context): static checks rc 0. Metal: 10,845 selected, 9,830 passed, 1,015 skipped. CUDA: 10,821 selected, 9,387 passed, 1,432 skipped, the same 2 native-CPU failures.
- **Checks at `56c68cb4bc`** (`min_silence_ms`): static checks rc 0. Metal: 10,837 selected, 9,825 passed, 1,012 skipped; `test-media` timed out once in the full run (an HTTP fragment test, untouched here) and passed alone. CUDA: 10,813 selected, 9,381 passed, 1,430 skipped, the same 2 native-CPU failures.
- **Checks at `6d467218c9`** (Inkling 2 wide CUDA prefill, Metal serving schedules, MXFP8 and one-row BF16 tiles): static checks rc 0. Metal: 10,835 selected, 9,823 passed, 1,012 skipped. CUDA: 10,811 selected, 9,379 passed, 1,430 skipped, the same 2 native-CPU failures.
- **Checks at `3bdf6b5a40`** (tier 1 maximum input, references for Decider, Inkling 2 and DiffusionGemma, the integrated-device KV cap): static checks rc 0. Metal: 10,832 selected, 9,820 passed, 1,012 skipped. CUDA: 10,808 selected, 9,378 passed, 1,428 skipped, the same 2 native-CPU failures.
- **Checks at `3b4830ebe9`** (Parakeet and diarizer sweep, concurrent Parakeet, `speakers_dropped`): static checks rc 0. Metal: 10,826 selected, 9,815 passed, 1,011 skipped. CUDA: 10,802 selected, 9,373 passed, 1,427 skipped, the same 2 native-CPU failures.
- **Checks at `6a83334f52` (#2240 merged in): static checks rc 0. Metal: 10,817 selected, 9,808 passed, 1,009 skipped. CUDA: 10,793 selected, 9,366 passed, 1,425 skipped, the same 2 native-CPU failures.
- **Checks at `65158f4e7e`: static checks rc 0. Metal: 10,788 selected, 9,782 passed, 1,006 skipped. CUDA: 10,764 selected, 9,337 passed, 1,425 skipped, the same 2 native-CPU failures.
- **Checks at `342424e56d`: static checks rc 0. Metal: 10,784 selected, 9,778 passed, 1,006 skipped. CUDA: 10,760 selected, 9,334 passed, 1,424 skipped, the same 2 native-CPU failures.
- **Checks at `b4323ff130`: static checks rc 0. Metal: 10,772 selected, 9,766 passed, 1,006 skipped. CUDA: 10,748 selected, 9,325 passed, 1,421 skipped, the same 2 native-CPU failures.
- **Checks at `26a47d7c48`: static checks rc 0. Metal: 10,771 selected, 9,765 passed, 1,006 skipped. CUDA: 10,747 selected, 9,324 passed, 1,421 skipped, the same 2 native-CPU failures.
- **Checks at acbaee1062.** Metal (run on its parent b5bf0d9614; the difference is one skip line for builds without Metal): 10,767 selected, 9,761 passed, 1,006 skipped. CUDA: 10,744 selected, 9,323 passed, 1,419 skipped, the same 2 native-CPU failures.
- **Checks at a24611c07e.** Metal: 10,761 selected, 9,755 passed, 1,006 skipped. CUDA: 10,738 selected, 9,322 passed, 1,414 skipped, the same 2 native-CPU failures.
- **Checks at ffdd2dccb6.** Metal: 10,759 selected, 9,753 passed, 1,006 skipped. CUDA: 10,736 selected, 9,321 passed, 1,413 skipped, the same 2 native-CPU failures.
- **Checks at f674459cdf.** Metal: 10,758 selected, 9,752 passed, 1,006 skipped. CUDA: 10,735 selected, 9,320 passed, 1,413 skipped, the same 2 native-CPU failures.
- **Checks at de76a593a4.** Metal: 10,754 selected, 9,748 passed, 1,006 skipped. CUDA: 10,731 selected, 9,320 passed, 1,409 skipped, the same 2 native-CPU failures.
- **Checks at 2257577c49.** Metal: 10,752 selected, 9,746 passed, 1,006 skipped. CUDA: 10,729 selected, 9,319 passed, 1,408 skipped, the same 2 native-CPU failures.
- **Checks at b3f80ba22a.** Metal: 10,749 selected, 9,743 passed, 1,006 skipped. CUDA: 10,726 selected, 9,319 passed, 1,405 skipped, the same 2 native-CPU failures.
- **Checks at 20c317523a.** Metal: 10,747 selected, 9,741 passed, 1,006 skipped. CUDA: 10,724 selected, 9,319 passed, 1,403 skipped, the same 2 native-CPU failures.
- **Checks at 0d9cd0037d.** Metal: 10,745 selected, 9,739 passed, 1,006 skipped. CUDA: 10,722 selected, 9,319 passed, 1,401 skipped, the same 2 native-CPU failures.
- **Checks at ad21121b23.** Metal: 10,744 selected, 9,738 passed, 1,006 skipped. CUDA: 10,721 selected, 9,319 passed, 1,400 skipped, the same 2 native-CPU failures.
- **Checks at a053dc2e31.** Metal: 10,742 selected, 9,736 passed, 1,006 skipped. CUDA: 10,719 selected, 9,319 passed, 1,398 skipped, the same 2 native-CPU failures.
- **Checks at 934cb37317.** Metal: 10,738 selected, 9,732 passed, 1,006 skipped. CUDA: 10,715 selected, 9,316 passed, 1,397 skipped, the same 2 native-CPU failures.
- **Checks at 35335e0ae2.** Metal: 10,735 selected, 9,729 passed, 1,006 skipped. CUDA: 10,712 selected, 9,315 passed, 1,395 skipped, the same 2 native-CPU failures.
- **Checks at f66c7bfebf.** Metal: 10,734 selected, 9,728 passed, 1,006 skipped. CUDA: 10,711 selected, 9,314 passed, 1,395 skipped, the same 2 native-CPU failures. The tiled Q4_0 projection library needs a macOS 26.2 deployment target: below it the Metal header gives a `matmul2d` input operand the wrong layout and every other weight row reads as zero. It is now compiled for 26.2 offline and at run time and the route is gated on that OS version.
- **Checks at ef5629ca14.** Metal: 10,732 selected, 9,726 passed, 1,006 skipped. CUDA: 10,709 selected, 9,314 passed, 1,393 skipped, the same 2 native-CPU failures. This head merges `main` (64 commits): the Go SDK clients and the engine error list are regenerated, the interpreter keeps one `fused_relu` case (the elementwise dispatch), and the plan wrappers reach 18 operands for the padded convolution entry.
- **Checks at 183f7db03f.** Metal: 10,699 selected, 9,695 passed, 1,004 skipped. CUDA: 10,676 selected, 9,286 passed, 1,388 skipped, the same 2 native-CPU failures.
- **Checks at ce9ee54fcc.** Metal: 10,699 selected, 9,695 passed, 1,004 skipped. CUDA: 10,676 selected, 9,286 passed, 1,388 skipped, the same 2 native-CPU failures. This head merges #2254 (Gemmarilla and Memorilla on native CUDA kernels). On the merge commit itself (`422ab06348`) the CUDA suite aborted: the embedding "execution gate owns the supplied mutex" test left the pipeline session undefined while `lockExecution` reads it, which the optimized Linux build compiled to a fall-through into the next function; the test now passes a real session.
- **Checks at 12ea0dbbd6.** Metal: 10,559 selected, 9,558 passed, 1,001 skipped. CUDA: 10,536 selected, 9,152 passed, 1,382 skipped, the same 2 native-CPU failures.
- **Checks at 2e7a19083c.** Metal: 10,555 selected, 9,550 passed, 1,005 skipped. CUDA: 10,532 selected, 9,147 passed, 1,383 skipped, the same 2 native-CPU failures.
- **Checks at ffa3c41620.** Metal: 10,555 selected, 9,550 passed, 1,005 skipped. CUDA: 10,532 selected, 9,147 passed, 1,383 skipped, the same 2 native-CPU failures.
- **Checks at 08cb976aae.** Metal: 10,546 selected, 9,541 passed, 1,005 skipped. CUDA: 10,523 selected, 9,142 passed, 1,379 skipped, the same 2 native-CPU failures.
- **Checks at d369f5afa3.** Metal: 10,543 selected, 9,539 passed, 1,004 skipped. CUDA: 10,520 selected, 9,140 passed, 1,378 skipped, the same 2 native-CPU failures.
- **Checks at 1379aa5709.** Metal: 10,542 selected, 9,538 passed, 1,004 skipped. CUDA: 10,519 selected, 9,139 passed, 1,378 skipped, the same 2 native-CPU failures.
- **Checks at be55d0f07c.** Metal: 10,538 selected, 9,534 passed, 1,004 skipped. CUDA: 10,515 selected, 9,137 passed, 1,376 skipped, the same 2 native-CPU failures. `lib-readers-test` 42 passed, 1 skipped; `lib-scraping-test` 64 passed.
- **Checks at 2d70f862ae.** Metal: 10,530 selected, 9,526 passed, 1,004 skipped. CUDA: 10,507 selected, 9,129 passed, 1,376 skipped, the same 2 native-CPU failures.
- **Checks at a7d76f1a91.** Metal: 10,530 selected, 9,526 passed, 1,004 skipped. CUDA: 10,507 selected, 9,129 passed, 1,376 skipped, the same 2 native-CPU failures.
- **Checks at a461ee5963.** Metal: 10,529 selected, 9,525 passed, 1,004 skipped. CUDA: 10,506 selected, 9,129 passed, 1,375 skipped, the same 2 native-CPU failures.
- **Checks at bb26951c0a.** Metal: 10,525 selected, 9,521 passed, 1,004 skipped. CUDA: 10,502 selected, 9,125 passed, 1,375 skipped, the same 2 native-CPU failures.
- **Checks at 7b78d9b636.** Metal: 10,524 selected, 9,520 passed, 1,004 skipped. CUDA: 10,501 selected, 9,125 passed, 1,374 skipped, the same 2 native-CPU failures.
- **Checks at 8b3ee3c310.** Metal: 10,521 selected, 9,517 passed, 1,004 skipped. CUDA: 10,498 selected, 9,125 passed, 1,371 skipped, the same 2 native-CPU failures.
- **Checks at 344795002b.** Metal: 10,520 selected, 9,517 passed, 1,003 skipped. CUDA: 10,497 selected, 9,124 passed, 1,371 skipped, the same 2 native-CPU failures.
- **Checks at 1a96c7ace9.** Metal: 10,520 selected, 9,517 passed, 1,003 skipped, both suites. CUDA: 10,497 selected, 9,124 passed, 1,371 skipped, the same 2 native-CPU failures.
- **DiffusionGemma on ops.** `architectures/diffusion_gemma_ops.zig` and `antfly-inference-dev diffusiongemma-ops` run the text refinement forward on `ComputeBackend` ops with host-routed experts: logits identical to the hand-built `TextModel.refine` (L2 difference 0, all 256 ids), about 5.4 s a pass on both. Device-routed experts are 9.3x faster but change 141 of 256 first-pass ids and are not in this PR.
- **Qwen4 NVFP4 on ops.** `qwen4-ops` loads RadixArk's ModelOpt NVFP4 checkpoint and routes its experts through a gate/up/down CUDA projection. `CudaCompute` widened packed `.u8` weights to one float a byte, which gave near-zero expert output; they now upload verbatim. Routing matches the hand-built graph and stages are within 0.16–0.29% of a float64 reference. A short prompt gives the same ids; a long one agrees for 11 tokens and then differs at a near-tie, and sustained decode is 26.5 against 43–45 tokens per second, so the hand-built graph stays.
- **A4B on CUDA.** Request replay required exactly the qualified 16 GiB envelope, so the device-sized one (more KV, the same resident weights) decoded without it: 72 against 83 tok/s with the same text. It now admits larger envelopes. An explicit `ANTFLY_A4B_KV_BUDGET_MB` alone now sits on top of the qualified non-KV envelope.

## Inkling 2 on ComputeBackend ops

- `architectures/inkling2_ops.zig` runs Inkling 2's decode on `ComputeBackend` ops, visit for visit with the resident CUDA decoder: the residual block stack, core-pass prelude and banked blocks, gated controllers, paged relative attention over the shared hybrid page table, block-scaled experts and tap-convolved residuals. `inkling2-ops <dir> <prompt> --backend metal|cuda` prints its ids.
- It gives the resident sessions' text: on a GB10 over 32 tokens ("The lighthouse keeper, Elias, had spent forty years watching the horizon. …") at 25.0 tok/s against the session's 28.0, and on an M4 Max on both test prompts at 20.6–23.9 tok/s.
- New generic ops: `residualDepthMix`, `residualSum3`, `causalTapConv`, `gatedResidual`, `logScaledHeadNorm`, `pagedRelativeAttention`, `bf16Linear`, `elementView`, `copyElements`, `indexedRowRms`.
- Its kernels are `lib/tile` descriptions rendered for Metal and CUDA from shared fragments:
  - `head_norm.zig`, `causal_conv.zig` and `residual.zig`;
  - `decode_attention_online.zig`, the `online_per_key` order of decode attention, kept separate from the chunked order because it rounds differently;
  - `prefill_attention.zig`'s `cuda_paged_relative_tiles`;
  - `block_scaled.zig`.
- The regenerated CUDA images keep every entry's floating-point instruction sequence, and the main CUDA bundle is unchanged.
- `row_gemv` gained NVFP4 and MXFP8 formats over repacked blocks, rendered only where an entry uses them. The unimplemented `moeForwardFused` op is gone.

## Qwen4 on CUDA

- Qwen4's Q6_K down experts (half the layers) were dequantized to F32 on upload, so the routed-experts op declined them and `qwen4-ops` fell back to one linear per expert at 2.9 tok/s. Packed experts now stay quantized: 13.4 tok/s with llama.cpp's text.
- Routed K-quant experts take the F32 row GEMV by default. The q8_1 integer dots reach 15.6 tok/s but change the greedy text, so they are opt-in (`ANTFLY_INFERENCE_CUDA_ROUTED_KQUANT_Q8_1=1`).
- Resident-expert budgets are keyed by expert geometry (`cuda_resident_budget_mb` on the geometry), and the errors are mechanism-named: `ExpertBudgetTooSmall`, `ResidentExpertBudgetTooSmall` and `ResidentExpertBudgetExceeded`. Each reports the geometry and the bytes required against the bytes available.

## Declared step operands and CUDA routing

- **Declared step operands.** A decode step's position and length used to bind to any scalar with the same value, so a layer index equal to the position took the step's slot and the recording diverged. Each entry now names the operands that take a step's values (`traits.stepOperands`); every other scalar is hashed by value. `ANTFLY_INFERENCE_PLAN_STEP_MATCH=any` restores value matching and logs each undeclared pair, which is how a new entry's operands are found. Qwen3 and Whisper replay the same as before on both backends. Inkling 2 on Metal goes from 3 to 24 guided forwards of 29, with the same ids.
- **Qwen3-0.6B Q4_K_M on CUDA** decodes at 232–241 tokens per second (205 before; llama.cpp is 350): the activation multiply writes its q8_1 mirror for the row GEMV that follows, one-row K-quant projections fall back to the q8_1 row kernel, `v_proj` stays Q6_K, and the gate/up pair no longer vetoes Q4_K. The short-prompt greedy text changes at a near-tie token; the 3600-token ids are unchanged. `ANTFLY_INFERENCE_CUDA_ACTIVATION_MULTIPLY_Q8_1=0` and `ANTFLY_INFERENCE_CUDA_KQUANT_Q8_1_ROW_FALLBACK=0` turn the two routes off.
- **Gemma 4 A4B on CUDA.** The resident hd72 vision defaults take vendor GEMM prefill: image-prompt prefill 393 → 187 ms and a 3617-token prefill 5.10 → 2.91 s with the same ids. Image vision prepare is 1.48–1.50 s (1.66–1.73 before). Time to first token for an image is still about 1.4 s against llama.cpp's 0.4.
- **Batched planned steps** sort rows by batch identity and count as decode steps, which takes Metal from many segments a forward to about 1.2. They are still slower than turn-taking (no fused multi-row attention kernel) and stay opt-in.

## GB10 results at `94309557ed`

Same GGUF, prompt and token budget as llama.cpp, greedy, on one shared GB10.

| Model | Case | Antfly | llama.cpp |
|-------|------|--------|-----------|
| Gemma 4 A4B | decode, short prompt | 82.8–83.5 tok/s | 60.5–60.7 |
| Gemma 4 A4B | decode after 3,465 tokens | 73.2 tok/s | 54.0–54.4 |
| Qwen4 35B-A3B Q4_K_M | decode (`qwen4-ops`) | 28.9–29.0 tok/s | 44–58 |

- **A4B decode after a long prompt** went from 55.7 to 73.2 tok/s with the same ids. The value consumer of contiguous decode attention walked every visible key in one block; eight blocks now each reduce a chronological share and a second kernel folds them in order (`ANTFLY_INFERENCE_CUDA_CONTIGUOUS_VALUE_SPLITK=0` restores one block).
- **Qwen4 on ops** went from 20 to 29 tok/s: hyper-connection stream reads and writes are one kernel each, and one-row F32 projections with a wide input (routers, shared-expert gate) take the tiled kernel. Q8_0 projections use the tiled kernel at every row count, which took a 223-token prefill from 4.99 s to 2.88 s. The ids checked against llama.cpp are unchanged; longer greedy outputs differ from the previous kernels' in summation order. `qwen4-ops` refuses sequences above 2,048 tokens, where its dense attention stops being equivalent to the indexer's top-2,048 selection.
- **Gemma 4 content streams token by token.** The server held all public content to the end of the turn for any model with a reasoning channel. It is now deferred only when a reasoning callback is wired: E2B and E4B stream 48 chunks with the first at 21–63 ms warm, on Metal and CUDA, with the same non-streaming output.
- **Cold start.** A Linux build targets the baseline CPU, so load-time SHA-256 ran in software. `util/sha256.zig` checks the running CPU for the SHA instructions, and EmbeddingGemma 2 remembers its weights digest beside the file under the file's identity and change times. Its cold start went from 9.8 s to 3.0 s with the same model identity. A load drops its weight file from the OS file cache when it finishes, so the next start read it back through page faults (one 4 KiB page per fault where the tensor region is advised random). A CUDA load now reads the file once in order first: on the GB10 at `34000dafa5`, cold starts with 64 generated tokens went from 26–31 s to 2.0 s for Qwen3 0.6B, from 9.1–10.4 s to 4.4 s for E2B and from 13.9–14.5 s to 6.9 s for E4B, with identical output. A4B uses its own staged reader and is unchanged at about 4.3 s. Inkling 2's ops forward now issues one stacked projection per distinct attention input (identical ids, 20.4 → 21.0 tok/s on Metal).
- **Verification at pull only.** A managed installation was hashed against its receipt at every load. The pull already checks every file as it lands, so a load now checks only that each receipted file exists, is a regular file and has the declared size, as llama.cpp and the Hugging Face cache do. The checks that a file did not change or get retargeted during construction are unchanged, and small files read into memory (configuration, tokenizer) are still compared with their digest. The in-process proof cache is removed. A file damaged after the pull without a size change is no longer detected at load. On the GB10 the receipt hash was about 4.5 s of every start for an 11 GB E4B installation. A `[v0.3.x]` backport follows as its own PR.
- **`chat --print-timing`** divided a resident session's tokens by the whole turn. With the span after the first token, Inkling 2 on Metal reads 23 tok/s through the session and 20–23 through `inkling2-ops`, with the same text.
- **Removed:** `ANTFLY_INFERENCE_PLAN_RELAUNCH=0` and `ANTFLY_INFERENCE_CUDA_Q8_0_ONE_ROW_TILE=0`.
- **Tried and not kept:** one-row BF16 projections on the tiled kernel (25.7–26.4 against 27.1–28.2 tok/s on Qwen4), and Q4 weights against Q8_1 activations on integer tensor-core MMA for prefill (4.5–10 TFLOP/s against 56–87 for the BF16 vendor GEMM).
- **Checks at this head:** the CUDA suite on the GB10 ran 10,457 selected, 9,085 passed, 1,370 skipped, 2 failed (the two native-CPU tests that fail there on the previous head as well: "Native tiled paged prefill selects strict F32 or a smaller workspace when required" and "Native aligned source F32 linear borrows weights with unchanged blocked output"). The Metal suite on an M4 Max ran 10,479 selected, 9,481 passed, 998 skipped at `14434919d4`; the later commits change Linux-only code, a CLI footer and docs. Greedy ids are unchanged for Qwen3 (short and 3,000-token prompts), E2B, E4B, A4B (text and image), Inkling 2 and Qwen4's llama.cpp-checked prompt.

## Not done

- **Gemma 4, Qwen3-VL and DeepSeek** keep the live whole-model executor on Metal, so the executor and the decoder and replay runtimes stay. Gemma 4 was measured and is faster there. **Qwen 3.5 left it**: LightOnOCR-3-0.8B decodes at 144–150 tokens per second through the pipeline against 124 on the executor, and 153–159 on its planned step (opt-in, `ANTFLY_GPT_PLAIN_KV_QWEN35=1`), the same 256 tokens on every path. The step's recurrent state is a tensor op (`gatedDeltaStep`) over two state slots, so a re-run step reads the same input. Recurrent models take unpipelined planned steps: the pipelined token gather re-uploads the host embedding table every step (13 tokens per second).
- **Qwen4 and Inkling 2** take planned steps through their resident kernels (`resident_plan.Planner`). A resident step's backend now trusts its first recording instead of waiting for a second that agrees, which was most of a first request's extra cost. On a GB10, three processes, same tokens: Inkling 2 is +0.04 to +0.16% on the first request and 0.2–0.25% ahead warm, so it is the default. Qwen4 is about 1% behind on average and stays opt-in (`ANTFLY_QWEN4_PLANNED_DECODE=1`). **Qwen4 now runs on `ComputeBackend` ops** (`architectures/qwen4_ops.zig`, `antfly-inference-dev qwen4-ops`), on native and on Metal on a 36 GB Mac: hyper-connections, the n-gram PLE, Gated DeltaNet through the generated `gatedDeltaStep` kernel (tiled heads, sigmoid gate), gated attention and the 256-expert MoE with per-expert lazy weights. Against the CUDA session its per-stage statistics agree to about 1e-3 at positions 0 and 4 and within 1–2% in L2 through all 40 layers (CUDA quantizes activations to int8); "What is the capital of France?" gives "The capital of France is **Paris**." on native and Metal (identical ids) against CUDA's "…Paris.". It decodes at 1.5 tokens per second on Metal (36 GB M4 Max): routing readbacks and first-touch expert loads remain; device routing needs a Q4_K/Q6_K routed `mulMatId` over the expert slot arena. The FP8 indexer (contexts past 2K) is not ported. Inkling 2 runs on Metal through its own resident decoder.
- **A4B** decodes through its own prepared runtime by default; the planned step runs it at the same tokens and within 1%. On Metal both trail llama.cpp (92–95 against 105 tokens per second). Folding the layer scale into the post-residual kernel (one dispatch and barrier fewer a layer) and reading Q4_0 scales with one half load were both neutral; split decode attention below 1024 keys (77.5–89.9), an unfused shared FFN (74) and four-simdgroup routed kernels were slower. The gap is in the matvecs themselves: routed gate/up at 272 GB/s, projections at 220–250 and the shared FFN pair at 186.
- **CUDA gap to llama.cpp.** E4B is level (70 against 70). E2B is 117 against 126: it launches about 827 kernels a decode token. The fused RMS norm and q8_1 quantize now covers its 1536 width through a capture-safe four-slot ring (same text with and without it); it stays opt-in (`ANTFLY_INFERENCE_CUDA_RMS_Q8_1_MIRROR=1`) until a quiet GB10 can time it. Keeping the per-layer projection in F16 (+1.6%) changes E2B's text away from llama.cpp's and was not taken. The q8_1 description now renders the packed Q/K/V impl and the tile8 entry; the remaining `projection_direct.cu` pair/multi-row entries, routed kernels and generated kernels are still outside it.
- **Planned decode on CUDA** is now the default for the GPT families it serves. On a GB10 the planned step decodes Qwen3-0.6B at 119–120 tokens per second at 32–128 tokens and 117–119 at 512–1024, level with or ahead of the opt-in graph replay (115.8–120.8) and 14–15% ahead of the backend's own loop (101–107), with the same tokens at every length. Gemma 4 keeps its gated decoder and graph replay: its planned step runs generic ops (E2B 90 against 117, E4B 61.5 against 70). Qwen3 GGUF does not load on CUDA (`UnsupportedCudaArchitecture`, on main as well).
- **The remaining `cb.kind()` branches in `gpt.zig`** sit in the dedicated-decoder paths above and go when those models move.
- **Generated Metal attention** for F32 caches and for more than one query row has no user yet.
- **Regions.** Attribution and command-frame entries now pass through under the fallback policy, so labelling a stage or opening a frame inside a planned forward no longer forces an eager rerun. The decoder slot entries stay fallbacks for unconverted models; a converted model reaches them through rewrite rules (`resident-linear`, `linear-add-layer-norm`, `ffn-layer-norm-*`). The stateful regions stay fallbacks.
- **BERT on plans.** With the fused attention-output and FFN rewrites and provider-kept F16 mirrors, planned BERT on Metal matches eager within 4e-5. It is still 2.1x slower warm (15.8 against 7.3 ms a 32-text request), because each request records its plan and compiles its IR again. Keeping unmirrored F32 slots on the shared provider takes the planned path from 18.0 to 13.6 ms (`ANTFLY_METAL_PROVIDER_UNMIRRORED_SLOTS=1`; opt-in because GLiNER's and Whisper's prepared-slot accounting expects them on the request). BERT stays eager until plans are reused across requests.
- **Multimodal against llama.cpp.** llama.cpp is still ahead on Metal image time to first token, on audio prefill (Gemma 4 E2B about 98 ms against about 50, from the CLI, including one-time setup), and on decode after media (E2B 111–128 tokens per second against 140; E4B 72 against 85). Media prompts cannot use the live executor, so they decode on the planned step: the same GPU time per token but about 0.7 ms more host time. The vision BF16 matrix multiply is near what its current kernel style reaches (7–9 TFLOPS in a standalone benchmark).

## Test plan

- [x] This round, GB10, release: E2B and E4B decode with the row q8_1 projections, the staged Q6_K head and the one-row Q/K/V entry, three rounds each against the kill switches, same token hashes; llama.cpp `llama-bench -p 0 -n 128,512` on the same host. Each new CUDA entry checked bit-identical to the entry it replaces in a standalone driver-API harness.
- [x] This round, GB10: `regen-cuda-artifacts.sh --write --all`, `scripts/check_cuda_native_programs.py --strict` zero changed instructions for the five qualified Q4 programs (receipts re-bound), `regen-cuda-artifacts.sh --check` clean; `zig build tile-kernel-codegen -- --check` clean.
- [x] This round, GB10: Qwen4 and Inkling 2 Mini through `qualify-resident-decode bench`, own graph vs planned (first recording trusted) vs planned with verification, three processes, same token hashes.
- [x] This round, M4 Max: E2B and A4B planned step with 0, 16 and 256 reserved tokens and the default path, same text over 300 tokens; BERT (all-MiniLM-L6-v2) planned with the fused rewrites against eager, max diff 4e-5; MoE slot arena tests (7/7); `metal-artifacts-inputs-check` clean.
- [x] Latest round (b4d00ef51f tree), Apple M4 Max, Debug: `zig build test` in `zig/pkg/inference` exit 0; unfiltered `zig build test-embeddinggemma2`: 10420 selected, 9432 passed, 988 skipped, 0 failed.
- [x] Latest round, GB10, release, six interleaved rounds against main: Qwen4, Inkling 2 Mini (text, image), Gemma 4 A4B, E4B and E2B (text, image) give the same output hashes and the same speed within noise; `regen-cuda-artifacts.sh --check` passes with the q8_1 description in place (PTX, fatbin and sm89 cubin unchanged).
- [x] Latest round, GB10: the CUDA request-replay tests (filtered `test-embeddinggemma2 -Dcuda=true`) pass; served E2B, E4B and A4B with replay on against off at 64–2048 output tokens (A4B same tokens).
- [x] Latest round, M4 Max, server, three interleaved rounds against main: same hashes; A4B text 7.6 → 94.5, E2B text 139.2 → 141.7, E4B text 77.6 → 78.2 tokens per second; image time to first token E2B 490 → 298 ms, E4B 635 → 426 ms.
- [x] Latest round, M4 Max: E2B, E4B and A4B planned step against the default path, identical tokens on three prompts each; E2B served before and after A4B loads in one server keeps hash d3f112c4 and 138–139 tokens per second.
- [x] `zig build test-shot-boundaries` (with the model paths set), Metal, Debug, on the final tree: 91 passed, 1 skipped (the CUDA check).
  - Parity with onnxruntime on a synthetic three-shot window: max cut-probability difference 5.4e-7, tolerance 1e-3. `scripts/transnetv2/reference.py` reproduces the reference values.
  - Fixture `three-shots.webm` (synthetic, 33 KB): cuts found at exactly 3.0 s and 6.0 s.
  - Incremental analysis returns the same result as whole-source detection and stops early.
- [x] `zig build test-plan` with all three model paths set:
  - Metal, Debug, on the final tree: 91 passed, 1 skipped (the CUDA check);
  - CUDA on GB10 with `-Dcuda=true`, ReleaseSafe, on the final tree: 90 passed, 1 skipped.
- [x] Metal kernel tests, Debug, Apple M4 Max (`test-embeddinggemma2` filtered to wide decode attention, the quantized row GEMV family, paged decode attention, the plain-KV steps and the head-norm-RoPE rule): 8 passed.
- [x] Unfiltered `zig build test-embeddinggemma2`, Metal, Debug: 10,365 selected, 9,378 passed, 987 skipped, none failed.
- [x] CUDA Q4 promotion evidence re-bound to the regenerated images: `scripts/check_cuda_native_programs.py --strict` on GB10 reports identical instructions and resources for the five qualified programs on all seven architectures.
- [x] CUDA kernel tests on GB10, Debug, `-Dcuda=true` (`test-embeddinggemma2` filtered to the dense and paged wide decode attention variants, dense scalar replay, the head-norm-RoPE rule through a CUDA plan, the LightOn capability and the Q4 evidence binding): 6 passed, 1 skipped (the Metal variant of the rule).
- [x] `zig build test-glide-cuda` on GB10, ReleaseSafe, on the final tree: 55 passed, 1 skipped.
- [x] Greedy decode token hashes on Metal are the same before and after each kernel change, at 128 to 6500 tokens, for SmolLM2-135M and Qwen3-0.6B in both weight formats.
- [x] `scripts/regen-metal-artifacts.sh --check`, `zig build metal-artifacts-inputs-check` and `zig build tile-kernel-codegen` (no diff) after the last shader change.
- [x] `web/test-diarization-webgpu.mjs` and `web/test-parakeet-webgpu.mjs` in Chrome: plan and eager agree.
- [x] `zig build test -Dtest-filter="diarization" -Dtest-filter="parakeet"` with the Nemotron 3 checkpoint: 856 passed, 48 skipped (reference-fixture and GPU tests).
- [x] `zig build test-media-chunking` on the final tree: 195 of 195 passed.
- [x] `zig build check` (with and without `-Dcuda=true`) and `zig build check-kernel-ownership`: passed after the last change.
- [ ] End-to-end `pull transnetv2` plus a chunk request against a running server: not run.
- [ ] Qwen 3.5 and Qwen4 decode: not measured, no checkpoint on a test host.

- [x] GB10, head 1844549078: unfiltered `zig build test-embeddinggemma2 -Doptimize=ReleaseSafe -Dcuda=true -Dmetal=false`: 9038 passed, 1367 skipped, 2 failed. The two failures are native CPU tests in `ops/native_compute.zig` ("Native tiled paged prefill selects strict F32…" and "Native aligned source F32 linear borrows weights…") that fail the same way at the previous head on aarch64 Linux and pass on macOS.
- [x] GB10, release build of the same head: Qwen3-0.6B long-prompt ids, Gemma 4 E2B, E4B and A4B text and long-prompt ids are unchanged; `qwen4-ops` gives llama.cpp's text.
- [x] M4 Max, same head: `zig build test` exit 0; unfiltered `zig build test-embeddinggemma2`: 9440 passed, 990 skipped, 0 failed.
- [x] Head 1832e045c9: GB10 unfiltered `test-embeddinggemma2` 9039 passed, 1367 skipped, the same 2 native CPU failures; M4 Max `zig build test` exit 0 and unfiltered `test-embeddinggemma2` 9440 passed, 991 skipped, 0 failed.
- [x] Head 725a423062: GB10 unfiltered `test-embeddinggemma2` 9042 passed, 1367 skipped, the same 2 native CPU failures; Qwen3, E2B, E4B and A4B token ids unchanged with the new routes on and off; M4 Max `zig build test` exit 0 and unfiltered `test-embeddinggemma2` 9441 passed, 993 skipped, 0 failed.
- [x] Head 615a925cdb: GB10 release Qwen3-0.6B short and 3600-token ids, Gemma 4 E2B, E4B and A4B short and long ids unchanged; unfiltered `test-embeddinggemma2` 9043 passed with the same 2 native CPU failures plus one test that assumed the old one-row route, since fixed and rerun; M4 Max `zig build test` and unfiltered `test-embeddinggemma2` exit 0 (9444 passed, 994 skipped); A4B long-prefill timing on a quiet M4 Max, three runs each, same ids.
- [x] Head 9db82f8877: GB10 unfiltered `test-embeddinggemma2` 9051 passed with the same 2 native CPU failures; release `inkling2-ops` eager and `--plan` ids identical, `qwen4-ops` gives llama.cpp's text, Qwen3, E2B, E4B and A4B ids unchanged; M4 Max `zig build test` and unfiltered `test-embeddinggemma2` exit 0 (9449 passed, 996 skipped).
- [x] CUDA pair route (GB10, release): Qwen3 long-prompt ids, `qwen4-ops` ids with the route on and off, Gemma 4 E2B, E4B and A4B ids unchanged; unfiltered `test-embeddinggemma2` 9051 passed with the same 2 native CPU failures.
- [x] Head 898fb4036c: M4 Max `zig build test` exit 0 and unfiltered `test-embeddinggemma2` 9457 passed, 996 skipped, 0 failed; GB10 unfiltered `test-embeddinggemma2` 9058 passed, 1370 skipped, the same 2 native CPU failures; release Qwen3 short ids at 238–239 tokens per second, Gemma 4 E2B, E4B and A4B text and ids, Inkling 2 ids and the Whisper tiny transcript unchanged with declared operands and with value matching.
- [x] Latest push (`5759649b5a`): Metal suite on an M4 Max `10476 selected; 9477 passed; 999 skipped`, EmbeddingGemma 2 suite exit 0; CUDA suite on the GB10 `10453 selected; 9081 passed; 1370 skipped; 2 failed`, the two native CPU tests that also fail at the base on aarch64 Linux.

## Notes for review

- TypeScript types were generated with the lockfile-pinned `openapi-typescript@7.13.0` on Node 22, because the repo pins Node 24.16 and Volta wasn't available. The diff is the five expected lines.
- Most of the Go `client.gen.go` diff is the regenerated embedded spec blob.
- Shot sampling calls the existing presentation sampler once per 32-frame interval. Long sources therefore re-read the container index per interval. Caching that index is a possible follow-up.
- The CUDA kernel artifacts (`inference_cuda_kernels.{ptx,fatbin}`, `_sm89.cubin`) were regenerated on a GB10 with CUDA 13.2.
