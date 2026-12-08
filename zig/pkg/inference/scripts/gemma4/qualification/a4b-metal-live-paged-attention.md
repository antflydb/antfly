# Replay resident Metal paged attention

From `zig/pkg/inference` on an Apple GPU with a qualified Metal package, build the diagnostic tools using the same Metal SDK as the package.

```sh
qualification=scripts/gemma4/qualification
out=.benchmark-results/metal-paged-attention
mkdir -p "$out/capture"
xcrun clang -fobjc-arc -O2 -framework Foundation -framework Metal \
  -Isrc/backends -dynamiclib "$qualification/a4b-metal-prefill-snapshot.m" \
  -o "$out/capture.dylib"
xcrun clang -fobjc-arc -O2 -framework Foundation -framework Metal \
  -Isrc/backends "$qualification/a4b-metal-prefill-replay.m" \
  -o "$out/replay"
```

Set `antfly`, `gguf`, and `prompt` to the compatible development executable, same Q4_0 GGUF, and frozen raw prompt. The [measurement receipt](a4b-metal-live-paged-attention-replay.json) gives the expected prompt and output provenance. Use `inference generate` in place of `generate` for the full product CLI.

```sh
DYLD_INSERT_LIBRARIES="$PWD/$out/capture.dylib" \
A4B_ATTENTION_CAPTURE_DIRECTORY="$PWD/$out/capture" \
A4B_ATTENTION_CAPTURE_ROWS=870 A4B_ATTENTION_CAPTURE_POSITION=0 \
  "$antfly" generate "$gguf" --prompt-file "$prompt" --raw-prompt \
  --temperature 0 --ignore-eos --cache-dtype f16 --max-tokens 1
"$out/replay" "$out/capture"
```

For the 3,750-token prompts, capture `896/0`, `896/2688`, and `166/3584` in separate output directories. Use the JSON dispatch record to confirm the original pipeline before comparing candidates. The replay preserves the physical page table and checks the original output bit for bit before reporting GPU command-buffer timings. It covers a single dispatch per capture. Complete generations are required to evaluate token stability and whole-request speed.

For an end-to-end diagnostic of the FP32 grouped-query candidate, run `"$out/replay" --dump-ordered-source > "$out/ordered-gqa2.metal"` and point `A4B_ATTENTION_TEST_ORDERED_GQA2_PATH` at that file with the same injected library. Set `A4B_ATTENTION_TEST_ORDERED_GQA2_CONTROL=1` with the injected library for the control. Omit the capture variables from both arms. For a tiled residual trial, build `a4b-metal-prefill-residual-hook.m` as a separate injected library and set `A4B_ATTENTION_RESIDUAL_TEST=1`, `TERMITE_METAL_ENABLE_A4B_FLASH_PREFILL_HD256=1`, and `ANTFLY_INFERENCE_METAL_HD256_FLASH=k64`.

For packages with the native ordered GQA2 dispatch, set `ANTFLY_INFERENCE_METAL_ORDERED_GQA2_PREFILL=1` with no interposer. Use `ANTFLY_INFERENCE_METAL_SHARED_PREFILL_SLOTS=1` and `ANTFLY_INFERENCE_METAL_PREFILL_PAIR_LAYERS=1` to test layer pairing independently. The opt-in requires the qualified 870-row F16 paged local-attention geometry.

On M4 Max, scalar paged F16 attention selects the ordered grouped schedule automatically for the qualified shapes when the cache uses a page table. The medium shape has 870 prompt rows. The chunked shapes have 896 or 166 rows and a contiguous logical prefix ending at the final query row. Set `ANTFLY_INFERENCE_METAL_ORDERED_GQA2_PREFILL=0` or `ANTFLY_INFERENCE_METAL_CHUNKED_ORDERED_GQA2_PREFILL=0` to select the scalar control for that shape. [Packaged automatic and rollback runs](a4b-metal-ordered-attention-default-package.json)

The replay also accepts captures from the packaged ordered kernel and launches it with one threadgroup per query row and KV head. The two- and four-dimension value-load variants preserved every FP32 output word at 870 rows and on the 896-row opening chunks and 166-row tails of both long prompts. Both were slower than the grouped schedule over all five captures. The existing tiled flash programs reduced single-dispatch GPU time by about 30% and failed the exact FP32 replay check on all five captures. A Wolfspider routed replay also preserved every tested post-GEGLU value with a paired 32×64 projection and a register epilogue. That arm took 13.005 vs 6.255 ms on 896 rows and 3.283 vs 1.493 ms on 166 rows. Both screens stopped at the operator stage. [Raw runs, fixture hashes, and scope](a4b-metal-prefill-attention-and-projection-screen.json)

An eight-SIMD-group Q4 trial shared one activation tile across the gate and up weight banks. Each bank used separate accumulators and wrote its own output. It preserved all tested projection words and took 6.709 vs 6.103 ms on 896 rows and 1.602 vs 1.463 ms on 166 rows, excluding activation on both arms. [Projected outputs and timings](a4b-metal-prefill-attention-and-projection-screen.json)

Pass `"$qualification/metal_paged_attention_f16_adjacent_rows.metal"` as the second replay argument to test sharing K and V loads across two neighboring query rows. For a generation screen, set `A4B_ATTENTION_TEST_ADJACENT_ROWS_PATH` to the shader file when loading the snapshot library. This substitutes the shader only at launches of the packaged ordered value4 path. Run the same snapshot library with `A4B_ATTENTION_TEST_ORDERED_GQA2_CONTROL=1` and omit the shader path for the control. Compare `prefill_inner` since the candidate is compiled at runtime by the diagnostic library.

The shared-load shader preserved every captured FP32 word and reduced median dispatch time from 3.221 to 2.166 ms at 870 rows. On Stinkbug, two reversed 32-token pairs reduced median whole prefill from 1.092 to 1.068 s for the 870-token prompt. The two 3,750-token prompts improved by 23 and 9 ms in the streamed profile. Every run matched the first 32 IDs of its frozen 512-token output. The whole-prefill screen ended before a product build or sustained generation runs. [Operator and CLI receipts](a4b-metal-adjacent-rows-attention-screen.json)

On Wolfspider, removing the `mem_none` SIMD-group fences inside the 32×64 Q4 matrix loop left K-panel publication barriers in place. It improved the captured routed gate/up pair by about 1%. Staging two K panels before a barrier preserved the matrix accumulation order and was generally slower on the dense shapes. Writing the partially filled expert row tiles directly from SIMD fragments preserved both projections and had little effect on timing. All tested variants matched the control output words. [Paired timings and fixture hashes](a4b-metal-q4-synchronization-and-tail-screen.json)

Two follow-up schedules kept the adjacent-row dot, softmax sum tree, and value accumulation order. The fused maximum publishes each SIMD group's maximum while writing scores. The page traversal resolves a physical V base once per page and walks its contiguous rows. On the captured 870-row Stinkbug case, both preserved all 3,563,520 FP32 output words. Fusing the maximum took 2.206 ms versus 2.168 ms for adjacent rows. Page traversal took 3.496 ms versus 2.167 ms. Both stopped at replay. To reproduce an arm, prepend `#define A4B_REPLAY_FUSED_MAX` or `#define A4B_REPLAY_PAGE_VALUES` to a copy of the adjacent-row shader and pass that file as the replay's second argument. [Samples and capture hashes](a4b-metal-adjacent-rows-softmax-and-page-values.json)

The adjacent-row replay can skip score groups masked for both rows while leaving the aligned softmax denominator tree intact. It can also stage element offsets for V and load eight values ahead while retaining chronological accumulation. Define `A4B_REPLAY_SKIP_MASKED_SCORE_GROUPS`, `A4B_REPLAY_VALUE_OFFSETS`, and `A4B_REPLAY_LOAD_EIGHT_VALUES` independently or together when compiling the adjacent-row shader. On the 870-row capture, the combined shader matched every output word and took 1.967 vs 2.166 ms. Reordering the routed projection grid to keep one, two or four output-column tiles together reproduced the full and tail matrix-route outputs but yielded no material gain. [Replay samples](a4b-metal-attention-window-and-routed-grid-screen.json)

On Wolfspider, a 16-row, 64-column expert tile with two SIMD groups matched every checked gate and up output word. It reduced allocated matrix rows from 8,256 to 7,680 on the 896-row chunk and from 1,856 to 1,488 on the 166-row tail. The full chunk slowed from 6.105 to 6.535 ms. The tail went from 1.462 to 1.426 ms. The saving was too small to advance to a packaged trial. [Captured-route sizes and operator timings](a4b-metal-routed-q4-16x64-screen.json)

On Wolfspider, two packed Q4 weight layouts and a shared FP16 input preserved every projected gate and up word from the 896-row and 166-row captures. Packing each input once for both projections, with the conversion timed, reduced the 896-row median from 6.114 to 6.024 ms and the 166-row median from 1.462 to 1.447 ms. Transposing the Q4 blocks by K reduced the 896-row median from 6.107 to 6.031 ms. Separating the block words into planes reduced the 166-row median from 1.463 to 1.420 ms. Each weight-layout trial also took 39–43 ms to pack one 272 MiB bank, outside the timed dispatches. Savings of about 0.1 ms per layer and full chunk stopped all three candidates at replay. [Paired samples and capture hashes](a4b-metal-routed-q4-input-layout-screen.json)

Two more Wolfspider replays kept the matrix accumulation order and produced bit-identical gate and up output. Loading either operand or both directly into SIMD registers slowed the full 896-row chunk from about 6.10 ms to 6.32–7.19 ms. Keeping shared staging and writing partial output tiles from registers reduced threadgroup scratch from 8 KiB to 6 KiB. The fastest compact arm, which also removed the SIMD-only fences, measured 6.056 vs 6.105 ms on the full chunk and 1.444 vs 1.447 ms on the tail. The largest gain was below 1%, so these variants stopped at replay. [All ten shape and schedule trials](a4b-metal-routed-q4-register-fragments-screen.json)

### Paired query heads in Metal flash prefill

A shared MSL body loads each F16 K/V tile once for two query heads while retaining the previous query conversion, per-head score reductions, and matrix accumulation order. On Wolfspider, the 896-row late-chunk replay fell from 3.512 to 2.276 ms for width 256 and from 20.136 to 12.764 ms for width 512. It matched all 24,059,904 FP32 output words across the opening chunk, late chunk and tail for the two widths. Unrolling the global score loop, moving normalization into registers and changing threadgroup order were screened separately.

The same-package 3,750/32 pilots reached all 150 attention launches per prompt. Prefill moved from 4.332 to 4.085 s on the original prompt and from 4.315 to 4.093 s on the alternate. Both reproduced all 32 frozen IDs. With the shared shader, one 512-token run per prompt reproduced all frozen IDs and reached the same 150 launches. This is a shader substitution in the pinned Nix Zig package. The native opt-in `ANTFLY_INFERENCE_METAL_FLASH_PREFILL_PAIR_HEADS=1` keeps the new kernels on the qualified 896- and 166-row M4 Max paged flash shapes. The native object compiled with Nix Zig on Wolfspider. [Operator samples and CLI receipts](a4b-metal-flash-prefill-paired-heads.json)

The Wolfspider package selected paired heads for 50 of 125 local dispatches and all 25 global dispatches. The three later local chunks had trimmed their obsolete KV pages and reached offsets 768, 1,664, and 2,560. The corrected launch guard compares the absolute KV end with the query end and keeps the existing global offset requirement. Feeding only the 75 missed dispatches to the same paired shader reduced 3,750/32 prefill from 4.410 to 4.290 s on the original prompt and from 4.396 to 4.290 s on the alternate. Both alternating pairs preserved every native ID. One 512-output run per prompt with all dispatches paired preserved every frozen ID and took 4.301 / 4.322 s to prefill. These runs used the observer on the prior package. The launch guard compiled with Nix Zig on Wolfspider. [Native reachability and replay receipts](a4b-metal-flash-prefill-trimmed-context.json)

The corrected Nix Zig package dispatched all 125 local and 25 global attention calls through paired heads. Both 512-output launches preserved every frozen ID. In one opposite-order fixed-history pilot per prompt, pairing heads and enabling the unrolled router took 4.331 / 4.310 s for prefill and 6.445 / 6.456 s for decode. Pinned llama.cpp replayed the same 512 IDs on each prompt in 3.125 / 3.112 s prefill and 5.466 / 5.451 s decode. The router saved 294 / 299 ms of decode against paired heads alone. Both settings were explicit. [Package verification and fixed-history timings](a4b-metal-flash-prefill-trimmed-context.json)
