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
