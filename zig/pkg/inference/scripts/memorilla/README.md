# Native Memorilla inference

For the Gemma model pair see [Gemmarilla](GEMMARILLA.md). The Qwen runner
uses Antfly's internal Zig services. It reads one JSON request per line on
stdin and writes one answer or error per line on stdout.

Build from the repository root. For the Metal span path on macOS swap the
flags to `-Dcuda=false -Dmetal=true`.

```sh
(cd zig && ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" zig build inference-memorilla -Doptimize=ReleaseSmall -Dcuda=true -Dmetal=false)
RUN=zig/zig-out/bin/antfly-memorilla
```

## Model directories

Use the managed directories from the following Antfly model variants. The
[model lock](../../src/models/memorilla_v1_base_models.json) pins the source
files. The runtime checks publication receipts, tensor shapes and encoder
compatibility. The CUDA path targets SM 12.1.

- `ENCODER` uses `hf:Qwen/Qwen3-Embedding-4B:memorilla-f32-safetensors-bundle-v1`.
- `DECODER` uses `hf:Qwen/Qwen3-8B:memorilla-f32-safetensors-bundle-v1`.
- `RELEASED` contains a prepared reader bundle with `manifest.json`,
  `config.json` and `memory.safetensors`. The loader expects separate Q, K
  and V projections. Raw training checkpoints require external conversion.
- `HEAD` is a compatible copy or span bundle. For span selection it includes
  the pinned protocol, candidate, encoder LoRA and span-head weights.

## Answer questions from text

The number after the backend flag sets the memory budget in GiB. Adjust it
for your hardware and weights. Hybrid mode combines the released reader
with evidence from the supplied documents. CUDA supports both head types.
Metal supports the hybrid span-window bundle.

```sh
"$RUN" --cuda 80 --hybrid "$ENCODER" "$DECODER" "$HEAD" "$RELEASED" <<'JSONL'
{"question":"Where did the group meet?","documents":["The group met in Berlin.","The board met in Lisbon."],"max_new_tokens":32}
JSONL
```

The result includes `answer`, `token_ids`, `citations` and `record_gate`.
For a span bundle with a read cascade, `read_mode` can select `narrow`,
`wide` or `auto`. Set it to `none` on a span bundle to use the pooled rows
alone. Keep lines under 4 MiB. The default generation limit is 64 tokens
and the maximum is 128.

For a standalone copy head use the matching managed merged encoder with
the `qwen3_encoder_lora_research_f32_v1` profile and a copy bundle. Send the
same question and documents.

```sh
"$RUN" --cuda 80 --copy "$MERGED_ENCODER" "$DECODER" "$COPY_BUNDLE"
```

## Read stored vectors

```sh
"$RUN" --cuda 80 --released "$ENCODER" "$DECODER" "$RELEASED" < requests.jsonl
```

Each request supplies a `question`, `document_embeddings` and the
`encoder_execution_identity` of the encoder that produced the vectors.
Supply 1 to 64 normalized rows of 2,560 FP16-representable numbers.
The released reader encodes the question and inserts 16 memory rows into
the decoder prompt. It returns `answer` and `token_ids`. The hybrid span
path can reuse stored vectors alongside the corresponding source documents.
