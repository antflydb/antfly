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

## Use the inference server

Use an installed memory module with the usual generation client. Keep
the decoder in `model`, the question in `messages`, and the ranked evidence
in `memory_module.passages`. This example uses a hybrid span checkpoint
installed under `acme/my-trained-memorilla` and the Qwen variants below.

```sh
curl -sS http://127.0.0.1:8090/ai/v1/generate \
  -H 'Content-Type: application/json' -d '{
    "model": "Qwen/Qwen3-8B:memorilla-f32-safetensors-bundle-v1",
    "messages": [{"role": "user", "content": "Where was the retreat held?"}],
    "memory_module": {
      "model": "acme/my-trained-memorilla",
      "embedder": "Qwen/Qwen3-Embedding-4B:memorilla-f32-safetensors-bundle-v1",
      "read_mode": "auto",
      "passages": [{"id": "p1", "text": "The annual retreat was held in Berlin."}]
    }
  }'
```

Read the answer from `choices[0].message.content`. The response includes
`usage`, `memory_diagnostics` and any supporting `citations`. See the
[memory module design](../../../../../docs/design/inference/memory-modules.md)
for checkpoint packaging, agent options and input constraints. The examples
below use the standalone runner's JSONL format.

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

For a standalone copy head use the matching managed encoder with the LoRA
merged offline (`qwen3_encoder_lora_research_f32_v1`) and a copy bundle.
Send the same question and documents.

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
Keep the text and rows in the same retrieval order. With `read_mode: "none"`
you can omit the text entirely. The hybrid reader reports `context_source`
so callers can tell when it used the indexed rows. For the public API, put each row
in its passage's `embedding` field and set `memory_module.encoder_execution_identity`.
Keep the question as plain text.

## Local span playground

Build the runner for your backend and use a Python 3.10+ environment with
`tokenizers` installed. From the repository root, set the managed model and
bundle paths described above. The following command starts the loopback
page and one long-lived runner in the foreground.

```sh
ENCODER="$ENCODER" DECODER_DIR="$DECODER" BUNDLE="$HEAD" RELEASED="$RELEASED" \
  BACKEND=metal PY=python3 zig/pkg/inference/scripts/memorilla/playground/run.sh
```

Open [the playground](http://127.0.0.1:8765/) and try the sample questions.
Ctrl-C stops both processes. Set `PORT` to change the port. The launcher also
accepts `A` and `D` as roots for the original artifact layout. It looks for
`$A/managed-f32/{encoder,decoder}`, `$A/bundles/stage3` and
`$D/span1-35k-cascade/hybrid-span-bundle`.

Dense ranking averages cosine similarity for the passage alone and the
passage with its source's opening sentence. Only original passage vectors
and text enter the reader. The page compares hybrid and pooled-only answers
and shows the read decision, gate, span, UTF-8 evidence offsets and timings.
The worker shares the managed encoder across ranking and generation. The
page caches up to 32 MiB of passage vectors and invalidates them on an encoder
identity change. Set `RANKING=bm25` for lexical ranking and text-only requests.
The splitter targets 64 encoder tokens per passage. Each question accepts up
to 64 passages, 8 KiB per passage and 32 KiB of passage text in total.

The launcher sets a finite memory budget. Override it with `BUDGET_GIB`.

| Backend | Settings | Default GiB |
| --- | --- | ---: |
| CUDA | `BACKEND=cuda RESEARCH=1` (default) | 104 |
| Metal | `BACKEND=metal RESEARCH=0` | 144 |
| Metal with shared BF16 matrices | `BACKEND=metal RESEARCH=1` | 27 |
| Metal with BF16 encoder and Q4_K_M decoder | `BACKEND=metal RESEARCH=1 DECODER_PRECISION=q4_k_m` | 19 |

For Q4_K_M, set `DECODER_DIR` to the managed
`hf:Qwen/Qwen3-8B-GGUF:memorilla-q4-k-m-gguf-bundle-v1` directory. The
launcher enables `ANTFLY_MEMORILLA_METAL_Q4_DECODER` for that setting and
`ANTFLY_MEMORILLA_RESEARCH_BF16_MATRICES` for research runs. Fast prefill
is CUDA-only. The Qwen KV cache remains F32. Research settings change
execution identity and require fresh vectors for the selected encoder.

The private `--hybrid ... --playground` JSONL mode accepts tagged `embed`
and `generate` requests. Only this mode emits diagnostic traces. Run the
page's tests with `python -m pytest zig/pkg/inference/scripts/memorilla/playground`.

## Execution plans

Memorilla and Gemmarilla use the shared [ComputeBackend plan runtime](../../../../../docs/design/inference/plan-execution.md).
Encoder, reader and evidence stages reuse schedules keyed by shape while
binding the current inputs. Each decoder sequence owns a prefill and decode
plan. Decode steps bind the current KV position and never retry a partial
write. Tokenization, evidence policy, citation mapping and answer formatting
run on the host.
