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

Both readers run through the existing `POST /ai/v1/generate` handler and
`Node.generateMessagesDirect`. The server only accepts aliases configured by
its operator. Set `ANTFLY_INFERENCE_MEMORY_READERS` on the inference process
before starting it, or supply `NodeConfig.memory_readers` when embedding a
node. A nonempty node configuration takes precedence. The default list is
empty. Use absolute local paths accessible to the worker.

```sh
export ANTFLY_INFERENCE_MEMORY_READERS='[
  {
    "name":"facts","kind":"gemmarilla","backend":"cuda",
    "encoder":"/models/embeddinggemma-2","decoder":"/models/gemma-4-E4B-it",
    "reader":"/models/gemmarilla/model.safetensors",
    "prompts":"/models/gemmarilla/prompts.json","task":"triviaqa",
    "head":"/models/gemmarilla/span"
  },
  {
    "name":"notes","kind":"memorilla_hybrid","backend":"cuda",
    "encoder":"/models/qwen-encoder","decoder":"/models/qwen-decoder",
    "reader":"/models/memorilla/span","released_reader":"/models/memorilla/stage3"
  }
]'
```

Send a single user message. The first text part is the question. Each
remaining part is one source passage, in retrieval order. Select
`memory:notes` with the same message for the Qwen hybrid reader.

```sh
curl -sS http://127.0.0.1:8090/ai/v1/generate \
  -H 'Content-Type: application/json' -d '{
    "model":"memory:facts","max_tokens":32,"temperature":0,
    "messages":[{"role":"user","content":[
      {"type":"text","text":"Which city hosted the annual research retreat?"},
      {"type":"text","text":"The trustees held their annual budget meeting in Rome, Italy."},
      {"type":"text","text":"The annual research retreat took place in Berlin. The group spent a week in Berlin."}
    ]}]
  }'
```

| Profile kind | Reader inputs | Backends |
| --- | --- | --- |
| `gemmarilla` | Pooled weights, prompts and task. Omit `head` for pooled-only generation. | `cuda`, `native` |
| `memorilla` | Released bundle and stored vectors | `cuda` |
| `memorilla_copy` | Copy bundle, merged encoder and passages | `cuda` |
| `memorilla_hybrid` | Copy or span bundle, a separate `released_reader` and passages | `cuda`, or `metal` for span bundles |

For stored vectors, use a string as the user message content. Serialize
the local Memorilla request object described below into that string. The
outer `max_tokens` caps the inner `max_new_tokens`. The server validates
the producer identity before using supplied vectors.

The existing response contains the answer in `choices[0].message.content`
and token counts in `usage`. Use the local runners for detailed evidence
and token IDs. Server generation is greedy and non-streaming. Batch, tools,
media, prompt caching and checkpoint transfer are unsupported. Each Gemmarilla
alias loads on first use and serializes requests against its resident weights.
Restart the worker to change profiles or reload Gemmarilla weights.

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
