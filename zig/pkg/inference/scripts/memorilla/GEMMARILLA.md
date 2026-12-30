# Gemmarilla in Antfly's native inference runtime

Use [the inference server](README.md#use-the-inference-server) for requests through Antfly. The native `antfly-gemmarilla` runner accepts the four released Gemmarilla
readers. It accepts text, JSONL requests or precomputed vectors. Run the following from the repository root.

```sh
(cd zig && ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" zig build inference-gemmarilla -Doptimize=ReleaseSmall -Dcuda=true -Dmetal=false)
RUN=zig/zig-out/bin/antfly-gemmarilla
```

Use `--cuda` to require the CUDA backend. Omitting it selects the CPU.

## Ask a question

Set `GEMMARILLA` to a local snapshot of [antflydb/Gemmarilla-E4B](https://huggingface.co/antflydb/Gemmarilla-E4B). Use the matching HF SafeTensors directories for `ENCODER` (google/embeddinggemma-2) and `DECODER` (google/gemma-4-E4B-it). The snapshot's config pins the base model and tokenizer hashes. Verify those separately. The command checks reader bytes and architecture compatibility, and loads the base models from local disk.

```sh
"$RUN" --cuda "$GEMMARILLA/model.safetensors" --ask "$ENCODER" "$DECODER" \
  "$GEMMARILLA/prompts.json" triviaqa \
  "Which city hosted the annual research retreat?" \
  "The annual research retreat was hosted in Tokyo, Japan. The researchers gathered in Tokyo for a week of workshops."
```

Pass one question followed by one or more quoted chunks. The result is a JSON object with the reader name, prompt IDs, generated IDs and answer. Loading the full decoder from cold storage can take minutes. Use the persistent session below to amortize startup. The input limit is 4,096 documents with 8,192 framed encoder tokens each. Use smaller collections to fit your memory budget.

The encoder uses SentencePiece with BOS/EOS, the retrieval prefixes and 768-dimensional normalized vectors rounded through FP16. Gemma gets the task system prompt and suffix, with 16 consecutive image placeholders inside the memory delimiters. The prefill replaces those rows after embedding scaling, uses pad ID 0 for their per-layer token identities and runs greedy paged decoding until a stop token or the task budget. Different floating-point kernels can change the generated answer.

## Span selection and copying

The optional copy head needs the source passages and a matching bundle
with `span.json` and `span-head.safetensors`. Set `HEAD` to that directory.
The general reader checkpoint alone supports pooled generation with `--ask`.
Use `--ask-copy` to insert a selected excerpt when the span score clears the
bundle threshold. The span head examines the two highest ranked passages.
The pooled reader still reads the full set.

```sh
"$RUN" --cuda --serve "$GEMMARILLA/model.safetensors" --ask-copy \
  "$ENCODER" "$HEAD" "$DECODER" "$GEMMARILLA/prompts.json" triviaqa <<'JSONL'
{"question":"Which city hosted the annual research retreat?","documents":["The trustees held their annual budget meeting in Rome, Italy.","The annual research retreat took place in Berlin. The group spent a week in Berlin."]}
{"question":"Which city hosted the annual research retreat?","documents":["The trustees held their annual budget meeting in Rome, Italy.","The annual research retreat took place in Lisbon. The group spent a week in Lisbon."]}
JSONL
```

Use `--serve` before the normal command and omit the question and documents on the command line. Send one UTF-8 JSON object per line with a string `question` and a nonempty array of string `documents`. Keep each line under 4 MiB. Responses are ordered, one JSON object per line. A malformed request returns an `error` field. An oversized line terminates the stream. Close stdin to release the weights. This is a local sequential process with no network listener. Each request builds fresh evidence, prompt, and KV state. Only the models, tokenizers and task configuration persist. A session uses one task, one policy and one reader.

For pooled generation use `--ask` and omit the head. For literal extraction without loading Gemma 4 or the pooled reader, set `VERIFIED_HEAD` to a span bundle with a verifier and supply the same JSONL input.

```sh
"$RUN" --cuda --serve --extract-verified "$ENCODER" "$VERIFIED_HEAD"
```

The CUDA path uses the EmbeddingGemma 2 BF16 encoder, the FP32 pooled reader, the FP32 span transformer when enabled, and the Gemma 4 decoder with F16 KV. The span head reads back token states for normalization and rounding. Tokenization, retrieval ranking, span selection, verification and greedy token choice run on the host. Token-state readbacks bypass pooled graph replay.

## Precomputed vectors

For the Gemmarilla reader, store the question vector followed by the document
vectors as contiguous rows of 768 little-endian F32 values. Use the same
encoder and normalization as the text path. The runner writes 16 rows of
2,560 F32 values to standard output. The copy head requires text.

```sh
"$RUN" --cuda "$GEMMARILLA/model.safetensors" input.f32 > memory.f32
```

## Fine-tune the projection on CUDA

The development command trains the final 768-to-2,560 projection and bias
(1,968,640 F32 parameters). The query slots, attention blocks, encoder and
decoder stay frozen. Start with a released Gemmarilla SafeTensors file.
The original reader remains unchanged.

Run from `zig/pkg/inference` with Zig 0.17.0 and CUDA available.

```sh
ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" python3 ../../tools/run_bounded_zig_build.py -- \
  build dev-cli -Ddev-architectures=gpt -Dcuda=true -Dmetal=false
DEV=zig-out/bin/antfly-inference-dev
"$DEV" gpt train-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  evidence.jsonl support.projection --epochs 3 --lr 0.00001
```

Each JSONL line names one file in the precomputed vector format above.
Paths are relative to the process working directory unless absolute.
Keep the question first and preserve the order of the retrieved passages.

```json
{"vectors":"examples/retreat.f32","evidence":[1]}
```

For this example the file contains a question, a distractor and a supporting
passage. Evidence indices start at zero for the first document. Supply at
least one unique supporting passage and at least one distractor. The teacher
uses the frozen base reader on just the supporting passages. The student
sees every passage and minimizes mean squared error over the 16 × 2,560
teacher memory values. This objective measures agreement with the teacher.
Evaluate generated answers separately on held-out documents.

The trainer processes examples in file order with one Adam update per
example, global gradient norm clipping at 1, no weight decay and a default
learning rate of 1e-5. Losses are measured before each update. Use a fresh
output path. `--resume support.projection` loads the learned parameters
and starts fresh optimizer moments. The evidence teacher stays on the
original released weights.

To serve, keep `reader` pointing to the matching released file and set
`projection_adapter` to the absolute path of the output file on the
`gemmarilla` worker profile. Restart the worker. Omit the field to return
to the base reader. The adapter contains a format identifier, the base
reader SHA-256, a payload SHA-256 and the row-major F32 weight followed by
the bias in little-endian order. Checksums detect mismatches and accidental
corruption. Load adapters only from trusted training jobs.

### Supervise the reader with corrected answers

Supply the local Gemma 4 E4B IT directory to switch from evidence distillation
to teacher-forced cross-entropy. Use the exact prompt IDs from the local
pooled runner and tokenize the corrected completion separately using the
matching decoder tokenizer. Include the intended stop token in the answer.

```sh
"$DEV" gpt train-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  answers.jsonl support-qa.projection --decoder "$DECODER" --epochs 2
```

Each line has `vectors`, `prompt_ids` and `answer_ids`. Omit `evidence`.
The prompt must describe the same question as the vector file and contain
one run of 16 placeholders (ID 258880). Keep the prompt within 512 tokens
and the answer within 1–128 tokens. The trainer appends all but the final
answer token to the prompt and scores the answer starting at the last
prompt position. It uses the decoder's scaled text embeddings, replaces
the placeholders with the 16 memory rows and uses pad IDs for their
per-layer token lookup.

The Gemma autodiff graph propagates the answer loss to the input embeddings.
Only the gradients of the memory rows update the reader. The development
path rebuilds the graph per example and transfers embeddings and input
gradients through host memory. Budget for the decoder and its activation
gradients. Check held-out answers before using an adapter in production.

### Initial GB10 checks

A Debug CUDA smoke run used the general reader, one fixed example per
objective and a learning rate of 1e-5. The evidence example used two
documents and selected the second one. After five updates the reloaded
adapter scored 0.628132 MSE, down from 0.647401. The maximum absolute
parameter difference against five PyTorch Adam updates was 1.15e-6 or less.

With a one-document prompt and a two-token answer, the native starting
cross-entropy was 0.2252 (BF16 PyTorch 0.2173). Projection gradient norms
were 3.36 and 3.32 respectively. The native loss after two updates and
reload was 0.1681. Changing only the first target token raised the starting
loss to 6.8742. These are single-example checks of the training path.
They do not measure retrieval quality or generalization.
