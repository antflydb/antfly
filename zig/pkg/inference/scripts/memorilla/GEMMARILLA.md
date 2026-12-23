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
