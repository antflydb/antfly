# Gemmarilla in Antfly's native inference runtime

Use [the inference server](README.md#use-the-inference-server) for requests through Antfly. The native `antfly-gemmarilla` runner accepts the four released Gemmarilla
readers. It accepts text, JSONL requests or precomputed vectors. Run the following from the repository root.

```sh
(cd zig && ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" python3 tools/run_bounded_zig_build.py -- build inference-gemmarilla -Doptimize=ReleaseSmall -Dcuda=true -Dmetal=false)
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

The CUDA path uses the EmbeddingGemma 2 BF16 encoder, the FP32 pooled reader, the FP32 span transformer when enabled, and the Gemma 4 decoder with F16 KV. The encoder uses separate cached plans for pooled vectors and token states. The span head reads back token states for normalization and rounding. Tokenization, retrieval ranking, span selection, the final acceptance decision and greedy token choice run on the host. Optional neural reranking and verification use the compute backend.

### How training uses shared plans

Gemmarilla uses the [inference plan](../../../../../docs/design/inference/plan-execution.md)
for frozen features and serving. For trainable operations, the
[training recorder](../../../../../docs/design/inference/training-graph.md)
captures a differentiable forward through the same op interface. A
`seeded.Session` compiles the forward and backward programs, retains the
activations for one step and accepts the loss gradient at the output.

| Training mode | Recorded operations | Objective |
|---|---|---|
| Reader projection | Final affine layer, including bias | Evidence or answer |
| Full reader | Both blocks, slots, norms and projection | Evidence or answer |
| Span readout | Boundary weights with frozen bias | Start and end positions |
| Full span head | Contextualization and boundary readout | Start and end positions |
| Neural ranker and verifier | Same two linear layers and tanh as serving | Listwise or binary |
| Linear ranker and verifier | Native CPU affine layer | Listwise or binary |

Each trainer keeps the current shape's session. A new document count,
token count or candidate batch size can require a new graph. The projection
always sees 16 slots. Inputs and weights are rebound on each step. The
neural paths keep optimizer state on CUDA. The linear fits use FP32
operations with FP64 normalization and coefficient updates. The trainer
owns labels, loss reductions, clipping and update policy. Plan reuse
does not imply CUDA graph replay.

### Fine-tune span extraction and fit an evidence verifier

Use a local span bundle as `HEAD` and its matching EmbeddingGemma 2
snapshot as `ENCODER`. Build the CUDA dev CLI from `zig/pkg/inference`.

```sh
ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" python3 ../../tools/run_bounded_zig_build.py -- \
  build dev-cli -Ddev-architectures=gpt,embedding_gemma2 -Dcuda=true -Dmetal=false
DEV=zig-out/bin/antfly-inference-dev
```

This workflow runs without
Gemma 4 or a pooled reader. The output is a new directory suitable for
`--ask-copy` and `--extract-verified`.

Supply separate JSONL files for training, verifier calibration and
evaluation. A positive label identifies one exact occurrence using a
zero-based document index and a half-open **UTF-8 byte** range in that
document. A negative requires explicit `"gold":null`. For example, the
following three rows illustrate an answer, missing evidence and a conflict.
Keep variants of one question together in a single split.

```jsonl
{"question":"Who cataloged Yara?","documents":["Yara was cataloged by Kei.","Mira was cataloged by Ana."],"gold":{"document":0,"start":22,"end":25}}
{"question":"Who cataloged Yara?","documents":["Mira was cataloged by Ana."],"gold":null}
{"question":"Who cataloged Yara?","documents":["Yara was cataloged by Kei.","Yara was cataloged by Ana."],"gold":null,"conflict":true}
```

The span trainer reserves conflicts for evaluation. The separate neural
verifier trainer also accepts them in calibration. Include plausible distractors,
wrong relations and missing facts in training and calibration. The
trainer rejects a positive outside the top two retrieved documents,
one that cannot be decoded exactly from token boundaries, or one
longer than 30 tokens. Ensure the label excludes surrounding whitespace.
The commands trim questions and reject ASCII case-insensitive repeats
between splits. Reserve entire question families and source records
separately to catch paraphrases and related examples.

```sh
"$DEV" gpt train-gemmarilla-span --model "$HEAD" train.jsonl cal.jsonl tuned-head \
  --encoder "$ENCODER" --epochs 1 --lr 0.0005
"$DEV" gpt train-gemmarilla-span --model "$HEAD" train.jsonl cal.jsonl frozen-head \
  --encoder "$ENCODER" --epochs 0

"$DEV" gpt train-gemmarilla-span --model "$HEAD" train.jsonl cal.jsonl full-head \
  --encoder "$ENCODER" --full-head --epochs 1 --lr 0.00001

for head in frozen-head tuned-head full-head; do
  "$DEV" gpt eval-gemmarilla-span --model "$head" train.jsonl cal.jsonl test.jsonl \
    --encoder "$ENCODER" > "$head-copy.jsonl"
  "$DEV" gpt eval-gemmarilla-span --model "$head" train.jsonl cal.jsonl test.jsonl \
    --encoder "$ENCODER" --verified > "$head-verified.jsonl"
done
```

One epoch visits rows in file order. Each step minimizes mean start and
end cross-entropy over document tokens plus the learned null position.
CUDA computes contextual features, readout logits, weight gradients
and clipped Adam updates. Zig computes the softmax loss and its logit
gradient on the host. The default mode trains only `out.weight` at
0.0005. Zero epochs freezes the span head and still fits the verifier.

Use `--full-head` to backpropagate through the input projection, both
bidirectional transformer blocks, layer norms, position and document
embeddings, learned null row and boundary readout. The default learning
rate in this mode is 0.00001. Both modes freeze EmbeddingGemma 2, the
copy threshold and the final two biases, which cancel in the boundary
softmaxes. The training forward uses the serving operations with
dropout disabled. Only the most recent token count's differentiation
plan stays resident. The plan accepts document boundaries at runtime.

The trainer serializes the updated tensors and loads them back through
the serving forward before fitting the verifier. A fitted bundle can
serve as the input `HEAD` for another run. Adam moments start fresh.

After tuning, each of the top two documents supplies a candidate using
the serving span search. Valid whole phrases are positive only at the
labeled source occurrence. The verifier fits L2-regularized logistic
regression on the nine serving features, including the null margin,
retrieval similarity and sentence-level question overlap. Calibration
must yield both positive and negative candidates. The decision threshold
is zero log odds. The bundle includes the SafeTensors head, `span.json`
and a `verifier.json` tied to the new head digest. Use a fresh output
path. To use the fitted verifier, pass the directory to
`--extract-verified` as shown above.

The default evaluation measures the raw span and learned copy gate.
`--verified` ranks the two proposals by support and rejects low scores,
fragments, multiple sentences or competing supported answers. Each
summary separates proposed and accepted exact matches, wrong accepted
answers and openings on missing or conflicting evidence. Exact matches
require the correct document, byte offset and literal text. The
verified extractor returns `UNKNOWN` when closed. The copy gate simply
decides whether to show an excerpt to Gemma. These metrics measure
extraction and abstention, independently of generated answer quality.

### Top-K extraction and reranking

Use `--top-k K` with K from 1 to 32. K is a per-passage budget.
These commands measure the frozen head, fit a reranker and evaluate the
new verified policy. The first command can also run without `--verified`
on a head that lacks a verifier.

```sh
"$DEV" gpt eval-gemmarilla-span --model frozen-head train.jsonl cal.jsonl test.jsonl \
  --encoder "$ENCODER" --verified --top-k 32 > oracle.jsonl
"$DEV" gpt train-gemmarilla-span --model frozen-head train.jsonl cal.jsonl ranked-head \
  --encoder "$ENCODER" --epochs 0 --top-k 8
"$DEV" gpt eval-gemmarilla-span --model ranked-head train.jsonl cal.jsonl test.jsonl \
  --encoder "$ENCODER" --verified > ranked.jsonl
```

Search the two highest-similarity passages independently. Enumerate up
to 30 tokens per span using the same start plus end score as copy mode.
Keep only whole, single-sentence spans with literal UTF-8 boundaries.
Whitespace variants of one occurrence share a slot. Equal scores keep
the earliest start, then the earliest end. The same text elsewhere in
the passage has its own slot. K=1 can therefore differ from the original
unfiltered best span.

In evaluation, `--top-k` adds diagnostics from the same forward pass.
Each row includes candidate document, rank, half-open byte range, margin
over null and optional reranker score. Slice the original UTF-8 bytes to
recover the phrase. `oracle_rank` is the exact label's one-based rank
in its passage, or null for a miss or a negative. In the final summary,
`oracle.hits_at_k` and `oracle.recall_at_k` run from 1 through K.
The denominator includes **all** answerable questions, including misses
at retrieval. Rates are null when there are no positives. `retrieved`
counts positives with the right passage in the top two. `raw_exact`
counts exact matches for the single highest-scoring eligible span
across passages. The ordinary policy metrics still measure the actual
proposal and acceptance decision.

During training, `--top-k` adds a listwise linear reranker after head
updates. With `--epochs 0` the encoder and head both stay frozen.
The ranker learns from training questions whose natural candidate pool
contains the exact labeled occurrence and at least one competitor.
It minimizes softmax cross-entropy over both passages together, using
the nine support features, separate start and end margins, byte and word
length, capitalization, digit and numeric-question indicators and
punctuation. This small model fits in Zig on the host. CUDA runs the
encoder and span head. Calibration fits the verifier on each passage's
reranked winner. Empty pools abstain. Different supported winners from
two passages cause a conflict. The highest-ranked winner must itself
pass verification.

A version 2 `verifier.json` stores K and the reranker alongside the
verifier tied to the head digest. Both `--extract-verified` and
`--verified` use it automatically. A different evaluation K requires a
separate fitted policy. Copy mode and version 1 verified selection keep
their existing decisions when diagnostics are requested.

### Train the neural candidate reranker

Use a fresh output directory and the same three splits as the linear
experiment. These commands freeze the head and let both rankers learn
from the same candidate pools.

```sh
"$DEV" gpt train-gemmarilla-span --model frozen-head train.jsonl cal.jsonl neural-head \
  --encoder "$ENCODER" --epochs 0 --top-k 8 --neural-reranker \
  --rank-epochs 12 --rank-lr 0.001
"$DEV" gpt eval-gemmarilla-span --model neural-head train.jsonl cal.jsonl test.jsonl \
  --encoder "$ENCODER" --verified > neural.jsonl
```

`--neural-reranker` requires `--top-k`. The two rank parameters shown
above are the defaults. `--epochs` and `--lr` still control only span
head training. With nonzero head epochs the ranker uses the resulting
head's features. For a comparison of rerankers alone, start from the
same frozen head and pass `--epochs 0` to both runs.

The model first fits the 18-feature linear scorer. A two-layer network
then learns an additive logit correction. Each span contributes its
first state, last state and mean state, taken from the final normalized
span transformer output. The mean includes both endpoints and excludes
the learned null row. The network has 32 tanh units, a hidden bias and
one scalar output. Its zero-initialized output weights reproduce the
linear scores before training. The linear coefficients stay fixed.

Training caches pooled states for eligible questions in host memory.
For the dual head each candidate adds 6 KiB of pooled features. The
encoder and span transformer run once per ranking example. Each rank
epoch visits the cached lists in file order in batches of up to 16
questions. CUDA runs the network, backpropagation and clipped Adam.
Zig computes the listwise softmax and loss gradient on the host.
Each question has equal weight regardless of candidate count. The
verifier then fits on the new passage winners from the calibration split.

The output adds `reranker.safetensors` to the span bundle. The version 3
`verifier.json` records its SHA-256 alongside the head digest, K and
linear weights. `--verified` and `--extract-verified` load the neural
network automatically. Evaluation reports its digest under
`oracle.neural_sha256`. The emitted candidate ranks still reflect the
span head ordering. The reranking scores include the neural correction.
The original copy path and earlier verifier bundles do not request
hidden-state readback.

### Train the contextual evidence verifier

Start with a fitted K-best bundle, either linear (v2) or neural (v3).
The verifier learns whether the chosen occurrence is supported. It
keeps the encoder, span head, K and candidate scores fixed. Use a new
output directory and the same training manifest used to fit the ranker.

```sh
"$DEV" gpt train-gemmarilla-verifier --model neural-head train.jsonl cal.jsonl verified-head \
  --encoder "$ENCODER" --min-support 0.5
for head in neural-head verified-head; do
  "$DEV" gpt eval-gemmarilla-span --model "$head" train.jsonl cal.jsonl test.jsonl \
    --encoder "$ENCODER" --verified --warmup 8 > "$head-timed.jsonl"
done
"$RUN" --cuda --serve --extract-verified "$ENCODER" verified-head
```

The first manifest checks for question overlap. Only calibration rows
supply verifier gradients. Each passage contributes at most one winner.
The exact labeled document and byte range receive a positive target.
Other occurrences, wrong spans and winners on missing or explicitly
conflicting rows receive negative targets. Fitting requires both classes.
This supervision measures exact span support and can penalize valid
aliases or repeated facts. Keep the test split out of threshold selection.

The network reads the start, end and mean states from the same span
forward pass plus 24 features covering evidence, answer shape, rank
and competition within the passage. It scores both winners in one batch
with 32 tanh units. Training uses 24 passes over cached rows in batches
of up to 32, binary cross-entropy and clipped Adam at 0.002. CUDA runs
the network, backpropagation and optimizer. Zig computes the loss and
output gradient on the host.

The version 4 bundle adds `verification.safetensors` and its SHA-256
in `verifier.json`. The neural logit controls acceptance. The default
`--min-support 0.5` is a sigmoid cutoff stored as a zero logit. Scores
are uncalibrated. A weak winning span closes the gate, even when the
runner-up is strong. Different answers close it if both winners have
support under the original linear policy or both pass the neural cutoff.
For conflict detection the neural cutoff is capped at 0.5 so raising
the acceptance threshold cannot reopen a conflict seen at 0.5.
The original weights and `linear_threshold` implement the linear veto.
The extractor returns `UNKNOWN` when the gate closes. Evaluation records
the digest in `oracle.verification_sha256`.

`--warmup N` enables per-request timings after N unmeasured requests
from the start of the held-out file. Zero enables timing immediately.
All rows count toward the final metrics. The summary reports nearest-rank
p50 and p95 across all measured requests, including missing evidence.
The row's `timing` object reports wall time in milliseconds for pooled
question and document encoding, question-conditioned passage encoding,
the span head including readback, candidate extraction and ranking,
verification and the entire service call. These are host boundaries
without extra device synchronization. The total includes request checks
and evidence formatting. It excludes model loading, database retrieval,
JSONL processing and Gemma generation.

## Precomputed vectors

For the Gemmarilla reader, store the question vector followed by the document
vectors as contiguous rows of 768 little-endian F32 values. Use the same
encoder and normalization as the text path. The runner writes 16 rows of
2,560 F32 values to standard output. The copy head requires text.

```sh
"$RUN" --cuda "$GEMMARILLA/model.safetensors" input.f32 > memory.f32
```

## Fine-tune the reader on CUDA

By default the development command trains the final 768-to-2,560 projection and bias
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

To serve a projection, package the matching released weights as
`module/model.safetensors` and the trained file as `module/reader.projection`.
Set `reader_tuning` to `"projection"` in the installed memory module's
root `config.json`. Omit the field for the base reader. Publish each
configuration as its own immutable module using the
[checkpoint layout](../../../../../docs/design/inference/memory-modules.md#publishing-a-checkpoint).
The adapter contains a format identifier, the base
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

The frozen Gemma decoder uses a separate `CompiledTrainSession` with the
CUDA graph executor. The trainer reuses the session while sequence length,
answer length and counterfactual weight match. It binds prompt IDs, answer
targets and optional rival indices at runtime. Only the 16 memory rows
and their gradients cross between the reader and decoder through host
memory. Budget for the decoder and its activation gradients. Check held-out
answers before using an adapter in production.

### Train on counterfactual question pairs

Give the reader the same ordered passages twice. Change the question
so the other passage supplies the answer. For example, use one passage
about a symposium in Rome and a second about a workshop in Riga.
Ask where each event took place. Keep both rows together when shuffling
and hold out whole passage collections before training.

Use two consecutive answer-supervision records per pair. Each file must
contain its own question vector followed by at least two document vectors.
The two files must have identical document rows in the same order. The
prompt IDs, question vectors and answer token sequences must differ.
Keep the prompt template fixed and verify that each label is supported by
its intended passage. The trainer can check only the structure of the pair.
Use the same tokenizer and include the final stop token, especially when
one answer is a prefix of the other. Omit `evidence` during training.

```sh
"$DEV" gpt train-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  train-pairs.jsonl paired.safetensors --decoder "$DECODER" --full-reader \
  --counterfactual-weight 1 --epochs 1 --lr 0.00001
```

Each row gets the usual mean answer cross-entropy and one Adam update.
The added term is a two-class cross-entropy at the first token where the
answers differ. The decoder has seen the same answer prefix up to that
point. With correct logit `z`, alternative logit `r` and weight `w`, the
additional loss is `w * log(1 + exp(r - z))`. It uses the existing logits
from that row's decoder pass. Later tokens still receive ordinary answer
supervision. The second row reverses the roles of the answers.

Set `--counterfactual-weight 0` to check the pair structure and run an
ordinary answer-supervised control on the same rows in the same order.
Omitting the flag keeps independent examples. Both projection and full
tuning accept finite nonnegative weights. Compare held-out answers across
weights because the logged training losses include different terms.

### Train the whole reader

Add `--full-reader` to either objective. This trains all 18,523,648 F32
parameters, including the learned slots, question conditioning, document
normalization, both attention and feed-forward blocks, final normalization
and memory projection. The encoder, decoder and evidence teacher remain
frozen. Training uses the deterministic serving forward pass with dropout
disabled. The trainer differentiates it once per document count and reuses
the most recent graph while that count stays the same.

```sh
"$DEV" gpt train-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  evidence.jsonl support.safetensors --full-reader --epochs 3

"$DEV" gpt train-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  answers.jsonl support-qa.safetensors --full-reader --decoder "$DECODER" \
  --resume support.safetensors
```

Full-reader output is a SafeTensors file with the 37 original tensor names
and shapes. The trainer rejoins the three attention projections and their
biases when saving. Use `--resume` with the same training mode and released
base. This restores weights and starts Adam with fresh moments.

To serve a full checkpoint, keep the original release at
`module/model.safetensors` and place the output at
`module/reader.safetensors`. Set `reader_tuning` to `"full"` in the
memory module's root `config.json`. The loader checks the original
header and verifies the SHA-256 hashes of the base and the trained payload
in the metadata. Rewriting the file with a different serializer can change
its header and invalidate it. Only use trusted checkpoints.

To include the CUDA training and serving round trip in the focused tests,
set `ANTFLY_TEST_GEMMARILLA_READER` to the released file before running
`test-inference` with `-Dtest-architectures=gpt -Dcuda=true -Dtest-filter=Gemmarilla`.

## Evaluate held-out examples

Reserve questions before fitting. Use a development split to choose the
learning rate and epoch count. Save the final held-out split for a single
comparison after those decisions. Keep alternate prompts, paraphrases and
counterfactuals from the same question family on one side of the split.

Run the same precomputed inputs through the release and either or both
trained readers. The first JSONL file is the training manifest used to
check overlap. Concatenate the training manifests if a checkpoint was
warm-started or the readers saw different training examples.

```sh
"$DEV" gpt eval-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  train.jsonl heldout.jsonl --projection support.projection \
  --full-reader support.safetensors --decoder "$DECODER" --max-tokens 32 \
  > comparison.jsonl
```

The checkpoint flags are optional. Use the released file that matches
the checkpoints. Supply one or both types of label on each held-out line.

- `vectors` and `evidence` measure memory MSE against the **released**
  reader given only the supporting passages. Lower is better. Omit
  `--decoder` when evaluating evidence alone.
- `vectors`, `prompt_ids` and `answer_ids` measure generated answer quality.
  Use the same format as answer supervision. Generation is greedy, with
  fresh KV state and a fixed cap of 64 tokens by default. References
  never condition the greedy answer. The scorer strips terminal stop IDs, folds
  ASCII case, removes ASCII punctuation and English articles, and
  collapses whitespace. It preserves article-only labels such as "A".
  Exact match compares normalized strings. F1 counts overlapping words,
  including repeats up to their frequency in the reference. One reference
  is supported per question.
- For both metrics on the same example, include all four fields. Only
  evaluation accepts both label types together.

The command rejects exact training question vectors or matching nonempty
prompt ID sequences in the held-out file, and duplicate full vector inputs
within it. It counts rows sharing at least one exact training passage in
`shared_passage_examples`. Shared documents are allowed because multiple
questions may use one corpus. Checks depend on the supplied training
manifest and byte-identical inputs. Check source IDs and near duplicates
separately, especially after changing tokenizers or encoders.

Standard output contains one JSON record per example and model, followed
by one summary per model on success. Discard partial output on failure.
Indices start at one. No raw prompts, answers or vectors are logged.
The summaries average over labeled examples separately for each metric.
Missing means are null. `fixed` and `regressed` count exact-match gains
and losses relative to the release. `lower_mse` and `higher_mse` count
memory improvements and regressions. Inspect both directions before
promoting a checkpoint.

### Evaluate counterfactual pairs

```sh
"$DEV" gpt eval-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  train-pairs.jsonl test-pairs.jsonl --decoder "$DECODER" --max-tokens 32 \
  --control-reader control.safetensors --full-reader paired.safetensors \
  --counterfactuals > pairs-scores.jsonl
```

The optional `--control-reader` loads a second full checkpoint. The labels
`released`, `control` and `full` identify the three readers in the JSONL
output. Individual gains and regressions always use the release as the
baseline. Omit `--counterfactuals` to evaluate independent examples with
the same three readers.

Pair evaluation expects adjacent records as in training and rejects
references that normalize to the same text. The summary's
`counterfactuals` object counts pairs with both, one or neither answer
correct. Two additional diagnostics overlap those counts.
`same_prediction` counts identical normalized outputs, including two
empty responses. `swapped` counts pairs where each output exactly matches
the opposite reference.

The paired run also measures preference at the first differing answer
token. Each example's `logit_margin` is the correct token's logit minus
the alternative's logit. A positive margin counts toward
`preferred_answers`. Ties are separate. `both_preferred` requires a
positive margin in both directions and `mean_ranking_loss` averages the
unweighted two-class loss across individual answers. When the answers
share leading tokens, a separate prefill supplies only their common
prefix. Greedy generation always starts from the unmodified prompt.
A positive margin can still lead to an incorrect answer if a third
token has a higher score or the completion goes wrong later.

### Compare pooled and hybrid fact recall

Build the dev CLI with both architectures. Use the same frozen encoder,
dual-layer span bundle and decoder for the entire comparison. This mode
runs the released reader and one full checkpoint with and without the
learned gate used by `--ask-copy`.

```sh
# From zig/pkg/inference
ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" python3 ../../tools/run_bounded_zig_build.py -- \
  build dev-cli -Ddev-architectures=gpt,embedding_gemma2 -Dcuda=true -Dmetal=false -Doptimize=ReleaseFast
DEV=zig-out/bin/antfly-inference-dev
"$DEV" gpt eval-gemmarilla --model "$GEMMARILLA/model.safetensors" \
  train-pairs.jsonl heldout-text.jsonl --full-reader control.safetensors \
  --decoder "$DECODER" --encoder "$ENCODER" --span-head "$HEAD" \
  --prompts "$GEMMARILLA/prompts.json" --task triviaqa --max-tokens 32 \
  --counterfactuals > hybrid-scores.jsonl
```

Add a `question` string and a `documents` array of strings to each
answer-labeled held-out row. Keep documents in vector order. The evaluator
checks the original vectors for split overlap and pair consistency, then
re-encodes the text in every arm. This can change pooled results relative
to offline embeddings. The pooled prompt must match `prompt_ids` exactly.
The evaluator checks document counts and identical ordered text within
each pair. Verify text-to-vector provenance when preparing the manifest.
Optional `evidence` indices label supporting documents. Omit
`--counterfactuals` for independent questions.

Read the four summaries together. For each reader, `fixed` and `regressed`
compare hybrid answers to that reader's pooled answers. Paired runs
report how often **both** answers were correct. This mode measures
generation without a teacher-forced logit probe or evidence MSE.

- `span_exact` and `mean_span_f1` score every proposed span, including
  rejected ones. `document_hits` counts selections of labeled documents.
- `opened` counts inserted excerpts and `opened_exact` counts those with a
  correct proposed span. `opened_supported` counts inserted excerpts that
  contain the literal reference as a whole phrase. `answered_supported`
  counts how often Gemma also answered those questions correctly.
- `latency` reports mean and nearest-rank p50 and p95 in milliseconds.
  Each arm warms up once on the first question. The starting arm rotates
  every question. Timing includes native encoding, any span selection,
  memory generation and greedy decoding through the task or CLI token
  cap, whichever is smaller. It excludes startup, scoring and JSON output.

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

### Full-reader GB10 checks

On the same two-document evidence fixture, full-reader MSE fell from
0.647401 to 0.382933 after five updates and reload. The PyTorch reference
used the released reader in evaluation mode, the same frozen target, Adam
at 1e-5 and global norm clipping at 1. Across all 18,523,648 parameters the
maximum absolute difference was 1.69e-6 or less. The CUDA trainer also
completed a step with 4,096 documents using repeated passages.

On the one-document answer fixture, the native full-reader run started at
0.2229 cross-entropy with gradient norm 5.80. The BF16 PyTorch decoder gave
0.2173 and 6.06. After two native updates the reloaded checkpoint scored
0.0936. The projection and full-reader paths use different CUDA operations
for the reader forward pass, so their initial answer losses can differ.
These figures describe individual training examples. Use a separate test
set for model selection.

### Held-out pilot on GB10

Starting from the general release, train one projection and one full
reader for a single pass over the same 32 SQuAD v2 training questions
with evidence distillation and the default Adam settings. The evaluation
uses 48 other questions from the validation split and 12 synthetic pairs.
In each pair the ordered passages stay fixed while the question switches
which entity to answer about.

The source was a local cache from the Gemmarilla semantic evidence study.
Take original examples in cache order with two to eight passages and a
reference of at most six words. Require the answer as a case-insensitive
substring of exactly one passage and use that passage as a proxy label.
Skip repeated questions and reused SQuAD passages. The synthetic pairs
are the first 12 entity/swap pairs from seed 9417, with passage order
aligned. There was no exact vector overlap with training for either
questions or passages. The earlier study used different passage selection
for training and validation. This subset is deliberately small and
answerable, so the numbers cannot be compared to official SQuAD scores.

Use the released EmbeddingGemma 2 preprocessing with FP16-rounded
vectors, the release's TriviaQA prompt for short answers, Gemma 4 E4B IT
and a 32-token cap. Training and evaluation ran in native Zig/CUDA.
The offline input preparation used the local PyTorch encoder. An
independent PyTorch run checked each reader's memory MSE.

| Reader | SQuAD MSE ↓ | SQuAD exact | SQuAD F1 ↑ | Paired MSE ↓ | Paired exact | Both answers correct |
|---|---:|---:|---:|---:|---:|---:|
| Released | 0.42035 | 7/48 | 0.3344 | 0.22875 | 2/24 | 0/12 |
| Projection | 0.41660 | 7/48 | 0.3094 | 0.22829 | 2/24 | 0/12 |
| Full reader | 0.38410 | 8/48 | 0.3469 | 0.23230 | 2/24 | 0/12 |

Across all 216 outputs, native and PyTorch memory MSE differed by less
than 2.7e-7 per example. The full reader corrected one SQuAD miss and
lost no exact matches. Its mean F1 change was +0.0125, with a 95% paired
bootstrap interval of −0.025 to +0.0625 (10,000 resamples, seed 126).
The projection improved MSE on all 48 questions while mean F1 fell.
The paired test gives no evidence that either checkpoint improves
selection between competing facts. Keep the released reader as the
default until a larger independent answer evaluation supports a change.

### Answer-supervised counterfactual pilot on GB10

We started two full readers from the general release and trained both
on the same 24 synthetic question pairs, one pass in identical order.
Each used Adam at 1e-5 with a frozen Gemma 4 E4B IT decoder. The control
used ordinary answer cross-entropy. The other reader added the ranking
term with weight 1. Setting the weight to zero reproduced the original
control checkpoint byte for byte after 48 updates.

The local semantic evidence study's seed 9417 supplied the entity and
swap examples. We used groups 12–35 for training and 36–59 for a fresh
evaluation. Both questions used the first member's passage order.
Groups 0–11 and the SQuAD sample from the earlier pilot served as
regression checks. There were no repeated question vectors, passage
vectors or prompts across training and evaluation. We used the same
offline vector preparation, short-answer prompt and generation settings
as the earlier pilot.

| Reader | Fresh exact | Both correct | Same prediction | Earlier pairs exact | SQuAD exact | SQuAD F1 |
|---|---:|---:|---:|---:|---:|---:|
| Released | 4/48 | 0/24 | 12/24 | 2/24 | 7/48 | 0.3344 |
| Answer supervision | 7/48 | 1/24 | 8/24 | 3/24 | 8/48 | 0.3385 |
| Answer supervision + ranking | 7/48 | 1/24 | 11/24 | 3/24 | 8/48 | 0.3552 |

The two tuned readers got exactly the same questions right on all three
splits. All seven correct answers on the fresh set were city names that
occurred as training labels. Fifteen of 16 city labels repeated. No
producer names or catalog numbers repeated, and all three readers missed
all 32 of those questions. These results leave open how much the readers
learned about selecting evidence versus reusing familiar answers.

On the 48 fresh questions, the released reader preferred the correct
token over the alternative 21 times, ordinary answer supervision 27
times and ranking 25 times. The corresponding counts for preferring the
correct token in both directions were 0, 3 and 2 of 24 pairs. Mean binary
loss was 1.9862, 1.6737 and 1.6457 respectively. Ranking at weight 1
slightly reduced average binary loss while increasing repeated predictions
relative to the control. Keep it optional. Future comparisons should hold
out answer strings as well as question families and measure exact copying
of novel names and identifiers.

### Frozen span head on GB10

We reran the pilot with the general release and the answer-only control
checkpoint. Both used native CUDA EmbeddingGemma 2, the same Gemma 4 E4B IT
decoder, the `triviaqa` prompt and a 32-token cap. The hybrid arms added
the frozen `dual16.v2` head with its original bundle threshold of
-5.67578125. The local head weights had SHA-256
`39ea196c798da26ed349aec6840432b7225f1146fec0cc4290f8d5b697728ef6`.
No evaluation IDs appeared in the head's 24,000 training or 638
calibration records. These are repeated reader evaluations, so use the
results for diagnosis. Exact ID checks cannot rule out near duplicates.

| Reader | Fresh exact | Both correct | Earlier pairs exact | SQuAD exact | SQuAD F1 |
|---|---:|---:|---:|---:|---:|
| Released pooled | 4/48 | 0/24 | 2/24 | 7/48 | 0.3094 |
| Released hybrid | 37/48 | 13/24 | 19/24 | 20/48 | 0.5511 |
| Answer-tuned pooled | 7/48 | 1/24 | 3/24 | 8/48 | 0.3552 |
| Answer-tuned hybrid | 38/48 | 14/24 | 19/24 | 21/48 | 0.5615 |

Both hybrids recovered 9/16 unfamiliar names and 14/16 catalog numbers.
Both pooled readers missed all 32. Tuning added one city to the released
hybrid's 14/16. On SQuAD the excerpt fixed 15 answers and lost two for
each reader. These small differences between readers give little reason
to prefer the tuned checkpoint.

| Set | Selected supporting document | Exact proposed span | Gate opened | Inserted excerpt contained reference | Tuned hybrid correct given that excerpt |
|---|---:|---:|---:|---:|---:|
| Fresh | 33/48 | 32/48 | 47/48 | 33/48 | 33/33 |
| Earlier pairs | 18/24 | 18/24 | 24/24 | 18/24 | 18/18 |
| SQuAD | 44/48 | 10/48 | 48/48 | 29/48 | 19/29 |

We also replaced each fresh question's supporting document in place
with a different example from the same category, leaving two distractors.
We verified that the queried entity and answer were absent. With no
support, the gate still inserted an excerpt 47/48 times. Even the raw
span score beat the null score 41/48 times. A closed copy gate falls
back to pooled generation. This experiment measures excerpt admission.
Evaluate abstention with an evidence verifier on matched missing and
conflicting facts before relying on this policy for grounded answers.

The table gives end-to-end p50 / p95 in milliseconds for one warm
ReleaseFast pass using pinned Nix Zig 0.17.0 on GB10. Each question ran
once per configuration after warm-up.

| Reader | Fresh | Earlier pairs | SQuAD |
|---|---:|---:|---:|
| Released pooled | 316 / 496 | 253 / 414 | 272 / 731 |
| Released hybrid | 283 / 462 | 261 / 374 | 324 / 715 |
| Answer-tuned pooled | 300 / 532 | 247 / 356 | 273 / 828 |
| Answer-tuned hybrid | 302 / 454 | 263 / 374 | 297 / 804 |

Output lengths varied. For example, on the fresh set the released
reader averaged 4.44 generated tokens pooled and 3.94 with excerpts.
Shorter answers can offset span selection costs. The small samples
make tail latency particularly noisy.

### Span readout and verifier pilot on GB10

We used the same dual-layer head and native CUDA encoder with the
semantic study's seed 9417. Groups 12–35 provided 192 training rows,
60–75 provided 128 verifier calibration rows and 76–99 supplied 216
held-out rows. Each group contributed four positives and four negatives
covering missing entities, mismatched roles and crossed facts. Each
held-out group also included a contradiction. We kept both questions
in each entity/swap pair in the same passage order. No test passage
appeared in either fitting split, although 32 of 96 positive test labels
recurred. The test templates are familiar.

The tuned head used one pass of 192 updates at 0.0005. For each head
we fitted a separate verifier on 224 valid candidates. The original
gate kept its threshold of -5.67578125. Verification can change the
proposed span because it scores the best span from each passage.

| Head and policy | Exact proposal / 96 | Accepted exact / 96 | Accepted wrong / 96 | Missing opened / 96 | Conflict opened / 24 |
|---|---:|---:|---:|---:|---:|
| Frozen copy | 63 | 61 | 30 | 89 | 24 |
| Tuned copy | 67 | 58 | 17 | 69 | 21 |
| Frozen verified | 79 | 79 | 0 | 0 | 0 |
| Tuned verified | 78 | 78 | 0 | 0 | 0 |

With the original gate, tuning improved raw span selection while
rejecting more correct spans. Verification produced the largest gain
on these short examples. Both verified configurations abstained on all
120 missing and conflicting cases. This small synthetic test does not
establish a zero error rate on other questions.

Transfer to longer passages was weak. On the earlier 48 answerable
SQuAD questions, the frozen head proposed 9 exact occurrences and the
tuned head proposed 7. Each verified configuration accepted one exact
answer and two incorrect spans, abstaining on 45. Here we scored the
first labeled occurrence in the supporting document with literal byte
matching. The earlier hybrid evaluation used normalized text matches.

In a separate check we held the tuned weights fixed and added 128
answerable SQuAD examples to verifier calibration. On 44 additional
SQuAD questions with disjoint passages, both verifiers proposed 8 exact
spans and accepted just one. Incorrect acceptances rose from 3 to 4.
The mixed verifier still accepted 78 correct synthetic answers and
rejected all synthetic negatives and conflicts. Keep the original
serving defaults. Before deploying a fitted verifier, check exact
proposal recall, coverage and false acceptances on the target corpus.
A verifier cannot recover a fact absent from its candidates.

### Full span transformer on GB10

We compared the same dual-layer checkpoint frozen, with readout tuning
and with `--full-head`. Each tuned head trained for one pass in the same
seed-51 shuffled order. Readout tuning used 0.0005 and full tuning used
0.00001. These are the two default recipes, so this comparison does
not isolate learning rate from training scope. The CUDA quality run
used pinned Nix Zig 0.17.0 in Debug mode.

The training manifest contained 64 answerable examples each from
SQuAD v2, TriviaQA and DROP, 48 controls with the supporting passage
removed and 96 synthetic examples from groups 12–23. Each head got
a separate verifier fitted on the same 248 calibration rows, including
120 natural-language examples and controls and 128 synthetic cases
from groups 60–75. No exact questions or passages crossed splits.

We reserved 32 more questions per natural-language source from the
local semantic study's training cache and tested each with and without
the supporting passage. The positive examples all had two passages,
one unique token-aligned answer of at most six words and no ID overlap
with the original head's training or calibration index. Removing that
passage leaves a single distractor. The numbers apply to this filtered sample only.

| Head and policy | Correct document / 96 | Exact proposal / 96 | Accepted exact / 96 | Accepted wrong / 96 | Missing opened / 96 |
|---|---:|---:|---:|---:|---:|
| Frozen copy | 78 | 20 | 19 | 71 | 65 |
| Readout copy | 80 | 19 | 19 | 74 | 76 |
| Full copy | 79 | 18 | 18 | 75 | 69 |
| Frozen verified | 73 | 17 | 5 | 1 | 0 |
| Readout verified | 74 | 17 | 4 | 2 | 0 |
| Full verified | 75 | 17 | 3 | 3 | 0 |

The copy policy scores the proposed span here. Gemma can still recover
an answer from a larger excerpt. The table does not measure generation.
With the full head and verifier, 75 proposals came from the supporting
passage but only 17 selected the labeled text. The verifier rejected
14 of those 17. Both candidate selection and verification limit recall.

On the earlier synthetic test, verified extraction accepted 79, 81
and 80 correct answers out of 96 for frozen, readout and full tuning
respectively. All three rejected all 96 missing cases and 24 conflicts.
On the earlier 92 SQuAD questions, all three proposed 18 exact
occurrences under verification. Frozen and readout each accepted two
correctly, full tuning accepted three and all accepted six incorrect
spans. Keep the released head as the default.

For the CUDA training regression test, set
`ANTFLY_TEST_GEMMARILLA_SPAN` to the input head directory. The focused
Gemmarilla tests compare training and serving logits before and after
a checkpoint round trip, vary document boundaries at constant sequence
length, exercise both attention blocks and check the null target.
Also set `ANTFLY_TEST_GEMMARILLA_ENCODER` to the EmbeddingGemma 2
directory to exercise pooled and token attention together on two
successive passages using the same CUDA service. Run from `zig/pkg/inference`
with both architectures enabled.

```sh
ZIG_GLOBAL_CACHE_DIR="$PWD/.zig-cache/global" python3 ../../tools/run_bounded_zig_build.py -- \
  build test-inference -Dtest-architectures=gpt,embedding_gemma2 -Dcuda=true \
  -Dmetal=false -Dtest-filter=Gemmarilla
```

### Top-K candidates on GB10

We froze the dual-layer checkpoint and reused the 336 training rows,
248 calibration rows and held-out splits from the full span experiment.
The Debug CUDA run used pinned Nix Zig 0.17.0. Adding K=32 diagnostics
to the original verifier reproduced the selected document, margin,
verification, exact-match and acceptance decisions on all 500 rows.

The table counts answerable examples where the labeled occurrence
appeared among the first K eligible spans of the correct passage.

| Evaluation set | Questions | K=1 | K=4 | K=8 | K=16 | K=32 |
|---|---:|---:|---:|---:|---:|---:|
| Natural language | 96 | 22 | 48 | 57 | 68 | 73 |
| Synthetic facts | 96 | 83 | 94 | 96 | 96 | 96 |
| Earlier SQuAD | 92 | 20 | 35 | 45 | 58 | 67 |

On the natural-language split the correct passage was available in
all 96 cases. K=8 found 16 of 32 DROP, 18 of 32 SQuAD v2 and 23 of
32 TriviaQA answers. The highest-scoring eligible span across passages
matched exactly on 20 questions before reranking.

We fitted independent rankers at K=1 and K=8, then added an exploratory
K=32 run. The training pools yielded 91, 172 and 209 eligible questions
with 182, 2,631 and 12,054 candidates respectively. Each verifier used
440 passage winners from the calibration split. Changing K also changes
which training questions supply gradients and which spans calibrate the
verifier. The following numbers compare complete policies.

| Verified policy | Natural exact proposals | Natural accepted correct / wrong | Synthetic accepted correct / wrong | Earlier SQuAD accepted correct / wrong |
|---|---:|---:|---:|---:|
| Original | 17 | 5 / 1 | 79 / 0 | 2 / 6 |
| Reranked K=1 | 19 | 5 / 1 | 83 / 3 | 2 / 7 |
| Reranked K=8 | 21 | 5 / 3 | 95 / 0 | 3 / 8 |
| Reranked K=32 | 22 | 6 / 4 | 95 / 0 | 3 / 8 |

All four policies rejected all 96 natural missing-evidence cases,
96 synthetic missing cases and 24 synthetic conflicts. At K=8, only
one of the 21 exact natural proposals came from below the first rank
in its passage, compared with 12 of 95 synthetic proposals. At K=32
the natural pool contained 73 answers, the ranker selected 22, and
the verifier accepted six of those. Wider search exposes substantially
more answers than this linear ranker recovers. Keep reranking opt-in
and check acceptance errors on a separate target-domain split before
deployment. These are extraction results on filtered examples. The
experiment did not run Gemma generation.

### Neural candidate study on GB10

We held the dual16.v2 head and encoder fixed and paired each neural
run with a linear run at the same K. Both used the 336 training and
248 calibration rows from the previous experiment. The neural network
added 49,216 FP32 parameters. Each run used 12 passes at 0.001 with
pinned Nix Zig 0.17.0 in Debug mode. The 172 K=8 training lists yielded
132 optimizer steps. The 209 K=32 lists yielded 168. The matched runs
shared identical linear coefficients, head digest, eligible candidate
occurrences, raw scores and oracle counts. Calibration fitted a separate
verifier on each policy's passage winners.

We also reserved 96 additional questions per source from the local
semantic training cache using the same short-answer and alignment
filters. Each had a support-removed control. The 288 positives contained
285 distinct lowercased answer strings. Their labels were absent from
the earlier span-study splits, including training and calibration.
Exact questions and passages were disjoint. This check concerns the
local experiment and cannot establish novelty to pretrained models.
These filtered rows are not official benchmark validation splits.

On the 288 new questions, the gold occurrence was available for 185
at K=8 and 236 at K=32. The table counts the single proposed occurrence
before verification, correct and wrong acceptances on answerable rows,
and openings on the separate 288 missing-evidence controls.

| Policy | Exact proposal | Accepted correct | Accepted wrong | Missing opened |
|---|---:|---:|---:|---:|
| Original verified | 66 | 2 | 10 | 1 |
| Linear K=8 | 80 | 5 | 14 | 1 |
| Neural K=8 | 89 | 6 | 13 | 1 |
| Linear K=32 | 76 | 3 | 19 | 1 |
| Neural K=32 | 89 | 6 | 16 | 1 |

At K=8 the network gained 21 exact proposals and lost 12 relative to
the linear scorer. At K=32 it gained 23 and lost 10. For both neural
runs the verifier rejected 83 of 89 correct proposals for insufficient
support. On the previous 96 natural questions the neural and linear
K=8 scorers each proposed 21 exact spans. The neural policy accepted
four correctly and four incorrectly, versus five and three for linear.
On the earlier 92 SQuAD examples the neural K=8 scorer proposed 21
exact spans versus 25 for linear. Both accepted three correctly and
eight incorrectly. On synthetic facts both neural runs accepted 94
of 96 correctly versus 95 for their linear controls. All four rejected
all 96 synthetic missing cases and 24 conflicts with zero wrong answers
accepted on the synthetic positives.

#### Larger training and calibration splits

An exploratory K=8 comparison added 384 DROP, 384 SQuAD and 40
TriviaQA training questions. We added 96, 96 and 12 questions
respectively for calibration, each paired with a support-removed
control. Of 1,144 training rows, 682 had an exact candidate and at
least one competitor. The 656 calibration rows supplied 1,052
passage winners. We kept the same network and optimizer settings.
The new questions’ answer strings remained separate from training and
calibration labels. Both training and calibration changed, so compare
the two scorers within this experiment.

| Expanded K=8 policy | Exact proposals / 288 | Accepted correct | Accepted wrong | Missing opened / 288 |
|---|---:|---:|---:|---:|
| Linear | 78 | 4 | 15 | 1 |
| Neural | 91 | 6 | 12 | 1 |

The network gained 20 exact proposals and lost seven. Both policies
picked the correct passage 247 times. The verifier rejected 85
of the 91 exact proposals. On the previous 96 natural questions both
proposed 24 exact spans. On synthetic facts the linear policy accepted
94 exact answers and the neural policy accepted 93, with no wrong
acceptances, missing openings or conflict openings. Keep the neural
scorer opt-in. The evidence verifier needs a separate evaluation of
which correct candidates it rejects and which wrong ones it accepts
before these extraction gains can justify a change in serving defaults.
These experiments used direct extraction without Gemma generation.

### Contextual verifier study on GB10

We reused the two expanded K=8 policies above. The original 656
calibration rows gave 1,052 winners per policy, with 159 positives
for linear ranking and 167 for neural ranking. The contextual verifier
added 49,984 FP32 parameters to each. We used the same frozen rankers
for all comparisons. The verifier can change accepted recall, while
the candidate oracle and exact proposals stay fixed.

An initial version replaced the linear support decision entirely.
It opened on two of the 24 synthetic conflicts with linear ranking
and one with neural ranking. On the latter, the two neural logits
were 2.51 and -0.26. Even a cutoff of 0.9 admitted the first answer.
Both original linear scores were positive. We kept the original
conflict veto after seeing these failures, so the conflict set now
serves as a regression check. A fresh set is needed to estimate
generalization to new conflicts.

On the 288 held-out short answers, all rankers saw the same 185 gold
occurrences at K=8. We counted correct and wrong acceptances on those
288 questions, plus openings on their 288 support-removed controls.
The strict and standard contextual runs used identical network bytes.

| Ranker | Verifier | Exact proposal | Accepted correct | Accepted wrong | Missing opened |
|---|---|---:|---:|---:|---:|
| Linear | Linear | 78 | 4 | 15 | 1 |
| Linear | Contextual 0.5 | 78 | 12 | 22 | 4 |
| Neural | Linear | 91 | 6 | 12 | 1 |
| Neural | Contextual 0.5 | 91 | 18 | 23 | 5 |
| Neural | Contextual 0.9 | 91 | 6 | 6 | 2 |

With the neural ranker at 0.5 the verifier kept all six previous correct
acceptances and recovered 12 more. It rejected 73 correct proposals.
Of the 23 wrong acceptances, 17 selected disjoint text in the right
passage, four partially overlapped the label and two selected the
wrong passage. All five missing openings came from TriviaQA controls.
On the previous 96 natural questions, accepted correct / wrong changed
from 4 / 5 to 8 / 9. On the 92 earlier SQuAD examples it changed from
3 / 8 to 6 / 9.

Keep the contextual verifier opt-in. The exact-occurrence metric shows
a recall gain at 0.5, with more unsupported answers. At 0.9 the model
halved incorrect acceptances on the 288 positives but still opened more
missing cases than the linear verifier. Future training should include
plausible wrong spans from the supporting passage and additional hard
missing-evidence examples.

On synthetic facts the corrected contextual policies retained all
94 linear and 93 neural correct acceptances out of 96 at 0.5. The
stricter neural policy accepted 81. All three had zero wrong answers,
zero openings on 96 missing cases and zero openings on 24 conflicts.
Compared with the first implementation, only the previously missed
conflicts changed decisions across all four splits.

#### Warm extraction latency

We built the CUDA dev CLI with pinned Nix Zig 0.17.0 in ReleaseFast
mode on GB10. Each policy ran sequentially with eight warm-up requests.
We repeated the runs in reverse policy order and checked that candidates
and decisions were identical. We computed p50 / p95 in milliseconds on
answerable rows only. The 288 natural questions each had two passages.
The 96 synthetic facts included 72 two-passage and 24 single-passage
questions. The measurement starts with text already supplied to the
service and ends with the literal answer or `UNKNOWN`.

| Ranker | Verifier | Natural p50 / p95 | Synthetic p50 / p95 |
|---|---|---:|---:|
| Original | Linear | 36.64 / 47.59 | 24.82 / 25.59 |
| Linear K=8 | Linear | 36.77 / 46.85 | 24.86 / 25.70 |
| Linear K=8 | Contextual | 36.86 / 47.25 | 24.86 / 25.49 |
| Neural K=8 | Linear | 36.75 / 47.66 | 24.90 / 25.49 |
| Neural K=8 | Contextual | 36.72 / 47.53 | 24.98 / 25.74 |

The table pools two passes per policy with no second GPU process
observed in samples taken about every two seconds. Both initial natural
runs of the neural ranker with linear verification overlapped another
GPU process and measured 39.95 / 104.99 and 38.22 / 54.08 ms.
We reran those two passes. Small differences between policies fall
within run-to-run variation. This is single-request latency under
light load. It excludes startup, transport, Antfly search and decoding.

With neural ranking and contextual verification at 0.5 on natural
questions, the median pooled encoding time was 17.46 ms. Encoding
the passages with the question took 12.94 ms. The span head took
6.18 ms, top-K search and reranking 0.136 ms, and verification
0.030 ms (0.033 ms p95). These are independent medians. Reusing
compatible retrieval vectors is the first optimization to measure
when integrating this path with Antfly.

#### Regression check with the planned CUDA encoder

We repeated extraction on GB10 after integrating the inference plans from
`c7cef69957`. The span reader requests every token state, including the
layer 16 residual for the dual head. CUDA ranged attention now receives
device ranges for these requests just as it does for pooled embeddings.
We kept the same dual head, neural K=8 ranker, contextual verifier,
0.5 cutoff and held-out data. No checkpoint was refitted.

| Supplied passages | Gold in top 8 | Exact proposal | Accepted correct | Accepted wrong | Missing opened |
|---|---:|---:|---:|---:|---:|
| Natural, before | 185/288 | 91/288 | 18 | 23 | 5/288 |
| Natural, planned | 183/288 | 91/288 | 19 | 22 | 4/288 |
| Synthetic, before | 96/96 | 93/96 | 93 | 0 | 0/96 |
| Synthetic, planned | 96/96 | 93/96 | 93 | 0 | 0/96 |

Both synthetic runs rejected all 24 known conflicts. On the natural
split the candidate order changed for some questions, and three of
576 accept or reject decisions changed. The small differences do not
establish a quality improvement. Verified extraction remains opt-in.

We compared the first warm pass of each build on answerable rows,
with eight warm-up requests and no other GPU process observed during
either measured run. The pre-merge numbers here use one pass from
the two-pass experiment above.

| Extraction p50 / p95 in ms | Before | Planned |
|---|---:|---:|
| Natural | 36.70 / 47.28 | 36.60 / 46.74 |
| Synthetic | 24.95 / 26.07 | 21.23 / 38.88 |

The synthetic median fell while p95 rose. The synthetic run also
logged CUDA graph capture warnings about temporary allocations. Their
contribution to tail latency needs profiling. Other GPU jobs overlapped
the post-merge repeat, so we used it only to check that candidates
and decisions reproduced exactly.

We also repeated generation with the same released and answer-tuned
readers and the original learned excerpt gate. Each cell counts exact
answers out of 48 before and after the merge.

| Reader | Fresh pairs | SQuAD |
|---|---:|---:|
| Released pooled | 4 → 4 | 7 → 7 |
| Answer-tuned pooled | 7 → 7 | 8 → 7 |
| Released with excerpt | 37 → 36 | 20 → 21 |
| Answer-tuned with excerpt | 38 → 37 | 21 → 21 |

Both readers lost the same fresh example when the span head selected
the distractor document. The standalone verifier did not participate
in generation. Other GPU jobs overlapped the generation runs.
