# Memory modules for generation

A trained memory module projects passage representations into the generator's
input space. The name follows the [MemoryModule in §2.2 of the paper](https://arxiv.org/pdf/2610.21375#page=3).
The module is a separately installed model. A user can publish new weights for
a supported architecture without changing server code or registering a name.
Document recognition through `/ai/v1/read` and persistent memory through
`/memory/v1` have separate responsibilities.

## Generation contract

Use `POST /ai/v1/generate`. The generator owns decoding, token limits and the
completion envelope. The optional `memory_module` selects the trained weights,
embedder and ranked evidence for that call. Omitting it keeps ordinary generation
unchanged. The same operation handles authorization, routing and cancellation.
To migrate an older installation, publish the checkpoint with its descriptor,
select the actual generator in `model`, and move passages out of message parts
or embedded JSON into `memory_module.passages`. Remove the worker's reader
configuration. There is no separate generation route or server-side name table.

```json
{
  "model": "Qwen/Qwen3-8B",
  "messages": [{"role": "user", "content": "Where was the retreat held?"}],
  "memory_module": {
    "model": "acme/my-trained-memorilla",
    "embedder": "Qwen/Qwen3-Embedding-4B",
    "read_mode": "auto",
    "passages": [{"id": "p1", "text": "The annual retreat was held in Berlin."}]
  }
}
```

These names illustrate the contract. Use the exact installed IDs declared by
your checkpoint, including any variants. The native Qwen example uses the
[prepared FP32 variants](../../../zig/pkg/inference/scripts/memorilla/README.md#use-the-inference-server).

- Send one user message containing a plain text question. Generation is greedy
  and non-streaming. `max_tokens` defaults to 64 and ranges from 1 to 128.
  History, batches, tools, sampling, media and prompt caching are unsupported.
  Reject incompatible requests before decoding. Never silently retry ordinary
  generation when the requested composition fails.
- Use unique nonempty passage IDs in rank order. Supply text for every passage,
  embeddings for every passage, or both for every passage. Each `embedding`
  belongs on the passage it represents. Supply `encoder_execution_identity`
  once inside `memory_module` for stored vectors. The encoder checks the producer
  identity and row format. A matching dimension alone cannot establish provenance.
- The hybrid span bundle supports `read_mode` values `auto`, `narrow`, `wide` and
  `none`. Span selection needs the original text. Vector-only hybrid requests
  require `none`. Omit the option for other architectures. Model and worker
  limits can further restrict the number of passages and tokens.

Read the answer in `choices[0].message.content` and the normal token counts in
`usage`. The following fields illustrate the extra response data for a supported
answer. Offsets are half-open UTF-8 byte ranges into the named input passage.

```json
{
  "citations": [
    {"passage_id": "p1", "start_byte": 31, "end_byte": 37, "text": "Berlin"}
  ],
  "memory_diagnostics": {
    "model": "acme/my-trained-memorilla",
    "embedder": "Qwen/Qwen3-Embedding-4B",
    "abstained": false,
    "context_source": "supplied_documents"
  }
}
```

Only verifiable supporting spans are returned. Pooled answers can have no
citations. Check `abstained` independently. The other context sources are
`supplied_embeddings` and `supplied_embeddings_and_documents`.

## Publishing a checkpoint

Package native weights in a model repository. For the example above, put the
following descriptor in the repository's root `config.json`.

```json
{
  "memory_module_version": 1,
  "architecture": "memorilla_hybrid",
  "embedder": "Qwen/Qwen3-Embedding-4B",
  "generator": "Qwen/Qwen3-8B"
}
```

The architecture selects an implementation. The two model IDs constrain the
compatible pair. The native loaders also validate the actual checkpoint and
model artifacts. Training output such as a raw PyTorch checkpoint needs conversion
to the corresponding native layout before publication.

| Architecture | Files relative to the repository root | Input and backend |
| --- | --- | --- |
| `memorilla` | Pooled bundle in `module/` with `manifest.json`, `config.json`, `memory.safetensors` | Stored embeddings on CUDA |
| `memorilla_copy` | Pooled bundle plus `candidate.json`, `protocol.json`, `copy-head.safetensors` in `module/` | Text with a merged encoder on CUDA |
| `memorilla_hybrid` | Pooled bundle in `released/`. In `module/` supply a copy or span bundle and `encoder-lora.safetensors`. A span bundle contains `manifest.json`, `candidate.json`, `protocol.json`, `span-head.safetensors` and optional `span-gate-routes.safetensors`. | Text on CUDA. Span bundles also support stored rows and Metal |
| `gemmarilla` | `module/model.safetensors` and `module/prompts.json`. Set `task` in the descriptor, for example `"triviaqa"`. With `"span_head": true` also supply `span/span.json` and `span/span-head.safetensors`. | Text on CUDA or native CPU |

For a [fine-tuned Gemmarilla reader](../../../zig/pkg/inference/scripts/memorilla/GEMMARILLA.md#fine-tune-the-reader-on-cuda),
keep the matching released weights at `module/model.safetensors`. Add
`"reader_tuning": "projection"` to the descriptor and package
`module/reader.projection`, or use `"reader_tuning": "full"` with
`module/reader.safetensors`. Omitting `reader_tuning` selects the released
reader. The loader validates the selected file against the base weights.
The optional span head supplies an excerpt for generation. The standalone
verified extraction policy is evaluated separately.

Install the generator and embedder on the same worker. Pull the module with
`antfly inference pull hf:acme/my-trained-memorilla --type memory_module`.
The [managed store](model-store.md) validates the file layout before publication
and records the model kind. Model inventory exposes `memory_modules`. Generation
resolves all three selections from one inventory generation and holds publication
leases through execution. Requests cannot supply local paths or trigger downloads.
Only identical immutable publications and a matching backend can reuse resident
Gemmarilla weights. The existing [shared plans](plan-execution.md) own the native
model work.

## Retrieval and research

Use `steps.generation` on `POST /db/v1/agents/retrieval` or `steps.research`
on `POST /db/v1/agents/research`. For a known query, set
`max_internal_iterations` to zero on the retrieval request. For agentic
retrieval, module generation consumes one model call after ranking. The
generator can be inherited from the request. The following example configures
a generation step.

```json
{
  "generator": {"provider": "antfly", "model": "Qwen/Qwen3-8B"},
  "memory_module": {
    "model": "acme/my-trained-memorilla",
    "embedder": "Qwen/Qwen3-Embedding-4B",
    "read_mode": "auto",
    "field": "body",
    "max_tokens": 64
  }
}
```

The agent assembles passages from the requested source field on authorized
ranked hits. It uses text because a search hit alone cannot prove the producer
identity and exact source revision of an indexed vector. The ordinary planning
loop keeps its instructions and tools. Only the final question and passages
go to the module. Retrieval maps verified spans back to the original hit index
and field in `memory_citations`. Research registers only cited evidence and
keeps unsupported findings open for further investigation.
