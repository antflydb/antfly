// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { test } from "node:test";
import { inspectBundle } from "../dist/runtime-assets/runtime/extraction-bundle.js";
import { inspectModel, resolveAdapter } from "../dist/runtime-assets/runtime/model-adapters.js";

const marker = {
  model_type: "extractor",
  architecture: "span",
  config_version: 3,
  architecture_version: 1,
  span_head: { span_mode: "markerV0" },
};
test("configuration adapters preserve metadata and restrict executable tasks", () => {
  const model = resolveAdapter(
    marker,
    { model_type: "deberta-v2" },
    { tasks: ["extract", "decide", "future"], capabilities: ["classification", "future"] }
  );
  assert.deepEqual(model.tasks, ["extract", "decide", "future"]);
  assert.deepEqual(model.execution.tasks, ["extract"]);
  assert.deepEqual(model.execution.capabilities, ["classification"]);
  assert.deepEqual(model.execution.decisionKinds, []);
  assert.throws(() => resolveAdapter(marker, {}, { tasks: "extract" }), /metadata/);
});
test("native decider routes expose their executable capabilities", () => {
  for (const [config, encoder, kinds] of [
    [marker, { model_type: "modernbert" }, ["choice", "score", "predicate"]],
    [{ architecture: "boundary" }, { model_type: "modernbert" }, ["choice", "score", "predicate"]],
    [
      { model_type: "modernbert", vocab_size: 262144, laya: {} },
      undefined,
      ["choice", "score", "predicate"],
    ],
    [{ model_type: "embedding_gemma2_text" }, undefined, ["choice", "multi_choice"]],
  ]) {
    const result = resolveAdapter(config, encoder);
    assert.equal(result.availability.available, true);
    assert(result.execution.tasks.includes("decide"));
    assert.deepEqual(result.execution.decisionKinds, kinds);
  }
});
test("EmbeddingGemma2 executes retrieval embeddings and similarity decisions only", () => {
  const all = resolveAdapter({ model_type: "embedding_gemma2" });
  assert.deepEqual(all.execution.tasks, ["embed", "decide"]);
  assert.deepEqual(all.execution.capabilities, ["embedding_similarity"]);
  assert.deepEqual(all.execution.decisionKinds, ["choice", "multi_choice"]);
  // Config-owned role correction: older manifests that declare trained-head
  // roles still resolve to the encoder's real tasks, never to extraction.
  const legacy = resolveAdapter({ model_type: "embedding_gemma2_text" }, undefined, {
    tasks: ["extract", "classify", "decide"],
    capabilities: ["classification", "typed_decisions"],
  });
  assert.deepEqual(legacy.execution.tasks, ["embed", "decide"]);
  assert.deepEqual(legacy.execution.capabilities, ["embedding_similarity"]);
});
test("unsupported geometry and unknown embedding encoders report reasons", () => {
  for (const [config, encoder, manifest, reason] of [
    [marker, { model_type: "modernbert", hidden_size: 4096 }, undefined, /geometry/],
    [
      { architecture: "boundary" },
      { model_type: "modernbert", num_hidden_layers: 100 },
      undefined,
      /geometry/,
    ],
    [
      { model_type: "modernbert", vocab_size: 262145, laya: {} },
      undefined,
      undefined,
      /vocabulary/,
    ],
    [
      { model_type: "unknown_embedding_encoder" },
      undefined,
      { tasks: ["embed", "decide"], capabilities: ["embedding_similarity"] },
      /encoder adapter/,
    ],
  ]) {
    const result = resolveAdapter(config, encoder, manifest);
    assert.equal(result.availability.available, false);
    assert.match(result.availability.reason, reason);
    assert.deepEqual(result.execution.tasks, []);
  }
});
test("metadata inspection needs no weights and supports upstream Laya folders", async (t) => {
  // The npm package ships JS assets; preparation supplies the CPU WASM.
  const previousFetch = globalThis.fetch;
  const previousCompile = WebAssembly.compile;
  const previousInstantiate = WebAssembly.instantiate;
  t.after(() => {
    globalThis.fetch = previousFetch;
    WebAssembly.compile = previousCompile;
    WebAssembly.instantiate = previousInstantiate;
  });
  globalThis.fetch = async () => ({ ok: true, arrayBuffer: async () => new ArrayBuffer(0) });
  WebAssembly.compile = async () => ({});
  let reason = "";
  WebAssembly.instantiate = async () => {
    const memory = { buffer: new ArrayBuffer(65536) };
    return {
      exports: {
        memory,
        extraction_abi_version: () => 2,
        wasm_alloc: () => 1024,
        wasm_dealloc: () => {},
        extraction_create: (ptr, len) => {
          const metadata = JSON.parse(
            new TextDecoder().decode(new Uint8Array(memory.buffer, ptr, len))
          );
          assert.equal(JSON.parse(metadata.config).model_type, "modernbert");
          new Uint8Array(memory.buffer, 0, reason.length).set(new TextEncoder().encode(reason));
          return reason ? 0 : 1;
        },
        extraction_unload: () => {},
        inference_error_ptr: () => 0,
        inference_error_len: () => reason.length,
        inference_error_kind: () => (reason ? 1 : 0),
      },
    };
  };
  const files = new Map([
    [
      "encoder/config.json",
      new Blob([JSON.stringify({ model_type: "modernbert", vocab_size: 100 })]),
    ],
    ["rl_agent_config.json", new Blob(["{}"])],
    [
      "model_manifest.json",
      new Blob([JSON.stringify({ tasks: ["decide"], capabilities: ["typed_decisions"] })]),
    ],
  ]);
  const result = await inspectModel(files);
  assert.equal(result.family, "laya");
  assert.deepEqual(result.execution.tasks, ["decide"]);
  assert.deepEqual(result.execution.capabilities, ["typed_decisions"]);
  assert(!files.has("config.json"));
  reason = "UnsupportedLayaConfig";
  const unsupported = await inspectModel(files);
  assert.equal(unsupported.availability.available, false);
  assert.equal(unsupported.availability.reason, reason);
  assert.deepEqual(unsupported.execution.tasks, []);
  assert.deepEqual(unsupported.execution.capabilities, []);
  assert.deepEqual(unsupported.execution.decisionKinds, []);
});

test("native role corrections keep older Laya metadata usable as a decider", () => {
  const result = resolveAdapter({ model_type: "modernbert", laya: {} }, undefined, {
    tasks: ["extract", "classify"],
    capabilities: ["classification", "extraction", "typed_decisions"],
  });
  assert.deepEqual(result.tasks, ["decide"]);
  assert.deepEqual(result.capabilities, ["typed_decisions"]);
  assert.deepEqual(result.execution.tasks, ["decide"]);
});

test("explicit empty or decision-only capabilities cannot inherit extraction tasks", () => {
  for (const capabilities of [[], ["typed_decisions"], ["future"]]) {
    const model = resolveAdapter(
      marker,
      { model_type: "modernbert" },
      {
        tasks: ["extract", "decide"],
        capabilities,
      }
    );
    assert.equal(model.execution.tasks.includes("extract"), false);
    assert.equal(
      model.execution.tasks.includes("decide"),
      capabilities.includes("typed_decisions")
    );
  }
});

const whisperConfig = {
  model_type: "whisper",
  d_model: 384,
  encoder_layers: 4,
  decoder_layers: 4,
  encoder_attention_heads: 6,
  decoder_attention_heads: 6,
  encoder_ffn_dim: 1536,
  decoder_ffn_dim: 1536,
  vocab_size: 51865,
  num_mel_bins: 80,
  max_source_positions: 1500,
  max_target_positions: 448,
  decoder_start_token_id: 50258,
  eos_token_id: 50257,
};
function whisperFiles(dtype = "F32") {
  const names = [
    "model.encoder.conv1.weight",
    "model.encoder.conv2.weight",
    "model.encoder.embed_positions.weight",
    "model.decoder.embed_tokens.weight",
    "model.decoder.embed_positions.weight",
  ];
  const width = dtype === "F32" ? 4 : 2;
  const header = new TextEncoder().encode(
    JSON.stringify(
      Object.fromEntries(
        names.map((name, index) => [
          name,
          { dtype, shape: [1], data_offsets: [index * width, (index + 1) * width] },
        ])
      )
    )
  );
  const prefix = new ArrayBuffer(8);
  new DataView(prefix).setBigUint64(0, BigInt(header.length), true);
  return new Map([
    ["config.json", new Blob([JSON.stringify(whisperConfig)])],
    [
      "tokenizer.json",
      new Blob([
        JSON.stringify({
          model: { type: "BPE", vocab: { hello: 0 } },
          added_tokens: [
            { id: 50361, content: "<|startofprev|>", special: true },
            { id: 50363, content: "<|notimestamps|>", special: true },
          ],
        }),
      ]),
    ],
    ["model.safetensors", new Blob([prefix, header, new Uint8Array(names.length * width)])],
  ]);
}

test("Whisper inspection recognizes upstream bundles without fetching an extraction runtime", async (t) => {
  const previousFetch = globalThis.fetch;
  t.after(() => {
    globalThis.fetch = previousFetch;
  });
  globalThis.fetch = () => assert.fail("Whisper inspection must not load the extraction ABI");
  for (const [dtype, precision] of [
    ["F32", "fp32"],
    ["F16", "fp16"],
    ["BF16", "bf16"],
  ]) {
    const files = whisperFiles(dtype);
    const weights = files.get("model.safetensors");
    weights.arrayBuffer = () => assert.fail("Inspection must not read the complete weights");
    const result = await inspectModel(files);
    assert.equal(result.family, "whisper");
    assert.equal(result.architecture, "whisper");
    assert.deepEqual(result.execution.tasks, ["transcribe"]);
    assert.deepEqual(result.execution.capabilities, ["transcription"]);
    assert.deepEqual(result.execution.decisionKinds, []);
    const bundle = await inspectBundle(files);
    assert.equal(bundle.runtimeArchitecture, "whisper");
    assert.equal(bundle.precision, precision);
    assert.equal(bundle.bytes, weights.size);
    assert.deepEqual(bundle.weights, ["model.safetensors"]);
    assert.equal(bundle.controls.startOfPrev, 50361);
  }
});

test("Whisper identifies missing inputs and unsupported audio frontends", async () => {
  for (const name of ["config.json", "tokenizer.json", "model.safetensors"]) {
    const files = whisperFiles();
    files.delete(name);
    await assert.rejects(inspectModel(files), new RegExp(name.replaceAll(".", "\\.")));
    await assert.rejects(inspectBundle(files), new RegExp(name.replaceAll(".", "\\.")));
  }
  const unsupported = resolveAdapter({ ...whisperConfig, num_mel_bins: 128 });
  assert.deepEqual(unsupported.execution.tasks, []);
  assert.match(unsupported.availability.reason, /num_mel_bins=80/);
  for (const options of [{ scale_embedding: true }, { activation_function: "relu" }]) {
    assert.deepEqual(resolveAdapter({ ...whisperConfig, ...options }).execution.tasks, []);
  }
  const invalidHeads = resolveAdapter({ ...whisperConfig, decoder_attention_heads: 7 });
  assert.deepEqual(invalidHeads.execution.tasks, []);
  assert.match(invalidHeads.availability.reason, /divisible/);
  const invalidTokenizer = whisperFiles();
  invalidTokenizer.set("tokenizer.json", new Blob(['{"model":{"type":"WordPiece","vocab":{}}}']));
  await assert.rejects(inspectBundle(invalidTokenizer), /BPE tokenizer\.json/);
  await assert.rejects(inspectBundle(whisperFiles(), "q8_0"), /fp32, not q8_0/);
});

test("Whisper metadata cannot grant extraction, embedding or decisions", () => {
  const result = resolveAdapter(whisperConfig, undefined, {
    tasks: ["transcribe", "extract", "decide", "embed"],
    capabilities: ["transcription", "extraction", "typed_decisions", "embedding_similarity"],
  });
  assert.deepEqual(result.execution.tasks, ["transcribe"]);
  assert.deepEqual(result.execution.capabilities, ["transcription"]);
  assert.deepEqual(resolveAdapter(whisperConfig, undefined, { tasks: [] }).execution.tasks, []);
});

test("Whisper reports unsupported geometry during inspection and verifies receipt pins before loading", async () => {
  const files = whisperFiles();
  files.set("config.json", new Blob([JSON.stringify({ ...whisperConfig, num_mel_bins: 128 })]));
  const unsupported = await inspectModel(files);
  assert.equal(unsupported.availability.available, false);
  assert.deepEqual(unsupported.execution.tasks, []);

  const pinned = whisperFiles();
  pinned.set(
    "antfly_inference_bundle.json",
    new Blob([
      JSON.stringify({
        files: [{ path: "model.safetensors", size_bytes: 1, sha256: "unmatched" }],
      }),
    ])
  );
  const { WhisperSession } = await import("../dist/runtime-assets/runtime/whisper-session.js");
  const session = new WhisperSession({});
  const loading = session.load(pinned);
  await assert.rejects(session.load(pinned), /load in progress/);
  assert.throws(() => session.unload(), /load in progress/);
  await assert.rejects(loading, /Integrity check failed: model.safetensors/);
  await assert.rejects(session.load(pinned), /Integrity check failed: model.safetensors/);
});

test("unloading Whisper cancels transcription awaiting browser audio decoding", async () => {
  const { InferenceWeb } = await import("../dist/runtime-assets/inference-web.js");
  const runtime = new InferenceWeb();
  // A loaded Whisper bundle, without decoding real weights.
  runtime._transcriptionArchitecture = "whisper";
  runtime._whisperLoaded = true;
  let finish;
  runtime._decodeAudioSource = () =>
    new Promise((resolve) => {
      finish = resolve;
    });
  const pending = runtime.transcribe({ audio: new Blob(["audio"]) });
  runtime.unloadWhisperBundle();
  finish({ samples: new Float32Array(1), channels: 1, sampleRate: 16000 });
  await assert.rejects(pending, { name: "AbortError" });
});
