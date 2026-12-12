// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { test } from "node:test";
import { InferenceWeb } from "../../../../zig/pkg/inference/web/inference-web.js";
import {
  inspectBundle,
  tensorDirectory,
} from "../../../../zig/pkg/inference/web/runtime/extraction-bundle.js";
import {
  inspectModel,
  resolveAdapter,
} from "../../../../zig/pkg/inference/web/runtime/model-adapters.js";
import { ParakeetSession } from "../../../../zig/pkg/inference/web/runtime/parakeet-session.js";
import { createWasmAbi } from "../../../../zig/pkg/inference/web/runtime/wasm-abi.js";

const encoder = new TextEncoder(),
  decoder = new TextDecoder();
const config = {
  model_type: "parakeet_tdt",
  vocab_size: 1025,
  durations: [0, 1, 2, 3, 4],
  encoder_config: { hidden_size: 1024, num_attention_heads: 8, num_mel_bins: 128 },
};
const json = (value) => new Blob([JSON.stringify(value)]);
function denseWeights() {
  const header = encoder.encode(
    JSON.stringify({
      "encoder.weight": { dtype: "F32", shape: [1, 32], data_offsets: [0, 128] },
      "encoder.norm.num_batches_tracked": { dtype: "I64", shape: [], data_offsets: [128, 136] },
    })
  );
  const prefix = new ArrayBuffer(8);
  new DataView(prefix).setBigUint64(0, BigInt(header.length), true);
  return new Blob([prefix, header, new Uint8Array(136)]);
}
function gguf(kind = 2) {
  const parts = [];
  const u32 = (n) => {
    const b = new ArrayBuffer(4);
    new DataView(b).setUint32(0, n, true);
    parts.push(b);
  };
  const u64 = (n) => {
    const b = new ArrayBuffer(8);
    new DataView(b).setBigUint64(0, BigInt(n), true);
    parts.push(b);
  };
  const string = (text) => {
    const bytes = encoder.encode(text);
    u64(bytes.length);
    parts.push(bytes);
  };
  u32(0x46554747);
  u32(3);
  u64(1);
  u64(0);
  string("encoder.weight");
  u32(2);
  u64(32);
  u64(1);
  u32(kind);
  u64(0);
  const header = new Blob(parts);
  const size = { 0: 128, 1: 64, 2: 18, 8: 34 }[kind];
  return new Blob([header, new Uint8Array((32 - (header.size % 32)) % 32), new Uint8Array(size)]);
}
function files(modelConfig = config) {
  return new Map([
    ["config.json", json(modelConfig)],
    [
      "processor_config.json",
      json({ feature_extractor: { sampling_rate: 16000, feature_size: 128 } }),
    ],
    ["tokenizer.json", json({ model: { type: "BPE", vocab: { "▁hello": 0 } } })],
    ["model.safetensors", denseWeights()],
    ["model.F16.gguf", gguf(1)],
    ["model.Q4_0.gguf", gguf(2)],
  ]);
}

test("Parakeet folders prefer compressed weights and honor actual explicit precision", async () => {
  const input = files();
  for (const weight of ["model.safetensors", "model.F16.gguf", "model.Q4_0.gguf"])
    input.get(weight).arrayBuffer = () => assert.fail("Inspection must only read weight ranges");
  const result = await inspectBundle(input);
  assert.equal(result.family, "parakeet");
  assert.equal(result.runtimeArchitecture, "parakeet");
  assert.equal(result.precision, "q4_0");
  assert.equal(result.sampleRate, 16000);
  assert.deepEqual(result.weights, ["model.Q4_0.gguf"]);
  assert.deepEqual((await inspectBundle(input, "fp16")).weights, ["model.F16.gguf"]);
  assert.deepEqual((await inspectBundle(input, "fp32")).weights, ["model.safetensors"]);
  await assert.rejects(inspectBundle(input, "q8_0"), /No Parakeet weights with precision q8_0/);
  await assert.rejects(inspectBundle(input, "fp16_encoder"), /Unsupported Parakeet precision/);
  // Precision is read from tensors, not trusted from the filename.
  input.set("model.Q4_0.gguf", gguf(8));
  assert.deepEqual((await inspectBundle(input, "q8_0")).weights, ["model.Q4_0.gguf"]);
  input.delete("model.Q4_0.gguf");
  input.set("parakeet-tdt-0.6b-v3.q8_0.gguf", gguf(8));
  assert.deepEqual((await inspectBundle(input, "q8_0")).weights, [
    "parakeet-tdt-0.6b-v3.q8_0.gguf",
  ]);
  const selectedFiles = [...files()].map(([path, blob]) => {
    const file = new File([blob], path.split("/").at(-1));
    Object.defineProperty(file, "webkitRelativePath", { value: `selected-parakeet/${path}` });
    return file;
  });
  assert.equal((await inspectBundle(selectedFiles)).precision, "q4_0");
  // Counter skipping is opt-in; extraction and Whisper retain their dtype checks.
  await assert.rejects(
    tensorDirectory(denseWeights(), "safetensors"),
    /Unsupported SafeTensors dtype: I64/
  );
});

test("Parakeet metadata grants only transcription and honors manifest restrictions", async () => {
  const input = files();
  const result = await inspectModel(input);
  assert.equal(result.availability.available, true);
  assert.deepEqual(result.execution.tasks, ["transcribe"]);
  assert.deepEqual(result.execution.capabilities, ["transcription"]);
  assert.deepEqual(result.execution.decisionKinds, []);
  const restricted = resolveAdapter(config, undefined, {
    tasks: ["extract", "decide", "embed"],
    capabilities: ["extraction", "typed_decisions", "embedding_similarity"],
  });
  assert.deepEqual(restricted.execution.tasks, []);
  assert.deepEqual(restricted.execution.capabilities, []);
  const unsupported = await inspectModel(
    new Map([["config.json", json({ ...config, durations: [] })]])
  );
  assert.equal(unsupported.availability.available, false);
  assert.match(unsupported.availability.reason, /durations/);
  assert.deepEqual(unsupported.execution.tasks, []);
  const grouped = resolveAdapter({
    ...config,
    encoder_config: { ...config.encoder_config, num_key_value_heads: 2 },
  });
  assert.equal(grouped.availability.available, false);
  assert.match(grouped.availability.reason, /Grouped-query/);
});

test("Parakeet rejects missing assets, invalid preprocessors, precision receipts and oversized dense models", async () => {
  for (const path of ["config.json", "tokenizer.json"]) {
    const input = files();
    input.delete(path);
    await assert.rejects(inspectBundle(input), new RegExp(path.replaceAll(".", "\\.")));
  }
  const missing = files();
  for (const path of ["model.safetensors", "model.F16.gguf", "model.Q4_0.gguf"])
    missing.delete(path);
  await assert.rejects(inspectBundle(missing), /Parakeet requires model/);
  const input = files();
  input.set("preprocessor_config.json", json({ sampling_rate: 0 }));
  await assert.rejects(inspectBundle(input), /sampling_rate/);
  input.set("preprocessor_config.json", json({ sampling_rate: 16000, feature_size: 80 }));
  await assert.rejects(inspectBundle(input), /feature_size/);
  input.delete("preprocessor_config.json");
  input.set("antfly_inference_bundle.json", json({ precision: "fp16" }));
  await assert.rejects(inspectBundle(input), /receipt precision mismatch/);
  const huge = files();
  const dense = huge.get("model.safetensors");
  huge.set("model.safetensors", {
    size: 2 * 1024 ** 3 + 1,
    slice: (...args) => dense.slice(...args),
  });
  assert.equal((await inspectBundle(huge)).precision, "q4_0");
  await assert.rejects(inspectBundle(huge, "fp32"), /exceed wasm32 memory/);
});

// The real JS loader and ABI facade run over a deterministic miniature host.
// Its transcript reflects the dictionary passed with each call, so a request
// that sent none shows ordinary text, without checkpoint files or inference time.
function host() {
  const memory = new WebAssembly.Memory({ initial: 4 });
  const state = {
    dictionary: [],
    dictionaryBytes: 0,
    pcm: null,
    fail: false,
    empty: false,
    created: 0,
    unloaded: 0,
  };
  let next = 1024;
  const alloc = (size) => {
    if (!size) return 0;
    const p = next;
    next += Math.ceil(size / 8) * 8;
    return p;
  };
  const exports = {
    memory,
    wasm_alloc: alloc,
    wasm_dealloc() {},
    inference_error_ptr: () => 0,
    inference_error_len: () => 0,
    inference_error_kind: () => 0,
    parakeet_abi_version: () => 2,
    parakeet_create: () => ++state.created,
    parakeet_register_tensor: () => 1,
    parakeet_finalize: () => 1,
    parakeet_unload: () => {
      state.unloaded++;
    },
    parakeet_transcribe_alloc: (_model, ptr, size, rate, dictionaryPtr, dictionarySize, result) => {
      assert.notEqual(dictionaryPtr, 0, "the dictionary pointer must be a valid allocation");
      state.dictionaryBytes = dictionarySize;
      state.dictionary = dictionarySize
        ? JSON.parse(
            decoder.decode(new Uint8Array(memory.buffer, dictionaryPtr, dictionarySize))
          ).filter((entry) => entry.trim())
        : [];
      state.pcm = {
        samples: Array.from(new Float32Array(memory.buffer, ptr, size)),
        sampleRate: rate,
      };
      if (state.fail) throw new Error("DecodeFailed");
      const text = encoder.encode(state.empty ? "" : (state.dictionary[0] ?? "ordinary speech"));
      const out = alloc(text.length);
      new Uint8Array(memory.buffer, out, text.length).set(text);
      new DataView(memory.buffer).setUint32(result, out, true);
      return text.length;
    },
    parakeet_last_stats: (_model, ptr) => {
      new Float64Array(memory.buffer, ptr, 4).set([1, 1, 0.01, state.dictionary.length]);
      return 4;
    },
  };
  return { abi: createWasmAbi(exports), state, exports };
}
const pcm = { samples: Float32Array.of(0.25, -0.25), sampleRate: 16000, channels: 1 };

test("Parakeet sends each dictionary with its own request, including after a decode failure", async () => {
  const { abi, state } = host(),
    session = new ParakeetSession(abi);
  await session.load(files(), "q4_0");
  const result = session.transcribe(pcm, undefined, undefined, ["Antfly", ""]);
  assert.deepEqual(result.value, { text: "Antfly", dictionary_entries_used: 1 });
  assert.equal(result.stats.dictionaryEntriesUsed, undefined);
  assert.deepEqual(session.transcribe(pcm).value, {
    text: "ordinary speech",
    dictionary_entries_used: 0,
  });
  assert.equal(state.dictionaryBytes, 0);
  state.fail = true;
  assert.throws(() => session.transcribe(pcm, undefined, undefined, ["Antfly"]), /DecodeFailed/);
  state.fail = false;
  assert.deepEqual(session.transcribe(pcm, undefined, undefined, []).value, {
    text: "ordinary speech",
    dictionary_entries_used: 0,
  });
  assert.equal(state.dictionaryBytes, 0);
  state.empty = true;
  assert.deepEqual(session.transcribe(pcm).value, { text: "", dictionary_entries_used: 0 });
  session.unload();
  assert.equal(state.unloaded, 1);
});

test("Parakeet downmixes interleaved audio and rejects unsupported controls and CTC dictionaries", async () => {
  const { abi, state } = host(),
    session = new ParakeetSession(abi);
  await session.load(files());
  session.transcribe({
    samples: Float32Array.of(0.5, -0.25, 0.75, 0.25),
    sampleRate: 16000,
    channels: 2,
  });
  assert.deepEqual(state.pcm, { samples: [0.125, 0.5], sampleRate: 16000 });
  for (const prompt of ["", "Antfly", null])
    assert.throws(() => session.transcribe(pcm, undefined, prompt), /does not support prompt/);
  for (const budget of [0, 32, null])
    assert.throws(() => session.transcribe(pcm, budget), /does not support max_tokens/);
  assert.throws(() => session.transcribe(pcm, undefined, undefined, [42]), /array of strings/);
  assert.throws(
    () => session.transcribe({ ...pcm, samples: new Float32Array(480001) }),
    /exceeds 30 seconds/
  );
  session.unload();
  await session.load(files({ ...config, model_type: "parakeet_ctc" }));
  assert.throws(
    () => session.transcribe(pcm, undefined, undefined, ["Antfly"]),
    /requires a TDT model/
  );
  assert.equal(session.transcribe(pcm, undefined, undefined, []).value.dictionary_entries_used, 0);
  session.unload();
});

test("Parakeet loading again replaces the model but concurrent loads are rejected", async () => {
  const { abi, state } = host(),
    session = new ParakeetSession(abi);
  await session.load(files());
  await session.load(files());
  assert.equal(state.created, 2);
  assert.equal(state.unloaded, 1);
  const first = session.load(files());
  await assert.rejects(session.load(files()), /load in progress/);
  await first;
  assert.equal(state.unloaded, 2);
  assert.equal(session.transcribe(pcm).value.text, "ordinary speech");
  session.unload();
  assert.equal(state.unloaded, 3);
});

test("transcribe after unloading Parakeet rejects or falls back to a loaded Whisper bundle", async () => {
  const { abi } = host(),
    runtime = new InferenceWeb();
  runtime.abi = abi;
  runtime.wasm = abi.exports;
  runtime._parakeet = new ParakeetSession(abi);
  await runtime.loadParakeetBundle(files(), undefined, "q4_0");
  await runtime.unloadParakeetBundle();
  const audio = new Blob([Uint8Array.of(1)]);
  await assert.rejects(
    runtime.transcribe({ audio }),
    /Load a Whisper or Parakeet bundle before transcribing/
  );
  // Whisper loaded first stays the transcription model once Parakeet unloads.
  runtime._whisperLoaded = true;
  await runtime.loadParakeetBundle(files(), undefined, "q4_0");
  await runtime.unloadParakeetBundle();
  await assert.rejects(
    runtime.transcribe({ audio, dictionary: ["Antfly"] }),
    /dictionary requires a Parakeet TDT model/
  );
});

test("Parakeet checks its unchanged ABI before loading", async () => {
  const { exports } = host();
  exports.parakeet_abi_version = () => 1;
  await assert.rejects(new ParakeetSession(createWasmAbi(exports)).load(files()), {
    code: "RUNTIME_INCOMPATIBLE",
  });
});

test("only Parakeet requests its model sampling rate from AudioContext and rejects controls before decoding", async (t) => {
  const previous = globalThis.AudioContext,
    contexts = [];
  t.after(() => {
    if (previous === undefined) delete globalThis.AudioContext;
    else globalThis.AudioContext = previous;
  });
  globalThis.AudioContext = class {
    constructor(options) {
      this.options = options;
      this.closed = false;
      contexts.push(this);
    }
    async decodeAudioData() {
      const rate = this.options?.sampleRate ?? 48000;
      return {
        length: 2,
        duration: 2 / rate,
        sampleRate: rate,
        numberOfChannels: 1,
        getChannelData: () => pcm.samples,
      };
    }
    async close() {
      this.closed = true;
    }
  };
  const { abi } = host(),
    runtime = new InferenceWeb();
  runtime.abi = abi;
  runtime.wasm = abi.exports;
  runtime._parakeet = new ParakeetSession(abi);
  await runtime.loadParakeetBundle(files(), undefined, "q4_0");
  const audio = new Blob([Uint8Array.of(1)]);
  await assert.rejects(runtime.transcribe({ audio, prompt: "" }), /does not support prompt/);
  await assert.rejects(runtime.transcribe({ audio, max_tokens: 8 }), /does not support max_tokens/);
  assert.equal(contexts.length, 0);
  assert.deepEqual((await runtime.transcribe({ audio, dictionary: ["Antfly"] })).value, {
    text: "Antfly",
    dictionary_entries_used: 1,
  });
  assert.deepEqual(contexts[0].options, { sampleRate: 16000 });
  assert.equal(contexts[0].closed, true);
  await runtime._decodeAudioSource(audio, 30);
  assert.equal(contexts[1].options, undefined);
  assert.equal(contexts[1].closed, true);
  await runtime.unloadParakeetBundle();
});

test("unloading Parakeet cancels transcription awaiting browser audio decoding", async () => {
  const runtime = new InferenceWeb();
  runtime._transcriptionArchitecture = "parakeet";
  let finish;
  runtime._decodeAudioSource = () =>
    new Promise((resolve) => {
      finish = resolve;
    });
  const pending = runtime.transcribe({ audio: new Blob(["audio"]) });
  runtime.unloadParakeetBundle();
  finish(pcm);
  await assert.rejects(pending, { name: "AbortError" });
});

test("replacing Parakeet cancels transcription awaiting browser audio decoding", async () => {
  const { abi } = host(),
    runtime = new InferenceWeb();
  runtime.abi = abi;
  runtime.wasm = abi.exports;
  runtime._parakeet = new ParakeetSession(abi);
  await runtime.loadParakeetBundle(files(), undefined, "q4_0");
  let finish;
  runtime._decodeAudioSource = () =>
    new Promise((resolve) => {
      finish = resolve;
    });
  const pending = runtime.transcribe({ audio: new Blob(["audio"]), dictionary: ["Antfly"] });
  await runtime.loadParakeetBundle(files(), undefined, "q4_0");
  finish(pcm);
  await assert.rejects(pending, { name: "AbortError" });
});

// Stands in for the worker: records each call and answers like the real one.
function fakeWorker(
  runtime,
  { failParakeetLoad = () => false, parakeetLoadGate = () => undefined } = {}
) {
  const calls = [];
  runtime._worker = { terminate() {} };
  runtime._decodeAudioSource = async () => pcm;
  runtime._workerCall = async (type) => {
    calls.push(type);
    if (type === "parakeet-load") {
      await parakeetLoadGate();
      await Promise.resolve();
      if (failParakeetLoad()) throw new Error("Parakeet bundle is missing tokenizer.json");
      return { model: { sampleRate: 16000 } };
    }
    if (type === "whisper-load") return { model: {} };
    if (type === "parakeet-run")
      return { result: { value: { text: "parakeet", dictionary_entries_used: 0 }, stats: {} } };
    if (type === "whisper-run") return { result: { value: { text: "whisper" } } };
    return {};
  };
  return calls;
}

test("a failed Parakeet replacement leaves no Parakeet model and falls back to Whisper", async () => {
  const runtime = new InferenceWeb();
  let fail = false;
  const calls = fakeWorker(runtime, { failParakeetLoad: () => fail });
  await runtime.loadWhisperBundle(new Map());
  await runtime.loadParakeetBundle(new Map());
  // A concurrent load is refused without disturbing the one in progress.
  const first = runtime.loadParakeetBundle(new Map());
  await assert.rejects(runtime.loadParakeetBundle(new Map()), /load in progress/);
  await first;
  assert.equal((await runtime.transcribe({ audio: new Blob(["audio"]) })).value.text, "parakeet");
  fail = true;
  await assert.rejects(runtime.loadParakeetBundle(new Map()), /missing tokenizer/);
  assert.equal(calls.at(-1), "parakeet-unload");
  assert.equal((await runtime.transcribe({ audio: new Blob(["audio"]) })).value.text, "whisper");
});

test("transcribeParakeet keeps using Parakeet after Whisper becomes the default", async () => {
  const runtime = new InferenceWeb();
  fakeWorker(runtime);
  await runtime.loadParakeetBundle(new Map());
  await runtime.loadWhisperBundle(new Map());
  assert.equal((await runtime.transcribe({ audio: new Blob(["audio"]) })).value.text, "whisper");
  assert.equal((await runtime.transcribeParakeet({ audio: new Blob(["audio"]) })).text, "parakeet");
});

test("transcribeParakeet rejects while a replacement is still loading", async () => {
  const runtime = new InferenceWeb();
  let gate, release;
  const calls = fakeWorker(runtime, { parakeetLoadGate: () => gate });
  await runtime.loadParakeetBundle(new Map());
  gate = new Promise((resolve) => {
    release = resolve;
  });
  const replacing = runtime.loadParakeetBundle(new Map());
  await assert.rejects(
    runtime.transcribeParakeet({ audio: new Blob(["audio"]) }),
    /Load a Parakeet bundle before transcribing/
  );
  assert.equal(calls.includes("parakeet-run"), false);
  release();
  await replacing;
  assert.equal((await runtime.transcribeParakeet({ audio: new Blob(["audio"]) })).text, "parakeet");
});

test("a Parakeet load cancelled by destroy() never reaches the next worker", async () => {
  const runtime = new InferenceWeb();
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  fakeWorker(runtime, { parakeetLoadGate: () => gate });
  const loading = runtime.loadParakeetBundle(new Map());
  runtime.destroy();
  const calls = fakeWorker(runtime);
  release();
  await assert.rejects(loading, { name: "AbortError" });
  assert.deepEqual(calls, []);
  assert.equal(runtime._parakeetLoaded, false);
});
