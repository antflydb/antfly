// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { test } from "node:test";
import { InferenceWeb } from "../../../../zig/pkg/inference/web/inference-web.js";
import {
  blobReader,
  diarize,
  loadDiarizer,
  openDiarizationStream,
} from "../../../../zig/pkg/inference/web/runtime/diarization-session.js";

test("unloading during the last tensor read releases the unfinished diarizer", async () => {
  const controller = new AbortController();
  const header = JSON.stringify({
    weight: { dtype: "F32", shape: [1], data_offsets: [0, 4] },
  });
  const prefix = new ArrayBuffer(8);
  new DataView(prefix).setBigUint64(0, BigInt(header.length), true);
  const reader = blobReader(new Blob([prefix, header, new Float32Array([1])]));
  const weights = {
    size: reader.size,
    async read(offset, length) {
      if (offset === reader.size - 4) controller.abort();
      return reader.read(offset, length);
    },
  };
  const calls = [];
  const abi = {
    alloc: () => 1,
    size: (n) => n,
    free() {},
    copyBytesIn() {},
    invoke(name) {
      calls.push(name);
      return 7;
    },
    exports: { diarization_unload: (handle) => calls.push(handle) },
  };
  await assert.rejects(loadDiarizer({ abi, weights, config: {}, signal: controller.signal }), {
    name: "AbortError",
  });
  assert.deepEqual(calls, ["diarization_create", 7]);
});

test("replacing the diarizer during browser decoding cancels the old recording", async () => {
  const runtime = new InferenceWeb();
  runtime._worker = {};
  let finish;
  runtime._decodeAudioSource = () =>
    new Promise((resolve) => {
      finish = resolve;
    });
  const calls = [];
  runtime._workerCall = async (type) => {
    calls.push(type);
    return { model: {} };
  };
  const pending = runtime.diarize({ audio: new Blob() });
  await runtime.loadDiarizationBundle({ "model.gguf": new Blob() });
  finish({ samples: new Float32Array(4), sampleRate: 16000, channels: 1 });
  await assert.rejects(pending, { name: "AbortError" });
  assert.deepEqual(calls, ["diarization-load"]);
});

test("old streams cannot push, finish or close a reused worker stream ID", async () => {
  const runtime = new InferenceWeb();
  runtime._worker = { terminate() {} };
  const calls = [];
  runtime._workerCall = async (type) => {
    calls.push(type);
    return { stream: 1 };
  };
  const old = await runtime.openDiarizationStream();
  runtime.destroy();
  runtime._worker = {};
  const current = await runtime.openDiarizationStream();
  await assert.rejects(old.push([0]), { name: "AbortError" });
  await assert.rejects(old.finish(), { name: "AbortError" });
  await old.close();
  await current.close();
  assert.deepEqual(calls, [
    "diarization-stream-open",
    "diarization-stream-open",
    "diarization-stream-close",
  ]);
});

test("invalid profiles and sample rates cannot alias valid WASM arguments", () => {
  assert.throws(() => openDiarizationStream({}, {}, { profile: "constructor" }), RangeError);
  assert.throws(() => diarize({}, {}, new Float32Array(1), 2 ** 32 + 16000), RangeError);
});

test("failed push and finish retire the diarization stream exactly once", () => {
  for (const method of ["push", "finish"]) {
    const closed = [];
    const abi = {
      alloc: () => 1,
      size: (n) => n,
      free() {},
      writeArray() {},
      invoke(name) {
        if (name === "diarization_stream_open") return 7;
        throw new Error("backend failure");
      },
      exports: { diarization_stream_close: (handle) => closed.push(handle) },
    };
    const stream = openDiarizationStream(abi, { handle: 1 });
    assert.throws(() => stream[method](new Float32Array(2)), /backend failure/);
    assert.throws(() => stream.finish(), /closed/);
    stream.close();
    assert.deepEqual(closed, [7]);
  }
});
