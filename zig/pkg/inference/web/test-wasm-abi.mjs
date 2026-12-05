// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { instantiateAntflyInferenceWasm } from "./test-wasm-runtime.mjs";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { Worker as NodeWorker, isMainThread, parentPort, workerData } from "node:worker_threads";
import { createWasmAbi } from "./runtime/wasm-abi.js";
import { ExtractionSession } from "./runtime/extraction-session.js";
import { InferenceWeb } from "./inference-web.js";

if (!isMainThread) {
  // Run the actual browser worker, with only its host transport and local-file
  // fetch adapted to Node. All inference calls still execute real WASM.
  globalThis.self = globalThis;
  self.postMessage = value => parentPort.postMessage(value);
  globalThis.fetch = async url => {
    const path = new URL(url);
    assert.equal(path.protocol, "file:");
    return new Response(await readFile(path), { headers: { "content-type": "application/wasm" } });
  };
  await import(workerData.module);
  parentPort.on("message", data => self.onmessage({ data }));
} else {
  await main();
}

async function main() {
  const memoryModel = process.argv[2] ?? "wasm32";
  const root = process.argv[3] ?? fileURLToPath(new URL("../", import.meta.url));
  const runtime = await instantiateAntflyInferenceWasm(root, { memoryModel });
  const bytes = new Uint8Array([0, 1, 127, 128, 255]);
  const ptr = runtime.alloc(bytes.byteLength);
  runtime.bytesIn(ptr, bytes);
  assert.deepEqual(runtime.read(Uint8Array, ptr, bytes.byteLength), bytes);
  runtime.free(ptr, bytes.byteLength);

  if (memoryModel === "wasm32") assert.equal(runtime.offset(-1), 0xffffffff);
  else assert.throws(() => runtime.offset(BigInt(Number.MAX_SAFE_INTEGER) + 1n), /safe integer range/);
  const config = new TextEncoder().encode("{}");
  const configPtr = runtime.alloc(config.length);
  const modelPtr = runtime.alloc(1);
  runtime.bytesIn(configPtr, config);
  runtime.bytesIn(modelPtr, Uint8Array.of(0));
  try {
    assert.equal(runtime.wasm.load_model_safetensors(modelPtr, runtime.size(1), configPtr, runtime.size(config.length)), 0);
    assert.equal(runtime.abi.diagnostic(), "FileTooSmall");
    assert.equal(runtime.wasm.extraction_error_ptr(), runtime.wasm.inference_error_ptr());
    assert.equal(runtime.wasm.extraction_error_len(), runtime.wasm.inference_error_len());
    assert.throws(
      () => runtime.abi.invoke("embed", [0, modelPtr, runtime.size(0), modelPtr, runtime.size(0), 1, 1, modelPtr]),
      error => /embed failed: InvalidHandle/.test(error.message) && error.fatal !== true && !error.cause,
    );
    const successful = runtime.alloc(1);
    assert.equal(runtime.abi.diagnostic(), "");
    runtime.free(successful, 1);
  } finally {
    runtime.free(modelPtr, 1);
    runtime.free(configPtr, config.length);
  }

  const tokenizer = new TextEncoder().encode(JSON.stringify({
    version: "1.0", added_tokens: [], normalizer: null,
    pre_tokenizer: { type: "BertPreTokenizer" },
    model: { type: "WordPiece", unk_token: "[UNK]", continuing_subword_prefix: "##", max_input_chars_per_word: 100, vocab: { "[UNK]": 0 } },
    post_processor: null, decoder: { type: "WordPiece", prefix: "##", cleanup: true },
  }));
  const direct = new InferenceWeb();
  await direct.init(runtime.wasmPath, { wasmMemoryModel: memoryModel });
  try {
    await assert.rejects(direct.loadModel(Uint8Array.of(0), {}), returnedModelError);
    const handle = await direct.loadTokenizer(tokenizer);
    assert.deepEqual(direct.tokenizeRaw(handle, ""), new Int32Array());
    assert.equal(direct.decodeTokens(handle, []), "");
    direct.unloadTokenizer(handle);
    const extraction = new ExtractionSession(direct.wasm, direct.abi);
    assert.throws(() => extraction.run({}), /extraction_run failed: ModelNotLoaded/);
    assert.equal(direct.abi.invalidated, false);
  } finally {
    direct.destroy();
  }

  const fixturePath = join(root, "zig-out", "bin", `antfly-inference-diagnostics-${memoryModel}.wasm`);
  const fixtureBytes = await readFile(fixturePath);
  const fixture = async () => {
    const { instance } = await WebAssembly.instantiate(fixtureBytes, {});
    return { raw: instance.exports, abi: createWasmAbi(instance.exports) };
  };
  const allocation = await fixture();
  assert.throws(
    () => allocation.abi.invoke("wasm_alloc", [allocation.abi.size(8192)]),
    error => /wasm_alloc failed: OutOfMemory/.test(error.message) && error.fatal !== true && !error.cause,
  );
  assert.equal(allocation.abi.invoke("fixture_success"), 0);
  assert.equal(allocation.abi.diagnostic(), "");
  const bounds = await fixture();
  const legacy = await fixture();
  const input = legacy.abi.alloc(1);
  legacy.abi.copyBytesIn(input, Uint8Array.of(0));
  assert.equal(legacy.abi.exports.load_model_safetensors(input, legacy.abi.size(1), input, legacy.abi.size(0)), 0);
  const later = legacy.abi.alloc(1); // A later successful call clears Zig state.
  assert.equal(legacy.abi.diagnostic(), "");
  assert.match(legacy.abi.error("missing failure").message, /load_model_safetensors failed: FixtureFailure/);
  legacy.abi.free(later, 1);
  legacy.abi.free(input, 1);
  assert.throws(
    () => bounds.abi.invoke("fixture_bounds", [1]),
    error => /fixture_bounds trapped: .*index out of bounds/.test(error.message) &&
      error.fatal === true && error.cause instanceof WebAssembly.RuntimeError,
  );
  assert(bounds.raw.inference_error_len() > 0);
  assert(bounds.raw.inference_error_len() <= 512);
  assert.throws(() => bounds.abi.invoke("fixture_success"), /fixture_bounds trapped:/);
  const engine = await fixture();
  assert.throws(() => engine.abi.invoke("fixture_failure"), /FixtureFailure/);
  assert.throws(
    () => engine.abi.invoke("fixture_engine_trap"),
    error => error.fatal === true && error.cause instanceof WebAssembly.RuntimeError &&
      error.message.includes(`fixture_engine_trap trapped: ${error.cause.message}`) &&
      !error.message.includes("FixtureFailure"),
  );

  const previousWorker = globalThis.Worker, previousLocation = globalThis.location;
  globalThis.Worker = class {
    constructor(module) {
      this.worker = new NodeWorker(new URL(import.meta.url), { workerData: { module: module.href ?? String(module) } });
      this.closed = new Promise(resolve => this.worker.once("exit", resolve));
      this.worker.on("message", data => this.onmessage?.({ data }));
      this.worker.on("error", error => this.onerror?.({ message: error.message }));
      this.worker.on("messageerror", () => this.onmessageerror?.());
    }
    postMessage(message, transfer) { this.worker.postMessage(message, transfer); }
    terminate() { return this.worker.terminate(); }
  };
  globalThis.location = new URL("./", import.meta.url);
  async function inWorker(wasmPath, run) {
    const client = new InferenceWeb();
    let worker;
    try {
      await client.init(pathToFileURL(wasmPath), {
        worker: true, wasmMemoryModel: memoryModel, workerUrl: new URL("./inference-worker.js", import.meta.url),
      });
      worker = client._worker;
      await run(client);
    } finally {
      worker ??= client._worker;
      client.destroy();
      await worker?.closed;
    }
  }
  try {
    await inWorker(runtime.wasmPath, async client => {
      await assert.rejects(client.loadModel(Uint8Array.of(0), {}), returnedModelError);
      const handle = await client.loadTokenizer(tokenizer);
      assert.deepEqual(await client.tokenizeRaw(handle, ""), new Int32Array());
      assert.equal(await client.decodeTokens(handle, []), "");
      await client.unloadTokenizer(handle);
      await assert.rejects(client.embed(0, [], [], 1, 0), /embed failed: InvalidHandle/);
      await assert.rejects(client.runExtraction({}), /extraction_run failed: ModelNotLoaded/);
      assert.notEqual(client._worker, null);
    });
    await inWorker(fixturePath, async client => {
      await assert.rejects(
        client.loadModel(Uint8Array.of(1), {}),
        error => /load_model_safetensors trapped: .*index out of bounds/.test(error.message) &&
          error.fatal === true && error.cause?.name === "RuntimeError",
      );
      assert.equal(client._worker, null);
    });
    await inWorker(fixturePath, async client => {
      await assert.rejects(
        client.loadModel(Uint8Array.of(2), {}),
        error => error.fatal === true && error.cause?.name === "RuntimeError" &&
          error.message.includes(`load_model_safetensors trapped: ${error.cause.message}`) &&
          !error.message.includes("FixtureFailure"),
      );
      assert.equal(client._worker, null);
    });
  } finally {
    globalThis.Worker = previousWorker;
    globalThis.location = previousLocation;
  }
  console.log(`inference ${memoryModel} ABI, diagnostics, panic and worker propagation passed`);
}

function returnedModelError(error) {
  return /load_model_safetensors failed: FileTooSmall/.test(error.message) &&
    error.operation === "load_model_safetensors" && error.fatal !== true && !error.cause;
}
