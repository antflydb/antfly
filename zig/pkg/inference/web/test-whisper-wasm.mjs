#!/usr/bin/env node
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

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { resolve, sep } from 'node:path';
import { instantiateAntflyInferenceWasm } from './test-wasm-runtime.mjs';

const root = new URL('../', import.meta.url);
const modelDir = process.env.WHISPER_MODEL
  ? pathToFileURL(resolve(process.env.WHISPER_MODEL) + sep)
  : new URL('models/openai/whisper-tiny/', root);
const required = ['config.json', 'tokenizer.json', 'model.safetensors'];
const missing = required.filter(name => !fs.existsSync(new URL(name, modelDir)));
if (missing.length) throw new Error(`Missing Whisper model files in ${fileURLToPath(modelDir)}: ${missing.join(', ')}`);

const { wasm, abi, size, offset } = await instantiateAntflyInferenceWasm(fileURLToPath(root), { memoryModel: 'wasm32' });
assert.equal(wasm.whisper_abi_version(), 6);
const allocated = [];
function alloc(Type, input) {
  const count = typeof input === 'number' ? input : input.length;
  const bytes = count * Type.BYTES_PER_ELEMENT;
  const ptr = abi.invoke('wasm_alloc', [size(bytes)]);
  allocated.push([ptr, bytes]);
  if (typeof input !== 'number') abi.writeArray(Type, ptr, input);
  return ptr;
}
function release() { abi.free(...allocated.pop()); }
function assertCapacity(call, ptr, count) {
  const guarded = abi.view(Uint32Array, ptr, count + 2);
  guarded.fill(0x5a5a5a5a);
  const dest = offset(ptr) + 4;
  assert.throws(() => call(dest, count - 1), /OutputBufferTooSmall/);
  assert(abi.view(Uint32Array, ptr, count + 2).every(word => word === 0x5a5a5a5a), 'small destination must not be written');
  assert.equal(call(dest, count), count);
  assert.equal(abi.view(Uint32Array, ptr, count + 2)[0], 0x5a5a5a5a);
  assert.equal(abi.view(Uint32Array, ptr, count + 2)[count + 1], 0x5a5a5a5a);
  assert(abi.view(Float32Array, dest, count).every(Number.isFinite));
  return dest;
}
function assertLogits(actual, expected) {
  assert.equal(actual.length, expected.length);
  for (let i = 0; i < actual.length; i++) {
    assert(Math.abs(actual[i] - expected[i]) <= 1e-3 + Math.abs(expected[i]) * 1e-4,
      `cached logit ${i}: ${actual[i]} != raw ${expected[i]}`);
  }
}

let model = 0;
let request = 0;
try {
  const configBytes = fs.readFileSync(new URL('config.json', modelDir));
  const { d_model, num_mel_bins, vocab_size, decoder_start_token_id } = JSON.parse(configBytes);
  {
    const weights = fs.readFileSync(new URL('model.safetensors', modelDir));
    const weightsPtr = alloc(Uint8Array, weights), configPtr = alloc(Uint8Array, configBytes);
    const load = () => abi.invoke('load_model_whisper', [weightsPtr, size(weights.length), configPtr, size(configBytes.length)]);
    // Steady-state unload/reload reuses the arena, including FP32 weights.
    let highWater;
    for (let attempt = 0; attempt < 3; attempt++) {
      model = load();
      wasm.unload_model(model);
      model = 0;
      if (attempt === 1) highWater = wasm.memory.buffer.byteLength;
      if (attempt === 2) assert.equal(wasm.memory.buffer.byteLength, highWater);
    }
    const badConfig = new TextEncoder().encode(JSON.stringify({ ...JSON.parse(configBytes), num_mel_bins: num_mel_bins + 1 }));
    const badPtr = alloc(Uint8Array, badConfig);
    assert.throws(() => abi.invoke('load_model_whisper', [weightsPtr, size(weights.length), badPtr, size(badConfig.length)]), /InvalidWhisperWeightShape/);
    release();
    model = load();
    release(); release();
  }
  // Short deterministic input exercises the actual encoder with a bounded destination.
  const frames = 64, encSeq = frames / 2, melCount = frames * num_mel_bins;
  const mel = alloc(Float32Array, Float32Array.from({ length: melCount }, (_, i) => Math.sin(i)));
  const encCount = encSeq * d_model;
  const hidden = assertCapacity((ptr, cap) => abi.invoke('whisper_encode', [model, mel, size(melCount), 1, frames, ptr, size(cap)]), alloc(Float32Array, encCount + 2), encCount);
  const ids = alloc(BigInt64Array, BigInt64Array.of(BigInt(decoder_start_token_id), 1n, 2n, 3n));
  const mask = alloc(BigInt64Array, new BigInt64Array(encSeq).fill(1n));
  const rows = 3, count = rows * vocab_size;
  const raw = assertCapacity((ptr, cap) => abi.invoke('whisper_decode', [model, ids, size(rows), hidden, size(encCount), mask, size(encSeq), 1, rows, encSeq, ptr, size(cap)]), alloc(Float32Array, count + 2), count);
  const expectedPrefill = abi.readCopy(Float32Array, raw + (rows - 1) * vocab_size * 4, vocab_size);
  request = abi.invoke('whisper_request_create', [model, mel, size(melCount), frames]);
  assert.throws(() => abi.invoke('whisper_request_create', [model, mel, size(melCount), frames]), /WhisperRequestBusy/);
  const guarded = alloc(Float32Array, vocab_size + 2);
  const cached = assertCapacity((ptr, cap) => abi.invoke('whisper_request_step', [model, request, ids, size(rows), ptr, size(cap)]), guarded, vocab_size);
  assertLogits(abi.readCopy(Float32Array, cached, vocab_size), expectedPrefill);
  const beforeInvalid = abi.readCopy(Uint32Array, guarded, vocab_size + 2);
  assert.throws(() => abi.invoke('whisper_request_step', [model, request, ids, size(rows), cached, size(vocab_size)]), /InvalidInputShape/);
  const nextId = alloc(BigInt64Array, BigInt64Array.of(-1n));
  assert.throws(() => abi.invoke('whisper_request_step', [model, request, nextId, size(1), cached, size(vocab_size)]), /InvalidTokenId/);
  assert.deepEqual(abi.readCopy(Uint32Array, guarded, vocab_size + 2), beforeInvalid);
  abi.writeArray(BigInt64Array, nextId, BigInt64Array.of(3n));
  const rawNext = alloc(Float32Array, 4 * vocab_size);
  assert.equal(abi.invoke('whisper_decode', [model, ids, size(4), hidden, size(encCount), mask, size(encSeq), 1, 4, encSeq, rawNext, size(4 * vocab_size)]), 4 * vocab_size);
  const expectedNext = abi.readCopy(Float32Array, offset(rawNext) + 3 * vocab_size * 4, vocab_size);
  const continuation = assertCapacity((ptr, cap) => abi.invoke('whisper_request_step', [model, request, nextId, size(1), ptr, size(cap)]), guarded, vocab_size);
  assertLogits(abi.readCopy(Float32Array, continuation, vocab_size), expectedNext);
  const previous = request;
  abi.invoke('whisper_request_free', [model, request]);
  abi.invoke('whisper_request_free', [model, request]);
  request = abi.invoke('whisper_request_create', [model, mel, size(melCount), frames]);
  assert.notEqual(request, previous);
  assert.throws(() => abi.invoke('whisper_request_step', [model, previous, ids, size(rows), cached, size(vocab_size)]), /InvalidWhisperRequest/);
  abi.invoke('whisper_request_free', [model, previous]);
  assert.equal(abi.invoke('whisper_request_step', [model, request, ids, size(rows), cached, size(vocab_size)]), vocab_size);
  assertLogits(abi.readCopy(Float32Array, cached, vocab_size), expectedPrefill);
  // Model unload must also retire an in-flight request before its weights.
  wasm.unload_model(model);
  assert.throws(() => abi.invoke('whisper_request_step', [model, request, nextId, size(1), cached, size(vocab_size)]), /InvalidHandle/);
  request = 0;
  model = 0;
  console.log('Whisper raw and incremental logits agree; output bounds, retry, reset and request ownership are preserved');
} finally {
  if (request && !abi.invalidated) abi.invoke('whisper_request_free', [model, request]);
  for (let i = allocated.length; i > 0; i--) release();
  if (model) wasm.unload_model(model);
}
