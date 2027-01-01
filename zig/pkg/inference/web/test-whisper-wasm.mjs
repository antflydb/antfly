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

// A small random Whisper checkpoint in the real tensor layout (64-wide heads,
// no K bias), so CI runs the test without a downloaded model.
function syntheticWhisper() {
  const config = {
    model_type: 'whisper', d_model: 128, encoder_layers: 2, decoder_layers: 2,
    encoder_attention_heads: 2, decoder_attention_heads: 2, encoder_ffn_dim: 256, decoder_ffn_dim: 256,
    num_mel_bins: 80, vocab_size: 96, max_source_positions: 64, max_target_positions: 32,
    bos_token_id: 90, eos_token_id: 90, pad_token_id: 90, decoder_start_token_id: 91,
  };
  let state = 0x2545f491;
  const random = () => { state ^= state << 13; state ^= state >>> 17; state ^= state << 5; return ((state >>> 0) / 0x100000000 - 0.5) * 0.2; };
  const entries = [];
  const add = (name, shape, fill) => {
    const values = new Float32Array(shape.reduce((a, b) => a * b, 1));
    for (let i = 0; i < values.length; i++) values[i] = fill ?? random();
    entries.push([name, shape, values]);
  };
  const d = config.d_model;
  const linear = (prefix, out, input, bias = true) => { add(`${prefix}.weight`, [out, input]); if (bias) add(`${prefix}.bias`, [out]); };
  const norm = prefix => { add(`${prefix}.weight`, [d], 1); add(`${prefix}.bias`, [d], 0); };
  add('model.encoder.conv1.weight', [d, config.num_mel_bins, 3]); add('model.encoder.conv1.bias', [d]);
  add('model.encoder.conv2.weight', [d, d, 3]); add('model.encoder.conv2.bias', [d]);
  add('model.encoder.embed_positions.weight', [config.max_source_positions, d]);
  add('model.decoder.embed_positions.weight', [config.max_target_positions, d]);
  add('model.decoder.embed_tokens.weight', [config.vocab_size, d]);
  for (const side of ['encoder', 'decoder']) {
    norm(`model.${side}.layer_norm`);
    for (let layer = 0; layer < config[`${side}_layers`]; layer++) {
      const prefix = `model.${side}.layers.${layer}`;
      const attentions = side === 'decoder' ? ['self_attn', 'encoder_attn'] : ['self_attn'];
      for (const attention of attentions) {
        for (const projection of ['q_proj', 'k_proj', 'v_proj', 'out_proj']) linear(`${prefix}.${attention}.${projection}`, d, d, projection !== 'k_proj');
        norm(`${prefix}.${attention}_layer_norm`);
      }
      norm(`${prefix}.final_layer_norm`);
      linear(`${prefix}.fc1`, config[`${side}_ffn_dim`], d);
      linear(`${prefix}.fc2`, d, config[`${side}_ffn_dim`]);
    }
  }
  const header = {}; let position = 0;
  for (const [name, shape, values] of entries) { header[name] = { dtype: 'F32', shape, data_offsets: [position, position + values.byteLength] }; position += values.byteLength; }
  const headerBytes = Buffer.from(JSON.stringify(header)), prefix = Buffer.alloc(8);
  prefix.writeBigUInt64LE(BigInt(headerBytes.length));
  const weights = Buffer.concat([prefix, headerBytes, ...entries.map(([, , values]) => Buffer.from(values.buffer))]);
  return { configBytes: Buffer.from(JSON.stringify(config)), weights, source: 'synthetic checkpoint' };
}

function whisperCheckpoint() {
  const explicit = process.env.WHISPER_MODEL;
  const modelDir = explicit ? pathToFileURL(resolve(explicit) + sep) : new URL('models/openai/whisper-tiny/', root);
  const required = ['config.json', 'model.safetensors'];
  const missing = required.filter(name => !fs.existsSync(new URL(name, modelDir)));
  if (missing.length) {
    if (explicit) throw new Error(`Missing Whisper model files in ${fileURLToPath(modelDir)}: ${missing.join(', ')}`);
    return syntheticWhisper();
  }
  return { configBytes: fs.readFileSync(new URL('config.json', modelDir)), weights: fs.readFileSync(new URL('model.safetensors', modelDir)), source: fileURLToPath(modelDir) };
}

const { wasm, abi, size, offset } = await instantiateAntflyInferenceWasm(fileURLToPath(root), { memoryModel: 'wasm32' });
assert.equal(wasm.whisper_abi_version(), 3);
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
  const { configBytes, weights, source } = whisperCheckpoint();
  const { d_model, num_mel_bins, vocab_size, decoder_start_token_id } = JSON.parse(configBytes);
  {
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
  console.log(`Whisper raw and incremental logits agree (${source}); output bounds, retry, reset and request ownership are preserved`);
} finally {
  if (request && !abi.invalidated) abi.invoke('whisper_request_free', [model, request]);
  for (let i = allocated.length; i > 0; i--) release();
  if (model) wasm.unload_model(model);
}
