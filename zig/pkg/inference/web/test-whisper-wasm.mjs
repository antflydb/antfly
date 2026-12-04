#!/usr/bin/env node
// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
// Run from pkg/inference: node --max-old-space-size=4096 web/test-whisper-wasm.mjs
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { instantiateAntflyInferenceWasm } from './test-wasm-runtime.mjs';

const root = new URL('../', import.meta.url);
const modelDir = new URL('models/openai/whisper-tiny/', root);
const required = ['config.json', 'tokenizer.json', 'model.safetensors'];
const missing = required.filter(name => !fs.existsSync(new URL(name, modelDir)));
if (missing.length) throw new Error(`Missing Whisper model files in ${fileURLToPath(modelDir)}: ${missing.join(', ')}`);

const { wasm, abi, size, offset } = await instantiateAntflyInferenceWasm(fileURLToPath(root), { memoryModel: 'wasm32' });
assert.equal(wasm.whisper_abi_version(), 2);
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

let model = 0;
try {
  const configBytes = fs.readFileSync(new URL('config.json', modelDir));
  const { d_model, num_mel_bins, vocab_size, decoder_start_token_id } = JSON.parse(configBytes);
  {
    const weights = fs.readFileSync(new URL('model.safetensors', modelDir));
    const weightsPtr = alloc(Uint8Array, weights), configPtr = alloc(Uint8Array, configBytes);
    model = abi.invoke('load_model_whisper', [weightsPtr, size(weights.length), configPtr, size(configBytes.length)]);
    release(); release();
  }
  // Short deterministic input exercises the actual encoder with a bounded destination.
  const frames = 64, encSeq = frames / 2, melCount = frames * num_mel_bins;
  const mel = alloc(Float32Array, Float32Array.from({ length: melCount }, (_, i) => Math.sin(i)));
  const encCount = encSeq * d_model;
  const hidden = assertCapacity((ptr, cap) => abi.invoke('whisper_encode', [model, mel, size(melCount), 1, frames, ptr, size(cap)]), alloc(Float32Array, encCount + 2), encCount);
  const ids = alloc(BigInt64Array, BigInt64Array.of(BigInt(decoder_start_token_id), 1n, 2n));
  const mask = alloc(BigInt64Array, new BigInt64Array(encSeq).fill(1n));
  const rows = 3, count = rows * vocab_size;
  assertCapacity((ptr, cap) => abi.invoke('whisper_decode', [model, ids, size(rows), hidden, size(encCount), mask, size(encSeq), 1, rows, encSeq, ptr, size(cap)]), alloc(Float32Array, count + 2), count);
  console.log('Whisper encoder and 3-row decoder produced finite output and honored destination capacity');
} finally {
  for (let i = allocated.length; i > 0; i--) release();
  if (model) wasm.unload_model(model);
}
