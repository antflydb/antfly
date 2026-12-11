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
import { fileURLToPath } from 'node:url';
import { blobReader, loadParakeet, transcribeParakeet, unloadParakeet } from './runtime/parakeet-session.js';
import { instantiateAntflyInferenceWasm } from './test-wasm-runtime.mjs';

const encoder = {
  hidden_size: 4, intermediate_size: 4, num_attention_heads: 1, num_hidden_layers: 1,
  num_mel_bins: 4, subsampling_conv_channels: 1, subsampling_factor: 2,
  attention_bias: false, convolution_bias: false,
};
const config = { model_type: 'parakeet_ctc', vocab_size: 2, encoder_config: encoder };
const processor = { n_fft: 16, win_length: 8, hop_length: 8 };
const word = 'a'.repeat(5000);
const tokenizer = { model: { type: 'BPE', vocab: { [word]: 0, '<pad>': 1 } } };

function fixture({ omit } = {}) {
  const header = {};
  const chunks = [];
  let offset = 0;
  function tensor(name, shape, values) {
    if (name === omit) return;
    const count = shape.reduce((a, b) => a * b);
    const data = values ? Float32Array.from(values) : new Float32Array(count);
    const size = data.byteLength;
    header[name] = { dtype: 'F32', shape, data_offsets: [offset, offset + size] };
    chunks.push(data);
    offset += size;
  }
  function pair(name, shape, bias) {
    tensor(`${name}.weight`, shape);
    if (bias) tensor(`${name}.bias`, [shape[0]]);
  }
  pair('encoder.subsampling.layers.0', [1, 1, 3, 3], true);
  pair('encoder.subsampling.linear', [4, 2], true);
  const layer = 'encoder.layers.0.';
  for (const norm of ['norm_feed_forward1', 'norm_self_att', 'norm_conv', 'norm_feed_forward2', 'norm_out', 'conv.norm']) {
    pair(layer + norm, [4], true);
  }
  for (const linear of [
    'feed_forward1.linear1', 'feed_forward1.linear2', 'feed_forward2.linear1', 'feed_forward2.linear2',
    'self_attn.q_proj', 'self_attn.k_proj', 'self_attn.v_proj', 'self_attn.o_proj', 'self_attn.relative_k_proj',
  ]) {
    pair(layer + linear, [4, 4], false);
  }
  for (const bias of ['self_attn.bias_u', 'self_attn.bias_v', 'conv.norm.running_mean']) {
    tensor(layer + bias, [4]);
  }
  tensor(layer + 'conv.norm.running_var', [4], [1, 1, 1, 1]);
  pair(layer + 'conv.pointwise_conv1', [8, 4, 1], false);
  pair(layer + 'conv.depthwise_conv', [4, 1, 9], false);
  pair(layer + 'conv.pointwise_conv2', [4, 4, 1], false);
  tensor('ctc_head.weight', [2, 4]);
  tensor('ctc_head.bias', [2], [1, 0]);
  const json = new TextEncoder().encode(JSON.stringify(header));
  const prefix = new ArrayBuffer(8);
  new DataView(prefix).setBigUint64(0, BigInt(json.length), true);
  return blobReader(new Blob([prefix, json, ...chunks]));
}

const root = fileURLToPath(new URL('../', import.meta.url));
const memoryModel = process.env.PARAKEET_MEMORY_MODEL ?? 'wasm32';
const { abi } = await instantiateAntflyInferenceWasm(root, { memoryModel });
const options = { abi, config, processor, tokenizer };

await assert.rejects(
  loadParakeet({ ...options, weights: fixture({ omit: 'encoder.layers.0.self_attn.k_proj.weight' }) }),
  /MissingWeight/,
);
const model = await loadParakeet({ ...options, weights: fixture() });
try {
  const repeated = transcribeParakeet(abi, model, new Float32Array(32), 16000);
  assert.equal(repeated.text, word);
  assert.equal(repeated.stats.encoderFrames, 2);
  assert.equal(repeated.stats.tokens, 1);
  assert.equal(transcribeParakeet(abi, model, new Float32Array(8), 16000).text, '');
  assert.throws(() => transcribeParakeet(abi, model, new Float32Array(), 16000), /UnsupportedAudioFormat/);
  assert.throws(() => transcribeParakeet(abi, model, new Float32Array(), 0), /sample rate/);
} finally {
  unloadParakeet(abi, model);
}

const replacement = await loadParakeet({ ...options, weights: fixture() });
try {
  unloadParakeet(abi, model);
  assert.throws(() => transcribeParakeet(abi, model, new Float32Array(32), 16000), /InvalidHandle/);
  assert.equal(transcribeParakeet(abi, replacement, new Float32Array(32), 16000).text, word);
} finally {
  unloadParakeet(abi, replacement);
}

// A failed allocation must free every earlier allocation and dispatch no work.
for (const failure of [1, 2, 3]) {
  const live = new Set();
  let attempt = 0;
  const failingAbi = {
    memoryModel,
    alloc() {
      if (++attempt === failure) return 0;
      live.add(attempt);
      return attempt;
    },
    free(ptr) { if (ptr) assert(live.delete(ptr)); },
    error: message => new Error(message),
  };
  assert.throws(() => transcribeParakeet(failingAbi, model, new Float32Array(32), 16000), /alloc failed/);
  assert.equal(live.size, 0);
}
console.log(`Parakeet streaming and transcript ownership passed on ${memoryModel}`);
