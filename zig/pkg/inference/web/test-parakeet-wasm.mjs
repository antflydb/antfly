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

// Usage: PARAKEET_MODEL=<hf dir> [PARAKEET_MEMORY_MODEL=wasm64] node test-parakeet-wasm.mjs
//        [--weights model.F16.gguf] [--dictionary names.json] [--json] audio.wav...
// Streams weights into wasm memory and transcribes each 16-bit PCM WAV file.
// F32 weights of a 0.6B model exceed the 2 GiB wasm32 limit; use wasm64.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { resolve, join, basename } from 'node:path';
import { fileURLToPath } from 'node:url';
import { instantiateAntflyInferenceWasm } from './test-wasm-runtime.mjs';
import { loadParakeet, setParakeetDictionary, transcribeParakeet, unloadParakeet } from './runtime/parakeet-session.js';

const args = process.argv.slice(2);
let weightsName = 'model.safetensors';
let json = false;
let dictionaryPath = null;
const audio = [];
for (let i = 0; i < args.length; i++) {
  if (args[i] === '--weights') weightsName = args[++i];
  else if (args[i] === '--dictionary') dictionaryPath = args[++i];
  else if (args[i] === '--json') json = true;
  else audio.push(args[i]);
}
const modelDir = resolve(process.env.PARAKEET_MODEL ?? 'models/nvidia/parakeet-tdt-0.6b-v3');
for (const name of ['config.json', 'tokenizer.json', weightsName]) {
  if (!fs.existsSync(join(modelDir, name))) throw new Error(`Missing ${name} in ${modelDir}`);
}
const processorName = ['processor_config.json', 'preprocessor_config.json'].find(n => fs.existsSync(join(modelDir, n)));

function fileReader(path) {
  const fd = fs.openSync(path, 'r');
  const size = fs.fstatSync(fd).size;
  return {
    size,
    async read(offset, length) {
      const buffer = new Uint8Array(length);
      let done = 0;
      while (done < length) {
        const n = fs.readSync(fd, buffer, done, length - done, offset + done);
        if (n === 0) break;
        done += n;
      }
      return done === length ? buffer : buffer.subarray(0, done);
    },
    close() { fs.closeSync(fd); },
  };
}

function readWav(path) {
  const bytes = fs.readFileSync(path);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  assert.equal(bytes.toString('ascii', 0, 4), 'RIFF');
  let pos = 12;
  let rate = 0, channels = 0, bits = 0;
  while (pos + 8 <= bytes.length) {
    const id = bytes.toString('ascii', pos, pos + 4);
    const len = view.getUint32(pos + 4, true);
    if (id === 'fmt ') {
      channels = view.getUint16(pos + 10, true);
      rate = view.getUint32(pos + 12, true);
      bits = view.getUint16(pos + 22, true);
    } else if (id === 'data') {
      assert.equal(bits, 16, 'only 16-bit PCM WAV is supported');
      const frames = Math.floor(len / 2 / channels);
      const pcm = new Float32Array(frames);
      for (let f = 0; f < frames; f++) {
        let sum = 0;
        for (let c = 0; c < channels; c++) sum += view.getInt16(pos + 8 + (f * channels + c) * 2, true);
        pcm[f] = sum / channels / 32768;
      }
      return { pcm, rate };
    }
    pos += 8 + len + (len & 1);
  }
  throw new Error(`No data chunk in ${path}`);
}

const root = process.env.ANTFLY_INFERENCE_WASM_ROOT ?? fileURLToPath(new URL('../', import.meta.url));
const memoryModel = process.env.PARAKEET_MEMORY_MODEL ?? 'wasm32';
const { wasm, abi } = await instantiateAntflyInferenceWasm(root, { memoryModel });
assert.equal(wasm.parakeet_abi_version(), 2);

const weights = fileReader(join(modelDir, weightsName));
const loadStart = performance.now();
const model = await loadParakeet({
  abi,
  config: fs.readFileSync(join(modelDir, 'config.json')),
  processor: processorName ? fs.readFileSync(join(modelDir, processorName)) : null,
  tokenizer: fs.readFileSync(join(modelDir, 'tokenizer.json')),
  weights,
});
weights.close();
const loadMs = performance.now() - loadStart;
if (!json) console.log(`loaded ${model.tensorCount} tensors (${(model.weightBytes / 1e6).toFixed(0)} MB, ${model.format}) in ${loadMs.toFixed(0)} ms; ${memoryModel} memory ${(wasm.memory.buffer.byteLength / 1e6).toFixed(0)} MB`);

if (dictionaryPath) {
  const entries = JSON.parse(fs.readFileSync(dictionaryPath, 'utf8'));
  const used = setParakeetDictionary(abi, model, entries);
  if (!json) console.log(`dictionary: ${used} of ${entries.length} entries in use`);
}

for (const path of audio) {
  const { pcm, rate } = readWav(path);
  const { text, stats } = transcribeParakeet(abi, model, pcm, rate);
  const totalMs = stats.elapsedMs;
  if (json) {
    console.log(JSON.stringify({ audio: path, weights: weightsName, text, audio_seconds: stats.audioSeconds, weight_bytes: model.weightBytes, load_ms: loadMs, memory_bytes: wasm.memory.buffer.byteLength, memory_model: memoryModel, total_ms: totalMs, rtf: totalMs / 1000 / stats.audioSeconds, ...stats }));
  } else {
    console.log(`${basename(path)} ${stats.audioSeconds.toFixed(1)}s rtf=${(totalMs / 1000 / stats.audioSeconds).toFixed(3)} frames=${stats.encoderFrames} tokens=${stats.tokens}: ${text}`);
  }
}
unloadParakeet(abi, model);
