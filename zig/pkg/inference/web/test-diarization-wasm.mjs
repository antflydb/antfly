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

// Usage: DIARIZATION_MODEL=<nvidia/Nemotron-3-Diarization dir>
//        [ANTFLY_INFERENCE_WASM_ROOT=<dir holding zig-out/bin>] node test-diarization-wasm.mjs
// Streams the safetensors checkpoint into the WASM SIMD module, diarizes the
// two-voice fixture (English, Spanish, English, Spanish), and checks that a
// whole recording and the same audio streamed live give the same timeline.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { instantiateAntflyInferenceWasm } from './test-wasm-runtime.mjs';
import { diarize, loadDiarizer, openDiarizationStream, unloadDiarizer } from './runtime/diarization-session.js';

const modelDir = process.env.DIARIZATION_MODEL;
if (!modelDir) {
  console.log('skip: set DIARIZATION_MODEL to an nvidia/Nemotron-3-Diarization directory');
  process.exit(0);
}

function fileReader(path) {
  const fd = fs.openSync(path, 'r');
  return {
    size: fs.fstatSync(fd).size,
    async read(offset, length) {
      const buffer = Buffer.alloc(length);
      const n = fs.readSync(fd, buffer, 0, length, offset);
      return new Uint8Array(buffer.buffer, buffer.byteOffset, n);
    },
    close() { fs.closeSync(fd); },
  };
}

function readWav16k(path) {
  const bytes = fs.readFileSync(path);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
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
      const width = bits / 8;
      const frames = Math.floor(len / width / channels);
      const pcm = new Float32Array(frames);
      for (let f = 0; f < frames; f++) {
        let sum = 0;
        for (let c = 0; c < channels; c++) {
          const at = pos + 8 + (f * channels + c) * width;
          sum += bits === 16 ? view.getInt16(at, true) / 32768 : (view.getUint8(at) - 128) / 128;
        }
        pcm[f] = sum / channels;
      }
      if (rate === 16000) return pcm;
      const out = new Float32Array(Math.floor(frames * 16000 / rate));
      for (let i = 0; i < out.length; i++) {
        const x = i * rate / 16000;
        const j = Math.floor(x);
        out[i] = pcm[j] + (pcm[Math.min(j + 1, frames - 1)] - pcm[j]) * (x - j);
      }
      return out;
    }
    pos += 8 + len + (len & 1);
  }
  throw new Error(`No data chunk in ${path}`);
}

const here = fileURLToPath(new URL('./', import.meta.url));
const testdata = resolve(here, '../../../e2e/inference/testdata');
const english = readWav16k(join(testdata, 'whisper_quality.wav'));
const spanish = readWav16k(join(testdata, 'whisper_spanish_quality.wav'));
const pause = new Float32Array(6400);
const parts = [english, pause, spanish, pause, english, pause, spanish];
const pcm = new Float32Array(parts.reduce((n, p) => n + p.length, 0));
parts.reduce((at, p) => { pcm.set(p, at); return at + p.length; }, 0);

const root = process.env.ANTFLY_INFERENCE_WASM_ROOT ?? fileURLToPath(new URL('../', import.meta.url));
const { wasm, abi } = await instantiateAntflyInferenceWasm(root, {});
assert.equal(wasm.diarization_abi_version(), 1);
// The transformers checkpoint, or a GGUF export alone (NVIDIA's Sortformer
// GGUF carries its configuration).
const optional = (name) => (fs.existsSync(join(modelDir, name)) ? fs.readFileSync(join(modelDir, name)) : undefined);
const ggufName = fs.readdirSync(modelDir).find((name) => name.endsWith('.gguf'));
const primary = fs.existsSync(join(modelDir, 'model.safetensors')) ? 'model.safetensors' : ggufName;
const weights = fileReader(join(modelDir, primary));
const started = performance.now();
const model = await loadDiarizer({ abi, config: optional('config.json'), processor: optional('processor_config.json'), weights });
weights.close();
console.log(`loaded ${model.tensorCount} tensors (${(model.weightBytes / 1e6).toFixed(0)} MB) in ${(performance.now() - started).toFixed(0)} ms`);

const speakersOf = (result) => new Set(result.regions.flatMap((r) => r.speakers));
const t0 = performance.now();
const whole = diarize(abi, model, pcm, 16000, { profile: 'low_latency' });
const seconds = pcm.length / 16000;
console.log(`whole recording: ${whole.regions.length} regions, speakers ${[...speakersOf(whole)].join(',')}, rtf ${((performance.now() - t0) / 1000 / seconds).toFixed(3)}`);
assert.ok(speakersOf(whole).size >= 2, 'two voices should give at least two speakers');
assert.equal(whole.speakers_saturated, false);

// The same audio pushed live in 250 ms pieces gives the same timeline, and
// a region is never returned twice.
const stream = openDiarizationStream(abi, model, { profile: 'low_latency' });
const streamed = [];
try {
  for (let at = 0; at < pcm.length; at += 4000) streamed.push(...stream.push(pcm.subarray(at, at + 4000)).regions);
  streamed.push(...stream.finish().regions);
} finally {
  stream.close();
}
const merged = [];
for (const region of streamed) {
  const last = merged.at(-1);
  if (last && last.end_ms === region.start_ms && last.speakers.join() === region.speakers.join()) last.end_ms = region.end_ms;
  else merged.push({ ...region });
}
assert.deepEqual(merged, whole.regions);

// The first and second English passages are the same voice.
const speakerAt = (ms) => whole.regions.find((r) => r.start_ms <= ms && ms < r.end_ms)?.speakers ?? [];
const englishMid = english.length / 32;
const secondEnglishMid = (english.length + spanish.length + 2 * pause.length) / 16 + englishMid;
assert.deepEqual(speakerAt(secondEnglishMid), speakerAt(englishMid));

unloadDiarizer(abi, model);

// NVIDIA's GGUF export (Q8_0 linears, NeMo tensor names) gives the same
// speakers; quantization may move a boundary by a few frames.
const gguf = primary === ggufName ? undefined : ggufName;
if (gguf) {
  const reader = fileReader(join(modelDir, gguf));
  const quantized = await loadDiarizer({ abi, config: optional('config.json'), processor: optional('processor_config.json'), weights: reader });
  reader.close();
  assert.equal(quantized.format, 'gguf');
  const result = diarize(abi, quantized, pcm, 16000, { profile: 'low_latency' });
  const at = (regions, ms) => regions.find((r) => r.start_ms <= ms && ms < r.end_ms)?.speakers.join() ?? '';
  let same = 0, total = 0;
  for (let ms = 5; ms < seconds * 1000; ms += 10, total++) if (at(result.regions, ms) === at(whole.regions, ms)) same++;
  console.log(`${gguf}: ${(quantized.weightBytes / 1e6).toFixed(0)} MB, ${(same / total * 100).toFixed(2)}% of frames agree with safetensors`);
  assert.ok(same / total >= 0.98);
  unloadDiarizer(abi, quantized);
}
console.log('ok');
