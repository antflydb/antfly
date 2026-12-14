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
//        [DIARIZATION_WEIGHTS=model.safetensors|<export>.gguf] [PLAYWRIGHT_CHANNEL=chrome]
//        WEBGPU_WASM=<antfly-inference-wasm32.wasm built with -Dwebgpu=true>
//        [CPU_WASM=<CPU build, for comparison>] node test-diarization-webgpu.mjs
// Runs speaker diarization in Chromium through InferenceWeb's worker with
// WebGPU, diarizes the two-voice fixture as a whole recording and as a live
// stream, and, given CPU_WASM, checks the WebGPU timeline against WASM SIMD.

import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { extname, join, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

const { DIARIZATION_MODEL, WEBGPU_WASM, CPU_WASM } = process.env;
if (!DIARIZATION_MODEL || !WEBGPU_WASM) {
  console.log('skip: set DIARIZATION_MODEL and WEBGPU_WASM');
  process.exit(0);
}
const here = fileURLToPath(new URL('./', import.meta.url));
// Playwright from the TypeScript workspace (PLAYWRIGHT_MODULE overrides it).
const require = createRequire(resolve(here, '../../../../ts/packages/web/package.json'));
const { chromium } = require(process.env.PLAYWRIGHT_MODULE ?? '@playwright/test');
const testdata = resolve(here, '../../../e2e/inference/testdata');
const types = { '.js': 'text/javascript', '.wasm': 'application/wasm', '.wgsl': 'text/plain', '.wav': 'audio/wav', '.html': 'text/html' };

const server = createServer(async (req, res) => {
  const headers = { 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp' };
  try {
    const path = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
    let file;
    if (path === '/') {
      res.writeHead(200, { ...headers, 'Content-Type': 'text/html' });
      res.end('<!doctype html><title>diarization</title><input type="file" multiple>');
      return;
    }
    if (path === '/gpu.wasm') file = resolve(WEBGPU_WASM);
    else if (path === '/cpu.wasm' && CPU_WASM) file = resolve(CPU_WASM);
    else if (path.startsWith('/fixtures/')) file = join(testdata, path.slice(10));
    else {
      file = resolve(here, path.slice(1));
      if (!file.startsWith(here)) throw new Error('outside');
    }
    const bytes = await readFile(file);
    res.writeHead(200, { ...headers, 'Content-Type': types[extname(file)] ?? 'application/octet-stream' });
    res.end(bytes);
  } catch {
    res.writeHead(404, headers);
    res.end('not found');
  }
});
await new Promise((done) => server.listen(0, '127.0.0.1', done));
const url = `http://127.0.0.1:${server.address().port}/`;

const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL, args: ['--enable-unsafe-webgpu', ...(process.platform === 'darwin' ? ['--use-angle=metal'] : [])] });
try {
  const page = await browser.newPage();
  page.on('console', (msg) => { if (msg.type() === 'error') console.error(`[page] ${msg.text()}`); });
  page.on('response', (r) => { if (r.status() === 404) console.error(`[404] ${r.url()}`); });
  await page.goto(url);
  // DIARIZATION_WEIGHTS picks model.safetensors (default) or the .gguf export.
  const weightsName = process.env.DIARIZATION_WEIGHTS ?? 'model.safetensors';
  // A Sortformer GGUF alone carries its configuration.
  const present = ['config.json', 'processor_config.json'].filter((n) => existsSync(join(DIARIZATION_MODEL, n)));
  await page.locator('input').setInputFiles([...present, weightsName].map((n) => join(DIARIZATION_MODEL, n)));
  const run = (backend, plans = false) => page.evaluate(async ({ backend, plans }) => {
    const { InferenceWeb } = await import('/inference-web.js');
    const files = new Map([...document.querySelector('input').files].map((f) => [f.name, f]));
    let gpu = null;
    if (backend === 'webgpu') {
      const { WebGPUOps } = await import('/webgpu-ops.js');
      gpu = new WebGPUOps();
      if (!await gpu.init()) throw new Error(`WebGPU unavailable: ${gpu.lastInitError}`);
    }
    const runtime = new InferenceWeb();
    await runtime.init(backend === 'webgpu' ? '/gpu.wasm' : '/cpu.wasm', { worker: true, workerUrl: '/inference-worker.js', wasmMemoryModel: 'wasm32', gpu });
    const loadStart = performance.now();
    await runtime.loadDiarizationBundle(files, undefined, { plans });
    const loadMs = performance.now() - loadStart;
    const read = async (name) => new Uint8Array(await (await fetch(`/fixtures/${name}`)).arrayBuffer());
    // English, Spanish, English, Spanish: a WAV the browser decodes itself.
    const en = await read('whisper_quality.wav');
    const es = await read('whisper_spanish_quality.wav');
    const context = new OfflineAudioContext(1, 1, 16000);
    const decode = async (bytes) => (await context.decodeAudioData(bytes.slice().buffer)).getChannelData(0);
    const [a, b] = [await decode(en), await decode(es)];
    const rateA = 16000;
    const pause = new Float32Array(6400);
    const parts = [a, pause, b, pause, a, pause, b];
    const pcm = new Float32Array(parts.reduce((n, p) => n + p.length, 0));
    parts.reduce((at, p) => { pcm.set(p, at); return at + p.length; }, 0);
    // A 16 kHz WAV of the concatenation for the whole-recording API.
    const wav = new ArrayBuffer(44 + pcm.length * 2);
    const view = new DataView(wav);
    const text = (at, s) => [...s].forEach((c, i) => view.setUint8(at + i, c.charCodeAt(0)));
    text(0, 'RIFF'); view.setUint32(4, 36 + pcm.length * 2, true); text(8, 'WAVEfmt ');
    view.setUint32(16, 16, true); view.setUint16(20, 1, true); view.setUint16(22, 1, true);
    view.setUint32(24, rateA, true); view.setUint32(28, rateA * 2, true); view.setUint16(32, 2, true); view.setUint16(34, 16, true);
    text(36, 'data'); view.setUint32(40, pcm.length * 2, true);
    for (let i = 0; i < pcm.length; i++) view.setInt16(44 + i * 2, Math.max(-1, Math.min(1, pcm[i])) * 32767, true);
    const started = performance.now();
    const whole = await runtime.diarize({ audio: wav, profile: 'low_latency' });
    const wholeMs = performance.now() - started;
    const stream = await runtime.openDiarizationStream({ profile: 'low_latency' });
    const streamed = [];
    // Stream exactly the 16-bit samples the WAV carries.
    const quantized = Float32Array.from({ length: pcm.length }, (_, i) => view.getInt16(44 + i * 2, true) / 32768);
    for (let at = 0; at < quantized.length; at += 4000) streamed.push(...(await stream.push(quantized.subarray(at, at + 4000))).regions);
    streamed.push(...(await stream.finish()).regions);
    const planStats = await runtime.diarizationPlanStats();
    await runtime.unloadDiarizationBundle();
    return { whole, streamed, loadMs, wholeMs, seconds: pcm.length / 16000, planStats };
  }, { backend, plans });

  const merge = (regions) => regions.reduce((out, r) => {
    const last = out.at(-1);
    if (last && last.end_ms === r.start_ms && last.speakers.join() === r.speakers.join()) last.end_ms = r.end_ms;
    else out.push({ ...r });
    return out;
  }, []);
  const gpu = await run('webgpu');
  console.log(`webgpu: loaded in ${gpu.loadMs.toFixed(0)} ms, ${gpu.whole.regions.length} regions, rtf ${(gpu.wholeMs / 1000 / gpu.seconds).toFixed(3)}`);
  console.log(JSON.stringify(gpu.whole.regions));
  assert.ok(new Set(gpu.whole.regions.flatMap((r) => r.speakers)).size >= 2);
  // WebGPU sums in an order that depends on how many frames a call holds,
  // so a live stream (small calls) and a whole recording can flip a
  // near-threshold frame. Compare speaker sets frame by frame (10 ms).
  const agreement = (a, b, endMs) => {
    const at = (regions, ms) => regions.find((r) => r.start_ms <= ms && ms < r.end_ms)?.speakers.join() ?? '';
    let same = 0, total = 0;
    for (let ms = 5; ms < endMs; ms += 10, total++) if (at(a, ms) === at(b, ms)) same++;
    return same / total;
  };
  const endMs = Math.round(gpu.seconds * 1000);
  const streamAgreement = agreement(gpu.streamed, gpu.whole.regions, endMs);
  console.log(`webgpu stream vs whole: ${(streamAgreement * 100).toFixed(2)}% of frames agree`);
  assert.ok(streamAgreement >= 0.99);
  // The same forwards through plan execution on WebGPU.
  const planned = await run('webgpu', true);
  console.log(`webgpu plan: ${planned.whole.regions.length} regions, rtf ${(planned.wholeMs / 1000 / planned.seconds).toFixed(3)}, stats ${JSON.stringify(planned.planStats)}`);
  assert.ok(planned.planStats && planned.planStats.forwards > 0 && planned.planStats.guidedForwards > 0, 'plan forwards ran');
  assert.equal(planned.planStats.divergences, 0);
  assert.equal(gpu.planStats, null);
  const planAgreement = agreement(planned.whole.regions, gpu.whole.regions, endMs);
  console.log(`webgpu plan vs eager: ${(planAgreement * 100).toFixed(2)}% of frames agree`);
  assert.ok(planAgreement >= 0.99);
  assert.ok(agreement(planned.streamed, planned.whole.regions, endMs) >= 0.99);
  if (CPU_WASM) {
    const cpu = await run('wasm');
    console.log(`wasm simd: ${cpu.whole.regions.length} regions, rtf ${(cpu.wholeMs / 1000 / cpu.seconds).toFixed(3)}`);
    const backendAgreement = agreement(cpu.whole.regions, gpu.whole.regions, endMs);
    console.log(`webgpu vs wasm simd: ${(backendAgreement * 100).toFixed(2)}% of frames agree`);
    assert.ok(backendAgreement >= 0.99);
    // The browser decodes the WAV itself; the exact stream/whole equality on
    // WASM SIMD is checked in test-diarization-wasm.mjs.
    assert.ok(agreement(cpu.streamed, cpu.whole.regions, endMs) >= 0.99);
  }
  console.log('ok');
} finally {
  await browser.close();
  server.close();
}
