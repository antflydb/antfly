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

// Usage: PARAKEET_MODEL=<Parakeet dir> PARAKEET_WEIGHTS=<model.safetensors | *.gguf>
//        WEBGPU_WASM=<wasm built with -Dwebgpu=true> [CPU_WASM=<CPU build>]
//        [PLAYWRIGHT_CHANNEL=chrome] node test-parakeet-webgpu.mjs
// Transcribes the speech fixture in Chromium through InferenceWeb's worker on
// WebGPU and, given CPU_WASM, on WASM SIMD, and checks both transcripts.

import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { extname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const { PARAKEET_MODEL, PARAKEET_WEIGHTS, WEBGPU_WASM, CPU_WASM } = process.env;
if (!PARAKEET_MODEL || !PARAKEET_WEIGHTS || !WEBGPU_WASM) {
  console.log('skip: set PARAKEET_MODEL, PARAKEET_WEIGHTS and WEBGPU_WASM');
  process.exit(0);
}
const here = fileURLToPath(new URL('./', import.meta.url));
const require = createRequire(resolve(here, '../../../../ts/packages/web/package.json'));
const { chromium } = require(process.env.PLAYWRIGHT_MODULE ?? '@playwright/test');
const testdata = resolve(here, '../../../e2e/inference/testdata');
const types = { '.js': 'text/javascript', '.wasm': 'application/wasm', '.wgsl': 'text/plain', '.wav': 'audio/wav' };

const server = createServer(async (req, res) => {
  const headers = { 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp' };
  try {
    const path = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
    if (path === '/') {
      res.writeHead(200, { ...headers, 'Content-Type': 'text/html' });
      res.end('<!doctype html><title>parakeet</title><input type="file" multiple>');
      return;
    }
    let file;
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

const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL, args: ['--enable-unsafe-webgpu', ...(process.platform === 'darwin' ? ['--use-angle=metal'] : [])] });
try {
  const page = await browser.newPage();
  page.on('console', (msg) => { if (msg.type() === 'error' && !msg.text().includes('404')) console.error(`[page] ${msg.text()}`); });
  await page.goto(`http://127.0.0.1:${server.address().port}/`);
  const names = ['config.json', 'tokenizer.json', PARAKEET_WEIGHTS];
  for (const optional of ['processor_config.json', 'preprocessor_config.json']) {
    try { await readFile(join(PARAKEET_MODEL, optional)); names.push(optional); } catch {}
  }
  await page.locator('input').setInputFiles(names.map((n) => join(PARAKEET_MODEL, n)));
  const run = (backend, plans = false) => page.evaluate(async ({ backend, profile, plans }) => {
    const { InferenceWeb } = await import('/inference-web.js');
    const files = new Map([...document.querySelector('input').files].map((f) => [f.name, f]));
    let gpu = null;
    if (backend === 'webgpu') {
      const { WebGPUOps } = await import('/webgpu-ops.js');
      gpu = new WebGPUOps();
      if (!await gpu.init()) throw new Error(`WebGPU unavailable: ${gpu.lastInitError}`);
      if (profile) gpu.profile = {};
    }
    const runtime = new InferenceWeb();
    await runtime.init(backend === 'webgpu' ? '/gpu.wasm' : '/cpu.wasm', { worker: true, workerUrl: '/inference-worker.js', wasmMemoryModel: 'wasm32', gpu });
    const model = await runtime.loadParakeetBundle(files, undefined, undefined, { plans });
    const audio = await (await fetch('/fixtures/whisper_quality.wav')).arrayBuffer();
    const started = performance.now();
    const { text, stats } = await runtime.transcribeParakeet({ audio });
    const elapsed = performance.now() - started;
    // A second request runs warm, and planned, the encoder's guided plan.
    const againStarted = performance.now();
    const again = await runtime.transcribeParakeet({ audio });
    const againElapsed = performance.now() - againStarted;
    const planStats = await runtime.parakeetPlanStats();
    await runtime.unloadParakeetBundle();
    return { model, text, again: again.text, rtf: elapsed / 1000 / stats.audioSeconds, warmRtf: againElapsed / 1000 / stats.audioSeconds, profile: gpu?.profile ?? null, planStats };
  }, { backend, profile: !!process.env.GPU_PROFILE, plans });
  const words = (text) => new Set(text.toLowerCase().match(/\p{L}+/gu));
  let webgpuText = null;
  for (const backend of (process.env.BACKENDS ?? (CPU_WASM ? 'webgpu,wasm' : 'webgpu')).split(',')) {
    const result = await run(backend);
    if (backend === 'webgpu') webgpuText = result.text;
    console.log(`${backend}: ${result.model.format}, ${(result.model.weightBytes / 1e6).toFixed(0)} MB, rtf ${result.rtf.toFixed(3)} (warm ${result.warmRtf.toFixed(3)}): ${result.text}`);
    for (const word of ['quick', 'brown', 'fox', 'lazy', 'dog']) assert.ok(words(result.text).has(word), `missing ${word}`);
    if (result.profile) {
      const rows = Object.entries(result.profile).sort((a, b) => b[1].ms - a[1].ms).slice(0, 15);
      for (const [cmd, { count, ms }] of rows) console.log(`  ${cmd.padEnd(28)} ${String(count).padStart(6)} calls ${ms.toFixed(1).padStart(9)} ms`);
    }
  }
  if (webgpuText !== null) {
    // The encoder through plan execution: the same transcript, guided on
    // the second request, without divergence.
    const planned = await run('webgpu', true);
    console.log(`webgpu plan: rtf ${planned.rtf.toFixed(3)} (guided ${planned.warmRtf.toFixed(3)}), stats ${JSON.stringify(planned.planStats)}: ${planned.text}`);
    assert.equal(planned.text, webgpuText);
    assert.equal(planned.again, webgpuText);
    assert.ok(planned.planStats && planned.planStats.guidedForwards > 0, 'guided plan forwards ran');
    assert.equal(planned.planStats.divergences, 0);
  }
  console.log('ok');
} finally {
  await browser.close();
  server.close();
}
