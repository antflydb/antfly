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

// Usage: GPT_MODEL=<dir with config.json and model.safetensors>
//        WEBGPU_WASM=<wasm built with -Dwebgpu=true> [TOKENS=64]
//        [PLAYWRIGHT_CHANNEL=chrome] node test-gpt-webgpu-planned.mjs
// Greedy cached generation in Chromium on WebGPU, with each step run as
// before and through a plan over the WebGPU cache attention
// (`gptGenerateCached({ planned: true })`), back to back. Both must give the
// same tokens; the timings say which is faster.

import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { extname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const { GPT_MODEL, WEBGPU_WASM } = process.env;
if (!GPT_MODEL || !WEBGPU_WASM) {
  console.log('skip: set GPT_MODEL and WEBGPU_WASM');
  process.exit(0);
}
const tokens = Number(process.env.TOKENS ?? 64);
const here = fileURLToPath(new URL('./', import.meta.url));
const require = createRequire(resolve(here, '../../../../ts/packages/web/package.json'));
const { chromium } = require(process.env.PLAYWRIGHT_MODULE ?? '@playwright/test');
const types = { '.js': 'text/javascript', '.wasm': 'application/wasm', '.wgsl': 'text/plain', '.json': 'application/json' };

const server = createServer(async (req, res) => {
  const headers = { 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp' };
  try {
    const path = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
    if (path === '/') {
      res.writeHead(200, { ...headers, 'Content-Type': 'text/html' });
      res.end('<!doctype html><title>gpt</title>');
      return;
    }
    let file;
    if (path === '/gpu.wasm') file = resolve(WEBGPU_WASM);
    else if (path.startsWith('/model/')) file = join(resolve(GPT_MODEL), path.slice(7));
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
  const runs = await page.evaluate(async ({ tokens }) => {
    const { InferenceWeb } = await import('/inference-web.js');
    const { WebGPUOps } = await import('/webgpu-ops.js');
    const gpu = new WebGPUOps();
    if (!await gpu.init()) throw new Error(`WebGPU unavailable: ${gpu.lastInitError}`);
    const runtime = new InferenceWeb();
    await runtime.init('/gpu.wasm', { wasmMemoryModel: 'wasm32', gpu });
    const config = await (await fetch('/model/config.json')).json();
    const handle = await runtime.loadGptModel('/model/model.safetensors', config, { format: 'safetensors' });
    const prompt = [1, 504, 3458, 282, 4649, 314, 260, 1345];
    const out = [];
    // Warm both paths, then alternate.
    for (const planned of [false, true, false, true, false, true]) {
      const started = performance.now();
      const ids = await runtime.gptGenerateCached(handle, config.vocab_size, prompt, { maxTokens: tokens, planned });
      out.push({ planned, ids, ms: performance.now() - started });
    }
    return out;
  }, { tokens });
  const baseline = runs[0].ids;
  for (const [index, run] of runs.entries()) {
    const perToken = run.ms / run.ids.length;
    console.log(`${run.planned ? 'planned' : 'eager  '} ${index < 2 ? '(warm) ' : '       '} ${run.ids.length} tokens ${run.ms.toFixed(0)} ms (${(1000 / perToken).toFixed(1)} tok/s)`);
    assert.deepEqual(run.ids, baseline, `run ${index} tokens differ`);
  }
  console.log('ok');
} finally {
  await browser.close();
  server.close();
}
