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

// Runs the generated flash attention (web/shaders/generated/
// tile_flash_attention*.wgsl) through every f32 attention entry point in
// Chromium on WebGPU against a float64 reference: global and local windows
// with key masks, causal, grouped KV, cached decode offsets and cross
// attention, including head sizes that do not divide the key tile and
// lengths past the hand-written kernels' 512 and 2048 key limits.
//
//   PLAYWRIGHT_CHANNEL=chrome node web/test-webgpu-attention-conformance.mjs

import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { extname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('./', import.meta.url));
const require = createRequire(resolve(here, '../../../../ts/packages/web/package.json'));
const { chromium } = require(process.env.PLAYWRIGHT_MODULE ?? '@playwright/test');
const types = { '.js': 'text/javascript', '.wgsl': 'text/plain' };

const server = createServer(async (req, res) => {
  const headers = { 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp' };
  try {
    const path = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
    if (path === '/') {
      res.writeHead(200, { ...headers, 'Content-Type': 'text/html' });
      res.end('<!doctype html><title>attention conformance</title>');
      return;
    }
    const file = resolve(here, path.slice(1));
    if (!file.startsWith(here)) throw new Error('outside');
    const bytes = await readFile(file);
    res.writeHead(200, { ...headers, 'Content-Type': types[extname(file)] ?? 'application/octet-stream' });
    res.end(bytes);
  } catch {
    res.writeHead(404, headers);
    res.end('not found');
  }
});
await new Promise((done) => server.listen(0, '127.0.0.1', done));

const cases = [
  { entry: 'attention', batch: 2, qLen: 37, kvLen: 37, heads: 3, kvHeads: 3, headDim: 64, mask: true },
  { entry: 'attention', batch: 1, qLen: 50, kvLen: 50, heads: 2, kvHeads: 2, headDim: 32, window: 5 },
  { entry: 'attention', batch: 1, qLen: 700, kvLen: 700, heads: 2, kvHeads: 2, headDim: 64 },
  { entry: 'causal', batch: 2, qLen: 33, kvLen: 33, heads: 4, kvHeads: 4, headDim: 80 },
  { entry: 'gqaCausal', batch: 1, qLen: 41, kvLen: 41, heads: 8, kvHeads: 2, headDim: 128, causal: true },
  { entry: 'gqaCached', batch: 1, qLen: 1, kvLen: 2500, heads: 8, kvHeads: 2, headDim: 64, causal: true },
  { entry: 'gqaCached', batch: 2, qLen: 6, kvLen: 90, heads: 4, kvHeads: 1, headDim: 256, causal: true },
  { entry: 'gqaCached', batch: 2, qLen: 3, kvLen: 130, heads: 4, kvHeads: 2, headDim: 72, causal: true },
  // A planned step's cache read (gpu_flash_attention): the cache holds more
  // rows than the step attends over, with grouped heads and sliding windows.
  { entry: 'flashCache', batch: 1, qLen: 1, kvLen: 300, capacity: 512, heads: 8, kvHeads: 2, headDim: 128, causal: true },
  { entry: 'flashCache', batch: 1, qLen: 1, kvLen: 1500, capacity: 2048, heads: 8, kvHeads: 1, headDim: 256, causal: true, window: 512 },
  { entry: 'flashCache', batch: 1, qLen: 3, kvLen: 70, capacity: 128, heads: 4, kvHeads: 2, headDim: 64, causal: true, window: 16 },
  { entry: 'cross', batch: 2, qLen: 9, kvLen: 75, heads: 4, kvHeads: 4, headDim: 64, mask: true },
  { entry: 'cross', batch: 1, qLen: 20, kvLen: 3, heads: 2, kvHeads: 2, headDim: 96 },
];

const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL, args: ['--enable-unsafe-webgpu', ...(process.platform === 'darwin' ? ['--use-angle=metal'] : [])] });
let failures = 0;
try {
  const page = await browser.newPage();
  page.on('console', (msg) => { if (msg.type() === 'error') console.error(`[page] ${msg.text()}`); });
  await page.goto(`http://127.0.0.1:${server.address().port}/`);
  const results = await page.evaluate(async (cases) => {
    const { WebGPUOps } = await import('/webgpu-ops.js');
    const gpu = new WebGPUOps();
    if (!await gpu.init()) throw new Error(`WebGPU unavailable: ${gpu.lastInitError}`);
    const errors = [];
    gpu.device.addEventListener('uncapturederror', (event) => errors.push(event.error.message));
    const upload = (data) => {
      const id = gpu.createBuffer(Math.max(4, data.byteLength));
      gpu.writeBufferAtOffset(id, 0, new Uint8Array(data.buffer, data.byteOffset, data.byteLength));
      return id;
    };
    const download = async (id, count) => {
      const staging = gpu.device.createBuffer({ size: count * 4, usage: GPUBufferUsage.MAP_READ | GPUBufferUsage.COPY_DST });
      // Recorded kernels run first.
      gpu.submitBatch();
      const encoder = gpu.device.createCommandEncoder();
      encoder.copyBufferToBuffer(gpu.buffers.get(id), 0, staging, 0, count * 4);
      gpu.device.queue.submit([encoder.finish()]);
      await staging.mapAsync(GPUMapMode.READ);
      const values = new Float32Array(staging.getMappedRange().slice(0));
      staging.destroy();
      return values;
    };
    let seed = 7;
    const random = () => { seed = (seed * 1103515245 + 12345) >>> 0; return (seed / 4294967296) * 2 - 1; };
    const out = [];
    for (const c of cases) {
      const { batch, qLen, kvLen, heads, kvHeads, headDim: d } = c;
      const q = Float32Array.from({ length: batch * qLen * heads * d }, random);
      const rows = c.capacity ?? kvLen;
      const k = Float32Array.from({ length: batch * rows * kvHeads * d }, random);
      const v = Float32Array.from({ length: batch * rows * kvHeads * d }, random);
      // Every other batch row masks a third of its keys, and one row masks all.
      const mask = c.mask ? Uint32Array.from({ length: batch * kvLen }, (_, i) => (Math.floor(i / kvLen) === 1 ? 0 : Number(i % 3 !== 0))) : null;
      const ids = [upload(q), upload(k), upload(v)];
      const maskId = mask ? upload(mask) : 0;
      const outId = gpu.createBuffer(q.byteLength);
      const scale = 1 / Math.sqrt(d);
      switch (c.entry) {
        case 'attention': gpu._dispatchAttention(ids[0], ids[1], ids[2], maskId, outId, batch, qLen, heads, d, c.window ?? 0); break;
        case 'causal': gpu._dispatchCausalAttention(ids[0], ids[1], ids[2], outId, batch, qLen, heads, d); break;
        case 'gqaCausal': gpu._dispatchGqaCausalAttention(ids[0], ids[1], ids[2], outId, batch, qLen, heads, kvHeads, d); break;
        case 'gqaCached': gpu._dispatchGqaCachedAttention(ids[0], ids[1], ids[2], outId, batch, qLen, kvLen, heads, kvHeads, d); break;
        case 'cross': gpu._dispatchCrossAttention(ids[0], ids[1], ids[2], maskId, outId, batch, qLen, kvLen, heads, d); break;
        case 'flashCache': gpu._dispatchFlashAttention({ q: ids[0], k: ids[1], v: ids[2], out: outId, batch, qLen, kvLen, heads, kvHeads, headDim: d, causal: true, window: c.window ?? 0 }); break;
      }
      const actual = await download(outId, q.length);
      const causal = c.entry === 'causal' || c.causal;
      let worst = 0;
      const group = heads / kvHeads;
      for (let b = 0; b < batch; b++) {
        for (let i = 0; i < qLen; i++) {
          for (let h = 0; h < heads; h++) {
            const kh = Math.floor(h / group);
            const at = i + kvLen - qLen;
            const scores = [];
            for (let j = 0; j < kvLen; j++) {
              if (causal && j > at) continue;
              if (c.window && Math.abs(at - j) >= c.window) continue;
              if (mask && mask[b * kvLen + j] === 0) continue;
              let dot = 0;
              for (let e = 0; e < d; e++) dot += q[((b * qLen + i) * heads + h) * d + e] * k[((b * kvLen + j) * kvHeads + kh) * d + e];
              scores.push([j, dot * scale]);
            }
            const max = Math.max(...scores.map(([, s]) => s));
            const weights = scores.map(([j, s]) => [j, Math.exp(s - max)]);
            const total = weights.reduce((sum, [, w]) => sum + w, 0);
            for (let e = 0; e < d; e++) {
              let expected = 0;
              for (const [j, w] of weights) expected += (w / total) * v[((b * kvLen + j) * kvHeads + kh) * d + e];
              const got = actual[((b * qLen + i) * heads + h) * d + e];
              const error = Math.abs(got - expected);
              worst = Number.isNaN(error) ? Infinity : Math.max(worst, error);
            }
          }
        }
      }
      out.push({ ...c, worst });
      for (const id of [...ids, outId, ...(maskId ? [maskId] : [])]) gpu.freeBuffer(id);
    }
    return { out, errors };
  }, cases);
  for (const error of results.errors) {
    console.error(`webgpu error: ${error}`);
    failures++;
  }
  for (const r of results.out) {
    const ok = r.worst <= 1e-5;
    if (!ok) failures++;
    const shape = `b${r.batch} q${r.qLen} kv${r.kvLen} h${r.heads}/${r.kvHeads} d${r.headDim}${r.mask ? ' mask' : ''}${r.window ? ` window${r.window}` : ''}`;
    console.log(`${ok ? 'ok  ' : 'FAIL'} ${r.entry.padEnd(10)} ${shape.padEnd(36)} max error ${r.worst.toExponential(2)}`);
  }
} finally {
  await browser.close();
  server.close();
}
if (failures) {
  console.error(`${failures} failures`);
  process.exit(1);
}
console.log('ok');
