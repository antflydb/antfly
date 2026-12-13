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

// Runs every generated quantized GEMM and MMV shader (web/shaders/generated/
// quant_*.wgsl) in Chromium on WebGPU against the independent GGUF block
// decoder. Emit the fixtures first:
//
//   zig build quant-kernel-codegen -- --emit-wgsl-fixtures /tmp/quant_fixtures.bin
//   QUANT_FIXTURES=/tmp/quant_fixtures.bin PLAYWRIGHT_CHANNEL=chrome node web/test-webgpu-quant-conformance.mjs

import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { extname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const { QUANT_FIXTURES } = process.env;
if (!QUANT_FIXTURES) {
  console.log('skip: set QUANT_FIXTURES (zig build quant-kernel-codegen -- --emit-wgsl-fixtures <path>)');
  process.exit(0);
}
const here = fileURLToPath(new URL('./', import.meta.url));
const require = createRequire(resolve(here, '../../../../ts/packages/web/package.json'));
const { chromium } = require(process.env.PLAYWRIGHT_MODULE ?? '@playwright/test');
const types = { '.js': 'text/javascript', '.wgsl': 'text/plain', '.html': 'text/html' };

const server = createServer(async (req, res) => {
  const headers = { 'Cross-Origin-Opener-Policy': 'same-origin', 'Cross-Origin-Embedder-Policy': 'require-corp' };
  try {
    const path = decodeURIComponent(new URL(req.url, 'http://localhost').pathname);
    if (path === '/') {
      res.writeHead(200, { ...headers, 'Content-Type': 'text/html' });
      res.end('<!doctype html><title>quant conformance</title>');
      return;
    }
    const file = path === '/fixtures.bin' ? resolve(QUANT_FIXTURES) : resolve(here, path.slice(1));
    if (path !== '/fixtures.bin' && !file.startsWith(here)) throw new Error('outside');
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
let failures = 0;
try {
  const page = await browser.newPage();
  page.on('console', (msg) => { if (msg.type() === 'error') console.error(`[page] ${msg.text()}`); });
  await page.goto(`http://127.0.0.1:${server.address().port}/`);
  const results = await page.evaluate(async () => {
    const { WebGPUOps } = await import('/webgpu-ops.js');
    const gpu = new WebGPUOps();
    if (!await gpu.init()) throw new Error(`WebGPU unavailable: ${gpu.lastInitError}`);
    const errors = [];
    gpu.device.addEventListener('uncapturederror', (event) => errors.push(event.error.message));
    const bytes = new Uint8Array(await (await fetch('/fixtures.bin')).arrayBuffer());
    const view = new DataView(bytes.buffer);
    if (new TextDecoder().decode(bytes.subarray(0, 8)) !== 'AFQW0001') throw new Error('bad fixture magic');
    let at = 8;
    const u32 = () => { const value = view.getUint32(at, true); at += 4; return value; };
    const upload = (data) => {
      const id = gpu.createBuffer(Math.max(4, Math.ceil(data.byteLength / 4) * 4));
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
    const results = [];
    const formats = u32();
    for (let f = 0; f < formats; f++) {
      const nameLength = bytes[at++];
      const name = new TextDecoder().decode(bytes.subarray(at, at + nameLength));
      at += nameLength;
      const n = u32(), k = u32(), packedBytes = u32();
      const raw = bytes.slice(at, at + packedBytes);
      at += Math.ceil(packedBytes / 4) * 4;
      const weights = new Float32Array(bytes.slice(at, at + n * k * 4).buffer);
      at += n * k * 4;
      const weightId = upload(raw);
      // One row takes the MMV; 3 and 70 rows take the GEMM, the latter
      // across a 64-row tile edge.
      for (const m of [1, 3, 70]) {
        const x = new Float32Array(m * k).map((_, i) => (((i * 37 + f * 11) % 101) - 50) / 64);
        const xId = upload(x);
        const outId = gpu.createBuffer(m * n * 4);
        const key = `matmulTransB${name.toUpperCase()}${m === 1 ? 'Mmv' : ''}`;
        gpu._dispatchMatmul(key, xId, weightId, outId, m, n, k);
        const actual = await download(outId, m * n);
        let worst = 0;
        for (let r = 0; r < m; r++) {
          for (let c = 0; c < n; c++) {
            let expected = 0, magnitude = 0;
            for (let i = 0; i < k; i++) {
              const product = x[r * k + i] * weights[c * k + i];
              expected += product;
              magnitude += Math.abs(product);
            }
            const error = Math.abs(actual[r * n + c] - expected) / (magnitude + 1e-6);
            worst = Number.isNaN(error) ? Infinity : Math.max(worst, error);
          }
        }
        results.push({ name, m, key, worst });
        gpu.freeBuffer(xId);
        gpu.freeBuffer(outId);
      }
      gpu.freeBuffer(weightId);
    }
    return { results, errors };
  });
  for (const error of results.errors) {
    console.error(`webgpu error: ${error}`);
    failures++;
  }
  for (const { name, m, key, worst } of results.results) {
    const ok = worst <= 1e-5;
    if (!ok) failures++;
    console.log(`${ok ? 'ok  ' : 'FAIL'} ${name.padEnd(5)} rows=${String(m).padEnd(2)} ${key.padEnd(20)} relative error ${worst.toExponential(2)}`);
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
