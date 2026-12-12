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

// Runs every generated elementwise, layout, normalization, convolution and
// row kernel (web/shaders/generated/tile_*.wgsl) and every GEMM epilogue in
// Chromium on WebGPU against a float64 reference.
//
//   PLAYWRIGHT_CHANNEL=chrome node web/test-webgpu-kernel-conformance.mjs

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
      res.end('<!doctype html><title>kernel conformance</title>');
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
    let seed = 11;
    const random = () => { seed = (seed * 1103515245 + 12345) >>> 0; return (seed / 4294967296) * 4 - 2; };
    const floats = (n) => Float32Array.from({ length: n }, random);
    const upload = (data) => {
      const bytes = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
      const id = gpu.createBuffer(Math.max(4, Math.ceil(bytes.length / 4) * 4));
      gpu.writeBufferAtOffset(id, 0, new Uint8Array(data.buffer, data.byteOffset, Math.ceil(data.byteLength / 4) * 4));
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
    const bits = (f) => new Uint32Array(new Float32Array([f]).buffer)[0];
    const groups = (count) => { const total = Math.max(1, Math.ceil(count / 256)); const x = Math.min(total, 65535); return [x, Math.ceil(total / x), 1]; };
    const rowGroups = (rows) => { const x = Math.min(Math.max(rows, 1), 65535); return [x, Math.ceil(Math.max(rows, 1) / x), 1]; };
    // erf for the GELU reference: the Taylor series below 3, where it
    // converges without cancellation, and the asymptotic erfc above.
    const erf = (x) => {
      const t = Math.abs(x);
      if (t >= 3) {
        const u = 1 / (2 * t * t);
        const erfc = Math.exp(-t * t) / (t * Math.sqrt(Math.PI)) * (1 - u + 3 * u * u - 15 * u ** 3 + 105 * u ** 4);
        return Math.sign(x) * (1 - erfc);
      }
      let sum = 0, term = t, n = 0;
      while (Math.abs(term) > 1e-17 * Math.abs(sum) || n < 3) { sum += term / (2 * n + 1); n += 1; term *= -t * t / n; if (n > 200) break; }
      return Math.sign(x) * sum * 2 / Math.sqrt(Math.PI);
    };
    const sigmoid = (x) => 1 / (1 + Math.exp(-x));
    const silu = (x) => x * sigmoid(x);
    const gelu = (x) => 0.5 * x * (1 + erf(x / Math.SQRT2));
    const out = [];
    const check = async (name, outId, expected, tolerance) => {
      const actual = await download(outId, expected.length);
      let worst = 0;
      for (let i = 0; i < expected.length; i++) {
        const scale = Math.max(1, Math.abs(expected[i]));
        const error = Math.abs(actual[i] - expected[i]) / scale;
        worst = Number.isNaN(error) ? Infinity : Math.max(worst, error);
      }
      out.push({ name, worst, ok: worst <= tolerance });
    };
    const run = (name, buffers, params, grid) => gpu._runKernel(name, buffers, Uint32Array.from(params), grid);

    // Elementwise.
    const n = 70001;
    const x = floats(n);
    const xId = upload(x);
    for (const [name, f, scale] of [['tile_relu', (v) => Math.max(v, 0)], ['tile_silu', silu], ['tile_sigmoid', sigmoid], ['tile_gelu', gelu], ['tile_scale', (v) => v * -0.37, -0.37]]) {
      const o = gpu.createBuffer(n * 4);
      run(name, [xId, o], [n, 1, bits(scale ?? 0), 0], groups(n));
      await check(name, o, Array.from(x, f), 2e-6);
    }
    // GLU over row halves.
    {
      const rows = 37, dim = 50, input = floats(rows * 2 * dim), id = upload(input), o = gpu.createBuffer(rows * dim * 4);
      run('tile_glu_rows', [id, o], [rows, dim, 0, 0], groups(rows * dim));
      const expected = [];
      for (let r = 0; r < rows; r++) for (let c = 0; c < dim; c++) expected.push(input[r * 2 * dim + c] * sigmoid(input[r * 2 * dim + dim + c]));
      await check('tile_glu_rows', o, expected, 2e-6);
    }
    // Strided copy: a transpose, a strided slice and a broadcast.
    {
      const shape = [3, 4, 5], input = floats(60), id = upload(input);
      const copy = async (name, outShape, strides, offset, reference) => {
        const params = new Uint32Array(20);
        params.fill(1, 4, 12);
        const pad = 6 - outShape.length;
        let len = 1;
        outShape.forEach((d, k) => { params[4 + pad + k] = d; params[12 + pad + k] = strides[k]; len *= d; });
        params[0] = len; params[1] = offset;
        const o = gpu.createBuffer(len * 4);
        gpu._runKernel('tile_copy', [id, o], params, groups(len));
        await check(name, o, reference, 0);
      };
      const at = (a, b, c) => input[(a * 4 + b) * 5 + c];
      const transposed = []; for (let c = 0; c < 5; c++) for (let a = 0; a < 3; a++) for (let b = 0; b < 4; b++) transposed.push(at(a, b, c));
      await copy('tile_copy transpose', [5, 3, 4], [1, 20, 5], 0, transposed);
      const sliced = []; for (let a = 1; a < 3; a++) for (let c = 0; c < 5; c += 2) sliced.push(at(a, 1, c));
      await copy('tile_copy slice', [2, 3], [20, 2], 25, sliced);
      const broadcast = []; for (let r = 0; r < 7; r++) for (let c = 0; c < 5; c++) broadcast.push(input[c]);
      await copy('tile_copy broadcast', [7, 5], [0, 1], 0, broadcast);
    }
    // Add and LayerNorm.
    {
      const rows = 9, dim = 300, a = floats(rows * dim), b = floats(rows * dim), g = floats(dim), be = floats(dim);
      const ids = [upload(a), upload(b), upload(g), upload(be)], sum = gpu.createBuffer(rows * dim * 4), o = gpu.createBuffer(rows * dim * 4);
      run('tile_add_layer_norm', [...ids, sum, o], [rows, dim, bits(1e-5), 0], rowGroups(rows));
      const sums = [], normed = [];
      for (let r = 0; r < rows; r++) {
        const row = Array.from({ length: dim }, (_, c) => a[r * dim + c] + b[r * dim + c]);
        const mean = row.reduce((s, v) => s + v, 0) / dim;
        const variance = row.reduce((s, v) => s + (v - mean) ** 2, 0) / dim;
        row.forEach((v, c) => { sums.push(v); normed.push((v - mean) / Math.sqrt(variance + 1e-5) * g[c] + be[c]); });
      }
      await check('tile_add_layer_norm sum', sum, sums, 1e-6);
      await check('tile_add_layer_norm', o, normed, 1e-5);
    }
    // GLU, centered depthwise convolution and SiLU.
    {
      const rows = 23, dim = 40, kernel = 9, input = floats(rows * 2 * dim), w = floats(dim * kernel), b = floats(dim);
      const o = gpu.createBuffer(rows * dim * 4);
      run('tile_gated_depthwise_silu', [upload(input), upload(w), upload(b), o], [rows, dim, kernel, 0], groups(rows * dim));
      const glu = (t, c) => input[t * 2 * dim + c] * sigmoid(input[t * 2 * dim + dim + c]);
      const expected = [];
      for (let r = 0; r < rows; r++) for (let c = 0; c < dim; c++) {
        let acc = b[c];
        for (let j = 0; j < kernel; j++) { const t = r + j - 4; if (t >= 0 && t < rows) acc += w[c * kernel + j] * glu(t, c); }
        expected.push(silu(acc));
      }
      await check('tile_gated_depthwise_silu', o, expected, 1e-5);
    }
    // 2-D convolution: dense strided, depthwise strided and pointwise, as in
    // the FastConformer subsampling stem.
    for (const [label, batch, inCh, outCh, groupCount, h, w, k, stride, padding] of [
      ['dense', 2, 3, 5, 1, 11, 9, 3, 2, 1],
      ['depthwise', 1, 6, 6, 6, 10, 7, 3, 2, 1],
      ['pointwise', 1, 8, 4, 1, 5, 6, 1, 1, 0],
    ]) {
      const outH = Math.floor((h + 2 * padding - k) / stride) + 1, outW = Math.floor((w + 2 * padding - k) / stride) + 1;
      const perGroup = inCh / groupCount, x = floats(batch * inCh * h * w), wt = floats(outCh * perGroup * k * k), bias = floats(outCh);
      const len = batch * outCh * outH * outW, o = gpu.createBuffer(len * 4);
      run('tile_conv2d', [upload(x), upload(wt), upload(bias), o], [batch, inCh, outCh, groupCount, h, w, outH, outW, k, k, stride, stride, padding, padding, 0, 0], groups(len));
      const expected = [];
      for (let n = 0; n < batch; n++) for (let oc = 0; oc < outCh; oc++) for (let oy = 0; oy < outH; oy++) for (let ox = 0; ox < outW; ox++) {
        let acc = bias[oc];
        const first = Math.floor(oc / (outCh / groupCount)) * perGroup;
        for (let ic = 0; ic < perGroup; ic++) for (let ky = 0; ky < k; ky++) for (let kx = 0; kx < k; kx++) {
          const iy = oy * stride + ky - padding, ix = ox * stride + kx - padding;
          if (iy >= 0 && iy < h && ix >= 0 && ix < w) acc += wt[((oc * perGroup + ic) * k + ky) * k + kx] * x[((n * inCh + first + ic) * h + iy) * w + ix];
        }
        expected.push(acc);
      }
      await check(`tile_conv2d ${label}`, o, expected, 1e-5);
    }
    // Row reductions; 70000 rows split the grid over y.
    for (const [rows, dim] of [[70000, 3], [5, 1000]]) {
      const input = floats(rows * dim), id = upload(input);
      const rowsOf = (f) => Array.from({ length: rows }, (_, r) => f(Array.from(input.subarray(r * dim, (r + 1) * dim))));
      const reduce = async (name, reference, count) => {
        const o = gpu.createBuffer(count * 4);
        run(name, [id, o], [rows, dim, 0, 0], rowGroups(rows));
        await check(`${name} ${rows}x${dim}`, o, reference, 2e-5);
      };
      await reduce('tile_row_sum', rowsOf((r) => r.reduce((s, v) => s + v, 0)), rows);
      await reduce('tile_row_max', rowsOf((r) => Math.max(...r)), rows);
      await reduce('tile_row_mean', rowsOf((r) => r.reduce((s, v) => s + v, 0) / dim), rows);
      const softmax = rowsOf((r) => { const m = Math.max(...r); const e = r.map((v) => Math.exp(v - m)); const s = e.reduce((a, v) => a + v, 0); return e.map((v) => v / s); }).flat();
      await reduce('tile_softmax', softmax, rows * dim);
      await reduce('tile_log_softmax', softmax.map(Math.log), rows * dim);
    }
    // Rotary positions, both pairings.
    for (const interleaved of [0, 1]) {
      const seq = 6, dim = 16, heads = 3, len = seq * heads * dim, input = floats(len), theta = 10000;
      const o = gpu.createBuffer(len * 4);
      run('tile_rope', [upload(input), o], [len, dim, seq, interleaved, bits(theta), 0, 0, 0], groups(len));
      const expected = [];
      for (let i = 0; i < len; i++) {
        const d = i % dim, half = dim / 2;
        const pair = interleaved ? Math.floor(d / 2) : d % half;
        const other = interleaved ? d ^ 1 : (d >= half ? d - half : d + half);
        const negative = interleaved ? d % 2 === 0 : d < half;
        const pos = Math.floor(Math.floor(i / dim) / (len / (seq * dim)));
        const angle = pos / theta ** (2 * pair / dim);
        expected.push(input[i] * Math.cos(angle) + input[i - d + other] * (negative ? -1 : 1) * Math.sin(angle));
      }
      await check(`tile_rope ${interleaved ? 'interleaved' : 'half'}`, o, expected, 2e-5);
    }
    // Embedding gather and argmax (first index on ties).
    {
      const vocab = 50, dim = 12, table = floats(vocab * dim), ids = Uint32Array.from([3, 49, 0, 3, 17]);
      const o = gpu.createBuffer(ids.length * dim * 4);
      run('tile_embed', [upload(table), upload(ids), o], [ids.length, dim, 0, 0], groups(ids.length * dim));
      await check('tile_embed', o, Array.from(ids).flatMap((id) => Array.from(table.subarray(id * dim, (id + 1) * dim))), 0);
      const logits = floats(3 * 5000);
      logits[2 * 5000 + 1234] = 100; logits[2 * 5000 + 4321] = 100;
      const result = gpu.createBuffer(4);
      run('tile_argmax', [upload(logits), result], [2 * 5000, 5000, 0, 0], [1, 1, 1]);
      const index = new Uint32Array((await download(result, 1)).buffer)[0];
      out.push({ name: 'tile_argmax', worst: index === 1234 ? 0 : Infinity, ok: index === 1234 });
    }
    // GEMM epilogues on both f32 schedules.
    const epilogues = [(v) => v, (v, b) => v + b, (v, b) => Math.max(v + b, 0), (v, b) => gelu(v + b), (v, b) => silu(v + b), (v, b) => (v + b) * 0.5, (v, b, r) => v + b + r];
    for (const [rows, name] of [[70, 'tile_gemm_f32'], [3, 'tile_gemm_f32_rows4']]) {
      const k = 96, cols = 75, a = floats(rows * k), w = floats(cols * k), bias = floats(cols), residual = floats(rows * cols);
      const ids = [upload(a), upload(w), upload(bias), upload(residual)];
      const grid = name === 'tile_gemm_f32' ? [Math.ceil(cols / 64), Math.ceil(rows / 64), 1] : [Math.ceil(cols / 256), Math.ceil(rows / 4), 1];
      for (const [which, f] of epilogues.entries()) {
        const o = gpu.createBuffer(rows * cols * 4);
        run(name, [...ids, o], [rows, cols, k, bits(0.5), which, 0, 0, 0], grid);
        const expected = [];
        for (let r = 0; r < rows; r++) for (let c = 0; c < cols; c++) {
          let dot = 0;
          for (let i = 0; i < k; i++) dot += a[r * k + i] * w[c * k + i];
          expected.push(f(dot, bias[c], residual[r * cols + c]));
        }
        await check(`${name} epilogue ${which}`, o, expected, 2e-5);
      }
    }
    return { out, errors };
  });
  for (const error of results.errors) {
    console.error(`webgpu error: ${error}`);
    failures++;
  }
  for (const r of results.out) {
    if (!r.ok) failures++;
    console.log(`${r.ok ? 'ok  ' : 'FAIL'} ${r.name.padEnd(40)} max relative error ${r.worst.toExponential(2)}`);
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
