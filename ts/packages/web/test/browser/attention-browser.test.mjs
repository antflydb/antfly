// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0

import assert from "node:assert/strict";
import { test } from "node:test";
import { chromium } from "@playwright/test";
import { startRuntimeServer } from "./server.mjs";

test("WebGPU attention reduction synchronizes across SIMD groups and 256-key boundary", {
  skip: process.env.EXTRACTION_GPU !== "1",
  timeout: 90000,
}, async () => {
  const server = await startRuntimeServer();
  const browser = await chromium.launch({ args: ["--enable-unsafe-webgpu", "--use-angle=metal"] });
  try {
    const page = await browser.newPage();
    await page.goto(server.url);
    const cases = await page.evaluate(async () => {
      const { WebGPUOps } = await import("/inference/webgpu-ops.js");
      const gpu = new WebGPUOps();
      if (!(await gpu.init())) throw new Error(gpu.lastInitError || "WebGPU unavailable");
      const results = [];
      try {
        for (const seq of [33, 256, 257, 284, 512]) {
          const batch = 2,
            heads = 2,
            dim = 64,
            count = batch * seq * heads * dim;
          const zero = new Float32Array(count),
            values = new Float32Array(count);
          const mask = new Uint32Array(batch * seq);
          const means = new Float64Array(batch * heads * dim);
          for (let b = 0; b < batch; b++) {
            let valid = 0;
            for (let s = 0; s < seq; s++) {
              mask[b * seq + s] = (s + b) % 7 !== 0 ? 1 : 0;
              valid += mask[b * seq + s];
              for (let h = 0; h < heads; h++)
                for (let d = 0; d < dim; d++) {
                  const i = ((b * seq + s) * heads + h) * dim + d;
                  values[i] = Math.sin(s * 0.19 + h + d * 0.1 + b);
                  if (mask[b * seq + s]) means[(b * heads + h) * dim + d] += values[i];
                }
            }
            for (let i = b * heads * dim; i < (b + 1) * heads * dim; i++) means[i] /= valid;
          }
          const ids = [zero, zero, values, mask].map((data) => {
            const id = gpu.createBuffer(data.byteLength);
            gpu.device.queue.writeBuffer(gpu.buffers.get(id), 0, data);
            return id;
          });
          const output = gpu.createBuffer(values.byteLength);
          try {
            for (const window of [0, 65])
              for (let repeat = 0; repeat < 3; repeat++) {
                gpu._dispatchAttention(...ids, output, batch, seq, heads, dim, window);
                const staging = gpu.device.createBuffer({
                  size: values.byteLength,
                  usage: GPUBufferUsage.COPY_DST | GPUBufferUsage.MAP_READ,
                });
                try {
                  const encoder = gpu.device.createCommandEncoder();
                  encoder.copyBufferToBuffer(
                    gpu.buffers.get(output),
                    0,
                    staging,
                    0,
                    values.byteLength
                  );
                  gpu.device.queue.submit([encoder.finish()]);
                  await staging.mapAsync(GPUMapMode.READ);
                  const actual = new Float32Array(staging.getMappedRange());
                  let maxError = 0;
                  for (let b = 0; b < batch; b++)
                    for (let s = 0; s < seq; s++)
                      for (let h = 0; h < heads; h++)
                        for (let d = 0; d < dim; d++) {
                          let expected = means[(b * heads + h) * dim + d];
                          if (window) {
                            let sum = 0,
                              count = 0;
                            for (
                              let k = Math.max(0, s - window + 1);
                              k < Math.min(seq, s + window);
                              k++
                            )
                              if (mask[b * seq + k]) {
                                sum += values[((b * seq + k) * heads + h) * dim + d];
                                count++;
                              }
                            expected = sum / count;
                          }
                          maxError = Math.max(
                            maxError,
                            Math.abs(actual[((b * seq + s) * heads + h) * dim + d] - expected)
                          );
                        }
                  results.push({ seq, window, repeat, maxError });
                  staging.unmap();
                } finally {
                  staging.destroy();
                }
              }
          } finally {
            for (const id of [...ids, output]) gpu.freeBuffer(id);
          }
        }
      } finally {
        gpu.destroy();
      }
      return results;
    });
    for (const result of cases) assert(result.maxError < 1e-5, JSON.stringify(result));
    console.log({
      attentionCases: cases.length,
      maxError: Math.max(...cases.map((c) => c.maxError)),
    });
  } finally {
    await browser.close();
    await server.close();
  }
});

test("WebGPU causal attention preserves the row maximum at Whisper prompt lengths", {
  skip: process.env.EXTRACTION_GPU !== "1",
  timeout: 90000,
}, async () => {
  const server = await startRuntimeServer();
  let browser;
  try {
    browser = await chromium.launch({
      args: [
        "--enable-unsafe-webgpu",
        ...(process.platform === "darwin" ? ["--use-angle=metal"] : []),
      ],
    });
    const page = await browser.newPage();
    await page.goto(server.url);
    const maxError = await page.evaluate(async () => {
      const { WebGPUOps } = await import("/inference/webgpu-ops.js");
      const gpu = new WebGPUOps();
      if (!(await gpu.init())) throw Error(gpu.lastInitError || "WebGPU unavailable");
      try {
        const rows = 227,
          heads = 4,
          dim = 64,
          width = heads * dim;
        const query = new Float32Array(rows * width);
        const key = new Float32Array(query.length);
        const value = new Float32Array(query.length);
        const expected = new Float64Array(rows * heads);
        const sums = new Float64Array(heads),
          weights = new Float64Array(heads);
        // Large negative scores expose a lane reading the sum scratch in
        // place of the maximum: its probabilities underflow to zero.
        for (let row = 0; row < rows; row++) {
          for (let head = 0; head < heads; head++) {
            const base = row * width + head * dim;
            const offset = ((row + head) % 7) * 0.25;
            query[base] = 8;
            key[base] = -800 + offset;
            value.fill((row % 13) / 13, base, base + dim);
            const weight = Math.exp(offset);
            sums[head] += value[base] * weight;
            weights[head] += weight;
            expected[row * heads + head] = sums[head] / weights[head];
          }
        }
        const ids = [query, key, value].map((data) => {
          const id = gpu.createBuffer(data.byteLength);
          gpu.device.queue.writeBuffer(gpu.buffers.get(id), 0, data);
          return id;
        });
        const output = gpu.createBuffer(query.byteLength);
        const staging = gpu.device.createBuffer({
          size: query.byteLength,
          usage: GPUBufferUsage.COPY_DST | GPUBufferUsage.MAP_READ,
        });
        let maxError = 0;
        try {
          for (let repeat = 0; repeat < 20; repeat++) {
            gpu._dispatchCausalAttention(...ids, output, 1, rows, heads, dim);
            const encoder = gpu.device.createCommandEncoder();
            encoder.copyBufferToBuffer(gpu.buffers.get(output), 0, staging, 0, query.byteLength);
            gpu.device.queue.submit([encoder.finish()]);
            await staging.mapAsync(GPUMapMode.READ);
            const actual = new Float32Array(staging.getMappedRange());
            for (let i = 0; i < actual.length; i++)
              maxError = Math.max(maxError, Math.abs(actual[i] - expected[Math.floor(i / dim)]));
            staging.unmap();
          }
          return maxError;
        } finally {
          staging.destroy();
        }
      } finally {
        gpu.destroy();
      }
    });
    assert(maxError < 1e-5, `Maximum causal attention error: ${maxError}`);
  } finally {
    await browser?.close();
    await server.close();
  }
});
