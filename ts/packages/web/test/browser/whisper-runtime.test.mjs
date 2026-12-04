// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { access, readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { chromium } from "@playwright/test";
import { startRuntimeServer } from "./server.mjs";

const { WHISPER_MODEL } = process.env;
const modelFiles = ["config.json", "tokenizer.json", "model.safetensors"];
const speechFixture = new URL("../../../../../zig/e2e/inference/testdata/whisper_quality.wav", import.meta.url);
const fixturePath = "/fixtures/whisper_quality.wav";
const requiredWords = ["quick", "brown", "fox", "lazy", "dog"];
function assertTranscript(text) {
  const words = new Set(text.toLowerCase().match(/\p{L}+/gu));
  for (const word of requiredWords) assert(words.has(word), `Missing ${word} in transcript: ${text}`);
}

async function withWhisperPage(run) {
  const directory = resolve(WHISPER_MODEL);
  for (const name of modelFiles) await access(join(directory, name));
  const server = await startRuntimeServer(async (path, _req, res, headers) => {
    if (path !== fixturePath) return false;
    res.writeHead(200, { ...headers, "Content-Type": "audio/wav" });
    res.end(await readFile(speechFixture));
    return true;
  });
  let browser;
  try {
    browser = await chromium.launch({
      args: ["--enable-unsafe-webgpu", ...(process.platform === "darwin" ? ["--use-angle=metal"] : [])],
    });
    const page = await browser.newPage();
    await page.goto(server.url);
    await page.setContent('<input type="file" multiple>');
    await page.locator("input").setInputFiles(modelFiles.map((name) => join(directory, name)));
    await run(page);
  } finally {
    await browser?.close();
    await server.close();
  }
}

// Supplying WHISPER_MODEL is sufficient to run every backend: unavailable GPU,
// absent files and inference failures must fail acceptance, never become skips.
for (const backend of ["wasm", "webgpu"]) {
  test(`built SDK transcribes real speech through the ${backend} worker`, {
    skip: !WHISPER_MODEL && "Set WHISPER_MODEL to an openai/whisper-tiny bundle",
    timeout: 300_000,
  }, async () => {
    await withWhisperPage(async (page) => {
      const result = await page.evaluate(async ({ backend, fixturePath }) => {
        const { Inference } = await import("/client/inference.js");
        const { WebGPUOps } = await import("/inference/webgpu-ops.js");
        const files = new Map([...document.querySelector("input").files].map((file) => [file.name, file]));
        const config = JSON.parse(await files.get("config.json").text());
        const audio = new Uint8Array(await (await fetch(fixturePath)).arrayBuffer());
        const client = await Inference.create({ assets: "/inference/" });
        const commands = new Set();
        const original = WebGPUOps.prototype.handleWorkerCommand;
        const expectInvalid = async (request, pattern) => {
          try { await client.transcribe(request); }
          catch (error) {
            if (error.code !== "INVALID_REQUEST" || !pattern.test(error.message)) throw error;
            if (client.state.status !== "ready" || !client.model) throw Error("Invalid audio lost the model");
            return;
          }
          throw Error("Expected an actionable transcription request error");
        };
        const longWave = () => {
          const samples = 31 * 16000;
          const bytes = new ArrayBuffer(44 + samples * 2);
          const view = new DataView(bytes);
          const text = (offset, value) => [...value].forEach((c, i) => view.setUint8(offset + i, c.charCodeAt(0)));
          text(0, "RIFF"); view.setUint32(4, bytes.byteLength - 8, true); text(8, "WAVE");
          text(12, "fmt "); view.setUint32(16, 16, true); view.setUint16(20, 1, true);
          view.setUint16(22, 1, true); view.setUint32(24, 16000, true); view.setUint32(28, 32000, true);
          view.setUint16(32, 2, true); view.setUint16(34, 16, true);
          text(36, "data"); view.setUint32(40, samples * 2, true);
          return bytes;
        };
        try {
          const inspection = await client.inspectModel(files);
          if (inspection.family !== "whisper" || !inspection.execution.tasks.includes("transcribe"))
            throw Error("Whisper inspection did not expose transcription");
          const model = await client.loadModel(files, { backend });
          if (model.backend !== backend) throw Error(model.fallbackReason ?? `Expected ${backend}`);
          if (!client.runtime?._worker) throw Error("SDK transcription must own its model in a worker");
          WebGPUOps.prototype.handleWorkerCommand = function (message, buffer) {
            commands.add(message.cmd);
            return original.call(this, message, buffer);
          };
          const transcript = await client.transcribe({ audio });
          await expectInvalid({ audio: new Blob() }, /empty|audio/i);
          await expectInvalid({ audio: new Uint8Array([1, 2, 3]) }, /decode|audio/i);
          await expectInvalid({ audio: longWave() }, /30|duration|long/i);
          for (const max_tokens of [0, -1, 1.5, NaN, config.max_target_positions])
            await expectInvalid({ audio, max_tokens }, /max_tokens|token.*budget|target.*position/i);
          let reloaded;
          if (backend === "wasm") {
            const controller = new AbortController();
            try {
              await client.transcribe({ audio }, {
                signal: controller.signal,
                onProgress: (progress) => { if (progress.stage === "inference") controller.abort(); },
              });
              throw Error("Expected cancellation");
            } catch (error) {
              if (error.code !== "CANCELLED") throw error;
            }
            if (client.state.recovery !== "reload-on-next-run") throw Error("Cancellation lost reload recipe");
            const stages = [];
            reloaded = (await client.transcribe({ audio: new Blob([audio], { type: "audio/wav" }) }, {
              onProgress: (progress) => stages.push(progress.stage),
            })).value.text;
            if (!stages.includes("reload")) throw Error("Transcription did not reload after cancellation");
          }
          return { text: transcript.value.text, backend: transcript.backend, reloaded, commands: [...commands] };
        } finally {
          WebGPUOps.prototype.handleWorkerCommand = original;
          client.dispose();
        }
      }, { backend, fixturePath });
      assert.equal(result.backend, backend);
      assertTranscript(result.text);
      if (backend === "webgpu")
        assert(result.commands.some((command) => /matmul|attention|gemm/.test(command)), result.commands.join(", "));
      if (result.reloaded !== undefined) assertTranscript(result.reloaded);
    });
  });
}

test("low-level direct runtime transcribes the same fixed speech fixture", {
  skip: !WHISPER_MODEL && "Set WHISPER_MODEL to an openai/whisper-tiny bundle",
  timeout: 300_000,
}, async () => {
  await withWhisperPage(async (page) => {
    const text = await page.evaluate(async (fixturePath) => {
      const { RUNTIME_COMPATIBILITY } = await import("/client/inference.js");
      const { InferenceWeb } = await import("/inference/inference-web.js");
      const files = new Map([...document.querySelector("input").files].map((file) => [file.name, file]));
      const runtime = new InferenceWeb();
      try {
        await runtime.init(new URL("/inference/antfly-extraction-cpu.wasm", location.href).href, {
          worker: false,
          wasmMemoryModel: "wasm32",
          expectedRuntimeId: RUNTIME_COMPATIBILITY.runtimeId,
        });
        await runtime.loadWhisperBundle(files);
        const audio = await (await fetch(fixturePath)).blob();
        return (await runtime.transcribe({ audio })).value.text;
      } finally { runtime.destroy(); }
    }, fixturePath);
    assertTranscript(text);
  });
});
