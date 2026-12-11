// Copyright 2026 Antfly, Inc. SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { access, readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { chromium } from "@playwright/test";
import { startRuntimeServer } from "./server.mjs";

const { WHISPER_MODEL } = process.env;
const modelFiles = ["config.json", "tokenizer.json", "model.safetensors"];
const speechFixture = new URL(
  "../../../../../zig/e2e/inference/testdata/whisper_quality.wav",
  import.meta.url
);
const fixturePath = "/fixtures/whisper_quality.wav";
const requiredWords = ["quick", "brown", "fox", "lazy", "dog"];
function assertTranscript(text) {
  const words = new Set(text.toLowerCase().match(/\p{L}+/gu));
  for (const word of requiredWords)
    assert(words.has(word), `Missing ${word} in transcript: ${text}`);
}

async function withWhisperPage(run, fixture = speechFixture) {
  const directory = resolve(WHISPER_MODEL);
  for (const name of modelFiles) await access(join(directory, name));
  const server = await startRuntimeServer(async (path, _req, res, headers) => {
    if (path !== fixturePath) return false;
    res.writeHead(200, { ...headers, "Content-Type": "audio/wav" });
    res.end(await readFile(fixture));
    return true;
  });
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
      const result = await page.evaluate(
        async ({ backend, fixturePath }) => {
          const { Inference } = await import("/client/inference.js");
          const { WebGPUOps } = await import("/inference/webgpu-ops.js");
          const files = new Map(
            [...document.querySelector("input").files].map((file) => [file.name, file])
          );
          const config = JSON.parse(await files.get("config.json").text());
          const audio = new Uint8Array(await (await fetch(fixturePath)).arrayBuffer());
          const client = await Inference.create({ assets: "/inference/" });
          const commands = new Set();
          const original = WebGPUOps.prototype.handleWorkerCommand;
          const expectInvalid = async (request, pattern) => {
            try {
              await client.transcribe(request);
            } catch (error) {
              if (error.code !== "INVALID_REQUEST" || !pattern.test(error.message)) throw error;
              if (client.state.status !== "ready" || !client.model)
                throw Error("Invalid request lost the model");
              return error;
            }
            throw Error("Expected an actionable transcription request error");
          };
          const longWave = () => {
            const samples = 31 * 16000;
            const bytes = new ArrayBuffer(44 + samples * 2);
            const view = new DataView(bytes);
            const text = (offset, value) =>
              [...value].forEach((c, i) => {
                view.setUint8(offset + i, c.charCodeAt(0));
              });
            text(0, "RIFF");
            view.setUint32(4, bytes.byteLength - 8, true);
            text(8, "WAVE");
            text(12, "fmt ");
            view.setUint32(16, 16, true);
            view.setUint16(20, 1, true);
            view.setUint16(22, 1, true);
            view.setUint32(24, 16000, true);
            view.setUint32(28, 32000, true);
            view.setUint16(32, 2, true);
            view.setUint16(34, 16, true);
            text(36, "data");
            view.setUint32(40, samples * 2, true);
            return bytes;
          };
          try {
            const inspection = await client.inspectModel(files);
            if (
              inspection.family !== "whisper" ||
              !inspection.execution.tasks.includes("transcribe")
            )
              throw Error("Whisper inspection did not expose transcription");
            const model = await client.loadModel(files, { backend });
            if (model.backend !== backend)
              throw Error(model.fallbackReason ?? `Expected ${backend}`);
            if (!client.runtime?._worker)
              throw Error("SDK transcription must own its model in a worker");
            WebGPUOps.prototype.handleWorkerCommand = function (message, buffer) {
              commands.add(message.cmd);
              return original.call(this, message, buffer);
            };
            const transcript = await client.transcribe({ audio });
            const prompted = await client.transcribe({ audio, prompt: "Glossary: fox, dog." });
            await expectInvalid({ audio, prompt: 5 }, /prompt/i);
            if (backend === "wasm") {
              const dictionary = ["fox", "a".repeat(1024), "dog"];
              const biased = await client.transcribe({ audio, dictionary, max_tokens: 1 });
              if (biased.value.dictionary_entries_used !== 2)
                throw Error("Dictionary did not leave out only the oversized entry");
              const both = await client.transcribe({
                audio,
                dictionary,
                prompt: "Glossary: fox.",
                max_tokens: 1,
              });
              if (both.value.dictionary_entries_used !== 2)
                throw Error("A prompt switched the dictionary off");
            }
            await expectInvalid({ audio, prompt: "fox <|endoftext|>" }, /control/i);
            const longPrompt = "fox ".repeat(config.max_target_positions);
            await expectInvalid({ audio, prompt: `<|endoftext|> ${longPrompt}` }, /control/i);
            if (backend === "webgpu") {
              const request = { audio, prompt: longPrompt, max_tokens: 12 };
              const expected = (await client.transcribe(request)).value.text;
              for (let repeat = 0; repeat < 5; repeat++) {
                if ((await client.transcribe(request)).value.text !== expected)
                  throw Error("WebGPU transcription changed between identical long-prompt calls");
              }
            }
            // The tokenizer adds one token for " fox" and one to open the previous-text slot.
            const budgetError = await expectInvalid(
              { audio, max_tokens: config.max_target_positions },
              /max_tokens/i
            );
            const unprompted = Number(/and (\d+)$/.exec(budgetError.message)?.[1]);
            if (!(unprompted > 2)) throw Error("Could not read the unprompted token bound");
            await client.transcribe({ audio, prompt: "fox", max_tokens: unprompted - 2 });
            await expectInvalid(
              { audio, prompt: "fox", max_tokens: unprompted - 1 },
              /max_tokens/i
            );
            await expectInvalid({ audio: new Blob() }, /empty|audio/i);
            await expectInvalid({ audio: new Uint8Array([1, 2, 3]) }, /decode|audio/i);
            await expectInvalid({ audio: longWave() }, /30|duration|long/i);
            for (const max_tokens of [0, -1, 1.5, NaN, config.max_target_positions])
              await expectInvalid(
                { audio, max_tokens },
                /max_tokens|token.*budget|target.*position/i
              );
            let reloaded;
            if (backend === "wasm") {
              const controller = new AbortController();
              try {
                await client.transcribe(
                  { audio },
                  {
                    signal: controller.signal,
                    onProgress: (progress) => {
                      if (progress.stage === "inference") controller.abort();
                    },
                  }
                );
                throw Error("Expected cancellation");
              } catch (error) {
                if (error.code !== "CANCELLED") throw error;
              }
              if (client.state.recovery !== "reload-on-next-run")
                throw Error("Cancellation lost reload recipe");
              const stages = [];
              reloaded = (
                await client.transcribe(
                  { audio: new Blob([audio], { type: "audio/wav" }) },
                  {
                    onProgress: (progress) => stages.push(progress.stage),
                  }
                )
              ).value.text;
              if (!stages.includes("reload"))
                throw Error("Transcription did not reload after cancellation");
            }
            return {
              text: transcript.value.text,
              prompted: prompted.value.text,
              backend: transcript.backend,
              reloaded,
              commands: [...commands],
            };
          } finally {
            WebGPUOps.prototype.handleWorkerCommand = original;
            client.dispose();
          }
        },
        { backend, fixturePath }
      );
      assert.equal(result.backend, backend);
      assertTranscript(result.text);
      assertTranscript(result.prompted);
      if (backend === "webgpu") {
        assert(result.commands.includes("causal_attention"), result.commands.join(", "));
      }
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
      const files = new Map(
        [...document.querySelector("input").files].map((file) => [file.name, file])
      );
      const runtime = new InferenceWeb();
      try {
        await runtime.init(new URL("/inference/antfly-extraction-cpu.wasm", location.href).href, {
          worker: false,
          wasmMemoryModel: "wasm32",
          expectedRuntimeId: RUNTIME_COMPATIBILITY.runtimeId,
        });
        await runtime.loadWhisperBundle(files);
        const audio = await (await fetch(fixturePath)).blob();
        return (await runtime.transcribe({ audio, prompt: "Glossary: fox, dog." })).value.text;
      } finally {
        runtime.destroy();
      }
    }, fixturePath);
    assertTranscript(text);
  });
});

test("direct WebGPU rejects Whisper before it can read a stale host tensor", {
  skip: !WHISPER_MODEL && "Set WHISPER_MODEL to an openai/whisper-tiny bundle",
}, async () => {
  await withWhisperPage(async (page) => {
    const message = await page.evaluate(async () => {
      const { InferenceWeb } = await import("/inference/inference-web.js");
      const { WebGPUOps } = await import("/inference/webgpu-ops.js");
      const gpu = new WebGPUOps(),
        runtime = new InferenceWeb();
      try {
        if (!(await gpu.init())) throw Error(gpu.lastInitError);
        await runtime.init("/inference/antfly-extraction-webgpu.wasm", {
          gpu,
          worker: false,
          wasmMemoryModel: "wasm32",
        });
        const files = new Map([...document.querySelector("input").files].map((f) => [f.name, f]));
        try {
          await runtime.loadWhisperBundle(files);
        } catch (e) {
          return e.message;
        }
      } finally {
        runtime.destroy();
        gpu.destroy();
      }
    });
    assert.match(message ?? "", /WebGPU transcription requires worker mode/);
  });
});

// Opt-in: time the public call, including browser audio decode, not model load.
test("warm Whisper transcription latency", {
  skip: !process.env.WHISPER_BENCH_RUNS,
  timeout: 300_000,
}, async () => {
  const runs = Number(process.env.WHISPER_BENCH_RUNS);
  assert(Number.isSafeInteger(runs) && runs >= 2);
  const backend = process.env.WHISPER_BENCH_BACKEND ?? "webgpu";
  assert(["wasm", "webgpu"].includes(backend));
  const expected = process.env.WHISPER_BENCH_WORDS?.toLowerCase().split(/\s+/) ?? requiredWords;
  await withWhisperPage(async (page) => {
    const result = await page.evaluate(
      async ({ runs, fixturePath, backend }) => {
        const { Inference } = await import("/client/inference.js");
        const files = new Map([...document.querySelector("input").files].map((f) => [f.name, f]));
        const audio = await (await fetch(fixturePath)).arrayBuffer();
        const ctx = new OfflineAudioContext(1, 1, 16000);
        const seconds = (await ctx.decodeAudioData(audio.slice(0))).duration;
        const client = await Inference.create({ assets: "/inference/" });
        try {
          const model = await client.loadModel(files, { backend });
          if (model.backend !== backend) throw Error(`Benchmark requires ${backend}`);
          const timings = [];
          for (let index = 0; index <= runs; index++) {
            const start = performance.now();
            const {
              value: { text },
            } = await client.transcribe({ audio });
            timings.push({ ms: performance.now() - start, text });
          }
          return { seconds, timings };
        } finally {
          client.dispose();
        }
      },
      { runs, fixturePath, backend }
    );
    for (const { text } of result.timings) {
      const words = new Set(text.toLowerCase().match(/\p{L}+/gu));
      for (const word of expected) assert(words.has(word), `Missing ${word}: ${text}`);
    }
    const [cold, ...warm] = result.timings;
    console.log(
      JSON.stringify({
        backend,
        audioSeconds: result.seconds,
        firstMs: cold.ms,
        warmMs: warm.map((t) => t.ms),
        minWarmRealtime: (result.seconds * 1000) / Math.max(...warm.map((t) => t.ms)),
        text: cold.text,
      })
    );
  }, process.env.WHISPER_BENCH_WAV);
});
