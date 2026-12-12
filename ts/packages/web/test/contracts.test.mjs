import assert from "node:assert/strict";
import { beforeEach, test } from "node:test";
import { Inference, RUNTIME_COMPATIBILITY } from "../dist/index.js";

globalThis.location = new URL("http://localhost:3101/");
const assets = new URL("./fixtures/", import.meta.url).href;
const request = { schema_version: 1, model: "response-label", text: "hello" };
const bundle = () => new Map([["model", new Blob(["fixture"])]]);
const deferred = () => {
  let resolve, reject;
  const promise = new Promise((ok, fail) => {
    resolve = ok;
    reject = fail;
  });
  return { promise, resolve, reject };
};
const code = (expected) => (error) => {
  assert.equal(error.code, expected);
  return true;
};
beforeEach(() => {
  globalThis.fetch = async () => Response.json(RUNTIME_COMPATIBILITY);
  Object.defineProperty(globalThis, "navigator", { configurable: true, value: { storage: {} } });
  globalThis.crossOriginIsolated = false;
  globalThis.inferenceFixture = { runtimes: [], gpus: [], loads: [], initGpu: async () => false };
});
function gpuAvailable() {
  globalThis.crossOriginIsolated = true;
  navigator.gpu = { requestAdapter: async () => ({ limits: {} }) };
}

test("client rejects missing models, concurrent operations and use after disposal", async () => {
  const client = new Inference(assets);
  await assert.rejects(client.run(request), code("MODEL_NOT_LOADED"));
  client.busy = true;
  await assert.rejects(client.loadModel([]), code("BUSY"));
  client.busy = false;
  client.dispose();
  await assert.rejects(client.run(request), code("DISPOSED"));
  assert.equal(client.state.status, "disposed");
});
test("hard cancellation releases the runtime/device once and exposes recovery", async () => {
  gpuAvailable();
  inferenceFixture.initGpu = async () => true;
  const client = new Inference(assets);
  await client.loadModel(bundle());
  client.cancel();
  client.cancel();
  assert.equal(inferenceFixture.runtimes[0].destroyed, 1);
  assert.equal(inferenceFixture.gpus[0].destroyed, 1);
  assert.equal(client.model, null);
  assert.equal(client.state.status, "cancelled");
  assert.equal(client.state.error.code, "CANCELLED");
  assert.equal(client.state.recovery, "reload-on-next-run");
});
test("request errors preserve a loaded model; fatal errors tear it down", async () => {
  const client = new Inference(assets);
  await client.loadModel(bundle());
  const model = client.model;
  let calls = 0;
  inferenceFixture.run = async () => {
    calls++;
    if (calls === 1) throw new Error("InvalidExtractionRequest");
    if (calls === 3) throw Object.assign(new Error("WASM trapped"), { fatal: true });
    return { schema_version: 1, entities: [] };
  };
  await assert.rejects(client.validateRequest(request), code("INVALID_REQUEST"));
  assert.equal(client.model, model);
  assert.equal(client.state.error.message, "InvalidExtractionRequest");
  assert.equal(inferenceFixture.runtimes[0].destroyed, undefined);
  assert.deepEqual((await client.run(request)).value.entities, []);
  await assert.rejects(client.run(request), code("RUNTIME_FAILED"));
  assert.equal(client.model, null);
  assert.equal(inferenceFixture.runtimes[0].destroyed, 1);
  assert.equal(client.state.recovery, "reload-on-next-run");
});
test("a failed explicit model switch cannot silently reload the old model", async () => {
  const client = new Inference(assets),
    a = bundle(),
    b = bundle();
  await client.loadModel(a);
  inferenceFixture.load = async (files) => {
    if (files === b) throw new Error("Invalid model B");
  };
  await assert.rejects(client.loadModel(b), code("MODEL_LOAD_FAILED"));
  assert.equal(client.state.recovery, "none");
  assert.equal(client.files, null);
  await assert.rejects(client.run({ ...request, model: "B" }), code("MODEL_NOT_LOADED"));
  assert.deepEqual(inferenceFixture.loads, [a, b]);
  assert.equal(inferenceFixture.runtimes[0].destroyed, 1);
  assert.equal(inferenceFixture.runtimes[1].destroyed, 1);
});
test("even inspection failure or an already aborted switch clears the reload recipe", async () => {
  const client = new Inference(assets);
  await client.loadModel(bundle());
  inferenceFixture.inspect = async () => {
    throw new Error("Invalid bundle");
  };
  await assert.rejects(client.loadModel(bundle()), code("MODEL_LOAD_FAILED"));
  await assert.rejects(client.run(request), code("MODEL_NOT_LOADED"));
  inferenceFixture.inspect = undefined;
  await client.loadModel(bundle());
  await assert.rejects(
    client.loadModel(bundle(), { signal: AbortSignal.abort() }),
    code("CANCELLED")
  );
  await assert.rejects(client.run(request), code("MODEL_NOT_LOADED"));
});
for (const action of ["cancel", "abort", "unload", "dispose"]) {
  test(`a device created after ${action} during GPU initialization is destroyed`, async () => {
    gpuAvailable();
    const entered = deferred(),
      finish = deferred(),
      controller = new AbortController();
    let deviceDestroyed = 0;
    inferenceFixture.initGpu = async (gpu) => {
      entered.resolve();
      await finish.promise;
      gpu.device = {
        destroy: () => {
          deviceDestroyed++;
        },
        lost: new Promise(() => {}),
        addEventListener() {},
      };
      return true;
    };
    const client = new Inference(assets);
    const loading = client.loadModel(bundle(), { signal: controller.signal });
    const rejected = assert.rejects(loading, code("CANCELLED"));
    await entered.promise;
    assert.equal(client.gpu, null, "initializing GPU remains locally owned");
    if (action === "abort") controller.abort();
    else if (action === "unload") client.unloadModel();
    else client[action]();
    finish.resolve();
    await rejected;
    assert.equal(deviceDestroyed, 1);
    assert.equal(inferenceFixture.gpus[0].destroyed, 1);
    assert.equal(client.gpu, null);
    assert.equal(client.model, null);
    assert.equal(inferenceFixture.runtimes.length, 0);
    assert.equal(
      client.state.status,
      action === "dispose" ? "disposed" : action === "unload" ? "idle" : "cancelled"
    );
  });
}
test("GPU initialization exceptions release any partially created device", async () => {
  gpuAvailable();
  let destroyed = 0;
  inferenceFixture.initGpu = async (gpu) => {
    gpu.device = {
      destroy() {
        destroyed++;
      },
    };
    throw new Error("init failed");
  };
  const client = new Inference(assets);
  await assert.rejects(client.loadModel(bundle()), code("MODEL_LOAD_FAILED"));
  assert.equal(destroyed, 1);
  assert.equal(client.state.error.message, "init failed");
});
test("GPU initialization returning false destroys local ownership and reports CPU fallback", async () => {
  gpuAvailable();
  inferenceFixture.initGpu = async (gpu) => {
    gpu.lastInitError = "GPU unavailable";
    return false;
  };
  const client = new Inference(assets);
  const model = await client.loadModel(bundle());
  assert.equal(inferenceFixture.gpus[0].destroyed, 1);
  assert.equal(model.backend, "wasm");
  assert.equal(model.fallbackReason, "GPU unavailable");
  client.dispose();
  assert.equal(inferenceFixture.gpus[0].destroyed, 1);
});
test("device loss is observable, rejects pending inference and reloads visibly", async () => {
  gpuAvailable();
  const lost = deferred(),
    pending = deferred(),
    entered = deferred();
  inferenceFixture.initGpu = async (gpu) => {
    gpu.device = { lost: lost.promise, destroy() {}, addEventListener() {} };
    return true;
  };
  const client = new Inference(assets),
    states = [],
    progress = [];
  client.subscribe((state) => states.push(state));
  await client.loadModel(bundle());
  inferenceFixture.run = async () => {
    entered.resolve();
    return pending.promise;
  };
  const running = client.run(request);
  const rejected = assert.rejects(running, code("DEVICE_LOST"));
  await entered.promise;
  lost.resolve({ message: "removed" });
  await Promise.resolve();
  assert.equal(client.state.error.code, "DEVICE_LOST");
  pending.resolve({ schema_version: 1, entities: [] });
  await rejected;
  inferenceFixture.run = undefined;
  inferenceFixture.initGpu = async () => false;
  const result = await client.run(request, { onProgress: (p) => progress.push(p.stage) });
  assert.equal(result.backend, "wasm");
  assert(states.some((s) => s.operation === "reload" && s.status === "loading"));
  assert(progress.includes("reload"));
  assert.equal(client.state.status, "ready");
  assert.equal(client.state.error, null);
});
test("failed automatic reloads retain only their own recovery configuration", async () => {
  const client = new Inference(assets),
    files = bundle();
  await client.loadModel(files);
  client.cancel();
  inferenceFixture.load = async () => {
    throw new Error("retry failed");
  };
  await assert.rejects(client.run(request), code("MODEL_LOAD_FAILED"));
  assert.equal(client.state.recovery, "reload-on-next-run");
  inferenceFixture.load = undefined;
  await client.run(request);
  assert.deepEqual(inferenceFixture.loads, [files, files, files]);
});
test("snapshots, model and errors are readonly, notifications can unsubscribe", async () => {
  const client = new Inference(assets),
    states = [];
  const unsubscribe = client.subscribe((state) => states.push(state));
  const initial = client.state;
  await client.loadModel(bundle());
  assert.equal(initial.status, "idle");
  assert(Object.isFrozen(client.state));
  assert(Object.isFrozen(client.model));
  assert.throws(() => {
    client.model = null;
  }, TypeError);
  client.cancel();
  assert(Object.isFrozen(client.state.error));
  assert.equal(client.state.error.message, "Inference cancelled");
  const count = states.length;
  unsubscribe();
  client.unloadModel();
  assert.equal(states.length, count);
});
test("validation has its own result and observable operation", async () => {
  const client = new Inference(assets),
    states = [];
  await client.loadModel(bundle());
  client.subscribe((state) => states.push(state));
  assert.deepEqual((await client.validateRequest(request)).value, {
    valid: true,
    encoded_tokens: 4,
  });
  assert(states.some((s) => s.status === "validating" && s.operation === "validate"));
});
test("mismatched client/runtime manifests fail before allocating a GPU or worker", async () => {
  globalThis.fetch = async () =>
    Response.json({
      ...RUNTIME_COMPATIBILITY,
      protocolVersion: RUNTIME_COMPATIBILITY.protocolVersion + 1,
    });
  const client = new Inference(assets);
  await assert.rejects(client.loadModel(bundle()), code("RUNTIME_INCOMPATIBLE"));
  assert.equal(inferenceFixture.runtimes.length, 0);
  assert.equal(inferenceFixture.gpus.length, 0);
  assert.equal(client.state.error.code, "RUNTIME_INCOMPATIBLE");
});

test("a stale runtime module fails even if its manifest advertises the matching version", async () => {
  const client = new Inference(new URL("./fixtures/incompatible/", import.meta.url).href);
  await assert.rejects(client.loadModel(bundle()), code("RUNTIME_INCOMPATIBLE"));
  assert.equal(inferenceFixture.runtimes.length, 0);
});
test("worker compatibility errors retain their stable public error code", async () => {
  inferenceFixture.initRuntime = async () => {
    throw Object.assign(new Error("incompatible worker"), {
      code: "RUNTIME_INCOMPATIBLE",
      fatal: true,
    });
  };
  const client = new Inference(assets);
  await assert.rejects(client.loadModel(bundle()), code("RUNTIME_INCOMPATIBLE"));
  assert.equal(inferenceFixture.runtimes[0].destroyed, 1);
});

test("ready notifications permit the next operation without clearing its concurrency lock", async () => {
  const client = new Inference(assets),
    entered = deferred(),
    finish = deferred();
  inferenceFixture.run = async () => {
    entered.resolve();
    await finish.promise;
    return { schema_version: 1, entities: [] };
  };
  let running;
  const unsubscribe = client.subscribe((state) => {
    if (state.status === "ready" && !running) running = client.run(request);
  });
  await client.loadModel(bundle());
  await entered.promise;
  await assert.rejects(client.run(request), code("BUSY"));
  unsubscribe();
  finish.resolve();
  await running;
  assert.equal(client.state.status, "ready");
});

test("cancellation aborts a stalled manifest fetch and releases the operation lock", async () => {
  let signal;
  globalThis.fetch = (_url, options) =>
    new Promise((_resolve, reject) => {
      signal = options.signal;
      signal.addEventListener("abort", () => reject(signal.reason), { once: true });
    });
  const client = new Inference(assets);
  const loading = client.loadModel(bundle());
  client.cancel();
  await assert.rejects(loading, code("CANCELLED"));
  assert(signal.aborted);
  globalThis.fetch = async () => Response.json(RUNTIME_COMPATIBILITY);
  await client.loadModel(bundle());
  assert.equal(client.state.status, "ready");
});

test("public extraction and decisions dispatch distinct tasks and validation operations", async () => {
  const { Inference } = await import("../dist/inference.js");
  const client = await Inference.create({ assets });
  await client.loadModel(bundle());
  const calls = [],
    states = [];
  client.subscribe((state) => states.push(state.operation));
  inferenceFixture.run = async (request, validate, task) => {
    calls.push({ request, validate, task });
    return validate
      ? { valid: true, encoded_tokens: 4 }
      : task === "decide"
        ? { model: "local", answers: [] }
        : { schema_version: 1, entities: [] };
  };
  const decision = {
    model: "local",
    input: "hello",
    questions: [{ name: "needed", type: "predicate", instructions: "Is action needed?" }],
  };
  await client.extract(request);
  assert.deepEqual((await client.decide(decision)).value.answers, []);
  await client.validateExtraction(request);
  await client.validateDecision(decision);
  assert.deepEqual(
    calls.map((c) => [c.task, c.validate]),
    [
      ["extract", false],
      ["decide", false],
      ["extract", true],
      ["decide", true],
    ]
  );
  assert(
    states.includes("extract") && states.includes("decide") && states.includes("validate-decision")
  );
  assert(Object.isFrozen(client.model.execution.tasks));
  assert(Object.isFrozen(client.model.execution.limits));
  client.dispose();
});

test("cancellation during configuration probing releases load and permits retry", async () => {
  const { configurationReason } = await import(
    "../dist/runtime-assets/runtime/model-configuration.js"
  );
  const entered = deferred();
  let probeSignal;
  globalThis.fetch = async (url, options) => {
    if (!String(url).endsWith(".wasm")) return Response.json(RUNTIME_COMPATIBILITY);
    probeSignal = options.signal;
    entered.resolve();
    return new Promise((_resolve, reject) =>
      probeSignal.addEventListener("abort", () => reject(probeSignal.reason), { once: true })
    );
  };
  inferenceFixture.inspect = (files, precision, signal) =>
    configurationReason(files, {}, {}, precision, signal);
  const client = new Inference(assets);
  const loading = client.loadModel(bundle());
  const rejected = assert.rejects(loading, code("CANCELLED"));
  await entered.promise;
  client.cancel();
  await rejected;
  assert(probeSignal.aborted);
  assert.equal(client.busy, false);
  inferenceFixture.inspect = undefined;
  await client.loadModel(bundle());
  assert.equal(client.state.status, "ready");
  client.dispose();
});

function whisperInfo() {
  inferenceFixture.info = {
    family: "whisper",
    architecture: "whisper",
    runtimeArchitecture: "whisper",
    tasks: ["transcribe"],
    capabilities: ["transcription"],
    execution: {
      tasks: ["transcribe"],
      capabilities: ["transcription"],
      decisionKinds: [],
      limits: { maxInputs: 1, maxTextBytes: 0, maxRequestBytes: 0, maxSchemaBytes: 0 },
    },
  };
}

test("transcription selects the Whisper loader and preserves binary audio, prompt, and empty text", async () => {
  whisperInfo();
  inferenceFixture.load = () => assert.fail("Whisper must not enter the extraction loader");
  inferenceFixture.run = () => assert.fail("Binary audio must not enter extraction JSON");
  const client = new Inference(assets);
  const states = [];
  client.subscribe((state) => states.push(state.operation));
  const model = await client.loadModel(bundle(), { backend: "wasm" });
  assert.equal(model.family, "whisper");
  assert.deepEqual(model.execution.tasks, ["transcribe"]);
  const audio = new Uint8Array([1, 2, 3]);
  const prompt = "Glossary: Antfly, GLiNER.";
  inferenceFixture.transcribe = async (request) => {
    assert.equal(request.audio, audio);
    assert.equal(request.max_tokens, 8);
    assert.equal(request.prompt, prompt);
    return { text: "" }; // EOS before the first text token is a valid transcript.
  };
  assert.deepEqual((await client.transcribe({ audio, max_tokens: 8, prompt })).value, { text: "" });
  assert(states.includes("transcribe"));
  await assert.rejects(client.extract(request), code("UNSUPPORTED_TASK"));
  assert.equal(client.state.status, "ready");
  client.dispose();
});

test("non-transcription models reject transcription without losing the loaded model", async () => {
  const client = new Inference(assets);
  const model = await client.loadModel(bundle());
  await assert.rejects(client.transcribe({ audio: new Blob(["audio"]) }), code("UNSUPPORTED_TASK"));
  assert.equal(client.model, model);
  assert.deepEqual((await client.extract(request)).value.entities, []);
  client.dispose();
});

test("transcription shares concurrency, abort and automatic reload lifecycle", async () => {
  whisperInfo();
  const client = new Inference(assets);
  const files = bundle();
  await client.loadModel(files, { backend: "wasm" });
  const entered = deferred(),
    finish = deferred();
  inferenceFixture.transcribe = async () => {
    entered.resolve();
    await finish.promise;
    return { text: "interrupted" };
  };
  const controller = new AbortController();
  const pending = client.transcribe({ audio: new ArrayBuffer(8) }, { signal: controller.signal });
  const rejected = assert.rejects(pending, code("CANCELLED"));
  await entered.promise;
  await assert.rejects(client.transcribe({ audio: new Blob() }), code("BUSY"));
  controller.abort();
  finish.resolve();
  await rejected;
  assert.equal(inferenceFixture.runtimes[0].destroyed, 1);
  assert.equal(client.state.recovery, "reload-on-next-run");
  inferenceFixture.transcribe = async () => ({ text: "reloaded" });
  assert.equal((await client.transcribe({ audio: new ArrayBuffer(8) })).value.text, "reloaded");
  assert.deepEqual(inferenceFixture.loads, [files, files]);
  client.dispose();
  await assert.rejects(client.transcribe({ audio: new Blob() }), code("DISPOSED"));
});

test("transcription request errors retain the model and traps invalidate it with their cause", async () => {
  whisperInfo();
  const client = new Inference(assets);
  await client.loadModel(bundle(), { backend: "wasm" });
  const model = client.model;
  const invalid = new Error("Audio could not be decoded");
  inferenceFixture.transcribe = async () => {
    throw invalid;
  };
  await assert.rejects(client.transcribe({ audio: new Blob(["bad"]) }), (error) => {
    assert.equal(error.code, "INVALID_REQUEST");
    assert.equal(error.cause, invalid);
    return true;
  });
  assert.equal(client.model, model);
  const trap = new WebAssembly.RuntimeError("unreachable");
  inferenceFixture.transcribe = async () => {
    throw trap;
  };
  await assert.rejects(client.transcribe({ audio: new Blob(["audio"]) }), (error) => {
    assert.equal(error.code, "RUNTIME_FAILED");
    assert.equal(error.cause, trap);
    return true;
  });
  assert.equal(client.model, null);
  assert.equal(client.state.recovery, "reload-on-next-run");
  client.dispose();
});

test("Whisper uses the last decoder row and accepts EOS on the first token", async () => {
  const { selectWhisperToken } = await import("../dist/runtime-assets/runtime/whisper-session.js");
  const controls = {
    suppressed: new Set([2]),
    beginSuppressed: new Set([3]),
    eos: new Set([1]),
    timestampStart: 4,
  };
  const logits = Float32Array.of(100, 0, 0, 0, 0, 1, 2, 4, 3, 200);
  assert.equal(selectWhisperToken(logits, 5, controls, true), null);
  assert.equal(selectWhisperToken(logits, 5, controls, false), 3);
});

test("Parakeet exposes transcription on WebGPU", async () => {
  whisperInfo();
  inferenceFixture.info = {
    ...inferenceFixture.info,
    family: "parakeet",
    architecture: "parakeet",
    runtimeArchitecture: "parakeet",
  };
  gpuAvailable();
  inferenceFixture.initGpu = async (_gpu, options) => {
    // Generated kernels serve every model; there is no per-model opt-in.
    assert.equal(options, undefined);
    return true;
  };
  inferenceFixture.load = () => assert.fail("Parakeet must not enter extraction");
  inferenceFixture.loadWhisper = () => assert.fail("Parakeet must not enter Whisper");
  inferenceFixture.loadParakeet = (_files, precision) => assert.equal(precision, "q4_0");
  inferenceFixture.run = () => assert.fail("Audio must not enter extraction JSON");
  const client = new Inference(assets);
  const model = await client.loadModel(bundle(), { precision: "q4_0" });
  assert.equal(model.family, "parakeet");
  assert.equal(model.architecture, "parakeet");
  assert.equal(model.backend, "webgpu");
  assert.equal(model.precision, "q4_0");
  const audio = new Uint8Array([1, 2, 3]),
    dictionary = ["Kwabena Osei"];
  inferenceFixture.transcribe = async (request) => {
    assert.equal(request.audio, audio);
    assert.equal(request.dictionary, dictionary);
    return { text: "Kwabena Osei", dictionary_entries_used: 1 };
  };
  assert.deepEqual((await client.transcribe({ audio, dictionary })).value, {
    text: "Kwabena Osei",
    dictionary_entries_used: 1,
  });
  await assert.rejects(client.extract(request), code("UNSUPPORTED_TASK"));
  await assert.rejects(client.embed({ input: "hello" }), code("UNSUPPORTED_TASK"));
  client.dispose();
});
