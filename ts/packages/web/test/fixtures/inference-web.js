import { RUNTIME_COMPATIBILITY } from "../../dist/runtime-compatibility.js";
export const INFERENCE_RUNTIME_ID = RUNTIME_COMPATIBILITY.runtimeId;
export class InferenceWeb {
  constructor() {
    globalThis.inferenceFixture.runtimes.push(this);
  }
  async init(...args) {
    await globalThis.inferenceFixture.initRuntime?.(...args);
  }
  async loadExtractionBundle(files, precision, progress) {
    const fixture = globalThis.inferenceFixture;
    fixture.loads.push(files);
    await fixture.load?.(files, precision, progress);
    return {
      execution: {
        tasks: ["extract", "decide"],
        capabilities: ["extraction", "typed_decisions"],
        decisionKinds: ["choice", "score", "predicate"],
        limits: {
          maxInputs: 1,
          maxTextBytes: 262144,
          maxRequestBytes: 524288,
          maxSchemaBytes: 65536,
        },
      },
      architecture: "span",
      precision: "fp32",
      bytes: 16,
    };
  }
  async loadWhisperBundle(files, precision, progress) {
    const fixture = globalThis.inferenceFixture;
    fixture.loads.push(files);
    await fixture.loadWhisper?.(files, precision, progress);
    return { precision: precision ?? "fp32", bytes: 16, ...fixture.info };
  }
  async loadParakeetBundle(files, progress, precision) {
    const fixture = globalThis.inferenceFixture;
    fixture.loads.push(files);
    await fixture.loadParakeet?.(files, precision, progress);
    return { precision: precision ?? "q4_0", bytes: 16, ...fixture.info };
  }
  async transcribe(request) {
    const value = (await globalThis.inferenceFixture.transcribe?.(request)) ?? { text: "" };
    return { value, elapsedMs: 1, wasmBytes: 1024 };
  }
  async runExtraction(request, validate, task) {
    const value =
      (await globalThis.inferenceFixture.run?.(request, validate, task)) ??
      (validate ? { valid: true, encoded_tokens: 4 } : { schema_version: 1, entities: [] });
    return { value, elapsedMs: 1, wasmBytes: 1024 };
  }
  destroy(error) {
    this.destroyed = (this.destroyed ?? 0) + 1;
    globalThis.inferenceFixture.destroyRuntime?.(error);
  }
}
