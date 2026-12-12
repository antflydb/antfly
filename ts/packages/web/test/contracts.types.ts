import type {
  ClassificationTask,
  Inference,
  InferenceRequest,
  InferenceState,
  LayaRequestV2,
  ModelFamily,
  ParakeetTranscribeRequest,
  RuntimeArchitecture,
} from "../src/index.js";

async function contracts(client: Inference) {
  const v1 = await client.run({
    schema_version: 1,
    model: "local",
    text: "John works at Apple",
    labels: ["person"],
  });
  const v1Version: 1 = v1.value.schema_version;
  const question: LayaRequestV2 = {
    schema_version: 2,
    model: "laya",
    inputs: [{ content: "Need search?" }],
    schema: {
      classifications: [
        {
          name: "search",
          labels: ["false", "true"],
          mode: "boolean",
          instruction: "Need a search?",
        },
      ],
    },
  };
  const laya = await client.run(question);
  const row = laya.value.data[0];
  if ("decisions" in row)
    for (const decision of row.decisions) {
      if (decision.type === "boolean") {
        const probability: number = decision.true_probability;
        void probability;
      }
    }
  const validation = await client.validateRequest(question);
  const valid: true = validation.value.valid;
  const tokens: number = validation.value.encoded_tokens;
  // @ts-expect-error Validation results do not contain inference outputs.
  validation.value.data;
  // @ts-expect-error A v1 request requires text.
  const missing: InferenceRequest = { schema_version: 1, model: "local" };
  // @ts-expect-error Classification mode must be a supported wire value.
  const invalidMode: ClassificationTask["mode"] = "unknown";
  // @ts-expect-error Future schemas must use the explicit extension method.
  client.run({ schema_version: 3, model: "future", future_feature: true });
  // @ts-expect-error Model is a readonly accessor.
  client.model = null;
  const state: InferenceState = client.state;
  // @ts-expect-error State snapshots are readonly.
  state.status = "running";
  // The explicit extension method retains forward extensibility.
  await client.runExtension({
    schema_version: 3,
    model: "future",
    future_feature: { enabled: true },
  });
  void [v1Version, valid, tokens, missing, invalidMode];
}
void contracts;

import type { DecisionRequest, LayaQuestion } from "../src/inference.js";

async function publicTasks(inference: Inference, request: DecisionRequest) {
  const result = await inference.decide(request);
  const inputTokens: number = result.value.usage.input_tokens;
  void inputTokens;
  const answers = result.value.answers ?? result.value.data?.[0].answers ?? [];
  for (const answer of answers) {
    if (answer.decision_method === "typed" && answer.type === "predicate") {
      const probability: number = answer.probability;
      void probability;
    }
  }
  inference.decide({
    schema_version: 2,
    model: "local",
    // @ts-expect-error Decisions use input, not extraction content.
    inputs: [{ content: "hello" }],
    schema: {},
  });
  const threshold: LayaQuestion = {
    name: "q",
    labels: ["a", "b"],
    instruction: "Choose",
    // @ts-expect-error Laya does not implement threshold.
    threshold: 0.5,
  };
  // @ts-expect-error Laya supports top_k=1 only.
  const top: LayaQuestion = { name: "q", labels: ["a", "b"], instruction: "Choose", top_k: 2 };
  const multi: LayaQuestion = {
    name: "q",
    labels: ["a", "b"],
    instruction: "Choose",
    // @ts-expect-error Laya does not implement multi-label questions.
    multi_label: true,
  };
  void [threshold, top, multi];
}
void publicTasks;

async function extractionResult(inference: Inference) {
  const result = await inference.extract({
    schema_version: 2,
    model: "local",
    inputs: [{ content: "hello" }],
    schema: { entities: ["person"] },
  });
  const entities = result.value.data[0].entities;
  void entities;
  // @ts-expect-error Extraction output has no model-specific typed decisions.
  result.value.data[0].decisions;
}
void extractionResult;

async function transcriptionResult(inference: Inference) {
  const result = await inference.transcribe({ audio: new Blob(["audio"]), max_tokens: 32 });
  const text: string = result.value.text;
  await inference.transcribe({ audio: new ArrayBuffer(8) });
  await inference.transcribe({ audio: new Uint8Array(8) });
  await inference.transcribe({ audio: new Uint8Array(8), prompt: "Glossary: Antfly, GLiNER." });
  // @ts-expect-error A prompt is text, not a list of terms.
  inference.transcribe({ audio: new Uint8Array(8), prompt: ["Antfly"] });
  // @ts-expect-error Audio is binary, not text or an inference JSON request.
  inference.transcribe({ audio: "a transcript" });
  // @ts-expect-error Transcription has no extraction outputs.
  result.value.entities;
  void text;
}
void transcriptionResult;

async function parakeetTranscription(inference: Inference) {
  const family: ModelFamily = "parakeet";
  const architecture: RuntimeArchitecture = "parakeet";
  const request: ParakeetTranscribeRequest = {
    audio: new Blob(["audio"]),
    dictionary: ["Antfly", "Kwabena Osei"] as const,
  };
  const result = await inference.transcribe(request);
  const entries: number | undefined = result.value.dictionary_entries_used;
  // @ts-expect-error Parakeet has no Whisper prompt.
  const prompt: ParakeetTranscribeRequest = { audio: new Blob(), prompt: "" };
  // @ts-expect-error Parakeet has no decoder token budget.
  const budget: ParakeetTranscribeRequest = { audio: new Blob(), max_tokens: 8 };
  // @ts-expect-error Dictionary entries are text.
  inference.transcribe({ audio: new Blob(), dictionary: [1] });
  void [family, architecture, entries, prompt, budget];
}
void parakeetTranscription;
