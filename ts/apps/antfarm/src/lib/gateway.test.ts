import type { InferenceGatewayModel } from "@antfly/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { resetDraftsForTest, setDraftOwner } from "./drafts";
import {
  clearGatewayDraft,
  DECISION_BATCH,
  DECISION_IMAGE,
  decisionBatchSample,
  decisionImageSample,
  defaultGatewayForm,
  GatewayLimitError,
  GatewayRefusal,
  gatewayDecisionSample,
  gatewayDraft,
  gatewayEdited,
  gatewayErrorMessage,
  gatewayFailureData,
  gatewayModelDefaults,
  gatewayOperation,
  gatewayParams,
  gatewayRequest,
  gatewaySample,
  inferenceGatewayRequest,
  keepGatewayDraft,
  readGatewayForm,
  runGateway,
} from "./gateway";

function model(entry: Partial<InferenceGatewayModel> & { id: string }): InferenceGatewayModel {
  return { object: "model", ...entry };
}

describe("gateway request model selection", () => {
  const first = { custom_id: "first", body: { model: "generators/first", messages: [] } };
  const second = { custom_id: "second", body: { model: "chains/second", messages: [] } };
  it("preserves mixed models without requiring a selected model", () => {
    const batch = { mode: "sync", requests: [first, second] };
    expect(inferenceGatewayRequest("generate/batch", JSON.stringify(batch), "")).toEqual(batch);
    expect(inferenceGatewayRequest("generate/batch", JSON.stringify(batch), "unused")).toEqual(
      batch
    );
  });
  it("uses selection only for missing per-item models and keeps envelope metadata", () => {
    expect(
      inferenceGatewayRequest(
        "generate/batch",
        JSON.stringify({ requests: [first, { custom_id: "default", body: { messages: [] } }] }),
        " generators/default "
      )
    ).toEqual({
      requests: [
        first,
        { custom_id: "default", body: { messages: [], model: "generators/default" } },
      ],
    });
  });
  it("rejects unusable batch envelopes before submission", () => {
    for (const request of [
      [],
      {},
      { requests: [] },
      { requests: [{}] },
      { requests: [{ body: {} }] },
      { model: "invalid", requests: [first] },
    ]) {
      expect(() =>
        inferenceGatewayRequest("generate/batch", JSON.stringify(request), "")
      ).toThrow();
    }
  });
  it.each([
    ["decisions", "decision_method"],
    ["extract", "method"],
  ] as const)("selects generator.model for generated %s", (operation, field) => {
    const request = {
      [field]: "generated",
      generator: { provider: "antfly", model: "old", max_tokens: 40 },
      input: "hello",
    };
    expect(inferenceGatewayRequest(operation, JSON.stringify(request), " generators/new ")).toEqual(
      { ...request, generator: { ...request.generator, model: "generators/new" } }
    );
    for (const invalid of [
      { ...request, model: "ambiguous" },
      { [field]: "generated" },
      { ...request, generator: [] },
    ]) {
      expect(() =>
        inferenceGatewayRequest(operation, JSON.stringify(invalid), "generators/new")
      ).toThrow();
    }
    expect(
      inferenceGatewayRequest(
        operation,
        JSON.stringify({ [field]: "model", input: "hello" }),
        "named/task"
      )
    ).toEqual({ [field]: "model", input: "hello", model: "named/task" });
  });
  it("applies selection to ordinary operations", () => {
    expect(inferenceGatewayRequest("generate", '{"messages":[]}', "generators/default")).toEqual({
      messages: [],
      model: "generators/default",
    });
    expect(() => inferenceGatewayRequest("generate", '{"messages":[]}', " ")).toThrow();
  });
  it("says what the form still needs", () => {
    const form = defaultGatewayForm();
    expect(gatewayRequest(form).needs).toBe("Enter a model's ID, or choose one the server lists.");
    expect(gatewayRequest({ ...form, model: "m", request: "{" }).needs).toBe(
      "The request is not valid JSON."
    );
    expect(gatewayRequest({ ...form, model: "m", request: "[]" }).needs).toBe(
      "The request is a JSON object."
    );
    expect(gatewayRequest({ ...form, model: "m" }).body).toMatchObject({ model: "m" });
  });
});

describe("gateway samples and defaults", () => {
  const streaming = model({
    id: "generators/chat",
    task: "generate",
    gateway_capabilities: { streaming: "supported" },
  });
  it.each([
    ["supported", true],
    ["unsupported", false],
    ["unknown", false],
    [undefined, false],
  ] as const)("streams the chat sample when streaming is %s: %s", (support, stream) => {
    const entry = model({
      id: "g",
      task: "generate",
      gateway_capabilities: support ? { streaming: support } : undefined,
    });
    expect(JSON.parse(gatewaySample("chat/completions", entry)).stream).toBe(stream);
  });

  it("gives a transcription model the audio sample of read", () => {
    expect(
      JSON.parse(gatewaySample("read", model({ id: "x", task: "transcribe" })))
    ).toHaveProperty("audio");
    expect(JSON.parse(gatewaySample("read", model({ id: "transcribers/whisper" })))).toHaveProperty(
      "audio"
    );
    expect(JSON.parse(gatewaySample("read"))).toHaveProperty("images");
  });

  it("chooses the operation from the model's task until the person chooses one", () => {
    const catalog = [
      model({ id: "embedders/e", task: "embed", tasks: ["embed"] }),
      model({ id: "shared", tasks: ["embed", "generate"] }),
      model({ id: "predictors/risk", task: "predict" }),
      model({ id: "deciders/d", task: "decide" }),
    ];
    let form = defaultGatewayForm("embedders/e", catalog);
    expect(form.operation).toBe("embeddings");
    expect(JSON.parse(form.request)).toEqual({ input: ["Hello world"] });
    // A model with no single task keeps the operation.
    form = gatewayModelDefaults(form, "shared", catalog);
    expect(form.operation).toBe("embeddings");
    expect(gatewayModelDefaults(form, "predictors/risk", catalog).operation).toBe("predict");
    expect(gatewayModelDefaults(form, "deciders/d", catalog).operation).toBe("decisions");
    // A chosen operation stays through a model change.
    form = gatewayOperation(form, "generate/batch", catalog);
    expect(gatewayModelDefaults(form, "embedders/e", catalog).operation).toBe("generate/batch");
  });

  it("refreshes the sample on a model change until the request is edited", () => {
    const catalog = [streaming, model({ id: "shared", tasks: ["generate", "embed"] })];
    let form = defaultGatewayForm("", catalog);
    form = gatewayModelDefaults(form, streaming.id, catalog);
    expect(JSON.parse(form.request).stream).toBe(true);
    form = gatewayModelDefaults(form, "shared", catalog);
    expect(form.operation).toBe("chat/completions");
    expect(JSON.parse(form.request).stream).toBe(false);
    form = gatewayModelDefaults(form, "manual-model", catalog);
    expect(JSON.parse(form.request).stream).toBe(false);
    const custom = JSON.stringify({
      messages: [{ role: "user", content: "Custom" }],
      stream: true,
    });
    form = gatewayEdited(form, custom);
    expect(gatewayModelDefaults(form, "shared", catalog).request).toBe(custom);
  });

  it("returns to the chat sample with the model's streaming", () => {
    const catalog = [streaming];
    let form = defaultGatewayForm(streaming.id, catalog);
    form = gatewayOperation(form, "decisions", catalog);
    form = gatewayOperation(form, "chat/completions", catalog);
    expect(JSON.parse(form.request).stream).toBe(true);
  });

  it("asks one question of two inputs in the batch sample, with an image when the model reads them", () => {
    for (const images of ["supported", "unsupported"] as const) {
      const entry = model({ id: "d", task: "decide", gateway_capabilities: { images } });
      const request = JSON.parse(decisionBatchSample(entry));
      expect(request.input).toBeUndefined();
      expect(request.inputs.map((item: { id: string }) => item.id)).toEqual(["first", "second"]);
      expect(Array.isArray(request.inputs[0].input)).toBe(images === "supported");
    }
  });
});

describe("gateway address", () => {
  const decider = model({ id: "d", task: "decide", gateway_capabilities: { images: "supported" } });

  it("never holds the request's JSON", () => {
    const sample = defaultGatewayForm("generators/chat");
    const forms = [
      sample,
      gatewayEdited(sample, '{"messages":[{"role":"user","content":"marker-gateway-body"}]}'),
      gatewayDecisionSample(gatewayEdited(sample, "marker-gateway-body"), DECISION_BATCH, decider),
    ];
    for (const form of forms) {
      const params = gatewayParams(form);
      expect(params.toString()).not.toContain("marker-gateway-body");
      expect(params.toString()).not.toContain("messages");
      expect(params.has("body")).toBe(false);
    }
  });

  it("names a sample the person has not edited, and reads it back as that sample", () => {
    const form = { ...defaultGatewayForm("embedders/e"), operation: "embed" as const };
    const params = gatewayParams(form);
    expect(params.get("op")).toBe("embed");
    expect(params.get("sample")).toBe("embed");
    params.set("model", "embedders/e");
    expect(readGatewayForm(params, null)).toEqual({
      ...form,
      request: gatewaySample("embed"),
      automaticOperation: false,
      requestIsSample: true,
    });
  });

  it("names the decision samples, and reads each back", () => {
    for (const name of [DECISION_IMAGE, DECISION_BATCH] as const) {
      const form = gatewayDecisionSample(defaultGatewayForm("d", [decider]), name, decider);
      const params = gatewayParams(form);
      expect(params.get("op")).toBe("decisions");
      expect(params.get("sample")).toBe(name);
      params.set("model", "d");
      const read = readGatewayForm(params, null, [decider]);
      expect(read?.sample).toBe(name);
      expect(read?.request).toBe(
        name === DECISION_IMAGE ? decisionImageSample() : decisionBatchSample(decider)
      );
    }
  });

  it("reads an edited request back with the JSON of the form held, and none without it", () => {
    const form = gatewayEdited(defaultGatewayForm("generators/chat"), '{"messages":[]}');
    const params = gatewayParams(form);
    expect(params.has("sample")).toBe(false);
    params.set("model", "generators/chat");
    expect(readGatewayForm(params, null)).toBeNull();
    expect(readGatewayForm(params, form)).toEqual({
      ...form,
      automaticOperation: false,
      requestIsSample: false,
      sample: null,
    });
  });

  it("holds no request for an address with only a model, and ignores an older body", () => {
    expect(readGatewayForm(new URLSearchParams("model=generators%2Fchat"), null)).toBeNull();
    expect(readGatewayForm(new URLSearchParams("op=nothing&body=%7B%7D"), null)).toBeNull();
    const old = new URLSearchParams("op=chat%2Fcompletions&body=%7B%22secret%22%3A1%7D");
    expect(readGatewayForm(old, null)).toBeNull();
    const held = gatewayEdited(defaultGatewayForm(), '{"messages":[]}');
    expect(readGatewayForm(old, held)?.request).toBe('{"messages":[]}');
  });
});

describe("gateway draft", () => {
  beforeEach(() => {
    localStorage.clear();
    resetDraftsForTest();
  });
  afterEach(() => {
    localStorage.clear();
    resetDraftsForTest();
  });

  it("restores the draft when the address names no model, or the draft's model", () => {
    const kept = gatewayEdited(defaultGatewayForm("generators/chat"), '{"kept":true}');
    keepGatewayDraft(kept);
    expect(gatewayDraft(new URLSearchParams())?.request).toBe('{"kept":true}');
    expect(gatewayDraft(new URLSearchParams("model=generators%2Fchat"))).toEqual(kept);
    expect(gatewayDraft(new URLSearchParams("model=embedders%2Fe"))).toBeNull();
    clearGatewayDraft();
    expect(gatewayDraft(new URLSearchParams())).toBeNull();
  });

  it("holds no draft when none was kept", () => {
    expect(gatewayDraft(new URLSearchParams())).toBeNull();
  });

  it("is kept in memory alone, for any owner, and is gone when the page is loaded again", () => {
    for (const owner of [{ username: "ada" }, "nobody", "none", "unknown"] as const) {
      resetDraftsForTest();
      setDraftOwner("/db/v1", owner);
      keepGatewayDraft(gatewayEdited(defaultGatewayForm("generators/chat"), '{"api_key":"k"}'));
      expect(localStorage.length).toBe(0);
      expect(sessionStorage.length).toBe(0);
      expect(gatewayDraft(new URLSearchParams())?.request).toBe('{"api_key":"k"}');
    }
    resetDraftsForTest();
    setDraftOwner("/db/v1", "nobody");
    expect(gatewayDraft(new URLSearchParams())).toBeNull();
  });

  it("is let go when another account signs in", () => {
    setDraftOwner("/db/v1", { username: "ada" });
    keepGatewayDraft(gatewayEdited(defaultGatewayForm("generators/chat"), '{"api_key":"k"}'));
    setDraftOwner("/db/v1", { username: "bob" });
    expect(gatewayDraft(new URLSearchParams())).toBeNull();
  });
});

function stream(parts: Array<string | Uint8Array>, init: ResponseInit = {}) {
  const encoder = new TextEncoder();
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const part of parts) {
        controller.enqueue(typeof part === "string" ? encoder.encode(part) : part);
      }
      controller.close();
    },
  });
  return new Response(body, init);
}

describe("running a gateway request", () => {
  afterEach(() => vi.useRealTimers());
  const signal = () => new AbortController().signal;

  it("hands over the text as it arrives and keeps an event stream as it came", async () => {
    const invoke = vi.fn(async () =>
      stream(["data: one\n\n", "data: two\n\n"], {
        headers: { "content-type": "text/event-stream", "x-request-id": "req-1" },
      })
    );
    const seen: string[] = [];
    const response = await runGateway(
      { inference: { invoke } } as never,
      "chat/completions",
      { model: "g", stream: true },
      "g",
      signal(),
      (text) => seen.push(text)
    );
    expect(seen).toEqual(["data: one\n\n", "data: one\n\ndata: two\n\n"]);
    expect(response.text).toBe("data: one\n\ndata: two\n\n");
    expect(response.requestId).toBe("req-1");
    expect(response.model).toBe("g");
  });

  it("formats a JSON response", async () => {
    const invoke = vi.fn(async () =>
      stream(['{"data":', "[1]}"], { headers: { "content-type": "application/json" } })
    );
    const response = await runGateway(
      { inference: { invoke } } as never,
      "embed",
      {},
      "m",
      signal(),
      () => {}
    );
    expect(response.text).toBe('{\n  "data": [\n    1\n  ]\n}');
  });

  it("keeps an audio response whole", async () => {
    const invoke = vi.fn(async () =>
      stream([new Uint8Array([1, 2, 3])], { headers: { "content-type": "audio/mpeg" } })
    );
    const response = await runGateway(
      { inference: { invoke } } as never,
      "synthesize",
      {},
      "m",
      signal(),
      () => {}
    );
    expect(response.audio?.type).toBe("audio/mpeg");
    expect(response.size).toBe(3);
    expect(response.text).toBe("");
  });

  it("stops at 2 MiB of text", async () => {
    const big = new Uint8Array((2 << 20) + 1).fill(97);
    const invoke = vi.fn(async () => stream([big]));
    await expect(
      runGateway({ inference: { invoke } } as never, "embed", {}, "m", signal(), () => {})
    ).rejects.toBeInstanceOf(GatewayLimitError);
  });

  it("throws a refusal with its status, the server's answer and the request ID", async () => {
    const invoke = vi.fn(
      async () =>
        new Response(JSON.stringify({ error: { code: "PublicInferenceDisabled" } }), {
          status: 403,
          headers: { "x-request-id": "req-2" },
        })
    );
    const error = await runGateway(
      { inference: { invoke } } as never,
      "embed",
      {},
      "m",
      signal(),
      () => {}
    ).catch((cause) => cause);
    expect(error).toBeInstanceOf(GatewayRefusal);
    expect(gatewayErrorMessage(error)).toMatch(/public inference is turned off/);
    expect(gatewayFailureData(error)?.label).toBe("The server's message");
    expect(gatewayFailureData(error)?.value).toMatch(/^Request ID req-2\n\n/);
    expect(gatewayFailureData(error)?.value).toContain("PublicInferenceDisabled");
  });

  it.each([
    { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 },
    { error: { code: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 } },
  ])("asks a busy model once more without a word", async (busy) => {
    const invoke = vi
      .fn()
      .mockResolvedValueOnce(new Response(JSON.stringify(busy), { status: 503 }))
      .mockResolvedValueOnce(
        new Response("{}", { headers: { "content-type": "application/json" } })
      );
    const response = await runGateway(
      { inference: { invoke } } as never,
      "embed",
      {},
      "m",
      signal(),
      () => {}
    );
    expect(invoke).toHaveBeenCalledTimes(2);
    expect(response.text).toBe("{}");
  });

  it("does not ask again after a second busy answer, or after another failure", async () => {
    const busy = { error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 };
    const invoke = vi
      .fn()
      .mockImplementation(async () => new Response(JSON.stringify(busy), { status: 503 }));
    await expect(
      runGateway({ inference: { invoke } } as never, "embed", {}, "m", signal(), () => {})
    ).rejects.toBeInstanceOf(GatewayRefusal);
    expect(invoke).toHaveBeenCalledTimes(2);
    const refused = vi.fn(async () => new Response('{"error":"bad"}', { status: 400 }));
    await expect(
      runGateway({ inference: { invoke: refused } } as never, "embed", {}, "m", signal(), () => {})
    ).rejects.toBeInstanceOf(GatewayRefusal);
    expect(refused).toHaveBeenCalledTimes(1);
  });

  it("says a missing model in its own words", () => {
    expect(gatewayErrorMessage(new GatewayRefusal(404, {}, null))).toBe(
      "The server has no model with this ID for this operation. Check the model's ID."
    );
    expect(gatewayErrorMessage(new GatewayLimitError("audio"))).toMatch(/64 MiB/);
  });
});
