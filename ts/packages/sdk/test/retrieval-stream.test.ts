import { afterEach, describe, expect, it, vi } from "vitest";
import { AntflyClient } from "../src/client.js";

const request = { query: "question", queries: [{ table: "docs" }] };
const encoder = new TextEncoder();

function responseFromBytes(bytes: Uint8Array, split = false) {
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      if (split) {
        for (const byte of bytes) controller.enqueue(new Uint8Array([byte]));
      } else {
        controller.enqueue(bytes);
      }
      controller.close();
    },
  });
  return new Response(body, { headers: { "Content-Type": "text/event-stream" } });
}

afterEach(() => vi.restoreAllMocks());

describe("retrieval stream completion", () => {
  it.each([
    "",
    'event: generation\ndata: "partial"\n\n',
    "event: done\ndata: {}\n",
    "event: done\n\n",
    'event: generation\ndata: "event: done"\n\n',
    "event: done\ndata: not-json\n\n",
    "event: done\ndata: null\n\n",
    "event: generation\ndata: not-json\n\nevent: done\ndata: {}\n\n",
    'event: error\ndata: {"error":"GenerationFailed"}\n\nevent: done\ndata: {}\n\n',
  ])("reports incomplete or invalid streams exactly once: %j", async (body) => {
    const response = responseFromBytes(encoder.encode(body), true);
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(response);
    const onError = vi.fn();
    const onDone = vi.fn();
    await new AntflyClient({ baseUrl: "http://localhost:8080" }).streamRetrievalAgent(request, {
      onError,
      onDone,
      onGeneration: vi.fn(),
    });
    await vi.waitFor(() => expect(onError).toHaveBeenCalledOnce());
    expect(onDone).not.toHaveBeenCalled();
    expect(response.body?.locked).toBe(false);
  });

  it.each([
    "\n",
    "\r\n",
    "\r",
  ])("handles complete frames across bytes with %j delimiters", async (newline) => {
    const body =
      ': heartbeat\n\nevent:generation\ndata:"hé🐜"\n\nevent:done\ndata:{\ndata:"generation":"hé🐜"}\n\n';
    const response = responseFromBytes(encoder.encode(body.replaceAll("\n", newline)), true);
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(response);
    const onGeneration = vi.fn();
    const onError = vi.fn();
    const onDone = vi.fn();
    await new AntflyClient({ baseUrl: "http://localhost:8080" }).streamRetrievalAgent(request, {
      onGeneration,
      onError,
      onDone,
    });
    await vi.waitFor(() => expect(onDone).toHaveBeenCalledWith({ generation: "hé🐜" }));
    expect(onGeneration).toHaveBeenCalledWith("hé🐜");
    expect(onError).not.toHaveBeenCalled();
    expect(response.body?.locked).toBe(false);
  });

  it.each([
    new Error("connection lost"),
    new DOMException("connection lost", "AbortError"),
  ])("reports reader failures through onError: %j", async (failure) => {
    const response = new Response(
      new ReadableStream({
        start(controller) {
          controller.error(failure);
        },
      }),
      { headers: { "Content-Type": "text/event-stream" } }
    );
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(response);
    const onError = vi.fn();
    const onDone = vi.fn();
    await new AntflyClient({ baseUrl: "http://localhost:8080" }).streamRetrievalAgent(request, {
      onError,
      onDone,
    });
    await vi.waitFor(() => expect(onError).toHaveBeenCalledExactlyOnceWith("connection lost"));
    expect(onDone).not.toHaveBeenCalled();
    expect(response.body?.locked).toBe(false);
  });

  it("reports malformed UTF-8 rather than silently replacing it", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
      responseFromBytes(new Uint8Array([0xc3, 0x28]))
    );
    const onError = vi.fn();
    await new AntflyClient({ baseUrl: "http://localhost:8080" }).streamRetrievalAgent(request, {
      onError,
    });
    await vi.waitFor(() =>
      expect(onError).toHaveBeenCalledExactlyOnceWith(
        "Retrieval agent stream contained invalid UTF-8"
      )
    );
  });

  it("releases an open stream at terminal completion", async () => {
    const cancel = vi.fn();
    const response = new Response(
      new ReadableStream({
        start(controller) {
          controller.enqueue(encoder.encode("event: done\ndata: {}\n\n"));
        },
        cancel,
      }),
      { headers: { "Content-Type": "text/event-stream" } }
    );
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(response);
    const onDone = vi.fn();
    await new AntflyClient({ baseUrl: "http://localhost:8080" }).streamRetrievalAgent(request, {
      onDone,
    });
    await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce());
    expect(onDone).toHaveBeenCalledOnce();
    expect(response.body?.locked).toBe(false);
  });

  it("keeps explicit cancellation distinct from a failed stream", async () => {
    let streamController: ReadableStreamDefaultController<Uint8Array>;
    const response = new Response(
      new ReadableStream<Uint8Array>({
        start(controller) {
          streamController = controller;
        },
      }),
      { headers: { "Content-Type": "text/event-stream" } }
    );
    vi.spyOn(globalThis, "fetch").mockImplementationOnce(async (_url, init) => {
      init?.signal?.addEventListener("abort", () =>
        streamController.error(new DOMException("Aborted", "AbortError"))
      );
      return response;
    });
    const onDone = vi.fn();
    const onError = vi.fn();
    const controller = await new AntflyClient({
      baseUrl: "http://localhost:8080",
    }).streamRetrievalAgent(request, { onDone, onError });
    controller.abort();
    await vi.waitFor(() => expect(response.body?.locked).toBe(false));
    expect(onDone).not.toHaveBeenCalled();
    expect(onError).not.toHaveBeenCalled();
  });
});

it("sends graph navigation through the retrieval endpoint and preserves the agent result", async () => {
  const result = {
    created_at: 0,
    status: "completed",
    hits: [{ _id: "end", _score: 1 }],
    generation: "Workflow complete",
    steps: [
      {
        kind: "tool_call",
        name: "graph_navigation",
        action: "followed neighbor",
        status: "success",
      },
    ],
  };
  const fetch = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(
      new Response(JSON.stringify(result), { headers: { "Content-Type": "application/json" } })
    );
  const client = new AntflyClient({ baseUrl: "http://localhost:8080/db/v1" });
  const response = await client.retrievalAgent({
    query: "Follow the workflow",
    stream: false,
    max_internal_iterations: 8,
    generator: { provider: "antfly", model: "test" },
    queries: [{ table: "runbooks" }],
    steps: {
      retrieval: {
        navigation: {
          query_index: 0,
          strategy: "graph",
          selection: "agentic",
          index: "workflow",
          start_key: "start",
        },
      },
    },
  });
  expect(response).toEqual(result);
  const [url, options] = fetch.mock.calls[0];
  expect(String(url)).toContain("/agents/retrieval");
  expect(JSON.parse(String(options?.body)).steps.retrieval.navigation).toEqual({
    query_index: 0,
    strategy: "graph",
    selection: "agentic",
    index: "workflow",
    start_key: "start",
  });
});

describe("retrieval request cancellation", () => {
  it("does not send a pre-cancelled non-streaming request", async () => {
    const fetch = vi.spyOn(globalThis, "fetch");
    const controller = new AbortController();
    controller.abort();
    await expect(
      new AntflyClient({ baseUrl: "http://localhost:8080" }).retrievalAgent(request, undefined, {
        signal: controller.signal,
      })
    ).rejects.toMatchObject({ name: "AbortError" });
    expect(fetch).not.toHaveBeenCalled();
  });

  it.each([
    false,
    true,
  ])("cancels pending HTTP before response headers (stream=%s)", async (stream) => {
    let transportSignal: AbortSignal | undefined;
    vi.spyOn(globalThis, "fetch").mockImplementation((_url, init) => {
      transportSignal = init?.signal ?? undefined;
      return new Promise((_resolve, reject) => {
        transportSignal?.addEventListener("abort", () => reject(transportSignal?.reason), {
          once: true,
        });
      });
    });
    const controller = new AbortController();
    const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
    const result = stream
      ? client.streamRetrievalAgent(request, {}, { signal: controller.signal })
      : client.retrievalAgent(request, undefined, { signal: controller.signal });
    const rejection = expect(result).rejects.toMatchObject({ name: "AbortError" });
    await vi.waitFor(() => expect(transportSignal).toBeDefined());
    controller.abort();
    await rejection;
    expect(transportSignal?.aborted).toBe(true);
  });

  it("stops dispatching buffered frames after caller cancellation", async () => {
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
      responseFromBytes(
        encoder.encode('event: generation\ndata: "first"\n\nevent: generation\ndata: "late"\n\n')
      )
    );
    const controller = new AbortController();
    const onGeneration = vi.fn((chunk: string) => {
      if (chunk === "first") controller.abort();
    });
    const onError = vi.fn();

    await new AntflyClient({ baseUrl: "http://localhost:8080" }).streamRetrievalAgent(
      request,
      { onGeneration, onError },
      { signal: controller.signal }
    );
    await vi.waitFor(() => expect(onGeneration).toHaveBeenCalledOnce());
    expect(onGeneration).toHaveBeenCalledWith("first");
    expect(onError).not.toHaveBeenCalled();
  });

  it("does not deliver a JSON fallback that finishes after caller cancellation", async () => {
    let finishPull: () => void = () => {};
    const pull = vi.fn((body: ReadableStreamDefaultController<Uint8Array>) => {
      body.enqueue(encoder.encode('{"generation":"late"}'));
      return new Promise<void>((resolve) => {
        finishPull = () => {
          body.close();
          resolve();
        };
      });
    });
    const response = new Response(new ReadableStream<Uint8Array>({ pull }), {
      headers: { "Content-Type": "application/json" },
    });
    vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(response);
    const controller = new AbortController();
    const onDone = vi.fn();
    const pending = new AntflyClient({
      baseUrl: "http://localhost:8080",
    }).streamRetrievalAgent(request, { onDone }, { signal: controller.signal });
    await vi.waitFor(() => expect(pull).toHaveBeenCalledOnce());

    controller.abort();
    finishPull();

    await expect(pending).rejects.toMatchObject({ name: "AbortError" });
    expect(onDone).not.toHaveBeenCalled();
  });
});

it("delivers context management diagnostics separately from generation", async () => {
  const event = {
    counting_method: "utf8_bytes_plus_framing",
    latency_ms: 10,
    summary_provider: "openai",
    summary_model: "summary",
    diagnostics: {
      contract_version: 1,
      batches: 1,
      summary_input_tokens: 900,
      summary_output_tokens: 70,
      original_input_tokens: 8000,
      effective_input_tokens: 2000,
    },
  };
  const body = `event: context_management\ndata: ${JSON.stringify(event)}\n\nevent: done\ndata: {}\n\n`;
  vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(
    responseFromBytes(encoder.encode(body), true)
  );
  const onContextManagement = vi.fn();
  const onDone = vi.fn();
  const onError = vi.fn();
  await new AntflyClient({ baseUrl: "http://localhost:8080" }).streamRetrievalAgent(request, {
    onContextManagement,
    onDone,
    onError,
  });
  await vi.waitFor(() => expect(onDone).toHaveBeenCalledOnce());
  expect(onContextManagement).toHaveBeenCalledWith(event);
  expect(onError).not.toHaveBeenCalled();
});
