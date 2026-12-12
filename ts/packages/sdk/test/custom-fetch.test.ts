/**
 * The `fetch` option: one function sends every request of a client.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { AntflyClient } from "../src/client.js";
import { RequestAdmission } from "../src/request-admission.js";

const baseUrl = "http://localhost:8080";

function json(body: unknown): Response {
  return new Response(JSON.stringify(body), { headers: { "Content-Type": "application/json" } });
}

function eventStream(): Response {
  return new Response('event: done\ndata: {"complete":true}\n\n', {
    headers: { "Content-Type": "text/event-stream" },
  });
}

function addressOf(input: RequestInfo | URL): string {
  return input instanceof Request ? input.url : String(input);
}

/** A fetch that answers the table list and the retrieval stream, and records what it was sent. */
function recordingFetch() {
  const calls: { url: string; credentials?: RequestCredentials }[] = [];
  const send = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = addressOf(input);
    calls.push({
      url,
      credentials: init?.credentials ?? (input instanceof Request ? input.credentials : undefined),
    });
    return url.endsWith("/agents/retrieval") ? eventStream() : json([]);
  });
  return { send: send as unknown as typeof globalThis.fetch, calls };
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("AntflyClient fetch option", () => {
  it.each([
    ["without request admission", undefined],
    ["with request admission", {}],
  ])("sends typed, bounded and streamed requests through it %s", async (_name, requestAdmission) => {
    const global = vi.fn(async () => json([]));
    vi.stubGlobal("fetch", global);
    const { send, calls } = recordingFetch();
    const client = new AntflyClient({ baseUrl, fetch: send, requestAdmission });

    await client.tables.list();
    await client.query({ table: "docs", full_text_search: { query: "a" } });
    const onDone = vi.fn();
    await client.streamRetrievalAgent(
      { query: "q", queries: [{ table: "docs" }], stream: true } as never,
      { onDone }
    );

    expect(global).not.toHaveBeenCalled();
    expect(calls.map((call) => new URL(call.url).pathname)).toEqual([
      "/db/v1/tables",
      "/db/v1/query",
      "/db/v1/agents/retrieval",
    ]);
    client.close();
  });

  it("lets the function set the credentials mode of every request", async () => {
    const sent: (RequestCredentials | undefined)[] = [];
    const client = new AntflyClient({
      baseUrl,
      fetch: (async (input: RequestInfo | URL, init?: RequestInit) => {
        const request = new Request(input, { ...init, credentials: "omit" });
        sent.push(request.credentials);
        return addressOf(input).endsWith("/agents/retrieval") ? eventStream() : json([]);
      }) as typeof globalThis.fetch,
    });

    await client.tables.list();
    await client.streamRetrievalAgent(
      { query: "q", queries: [{ table: "docs" }], stream: true } as never,
      {}
    );

    expect(sent).toEqual(["omit", "omit"]);
  });

  it("keeps the function with its client when clients share admission", async () => {
    const admission = new RequestAdmission();
    const first = recordingFetch();
    const second = recordingFetch();
    const one = new AntflyClient({ baseUrl, fetch: first.send, requestAdmission: admission });
    const two = new AntflyClient({ baseUrl, fetch: second.send, requestAdmission: admission });

    await one.tables.list();
    await two.tables.list();
    await two.query({ table: "docs", full_text_search: { query: "a" } });

    expect(first.calls).toHaveLength(1);
    expect(second.calls).toHaveLength(2);
    admission.close();
  });

  it("uses the global fetch when no function is given", async () => {
    const global = vi.fn(async () => json([]));
    vi.stubGlobal("fetch", global);

    await new AntflyClient({ baseUrl }).tables.list();

    expect(global).toHaveBeenCalledTimes(1);
  });
});
