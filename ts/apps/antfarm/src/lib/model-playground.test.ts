import type { Connection } from "@antfly/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApiRequestError } from "./api-request";
import { draftKey } from "./drafts";
import {
  boundDraft,
  busyWait,
  clearBoundDraft,
  clearDraft,
  keepBoundDraft,
  keepDraft,
  modelsTaking,
  noModelSentence,
  readDraft,
  runModel,
  startingModel,
  toolConnections,
  toolErrorMessage,
  toolFailureData,
} from "./model-playground";

const words = { check: "the query", failed: "The documents could not be reranked" };
const busy = (retry_after_ms?: number) =>
  new ApiRequestError("busy", 503, {
    error: "MODEL_RESOURCE_BUSY",
    retryable: true,
    ...(retry_after_ms === undefined ? {} : { retry_after_ms }),
  });

describe("busyWait", () => {
  it("waits as long as the server asks, within bounds", () => {
    expect(busyWait(busy())).toBe(250);
    expect(busyWait(busy(1200))).toBe(1200);
    expect(busyWait(busy(1))).toBe(50);
    expect(busyWait(busy(60_000))).toBe(5_000);
  });

  it("does not retry other failures", () => {
    expect(busyWait(new ApiRequestError("no", 503, { error: "OTHER", retryable: true }))).toBe(
      null
    );
    expect(
      busyWait(new ApiRequestError("no", 503, { error: "MODEL_RESOURCE_BUSY", retryable: false }))
    ).toBe(null);
    expect(busyWait(new ApiRequestError("no", 500, {}))).toBe(null);
    expect(busyWait(new Error("no"))).toBe(null);
  });
});

describe("runModel", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("asks a busy model once more and returns its answer", async () => {
    const answers = [
      new Response(
        JSON.stringify({ error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 }),
        {
          status: 503,
          headers: { "Content-Type": "application/json" },
        }
      ),
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      }),
    ];
    const fetcher = vi.fn(async () => answers.shift() as Response);
    vi.stubGlobal("fetch", fetcher);
    await expect(runModel({ apiUrl: "http://x/ai/v1" }, "/rerank", { q: 1 })).resolves.toEqual({
      ok: true,
    });
    expect(fetcher).toHaveBeenCalledTimes(2);
  });

  it("shows the second refusal of a model still busy", async () => {
    const fetcher = vi.fn(
      async () =>
        new Response(
          JSON.stringify({ error: "MODEL_RESOURCE_BUSY", retryable: true, retry_after_ms: 50 }),
          {
            status: 503,
            headers: { "Content-Type": "application/json" },
          }
        )
    );
    vi.stubGlobal("fetch", fetcher);
    await expect(runModel({ apiUrl: "http://x/ai/v1" }, "/rerank", {})).rejects.toMatchObject({
      status: 503,
    });
    expect(fetcher).toHaveBeenCalledTimes(2);
  });
});

describe("failures", () => {
  it("names the failure in the page's words and never in the server's", () => {
    expect(toolErrorMessage(words, new ApiRequestError("x", 400, "bad query"))).toBe(
      "The server did not accept this request. Check the query."
    );
    expect(toolErrorMessage(words, new ApiRequestError("x", 404, {}))).toMatch(/not found/);
    expect(toolErrorMessage(words, new ApiRequestError("x", 500, {}))).toBe(
      "The documents could not be reranked. Retry in a moment."
    );
    expect(
      toolErrorMessage(
        words,
        new ApiRequestError("x", 403, { error: { code: "PublicInferenceDisabled" } })
      )
    ).toMatch(/public inference is turned off/);
  });

  it("gives the server's message as data", () => {
    expect(toolFailureData(new ApiRequestError("x", 400, { error: "bad" }))).toEqual({
      label: "The server's message",
      value: JSON.stringify({ error: "bad" }, null, 2),
    });
    expect(toolFailureData(new ApiRequestError("x", 400, "plain"))?.value).toBe("plain");
    expect(toolFailureData(new ApiRequestError("x", 401, "signed out"))).toBe(null);
    expect(toolFailureData(new Error("x"))).toBe(null);
  });
});

describe("drafts", () => {
  beforeEach(() => localStorage.clear());

  it("keeps, reads and clears a playground page's draft", () => {
    expect(readDraft("rerank")).toBe(null);
    keepDraft("rerank", { query: "q" });
    expect(readDraft("rerank")).toEqual({ query: "q" });
    expect(readDraft("embed")).toBe(null);
    clearDraft("rerank");
    expect(readDraft("rerank")).toBe(null);
  });

  it("ignores a draft that is not a form", () => {
    localStorage.setItem(draftKey("playground.rerank.draft"), "[1]");
    expect(readDraft("rerank")).toBe(null);
    localStorage.setItem(draftKey("playground.rerank.draft"), "{");
    expect(readDraft("rerank")).toBe(null);
  });

  it("keeps a draft for each connection, so one does not replace another", () => {
    keepBoundDraft("rerank", "local-inference", { model: "mock-rerank", query: "mine" });
    keepBoundDraft("rerank", "other-inference", { model: "other-rerank", query: "theirs" });
    expect(boundDraft("rerank", "local-inference", "")).toEqual({
      model: "mock-rerank",
      query: "mine",
    });
    clearBoundDraft("rerank", "other-inference");
    expect(boundDraft("rerank", "other-inference", "")).toBe(null);
    expect(boundDraft("rerank", "local-inference", "")).not.toBe(null);
  });

  it("gives a draft back for the same connection and model", () => {
    keepBoundDraft("rerank", "local-inference", { model: "mock-rerank", query: "q" });
    expect(boundDraft("rerank", "local-inference", "mock-rerank")).toEqual({
      model: "mock-rerank",
      query: "q",
    });
    expect(boundDraft("rerank", "local-inference", "")).toEqual({
      model: "mock-rerank",
      query: "q",
    });
  });

  it("does not give a draft entered for another connection or another model", () => {
    keepBoundDraft("rerank", "local-inference", { model: "mock-rerank", query: "q" });
    expect(boundDraft("rerank", "other-inference", "")).toBe(null);
    expect(boundDraft("rerank", "other-inference", "mock-rerank")).toBe(null);
    expect(boundDraft("rerank", "local-inference", "other-rerank")).toBe(null);
    expect(boundDraft("embed", "local-inference", "")).toBe(null);
  });

  it("does not give a draft kept for no connection", () => {
    keepDraft("rerank", { model: "mock-rerank", query: "q" });
    expect(boundDraft("rerank", "local-inference", "mock-rerank")).toBe(null);
    expect(boundDraft("rerank", "", "")).toBe(null);
  });
});

describe("connections and models", () => {
  const connection = (id: string, provider: string, name = id) =>
    ({ id, name, inference: { provider } }) as unknown as Connection;

  it("offers Antfly inference connections, the server's own first", () => {
    const listed = toolConnections([
      connection("b", "antfly", "Beta"),
      connection("openai", "openai"),
      connection("local-inference", "antfly", "Zed"),
      connection("a", "antfly", "Alpha"),
    ]);
    expect(listed.map((item) => item.id)).toEqual(["local-inference", "a", "b"]);
  });

  it("offers models that take the playground page's input", () => {
    const models = [{ inputs: ["text"] }, { inputs: ["image"] }, {}];
    expect(modelsTaking(models, "text")).toEqual([{ inputs: ["text"] }, {}]);
    expect(modelsTaking(models, undefined)).toHaveLength(3);
  });

  it("starts with the named model, then the preferred one, then the first", () => {
    expect(startingModel("named", ["a", "b"], "b")).toBe("named");
    expect(startingModel("", ["a", "b"], "b")).toBe("b");
    expect(startingModel("", ["a"], "b")).toBe("a");
    expect(startingModel("", [])).toBe("");
  });

  it("says what works without a model", () => {
    expect(noModelSentence("reranking")).toBe(
      "The connection in use lists no reranking model. Download one, or enter the name of a model the connection can run."
    );
    expect(noModelSentence("chunking", "Fixed chunking still works.")).toBe(
      "The connection in use lists no chunking model. Fixed chunking still works."
    );
  });
});
