// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

import { afterEach, describe, expect, it, vi } from "vitest";
import { AntflyClient } from "../src/client.js";

const path = "/db/v1/tables/{tableName}/artifacts/{artifactName}/enrichment";
const params = { path: { tableName: "t", artifactName: "a" } };
const change = { provider: "openai", role: "reviewer", model: "next" } as const;
afterEach(() => vi.unstubAllGlobals());

describe("artifact model transport", () => {
  it("blocks redirects through both the typed endpoint and the helper", async () => {
    const fetch = vi.fn(async (_request: Request) => new Response("{}"));
    vi.stubGlobal("fetch", fetch);
    const client = new AntflyClient({ baseUrl: "https://antfly.test" });
    await client.api.PATCH(path, { params, body: change });
    await client.tables.artifacts.replaceModel("t", "a", change);
    expect(fetch.mock.calls.map(([request]) => request.redirect)).toEqual(["error", "error"]);
  });

  it("checks the success status before returning typed JSON", async () => {
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(new Response('{"job_id":23}', { status: 200 }))
      .mockResolvedValueOnce(new Response("{}", { status: 202 }))
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
      .mockResolvedValueOnce(new Response('{"job_id":23}', { status: 202 }))
      .mockResolvedValueOnce(new Response("{}", { status: 200 }));
    vi.stubGlobal("fetch", fetch);
    const client = new AntflyClient({ baseUrl: "https://antfly.test" });
    await expect(client.api.PATCH(path, { params, body: change })).rejects.toThrow();
    await expect(client.api.request("patch", path, { params, body: change })).rejects.toThrow();
    await expect(client.api.PATCH(path, { params, body: change })).rejects.toThrow();
    const queued = await client.api.PATCH(path, { params, body: change });
    expect(queued.data).toEqual({ job_id: 23 });
    const applied = await client.api.request("patch", path, { params, body: change });
    expect(applied.data).toEqual({});
    expect(fetch).toHaveBeenCalledTimes(5);
  });

  it("retains the refusal detail and retry delay without resending", async () => {
    const fetch = vi.fn(
      async () =>
        new Response('{"error":"busy"}', {
          status: 503,
          headers: { "Retry-After": "7" },
        })
    );
    vi.stubGlobal("fetch", fetch);
    const client = new AntflyClient({ baseUrl: "https://antfly.test" });
    await expect(client.tables.artifacts.replaceModel("t", "a", change)).rejects.toMatchObject({
      status: 503,
      body: { error: "busy" },
      retryAfterSeconds: 7,
    });
    expect(fetch).toHaveBeenCalledOnce();
  });

  it("bounds automatic decoding of streamed refusals and typed successes", async () => {
    let status = 503;
    const cancel = vi.fn();
    const fetch = vi.fn(async (_request: Request) => {
      const body = new ReadableStream<Uint8Array>(
        {
          start(controller) {
            controller.enqueue(new Uint8Array(1 << 20));
            controller.enqueue(new Uint8Array(1));
          },
          pull() {
            throw new Error("read beyond the limit");
          },
          cancel,
        },
        { highWaterMark: 0 }
      );
      return new Response(body, { status, headers: { "Retry-After": "12" } });
    });
    vi.stubGlobal("fetch", fetch);
    const client = new AntflyClient({ baseUrl: "https://antfly.test" });
    await expect(client.tables.artifacts.replaceModel("t", "a", change)).rejects.toMatchObject({
      status: 503,
      retryAfterSeconds: 12,
    });
    expect(cancel).toHaveBeenCalledOnce();
    expect(fetch).toHaveBeenCalledOnce();
    status = 200;
    await expect(client.api.PATCH(path, { params, body: change })).rejects.toThrow("exceeded");
    expect(cancel).toHaveBeenCalledTimes(2);
    expect(fetch).toHaveBeenCalledTimes(2);
  });
});
