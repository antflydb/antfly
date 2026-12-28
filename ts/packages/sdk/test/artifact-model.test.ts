// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

import { afterEach, describe, expect, it, vi } from "vitest";
import { AntflyClient } from "../src/client.js";
import { RequestAdmission } from "../src/request-admission.js";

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

  it("consumes fragmented model replies before the transport reuses its buffer", async () => {
    const payload = new TextEncoder().encode('{"job_id":23}');
    const scratch = new Uint8Array(4096);
    let offset = 0;
    const body = new ReadableStream<Uint8Array>(
      {
        pull(controller) {
          const next = payload[offset++];
          if (next === undefined) return controller.close();
          scratch[0] = next;
          controller.enqueue(scratch.subarray(0, 1));
        },
      },
      { highWaterMark: 0 }
    );
    vi.stubGlobal("fetch", async () => new Response(body, { status: 202 }));
    const client = new AntflyClient({ baseUrl: "https://antfly.test" });
    const queued = await client.api.PATCH(path, { params, body: change });
    expect(queued.data).toEqual({ job_id: 23 });
    expect(body.locked).toBe(false);
  });

  it("ignores empty chunks after an exact-limit model reply", async () => {
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("{}".padEnd(1 << 20)));
        controller.enqueue(new Uint8Array(0));
        controller.close();
      },
    });
    vi.stubGlobal("fetch", async () => new Response(body));
    const client = new AntflyClient({ baseUrl: "https://antfly.test" });
    await expect(client.tables.artifacts.replaceModel("t", "a", change)).resolves.toBeUndefined();
  });

  it("reports the response limit while a transport keeps another branch open", async () => {
    const cancel = vi.fn();
    const [reply, peer] = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array((1 << 20) + 1));
      },
      cancel,
    }).tee();
    vi.stubGlobal("fetch", async () => new Response(reply));
    const admission = new RequestAdmission({ maxConcurrent: 1 });
    const client = new AntflyClient({
      baseUrl: "https://antfly.test",
      requestAdmission: admission,
    });
    const result = client.tables.artifacts.replaceModel("t", "a", change).catch((err) => err);
    try {
      // Both branches must cancel before the underlying stream can retire.
      const nextTurn = new Promise<void>((resolve) => setImmediate(resolve));
      await expect(Promise.race([result, nextTurn])).resolves.toMatchObject({
        message: expect.stringContaining("exceeded"),
      });
      expect(admission.stats.active).toBe(1);
    } finally {
      await peer.cancel();
      await result;
    }
    expect(cancel).toHaveBeenCalledOnce();
    expect(admission.stats.active).toBe(0);
    expect(reply.locked).toBe(false);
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
