import { afterEach, describe, expect, it, vi } from "vitest";
import { AntflyClient } from "../src/client";

const id = "11111111-1111-4111-8111-111111111111";
const diagnostic = {
  source_id: id,
  name: "Marketing Docs",
  provider: "microsoft_365",
  status: {
    state: "searchable_not_updating",
    reason: "sync_needs_attention",
    connection_owner: "Jane",
    observed_at: "2026-12-03T00:00:00Z",
    syncing: false,
  },
};
afterEach(() => vi.unstubAllGlobals());
describe("source diagnostics", () => {
  it("uses the data-plane root and configured authentication with bounded, redirect-safe GET", async () => {
    const fetcher = vi.fn().mockResolvedValue(new Response(JSON.stringify(diagnostic)));
    vi.stubGlobal("fetch", fetcher);
    const controller = new AbortController();
    const client = new AntflyClient({
      baseUrl: "https://cloud.test/cloud/v1/instance/db/v1",
      auth: { username: "alice", password: "secret" },
    });
    expect(await client.sourceDiagnostic("team/docs", id, { signal: controller.signal })).toEqual(
      diagnostic
    );
    expect(fetcher).toHaveBeenCalledWith(
      `https://cloud.test/cloud/v1/instance/db/v1/tables/team%2Fdocs/source-status/${id}`,
      expect.objectContaining({
        method: "GET",
        credentials: "same-origin",
        redirect: "error",
        signal: controller.signal,
        headers: expect.objectContaining({ Authorization: expect.stringMatching(/^Basic /) }),
      })
    );
  });
  it.each([
    {},
    { ...diagnostic, source_id: "another" },
    { ...diagnostic, provider: "google_workspace" },
    { ...diagnostic, status: { ...diagnostic.status, observed_at: "not-a-time" } },
    { ...diagnostic, status: { ...diagnostic.status, connection_owner: { secret: true } } },
  ])("rejects invalid or mismatched diagnostic responses", async (body) => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(new Response(JSON.stringify(body))));
    await expect(
      new AntflyClient({ baseUrl: "/db/v1" }).sourceDiagnostic("docs", id)
    ).rejects.toThrow("invalid");
  });
  it("does not reinterpret denial or an oversized response as healthy", async () => {
    const fetcher = vi
      .fn()
      .mockResolvedValueOnce(new Response("denied", { status: 404 }))
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ ...diagnostic, name: "x".repeat(20000) }))
      );
    vi.stubGlobal("fetch", fetcher);
    const client = new AntflyClient({ baseUrl: "/db/v1" });
    await expect(client.sourceDiagnostic("docs", id)).rejects.toThrow("404");
    await expect(client.sourceDiagnostic("docs", id)).rejects.toThrow("exceeded");
  });
});
