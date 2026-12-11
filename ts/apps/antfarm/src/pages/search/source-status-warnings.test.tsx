import { AntflyClient, type QueryResult, type SourceDiagnostic } from "@antfly/sdk";
import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { SearchResultBody } from "./search-results";
import SourceStatusWarnings from "./source-status-warnings";
import nativeResponse from "./testdata/microsoft-page-fifteen.json";

const { sourceDiagnostic, sourceDiagnosticIDs } = vi.hoisted(() => ({
  sourceDiagnostic: vi.fn(),
  sourceDiagnosticIDs: vi.fn(),
}));
const client = { sourceDiagnostic, sourceDiagnosticIDs };
const { runtime } = vi.hoisted(() => ({ runtime: { sourceDiagnostics: true } }));
vi.mock("@/runtime-config", () => ({ getAntfarmRuntimeConfig: () => runtime }));
vi.mock("@/hooks/use-api-config", () => ({ useApi: () => client }));
const id = "11111111-1111-4111-8111-111111111111";
const healthy: SourceDiagnostic = {
  source_id: id,
  name: "Marketing Docs",
  provider: "microsoft_365",
  status: {
    state: "searchable",
    reason: "current_publication",
    observed_at: "2026-12-03T00:00:00Z",
    syncing: false,
  },
};
beforeEach(() => {
  runtime.sourceDiagnostics = true;
  sourceDiagnosticIDs.mockResolvedValue([id]);
});
afterEach(() => {
  cleanup();
  vi.resetAllMocks();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

function useRealDiagnosticClient() {
  const sdk = new AntflyClient({ baseUrl: "/db/v1" });
  sourceDiagnosticIDs.mockImplementation(sdk.sourceDiagnosticIDs.bind(sdk));
  sourceDiagnostic.mockImplementation(sdk.sourceDiagnostic.bind(sdk));
  vi.useFakeTimers();
}

function waitForAbort(signal: AbortSignal): Promise<never> {
  return new Promise((_resolve, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason), { once: true });
  });
}

describe("live source warnings", () => {
  it("bounds a hung point read, shows completed warnings, and retries with a fresh deadline", async () => {
    useRealDiagnosticClient();
    const ids = Array.from({ length: 5 }, (_, i) => `11111111-1111-4111-8111-00000000000${i}`);
    let pointReads = 0;
    vi.stubGlobal("fetch", (url: string, { signal }: { signal: AbortSignal }) => {
      if (url.endsWith("/source-status")) return Response.json({ source_ids: ids });
      const source_id = url.slice(-36);
      pointReads++;
      if (pointReads <= 4) return waitForAbort(signal);
      if (pointReads === 5)
        return Response.json({
          ...healthy,
          source_id,
          status: { ...healthy.status, state: "not_searchable", reason: "root_not_found" },
        });
      return Response.json({ ...healthy, source_id });
    });
    render(<SourceStatusWarnings table="docs" />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(pointReads).toBe(4);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    expect(pointReads).toBe(5);
    expect(screen.getByRole("status").textContent).toContain("could not be checked");
    expect(screen.getByRole("status").textContent).toContain("Marketing Docs is unavailable");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30000);
    });
    expect(sourceDiagnosticIDs).toHaveBeenCalledTimes(2);
    expect(pointReads).toBe(10);
    expect(screen.queryByRole("status")).toBeNull();
  });

  it("bounds hung discovery and resumes polling after an unavailable observation", async () => {
    useRealDiagnosticClient();
    vi.stubGlobal(
      "fetch",
      vi
        .fn()
        .mockImplementationOnce((_url, { signal }) => waitForAbort(signal))
        .mockImplementation(() => Response.json({ source_ids: [] }))
    );
    render(<SourceStatusWarnings table="docs" />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(5000);
    });
    expect(screen.getByRole("status").textContent).toContain("could not be checked");
    expect(sourceDiagnostic).not.toHaveBeenCalled();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30000);
    });
    expect(sourceDiagnosticIDs).toHaveBeenCalledTimes(2);
    expect(screen.queryByRole("status")).toBeNull();
  });

  it("uses the shared semantic warning alert", async () => {
    sourceDiagnostic.mockRejectedValue(new Error("unavailable"));
    render(<SourceStatusWarnings table="docs" />);
    const warning = await screen.findByRole("status");
    expect(warning.dataset.slot).toBe("alert");
    expect(warning.classList.contains("border-l-warning")).toBe(true);
  });

  it("discovers sources independently of hits and hides a healthy source", async () => {
    sourceDiagnostic.mockResolvedValue(healthy);
    render(<SourceStatusWarnings table="docs" />);
    await waitFor(() => expect(sourceDiagnostic).toHaveBeenCalledTimes(1));
    expect(screen.queryByRole("status")).toBeNull();
  });
  it("names the current source and owner and gives its withdrawal deadline", async () => {
    sourceDiagnostic.mockResolvedValue({
      ...healthy,
      status: {
        ...healthy.status,
        state: "searchable_not_updating",
        reason: "sync_needs_attention",
        incident_cause: "reconnect_required",
        connection_owner: "Jane",
        access_valid_until: "2026-12-04T12:30:00Z",
      },
    });
    render(<SourceStatusWarnings table="docs" />);
    expect((await screen.findByRole("status")).textContent).toContain(
      "Marketing Docs isn't updating. Jane needs to reconnect."
    );
    expect(screen.getByRole("status").textContent).toContain(
      "Search access requires renewed checks by"
    );
  });
  it.each([
    "consent_required",
    "policy_blocked",
  ])("names the owner for a %s incident", async (incident_cause) => {
    sourceDiagnostic.mockResolvedValue({
      ...healthy,
      status: { ...healthy.status, incident_cause, connection_owner: "Jane" },
    });
    render(<SourceStatusWarnings table="docs" />);
    const text = (await screen.findByRole("status")).textContent;
    expect(text).toContain("Jane");
    expect(text).toContain("administrator");
  });

  it("does not announce withdrawal when scheduled updates are merely paused", async () => {
    sourceDiagnostic.mockResolvedValue({
      ...healthy,
      status: {
        ...healthy.status,
        state: "searchable_not_updating",
        reason: "paused",
        access_valid_until: "2026-12-04T12:30:00Z",
      },
    });
    render(<SourceStatusWarnings table="docs" />);
    const text = (await screen.findByRole("status")).textContent;
    expect(text).toContain("paused");
    expect(text).not.toContain("renewed checks by");
  });
  it("distinguishes a failed read from a healthy source without showing provider prose", async () => {
    sourceDiagnostic.mockRejectedValue(new Error("secret provider content"));
    render(<SourceStatusWarnings table="docs" />);
    expect((await screen.findByRole("status")).textContent).toContain(
      "Current Microsoft source status could not be checked"
    );
    expect(screen.queryByText(/secret provider/)).toBeNull();
  });
  it("drops old metadata on scope changes and ignores a late old response", async () => {
    let finish: ((value: SourceDiagnostic) => void) | undefined;
    sourceDiagnostic
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            finish = resolve;
          })
      )
      .mockRejectedValue(new Error("denied"));
    const { rerender } = render(<SourceStatusWarnings table="first" />);
    await waitFor(() => expect(sourceDiagnostic).toHaveBeenCalledTimes(1));
    rerender(<SourceStatusWarnings table="second" />);
    await screen.findByText(/could not be checked/);
    await act(async () => {
      finish?.({
        ...healthy,
        status: {
          ...healthy.status,
          incident_cause: "reconnect_required",
          connection_owner: "Old private owner",
        },
      });
    });
    expect(screen.queryByText(/Old private owner/)).toBeNull();
  });
  it("warns about a withdrawn source even with no query-hit references", async () => {
    sourceDiagnostic.mockResolvedValue({
      ...healthy,
      status: { ...healthy.status, state: "not_searchable", reason: "root_not_found" },
    });
    render(<SourceStatusWarnings table="docs" />);
    expect((await screen.findByRole("status")).textContent).toContain("unavailable for search");
    expect(screen.getByRole("status").textContent).toContain("reselect");
    expect(sourceDiagnosticIDs).toHaveBeenCalledWith(
      "docs",
      expect.objectContaining({ signal: expect.any(AbortSignal) })
    );
  });
  it("reports failed discovery and never mistakes it for no affected sources", async () => {
    sourceDiagnosticIDs.mockRejectedValue(new Error("private discovery error"));
    render(<SourceStatusWarnings table="docs" />);
    expect((await screen.findByRole("status")).textContent).toContain("could not be checked");
    expect(sourceDiagnostic).not.toHaveBeenCalled();
    expect(screen.queryByText(/private discovery/)).toBeNull();
  });
  it("does not claim support or show Microsoft warnings on an unadvertised native endpoint", async () => {
    runtime.sourceDiagnostics = false;
    render(<SourceStatusWarnings table="docs" />);
    await act(async () => {});
    expect(sourceDiagnosticIDs).not.toHaveBeenCalled();
    expect(screen.queryByRole("status")).toBeNull();
  });
  it("keeps diagnostics in the actual zero-result renderer", async () => {
    sourceDiagnostic.mockResolvedValue({
      ...healthy,
      status: { ...healthy.status, state: "not_searchable", reason: "root_not_found" },
    });
    const result = {
      ...nativeResponse.responses[0],
      hits: { ...nativeResponse.responses[0].hits, hits: [] },
    } as unknown as QueryResult;
    render(
      <SearchResultBody
        table="docs"
        result={result}
        view="list"
        searchText=""
        fields={[]}
        order="returned"
        traceAsked={false}
      />
    );
    expect(screen.getByText("No documents match this search.")).toBeTruthy();
    expect((await screen.findByRole("status")).textContent).toContain(
      "Marketing Docs is unavailable for search"
    );
  });
  it("refreshes warnings and removes metadata for a source no longer visible", async () => {
    vi.useFakeTimers();
    sourceDiagnosticIDs.mockResolvedValueOnce([id]).mockResolvedValue(["other"]);
    sourceDiagnostic.mockResolvedValueOnce({
      ...healthy,
      status: {
        ...healthy.status,
        state: "searchable_not_updating",
        incident_cause: "reconnect_required",
        connection_owner: "Jane",
      },
    });
    sourceDiagnostic.mockImplementation((_table, _id, { signal }) => waitForAbort(signal));
    render(<SourceStatusWarnings table="docs" />);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(screen.getByRole("status").textContent).toContain("Jane needs to reconnect");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30000);
    });
    expect(sourceDiagnosticIDs).toHaveBeenCalledTimes(2);
    expect(screen.queryByRole("status")).toBeNull();
  });
});
