import type { QueryResult, SourceDiagnostic } from "@antfly/sdk";
import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import QueryResultsList from "./QueryResultsList";
import SourceStatusWarnings from "./SourceStatusWarnings";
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
  vi.useRealTimers();
});
describe("live source warnings", () => {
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
    expect(screen.getByRole("status").textContent).toContain("Search will be withdrawn at");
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
    render(<QueryResultsList tableName="docs" result={result} />);
    expect(screen.getByText("No results found")).toBeTruthy();
    expect((await screen.findByRole("status")).textContent).toContain(
      "Marketing Docs is unavailable for search"
    );
  });
  it("refreshes warnings and removes metadata for a source no longer visible", async () => {
    vi.useFakeTimers();
    sourceDiagnosticIDs.mockResolvedValueOnce([id]).mockResolvedValue([]);
    sourceDiagnostic.mockResolvedValue({
      ...healthy,
      status: {
        ...healthy.status,
        state: "searchable_not_updating",
        incident_cause: "reconnect_required",
        connection_owner: "Jane",
      },
    });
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
