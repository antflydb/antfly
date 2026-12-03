import type { QueryHit, SourceDiagnostic } from "@antfly/sdk";
import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import SourceStatusWarnings from "./SourceStatusWarnings";

const { sourceDiagnostic } = vi.hoisted(() => ({ sourceDiagnostic: vi.fn() }));
const client = { sourceDiagnostic };
vi.mock("@/hooks/use-api-config", () => ({ useApi: () => client }));
const id = "11111111-1111-4111-8111-111111111111";
const hit = {
  _id: "doc",
  _score: 1,
  _source: { metadata: { provider: "microsoft_365", source_id: id } },
} as QueryHit;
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
afterEach(() => {
  cleanup();
  vi.resetAllMocks();
  vi.useRealTimers();
});
describe("live source warnings", () => {
  it("fetches once for duplicate hits and hides a healthy source", async () => {
    sourceDiagnostic.mockResolvedValue(healthy);
    render(<SourceStatusWarnings table="docs" hits={[hit, hit]} />);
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
    render(<SourceStatusWarnings table="docs" hits={[hit]} />);
    expect((await screen.findByRole("status")).textContent).toContain(
      "Marketing Docs isn't updating. Jane needs to reconnect."
    );
    expect(screen.getByRole("status").textContent).toContain("Search will be withdrawn at");
  });
  it("distinguishes a failed read from a healthy source without showing provider prose", async () => {
    sourceDiagnostic.mockRejectedValue(new Error("secret provider content"));
    render(<SourceStatusWarnings table="docs" hits={[hit]} />);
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
    const { rerender } = render(<SourceStatusWarnings table="first" hits={[hit]} />);
    rerender(<SourceStatusWarnings table="second" hits={[hit]} />);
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
});
