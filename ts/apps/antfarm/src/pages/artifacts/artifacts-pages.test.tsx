import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { expectHeld, renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { ArtifactPage } from "./ArtifactPage";
import { ArtifactsPage } from "./ArtifactsPage";
import { ReprocessTablePage } from "./ReprocessTablePage";

const auth = vi.hoisted(() => ({ write: true, admin: true }));
vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({
    hasPermission: (_resource: string, _resourceType: string, type: string) =>
      type === "read" || (type === "admin" ? auth.admin : auth.write),
    credentials: null,
  }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));
const toast = vi.hoisted(() => ({ success: vi.fn(), error: vi.fn() }));
vi.mock("@antfly/design-system", async (original) => ({
  ...(await original<typeof import("@antfly/design-system")>()),
  toast,
}));

beforeAll(() => {
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  Element.prototype.releasePointerCapture ??= () => {};
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

beforeEach(() => {
  auth.write = true;
  auth.admin = true;
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
  toast.success.mockClear();
  toast.error.mockClear();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = {
  "/tables/:tableName/artifacts": <ArtifactsPage />,
  "/tables/:tableName/documents/:documentKey/artifacts/:artifactName": <ArtifactPage />,
  "/tables/:tableName/reprocess/new": <ReprocessTablePage />,
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

const UNITS = {
  document_id: "doc:a",
  artifact_name: "document_units_v1",
  content_type: "application/pdf",
  route_type: "pdf_text",
  child_range_count: 3,
  merge_status: "complete",
  generation: 2,
  unit_count: 1200,
  chunk_count: 48,
};
const CHUNKS = {
  document_id: "doc:a",
  artifact_name: "document_chunks_v1",
  content_type: "text/plain",
  route_type: "text",
  child_range_count: 0,
  merge_status: "pending",
  last_error_code: "ocr_failed",
  last_error_message: "Page 3 could not be read.",
  generation: 1,
};

function job(overrides: Record<string, unknown> = {}) {
  return {
    job_id: 7,
    artifact_name: "document_units_v1",
    phase: "running",
    reprocess_status: "in_progress",
    scanned: 100,
    reprocessed: 90,
    skipped: 10,
    failed: 0,
    pending_shards: 2,
    failures: [],
    ...overrides,
  };
}

/** A server with one document's artifacts and one reprocess job. */
function artifactsServer() {
  const server = fakeTablesServer({ docs: {} });
  const state = { job: job() as Record<string, unknown> | null, listStatus: 200 };
  server.override(({ method, path }) => {
    const url = new URL(path, "http://antfly.test");
    const artifacts = url.pathname.match(
      /^\/db\/v1\/tables\/docs\/documents\/([^/]+)\/artifacts(?:\/([^/]+))?(\/reprocess)?$/
    );
    if (artifacts) {
      const key = decodeURIComponent(artifacts[1] ?? "");
      const found = key === "doc:a" ? [UNITS, CHUNKS] : [];
      if (!artifacts[2]) {
        if (state.listStatus !== 200) {
          return { status: state.listStatus, body: { error: "invalid artifact detail" } };
        }
        return { status: 200, body: { document_id: key, artifacts: found } };
      }
      const one = found.find(
        (entry) => entry.artifact_name === decodeURIComponent(artifacts[2] ?? "")
      );
      if (!one) return { status: 404, body: { error: "not found" } };
      if (artifacts[3]) return { status: 202, body: { reprocess: "triggered" } };
      return {
        status: 200,
        body: {
          ...one,
          ...(url.searchParams.get("detail") === "raw" ? { manifest_json: "{}" } : {}),
        },
      };
    }
    const reprocess = url.pathname.match(
      /^\/db\/v1\/tables\/docs\/artifacts\/([^/]+)\/(reprocess|reprocess-jobs)(?:\/([^/]+))?(?:\/(advance|cancel))?$/
    );
    if (!reprocess) return undefined;
    if (reprocess[1] !== "document_units_v1") return { status: 404, body: { error: "not found" } };
    if (reprocess[2] === "reprocess") {
      return {
        status: 202,
        body: {
          artifact_name: "document_units_v1",
          reprocess_status: "in_progress",
          scanned: 50,
          reprocessed: 48,
          skipped: 1,
          failed: 1,
          pending_shards: 1,
          next_key: "doc:m",
          failures: [{ key: "doc:c", error_code: "timeout" }],
        },
      };
    }
    if (!reprocess[3]) {
      if (method !== "POST") return undefined;
      state.job = job();
      return { status: 202, body: state.job };
    }
    if (!state.job || reprocess[3] !== "7") return { status: 404, body: { error: "not found" } };
    if (reprocess[4] === "advance")
      state.job = job({ phase: "succeeded", scanned: 200, pending_shards: 0 });
    if (reprocess[4] === "cancel") state.job = job({ phase: "cancelled" });
    return { status: 200, body: state.job };
  });
  return { server, state };
}

describe("Artifacts", () => {
  it("says what running shows, then lists the artifacts of the document as links", async () => {
    artifactsServer();
    renderConsole(ROUTES, "/tables/docs/artifacts");
    const run = await screen.findByRole("button", { name: "Look up artifacts" });
    expect(run).toHaveProperty("disabled", true);
    expect(
      screen.getByText("Enter a document key to see the artifacts built from that document.")
    ).toBeTruthy();
    expect(screen.getByRole("link", { name: "Reprocess table" }).getAttribute("href")).toBe(
      "/tables/docs/reprocess/new"
    );

    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "doc:a" } });
    fireEvent.click(run);

    const units = await screen.findByRole("link", { name: "document_units_v1" });
    // The key is kept in the address, so the look-up can be linked to.
    expect(address()).toBe("/tables/docs/artifacts?key=doc%3Aa");
    expect(units.getAttribute("href")).toBe(
      "/tables/docs/documents/doc%3Aa/artifacts/document_units_v1"
    );
    expect(within(units.closest("tr") as HTMLElement).getByText("Ready")).toBeTruthy();
    const chunks = screen.getByRole("link", { name: "document_chunks_v1" }).closest("tr");
    expect(within(chunks as HTMLElement).getByText("Failed")).toBeTruthy();
    // Each row counts what the artifact holds, and its generation.
    const table = screen.getByRole("table", { name: "Artifacts" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent)
    ).toEqual(["Name", "Status", "Units", "Chunks", "Generation"]);
    const row = within(units.closest("tr") as HTMLElement);
    expect(row.getByText("1,200")).toBeTruthy();
    expect(row.getByText("48")).toBeTruthy();
    expect(row.getByText("2")).toBeTruthy();
    const facts = document.querySelector('[data-slot="workbench-facts"]') as HTMLElement;
    expect(facts.textContent).toContain("Artifacts2");
    expect(facts.textContent).toContain("Documentdoc:a");
    expect(screen.getByRole("button", { name: "Copy artifacts" })).toBeTruthy();
  });

  it("reads the request before it is run, and the answer in Raw after", async () => {
    const { server } = artifactsServer();
    renderConsole(ROUTES, "/tables/docs/artifacts");
    await screen.findByRole("button", { name: "Look up artifacts" });
    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "doc:a" } });
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    expect(address()).toBe("/tables/docs/artifacts?view=raw");
    expect(screen.getByRole("group", { name: "Request" }).textContent).toBe(
      "GET /db/v1/tables/docs/documents/doc%3Aa/artifacts?detail=summary"
    );
    expect(screen.queryByRole("group", { name: "Response" })).toBeNull();
    expect(server.sent("GET", "/db/v1/tables/docs/documents/doc%3Aa/artifacts")).toHaveLength(0);

    fireEvent.click(screen.getByRole("button", { name: "Look up artifacts" }));
    await waitFor(() =>
      expect(screen.getByRole("group", { name: "Response" }).textContent).toContain(
        '"document_chunks_v1"'
      )
    );
    expect(address()).toBe("/tables/docs/artifacts?view=raw&key=doc%3Aa");
    fireEvent.click(screen.getByRole("radio", { name: "Table" }));
    expect(address()).toBe("/tables/docs/artifacts?key=doc%3Aa");
    expect(await screen.findByRole("link", { name: "document_units_v1" })).toBeTruthy();
  });

  it("fills the key in from the address and looks it up only when run, and with Ctrl+Enter", async () => {
    const { server } = artifactsServer();
    renderConsole(ROUTES, "/tables/docs/artifacts?key=doc%3Aa");
    const run = await screen.findByRole("button", { name: "Look up artifacts" });
    expect((screen.getByLabelText("Document key") as HTMLInputElement).value).toBe("doc:a");
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(server.sent("GET", "/db/v1/tables/docs/documents/doc%3Aa/artifacts")).toHaveLength(0);
    fireEvent.click(run);
    await screen.findByRole("link", { name: "document_units_v1" });

    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "doc:none" } });
    fireEvent.keyDown(screen.getByLabelText("Document key"), { key: "Enter", ctrlKey: true });
    expect(await screen.findByText(/No artifacts were found for doc:none\./)).toBeTruthy();
    expect(server.sent("GET", "/db/v1/tables/docs/documents/doc%3Anone/artifacts")).toHaveLength(1);
  });

  it("aborts the request on the network when the look-up is canceled", async () => {
    artifactsServer();
    // The look-up is held until its request is aborted.
    const answered = globalThis.fetch;
    let aborted: AbortSignal | undefined;
    vi.stubGlobal("fetch", (input: Request | string | URL, init?: RequestInit) => {
      const request = typeof input === "object" && "signal" in input ? input : null;
      if (!request || !new URL(request.url).pathname.endsWith("/documents/doc%3Aa/artifacts")) {
        return answered(input, init);
      }
      return new Promise<Response>((_resolve, reject) => {
        request.signal.addEventListener("abort", () => {
          aborted = request.signal;
          reject(request.signal.reason);
        });
      });
    });
    renderConsole(ROUTES, "/tables/docs/artifacts?key=doc%3Aa");
    fireEvent.click(await screen.findByRole("button", { name: "Look up artifacts" }));
    fireEvent.click(await screen.findByRole("button", { name: "Cancel request" }));
    await waitFor(() => expect(aborted?.aborted).toBe(true));
    // The request stays as it was filled in, and can be run again.
    expect(await screen.findByRole("button", { name: "Look up artifacts" })).toBeTruthy();
    expect((screen.getByLabelText("Document key") as HTMLInputElement).value).toBe("doc:a");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("shows a failed look-up with a retry", async () => {
    const { state } = artifactsServer();
    state.listStatus = 500;
    renderConsole(ROUTES, "/tables/docs/artifacts?key=doc%3Aa");
    fireEvent.click(await screen.findByRole("button", { name: "Look up artifacts" }));
    expect(await screen.findByText("Unable to look up artifacts")).toBeTruthy();
    // A server failure says nothing the person can act on, so nothing of it is shown.
    expect(screen.queryByRole("group", { name: "Server response" })).toBeNull();
    state.listStatus = 200;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("link", { name: "document_units_v1" })).toBeTruthy();
  });

  it("shows what the server said when it refused the look-up", async () => {
    const { state } = artifactsServer();
    state.listStatus = 400;
    renderConsole(ROUTES, "/tables/docs/artifacts?key=doc%3Aa");
    fireEvent.click(await screen.findByRole("button", { name: "Look up artifacts" }));
    expect(await screen.findByText("Unable to look up artifacts")).toBeTruthy();
    expect(screen.getByRole("group", { name: "Server response" }).textContent).toContain(
      "invalid artifact detail"
    );
    expect(
      screen.getByText("The server did not accept this look-up. Check the document key.")
    ).toBeTruthy();
  });
});

describe("Artifact", () => {
  const AT = "/tables/docs/documents/doc%3Aa/artifacts/document_chunks_v1";

  it("shows the artifact's status, facts, error log and manifest", async () => {
    const { server } = artifactsServer();
    renderConsole(ROUTES, AT);
    expect(
      await screen.findByRole("heading", { level: 1, name: "document_chunks_v1" })
    ).toBeTruthy();
    expect(screen.getByText("Failed")).toBeTruthy();
    expect(screen.getByText("doc:a")).toBeTruthy();
    expect(screen.getByText("text/plain")).toBeTruthy();
    expect(screen.getByText("Pending")).toBeTruthy();
    expect(screen.getAllByText(/Page 3 could not be read\./).length).toBeGreaterThan(0);
    // A person with the Admin permission on the table is given the manifest as the server keeps it.
    expect(
      server.requests.some((request) => request.path.endsWith("document_chunks_v1?detail=raw"))
    ).toBe(true);
  });

  it("asks for the summary for a person without the Admin permission", async () => {
    auth.admin = false;
    const { server } = artifactsServer();
    renderConsole(ROUTES, AT);
    await screen.findByRole("heading", { level: 1, name: "document_chunks_v1" });
    expect(
      server.requests.some((request) => request.path.endsWith("document_chunks_v1?detail=summary"))
    ).toBe(true);
  });

  it("reprocesses the artifact after a confirmation that states it is rebuilt", async () => {
    const { server } = artifactsServer();
    renderConsole(ROUTES, AT);
    fireEvent.click(await screen.findByRole("button", { name: "Reprocess artifact" }));
    const dialog = await screen.findByRole("alertdialog");
    expect(within(dialog).getByText(/The artifact is rebuilt from the document\./)).toBeTruthy();
    fireEvent.click(within(dialog).getByRole("button", { name: "Reprocess artifact" }));
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Reprocessing started"));
    expect(
      server.sent(
        "POST",
        "/db/v1/tables/docs/documents/doc%3Aa/artifacts/document_chunks_v1/reprocess"
      )
    ).toHaveLength(1);
  });

  it("shows the action disabled, with who can use it, to a person who may not write to the table", async () => {
    auth.write = false;
    artifactsServer();
    renderConsole(ROUTES, AT);
    expect(await screen.findByRole("button", { name: "Reprocess artifact" })).toHaveProperty(
      "disabled",
      true
    );
    expect(
      screen.getByText(
        "Only a person with the Write permission on this table can reprocess its artifacts."
      )
    ).toBeTruthy();
  });

  it("says Artifact not found for a document without it", async () => {
    artifactsServer();
    renderConsole(ROUTES, "/tables/docs/documents/doc%3Aa/artifacts/missing");
    expect(await screen.findByRole("heading", { name: "Artifact not found" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Back to artifacts" }).getAttribute("href")).toBe(
      "/tables/docs/artifacts?key=doc%3Aa"
    );
  });
});

describe("Reprocess table", () => {
  it("starts a job, keeps its ID in the address, and advances it", async () => {
    const { server } = artifactsServer();
    renderConsole(ROUTES, "/tables/docs/reprocess/new");
    const start = await screen.findByRole("button", { name: "Start reprocessing" });
    expect(screen.getByRole("link", { name: "Back to artifacts" }).getAttribute("href")).toBe(
      "/tables/docs/artifacts"
    );
    fireEvent.change(screen.getByLabelText("From key"), { target: { value: "doc:a" } });
    fireEvent.click(start);

    expect(await screen.findByText("Running")).toBeTruthy();
    expect(address()).toBe("/tables/docs/reprocess/new?artifact=document_units_v1&job=7");
    expect(
      screen.getByText(
        "Job 7 for document_units_v1. Scanned 100, reprocessed 90, skipped 10, failed 0. Pending shards: 2."
      )
    ).toBeTruthy();
    const sent = server.sent(
      "POST",
      "/db/v1/tables/docs/artifacts/document_units_v1/reprocess-jobs"
    );
    expect(sent[0]?.body).toEqual({ from_key: "doc:a", limit: 100, advance: true });

    fireEvent.click(screen.getByRole("button", { name: "Advance job" }));
    expect(await screen.findByText("Complete")).toBeTruthy();
    // A job that is done offers nothing more.
    expect(screen.queryByRole("button", { name: "Advance job" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Cancel job" })).toBeNull();
  });

  it("resumes the job the address names, and cancels it after a confirmation", async () => {
    artifactsServer();
    renderConsole(ROUTES, "/tables/docs/reprocess/new?artifact=document_units_v1&job=7");
    expect(await screen.findByText("Running")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Cancel job" }));
    const dialog = await screen.findByRole("alertdialog");
    expect(within(dialog).getByText(/The job stops\./)).toBeTruthy();
    fireEvent.click(within(dialog).getByRole("button", { name: "Cancel job" }));
    expect(await screen.findByText("Canceled")).toBeTruthy();
  });

  it("says so when the job in the address no longer exists", async () => {
    artifactsServer();
    renderConsole(ROUTES, "/tables/docs/reprocess/new?artifact=document_units_v1&job=99");
    expect(await screen.findByText(/This job no longer exists\./)).toBeTruthy();
  });

  it("runs one bounded pass, and says which key to continue from", async () => {
    artifactsServer();
    renderConsole(ROUTES, "/tables/docs/reprocess/new");
    await screen.findByRole("button", { name: "Start reprocessing" });
    fireEvent.click(screen.getByRole("radio", { name: "One bounded pass" }));
    fireEvent.click(screen.getByRole("button", { name: "Start reprocessing" }));
    expect(await screen.findByText("Partial")).toBeTruthy();
    expect(screen.getByText(/Run another from the key doc:m to continue\./)).toBeTruthy();
    expect(screen.getByText(/"error_code": "timeout"/)).toBeTruthy();
    expect(address()).toBe("/tables/docs/reprocess/new");
  });

  it("says when the table builds no artifact with the name, and checks the pass limit", async () => {
    artifactsServer();
    renderConsole(ROUTES, "/tables/docs/reprocess/new");
    const start = await screen.findByRole("button", { name: "Start reprocessing" });
    fireEvent.change(screen.getByLabelText("Pass limit"), { target: { value: "0" } });
    expectHeld(start);
    fireEvent.change(screen.getByLabelText("Pass limit"), { target: { value: "10" } });
    fireEvent.change(screen.getByLabelText("Artifact name"), { target: { value: "nothing" } });
    fireEvent.click(start);
    expect(
      await screen.findByText(
        "This table builds no artifact with this name. Check the artifact name."
      )
    ).toBeTruthy();
  });
});
