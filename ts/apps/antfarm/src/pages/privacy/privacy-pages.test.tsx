import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { PrivacyFindingsPage } from "./PrivacyFindingsPage";
import { PrivacyPage } from "./PrivacyPage";
import { PrivacySettingsPage } from "./PrivacySettingsPage";

const auth = vi.hoisted(() => ({ admin: true }));
vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({
    hasPermission: (_resource: string, _resourceType: string, type: string) =>
      type !== "admin" || auth.admin,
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
  "/tables/:tableName/privacy": <PrivacyPage />,
  "/tables/:tableName/privacy/findings": <PrivacyFindingsPage />,
  "/tables/:tableName/privacy/settings": <PrivacySettingsPage />,
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

const POLICY = {
  mode: "monitor",
  fields: ["body"],
  category_groups: ["contact_details"],
  categories: [],
  sensitivity: "balanced",
  replacement: "category",
  producer: null,
};

function finding(at: number, category = "email") {
  return {
    document: `doc-${at}`,
    field: "body",
    category,
    start: at,
    end: at + 5,
    confidence: 0.91,
    policy_version: "v1",
  };
}

/** A server that keeps one table's privacy, and answers as the API does. */
function privacyServer(initial: { configured?: boolean; findings?: number } = {}) {
  const server = fakeTablesServer({ docs: {} });
  const state = {
    configured: initial.configured ?? true,
    policy: { ...POLICY } as Record<string, unknown>,
    version: 1,
    scan: { scan_id: "scan-1", policy_version: "v1", phase: "succeeded", scanned: 40 } as Record<
      string,
      unknown
    >,
    findings: Array.from({ length: initial.findings ?? 3 }, (_, at) => finding(at)),
    previewStatus: 200,
    saved: [] as Array<{ policy: unknown }>,
    previews: [] as unknown[],
    scans: 0,
  };
  const etag = () => `"privacy-${state.version}"`;
  const status = () =>
    state.configured
      ? {
          configured: true,
          policy: state.policy,
          policy_version: `version-${state.version}`,
          scan_id: state.scan.scan_id,
          etag: etag(),
          coverage: {
            available: true,
            total: 40,
            current: 38,
            pending: 2,
            failed: 0,
            with_findings: state.findings.length,
            categories: { email: state.findings.length },
          },
        }
      : { configured: false };

  server.override(({ method, path, body }) => {
    const url = new URL(path, "http://antfly.test");
    const match = url.pathname.match(/^\/db\/v1\/tables\/docs\/privacy(\/.*)?$/);
    if (!match) return undefined;
    const rest = match[1] ?? "";
    if (rest === "" && method === "GET") return { status: 200, body: status() };
    if (rest === "" && method === "PUT") {
      state.saved.push({ policy: body });
      state.policy = body as Record<string, unknown>;
      state.configured = true;
      state.version += 1;
      return { status: 202, body: status() };
    }
    if (rest === "/preview") {
      state.previews.push(body);
      if (state.previewStatus !== 200) {
        return { status: state.previewStatus, body: { code: "ModelNotFound", message: "no" } };
      }
      return {
        status: 200,
        body: {
          policy_version: "preview",
          sampled: 1,
          complete_table_scan: false,
          documents: [
            {
              document: "doc-1",
              fields: [
                {
                  field: "body",
                  original: "Write to ada@example.com today.",
                  text: "Write to [EMAIL] today.",
                  findings: [{ ...finding(9), start: 9, end: 24 }],
                },
              ],
            },
          ],
        },
      };
    }
    if (rest === "/scans" && method === "POST") {
      state.scans += 1;
      state.scan = { scan_id: "scan-2", policy_version: "v1", phase: "running", scanned: 0 };
      return { status: 202, body: state.scan };
    }
    if (rest.startsWith("/scans/")) return { status: 200, body: state.scan };
    if (rest === "/findings") {
      if (!state.configured) {
        return { status: 404, body: { code: "privacy_not_configured", message: "none" } };
      }
      const asked = (body ?? {}) as { cursor?: string; limit?: number; category?: string };
      const matching = state.findings.filter(
        (entry) => !asked.category || entry.category === asked.category
      );
      const from = asked.cursor ? Number(asked.cursor) : 0;
      const limit = asked.limit ?? 100;
      const next = from + limit < matching.length ? String(from + limit) : null;
      return {
        status: 200,
        body: {
          policy_version: "v1",
          findings: matching.slice(from, from + limit),
          next_cursor: next,
          examined_documents: 40,
          pending_documents: 2,
        },
      };
    }
    return undefined;
  });
  return { server, state };
}

describe("Privacy", () => {
  it("shows the policy, how much is inspected, the last scan and the first findings", async () => {
    privacyServer({ findings: 12 });
    renderConsole(ROUTES, "/tables/docs/privacy");
    expect(await screen.findByRole("heading", { level: 1, name: "Privacy" })).toBeTruthy();
    expect(await screen.findByText("On")).toBeTruthy();
    expect(screen.getByText("Monitor")).toBeTruthy();
    expect(screen.getByText("38 of 40 inspected, 2 pending, 0 failed")).toBeTruthy();
    expect(screen.getByText("In 12 documents: Email 12")).toBeTruthy();
    expect(await screen.findByText(/^Complete\. 40 examined/)).toBeTruthy();
    expect(screen.getByRole("link", { name: "Settings" }).getAttribute("href")).toBe(
      "/tables/docs/privacy/settings"
    );

    // Ten findings are shown, and the rest are behind "All findings".
    const table = await screen.findByRole("table", { name: "Findings" });
    expect(within(table).getAllByRole("row")).toHaveLength(11);
    expect(screen.getByRole("link", { name: "All findings" }).getAttribute("href")).toBe(
      "/tables/docs/privacy/findings"
    );
  });

  it("starts a scan of the table and shows it scanning", async () => {
    const { state } = privacyServer();
    renderConsole(ROUTES, "/tables/docs/privacy");
    fireEvent.click(await screen.findByRole("button", { name: "Scan table" }));
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Scan started"));
    expect(state.scans).toBe(1);
    expect(await screen.findByText("Scanning")).toBeTruthy();
  });

  it("says privacy is off for a table with no policy, and holds the scan with the reason", async () => {
    privacyServer({ configured: false });
    renderConsole(ROUTES, "/tables/docs/privacy");
    expect(await screen.findByText("Off")).toBeTruthy();
    expect(screen.getByText("Privacy is off")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Scan table" })).toHaveProperty("disabled", true);
    expect(screen.getByText("Save a policy in Settings before scanning the table.")).toBeTruthy();
    expect(screen.queryByRole("table", { name: "Findings" })).toBeNull();
  });

  it("shows one notice to a person without the Admin permission on the table, and asks the server nothing", async () => {
    auth.admin = false;
    const { server } = privacyServer();
    renderConsole(ROUTES, "/tables/docs/privacy");
    expect(
      await screen.findByText(
        "Only a person with the Admin permission on this table can see its privacy policy and findings."
      )
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Scan table" })).toBeNull();
    expect(server.sent("GET", "/db/v1/tables/docs/privacy")).toHaveLength(0);
  });
});

describe("Privacy findings", () => {
  it("lists findings as records, and pages through the server's cursor", async () => {
    privacyServer({ findings: 60 });
    renderConsole(ROUTES, "/tables/docs/privacy/findings");
    const table = await screen.findByRole("table", { name: "Findings" });
    expect(within(table).getAllByRole("row")).toHaveLength(51);
    expect(within(table).queryByRole("link")).toBeNull();
    expect(within(table).getByText("0 to 5")).toBeTruthy();
    expect(screen.getByText(/2 documents are still waiting to be inspected\./)).toBeTruthy();

    fireEvent.click(screen.getByRole("link", { name: /next/i }));
    await waitFor(() => expect(address()).toBe("/tables/docs/privacy/findings?page=2"));
    await waitFor(() =>
      expect(
        within(screen.getByRole("table", { name: "Findings" })).getAllByRole("row")
      ).toHaveLength(11)
    );
  });

  it("opens a page named in the address by reading the pages before it", async () => {
    const { server } = privacyServer({ findings: 60 });
    renderConsole(ROUTES, "/tables/docs/privacy/findings?page=2");
    expect(await screen.findByText("doc-59")).toBeTruthy();
    expect(server.sent("POST", "/db/v1/tables/docs/privacy/findings")).toHaveLength(2);
  });

  it("goes back to the first page from a page the list does not have", async () => {
    privacyServer({ findings: 3 });
    renderConsole(ROUTES, "/tables/docs/privacy/findings?page=4");
    await waitFor(() => expect(address()).toBe("/tables/docs/privacy/findings"));
    expect(await screen.findByText("doc-2")).toBeTruthy();
  });

  it("narrows by category, with the filter kept in the address", async () => {
    const { server, state } = privacyServer({ findings: 2 });
    state.findings.push(finding(7, "phone_number"));
    renderConsole(ROUTES, "/tables/docs/privacy/findings");
    await screen.findByText("doc-7");
    fireEvent.change(screen.getByLabelText("Category"), { target: { value: "phone_number" } });
    await waitFor(() =>
      expect(address()).toBe("/tables/docs/privacy/findings?category=phone_number")
    );
    await waitFor(() => expect(screen.queryByText("doc-0")).toBeNull());
    expect(screen.getByText("Phone number")).toBeTruthy();
    const sent = server.sent("POST", "/db/v1/tables/docs/privacy/findings");
    expect(sent[sent.length - 1]?.body).toMatchObject({ category: "phone_number", limit: 50 });
  });

  it("says a table with no policy has no findings", async () => {
    privacyServer({ configured: false });
    renderConsole(ROUTES, "/tables/docs/privacy/findings");
    expect(
      await screen.findByText(/This table has no privacy policy, so it has no findings\./)
    ).toBeTruthy();
  });
});

describe("Privacy settings", () => {
  it("saves a changed policy with the tag it was read with", async () => {
    const { server, state } = privacyServer();
    renderConsole(ROUTES, "/tables/docs/privacy/settings");
    const save = await screen.findByRole("button", { name: "Save policy" });
    expect(save).toHaveProperty("disabled", true);
    expect(screen.getByRole("link", { name: "Back to Privacy" }).getAttribute("href")).toBe(
      "/tables/docs/privacy"
    );

    fireEvent.change(screen.getByLabelText("Fields"), { target: { value: "body, notes" } });
    fireEvent.click(screen.getByLabelText("Financial information"));
    expect(save).toHaveProperty("disabled", false);
    fireEvent.click(save);

    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Policy saved"));
    expect(state.saved[0]?.policy).toMatchObject({
      mode: "monitor",
      fields: ["body", "notes"],
      category_groups: ["contact_details", "financial"],
    });
    const put = server.fetch.mock.calls.find(([, init]) => init?.method === "PUT");
    expect(new Headers(put?.[1]?.headers).get("If-Match")).toBe('"privacy-1"');
    await waitFor(() => expect(save).toHaveProperty("disabled", true));
  });

  it("starts a table with no policy from a form that can be saved as it stands", async () => {
    const { state } = privacyServer({ configured: false });
    renderConsole(ROUTES, "/tables/docs/privacy/settings");
    const save = await screen.findByRole("button", { name: "Save policy" });
    expect((screen.getByLabelText("Fields") as HTMLInputElement).value).toBe("body");
    expect(save).toHaveProperty("disabled", false);
    fireEvent.click(save);
    await waitFor(() => expect(state.saved).toHaveLength(1));
  });

  it("scans a sample with the policy in the form, marks what it found, and raises a threshold", async () => {
    const { state } = privacyServer();
    renderConsole(ROUTES, "/tables/docs/privacy/settings");
    await screen.findByRole("button", { name: "Save policy" });
    fireEvent.change(screen.getByLabelText("Sample document keys"), {
      target: { value: "doc-1\n doc-2 " },
    });
    fireEvent.click(screen.getByRole("button", { name: "Scan sample" }));

    expect(await screen.findByText("ada@example.com")).toBeTruthy();
    const found = screen.getByText("ada@example.com");
    expect(found.tagName).toBe("MARK");
    // The category is written beside what was found, not left to the mark's color.
    const category = found.nextElementSibling as HTMLElement;
    expect(category.getAttribute("data-slot")).toBe("privacy-finding-category");
    expect(category.textContent).toBe(" (Email)");
    expect(found.parentElement?.textContent).toContain("ada@example.com (Email)");
    expect(screen.getByText("Write to [EMAIL] today.")).toBeTruthy();
    expect(state.previews[0]).toMatchObject({
      policy: { fields: ["body"] },
      sample: { keys: ["doc-1", "doc-2"] },
    });

    fireEvent.click(screen.getByRole("button", { name: "Raise email threshold" }));
    expect(
      JSON.parse((screen.getByLabelText("Custom categories (JSON)") as HTMLTextAreaElement).value)
    ).toEqual([{ name: "email", threshold: 0.6 }]);
    expect(screen.getByText(/The threshold of email is now 0\.6\./)).toBeTruthy();
    // The sample is of the policy before the change.
    expect(screen.getByText(/The policy has changed since this sample was scanned\./)).toBeTruthy();
    expect(state.saved).toHaveLength(0);
  });

  it("holds a policy that redacts until a sample of it was scanned and its effect confirmed", async () => {
    const { state } = privacyServer();
    renderConsole(ROUTES, "/tables/docs/privacy/settings");
    const save = await screen.findByRole("button", { name: "Save policy" });
    fireEvent.click(screen.getByRole("radio", { name: "Redact for search and AI" }));
    expect(save).toHaveProperty("disabled", true);
    expect(
      screen.getByText("Scan a sample with this policy before saving, to see what it replaces.")
    ).toBeTruthy();
    // The mode the server does not offer cannot be chosen.
    expect(screen.getByRole("radio", { name: "Redact before storage" })).toHaveProperty(
      "disabled",
      true
    );

    fireEvent.click(screen.getByRole("button", { name: "Scan sample" }));
    await screen.findByText("ada@example.com");
    expect(
      screen.getByText("Confirm what redaction can do to search and AI before saving.")
    ).toBeTruthy();
    fireEvent.click(screen.getByLabelText(/can be missing from protected search and AI/));
    expect(save).toHaveProperty("disabled", false);
    fireEvent.click(save);
    await waitFor(() => expect(state.saved).toHaveLength(1));
    expect(state.saved[0]?.policy).toMatchObject({ mode: "redact_for_search_and_ai" });
  });

  it("says why a sample could not be scanned, with a retry", async () => {
    const { state } = privacyServer();
    state.previewStatus = 422;
    renderConsole(ROUTES, "/tables/docs/privacy/settings");
    await screen.findByRole("button", { name: "Save policy" });
    fireEvent.click(screen.getByRole("button", { name: "Scan sample" }));
    expect(
      await screen.findByText(/This server does not have the model that inspects documents\./)
    ).toBeTruthy();
    state.previewStatus = 200;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("ada@example.com")).toBeTruthy();
  });

  it("holds Save when the form cannot be made into a policy, and says why", async () => {
    privacyServer();
    renderConsole(ROUTES, "/tables/docs/privacy/settings");
    const save = await screen.findByRole("button", { name: "Save policy" });
    fireEvent.change(screen.getByLabelText("Producer (JSON)"), { target: { value: "{" } });
    expect(save).toHaveProperty("disabled", true);
    expect(screen.getAllByText("The producer is not valid JSON.").length).toBeGreaterThan(0);
  });

  it("keeps an edited policy when it was changed elsewhere, and takes the new one up on reload", async () => {
    const { state } = privacyServer();
    const view = renderConsole(ROUTES, "/tables/docs/privacy/settings");
    const save = await screen.findByRole("button", { name: "Save policy" });
    fireEvent.change(screen.getByLabelText("Fields"), { target: { value: "body, notes" } });

    // Another person saves a policy while this one is being edited.
    state.policy = { ...POLICY, fields: ["summary"] };
    state.version = 5;
    await view.client.invalidateQueries();
    expect(
      await screen.findByText(
        "The saved policy was changed elsewhere while you were editing. Reload the policy before saving."
      )
    ).toBeTruthy();
    expect(save).toHaveProperty("disabled", true);
    expect((screen.getByLabelText("Fields") as HTMLInputElement).value).toBe("body, notes");

    fireEvent.click(screen.getByRole("button", { name: "Reload policy" }));
    await waitFor(() =>
      expect((screen.getByLabelText("Fields") as HTMLInputElement).value).toBe("summary")
    );
  });

  it("shows one notice to a person without the Admin permission on the table", async () => {
    auth.admin = false;
    privacyServer();
    renderConsole(ROUTES, "/tables/docs/privacy/settings");
    expect(
      await screen.findByText(
        "Only a person with the Admin permission on this table can see its privacy policy and findings."
      )
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Save policy" })).toBeNull();
  });
});
