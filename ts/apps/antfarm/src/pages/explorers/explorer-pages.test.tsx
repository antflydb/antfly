import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { resetDraftsForTest } from "@/lib/drafts";
import { renderConsole } from "@/test-support/console";
import { type FakeTable, fakeTablesServer } from "@/test-support/fake-tables";
import { ChunkingExplorerPage } from "./ChunkingExplorerPage";
import { EmbeddingExplorerPage } from "./EmbeddingExplorerPage";
import { RerankingExplorerPage } from "./RerankingExplorerPage";

vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => true, credentials: null }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({
    apiUrl: "/db/v1",
    inferenceUrl: (operation: string) => `/ai/v1/${operation}`,
  }),
  useApi: () => client.current,
}));
const models = vi.hoisted(() => ({ reranker: ["mock-rerank"], chunker: ["mock-chunker"] }));
vi.mock("@/hooks/use-connections", () => ({
  useSelectedInferenceModelNames: (kind: "reranker" | "chunker") => ({
    models: models[kind],
    loading: false,
  }),
}));

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

beforeEach(() => {
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
  models.reranker = ["mock-rerank"];
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  localStorage.clear();
  resetDraftsForTest();
});

const ROUTES = {
  "/tables/:tableName/explore/embeddings": <EmbeddingExplorerPage />,
  "/tables/:tableName/explore/reranking": <RerankingExplorerPage />,
  "/tables/:tableName/explore/chunking": <ChunkingExplorerPage />,
};

const DOCS: FakeTable = {
  indexes: {
    full_text_index_v0: { type: "full_text" },
    by_meaning: { type: "embeddings", embedder: { provider: "antfly", model: "mini" } },
  },
  documents: [
    { title: "Ants", body: "Ants build nests. They carry leaves." },
    { title: "Bees", body: "Bees make honey." },
  ],
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

/** Presses a run button once the page lets it be pressed. */
async function press(name: string) {
  const button = (await screen.findByRole("button", { name })) as HTMLButtonElement;
  await waitFor(() => expect(button.disabled).toBe(false));
  fireEvent.click(button);
}

/** Waits a moment, long enough for a request the page sent by itself to arrive. */
function moment() {
  return new Promise((resolve) => setTimeout(resolve, 300));
}

/** A server of one table, whose models answer from `inference`. */
function server(
  table: FakeTable = DOCS,
  inference: (path: string, body: Record<string, unknown>) => { status: number; body: unknown } = (
    path,
    body
  ) =>
    path.endsWith("/rerank")
      ? {
          status: 200,
          body: {
            model: "mock-rerank",
            data: (body.documents as string[]).map((_, index) => ({ index, score: index })),
          },
        }
      : {
          status: 200,
          body: {
            model: "fixed",
            data: [{ id: 0, text: String(body.input), start_char: 0, end_char: 9 }],
          },
        }
) {
  const fake = fakeTablesServer({ docs: table });
  const asked: Array<{ path: string; body: Record<string, unknown> }> = [];
  fake.override(({ method, path, body }) => {
    if (method !== "POST" || !path.startsWith("/ai/v1/")) return undefined;
    asked.push({ path, body: body as Record<string, unknown> });
    return inference(path, body as Record<string, unknown>);
  });
  return { fake, asked };
}

describe("Embedding explorer", () => {
  it("offers Create index in place of the request on a table with no vector index", async () => {
    server({ indexes: { full_text_index_v0: { type: "full_text" } } });
    renderConsole(ROUTES, "/tables/docs/explore/embeddings");
    expect(await screen.findByText(/This table has no vector index/)).toBeTruthy();
    expect(screen.getByRole("link", { name: "Create index" }).getAttribute("href")).toBe(
      "/tables/docs/indexes/new"
    );
    expect(screen.queryByRole("button", { name: "Run search" })).toBeNull();
  });

  it("asks nothing until it is run, then keeps the request in the address", async () => {
    const { fake } = server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings");
    const run = (await screen.findByRole("button", { name: "Run search" })) as HTMLButtonElement;
    expect(run.disabled).toBe(true);
    expect(screen.getByText("Enter a query.")).toBeTruthy();
    expect(fake.sent("POST", "/db/v1/tables/docs/query")).toHaveLength(0);

    fireEvent.change(screen.getByLabelText("Query"), { target: { value: "insects" } });
    fireEvent.click(run);
    await waitFor(() =>
      expect(address()).toBe("/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10")
    );
    const table = await screen.findByRole("table", { name: "Documents nearest the query" });
    expect(within(table).getAllByRole("row")).toHaveLength(3);
    expect(fake.sent("POST", "/db/v1/tables/docs/query")[0]?.body).toEqual({
      semantic_search: "insects",
      indexes: ["by_meaning"],
      limit: 10,
    });
  });

  it("shows each score as a bar with its number, and the facts of what ran", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
    await press("Run search");
    const table = await screen.findByRole("table", { name: "Documents nearest the query" });
    const bars = within(table).getAllByRole("progressbar");
    expect(bars).toHaveLength(2);
    expect(bars[0]?.getAttribute("aria-label")).toBe("Score, 100% of the highest");
    // The document's title, and its other text fields under it.
    expect(within(table).getAllByText("body:").length).toBeGreaterThan(0);
    const facts = document.querySelector('[data-slot="workbench-facts"]');
    expect(facts?.textContent).toContain("Documents2");
    expect(facts?.textContent).toContain("Modelmini");
    expect(facts?.textContent).toContain("Indexby_meaning");
  });

  it("shows each document's raw scores when asked, without a run", async () => {
    const { fake } = server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
    await press("Run search");
    await screen.findByRole("table", { name: "Documents nearest the query" });
    const sent = fake.sent("POST", "/db/v1/tables/docs/query").length;
    expect(screen.queryByRole("group", { name: "Raw scores of doc-0" })).toBeNull();
    fireEvent.click(screen.getByRole("switch", { name: "Show raw scores" }));
    expect(screen.getByRole("group", { name: "Raw scores of doc-0" }).textContent).toContain(
      '"_score"'
    );
    expect(fake.sent("POST", "/db/v1/tables/docs/query")).toHaveLength(sent);
  });

  it("shows the request and the response as Raw, and keeps the view in the address", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
    await press("Run search");
    await screen.findByRole("table", { name: "Documents nearest the query" });
    expect(screen.getByRole("button", { name: "Copy documents" })).toBeTruthy();
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    await waitFor(() => expect(address()).toContain("view=raw"));
    expect(screen.getByRole("group", { name: "Request" }).textContent).toContain(
      '"semantic_search": "insects"'
    );
    expect(screen.getByRole("group", { name: "Response" }).textContent).toContain('"hits"');
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("shows the request as Raw before the first run", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings");
    fireEvent.change(await screen.findByLabelText("Query"), { target: { value: "bees" } });
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    await waitFor(() =>
      expect(screen.getByRole("group", { name: "Request" }).textContent).toContain('"bees"')
    );
  });

  it("shows the server's message under the alert when the search is refused", async () => {
    const { fake } = server();
    fake.override(({ path }) =>
      path === "/db/v1/tables/docs/query"
        ? { status: 400, body: { error: "index by_meaning is still building" } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
    await press("Run search");
    expect(await screen.findByText("Unable to run this search")).toBeTruthy();
    expect(screen.getByText(/still building/)).toBeTruthy();
  });

  it("fills the request in from the address, and runs it only when asked", async () => {
    const { fake } = server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
    await waitFor(() =>
      expect((screen.getByLabelText("Query") as HTMLInputElement).value).toBe("insects")
    );
    await moment();
    expect(fake.sent("POST", "/db/v1/tables/docs/query")).toHaveLength(0);
    expect(screen.queryByRole("table", { name: "Documents nearest the query" })).toBeNull();
    await press("Run search");
    await screen.findByRole("table", { name: "Documents nearest the query" });
    expect(fake.sent("POST", "/db/v1/tables/docs/query")).toHaveLength(1);
    expect(address()).toBe("/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
  });

  it("empties the form and the address on Reset request", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
    await press("Run search");
    await screen.findByRole("table");
    fireEvent.click(screen.getByRole("button", { name: "Reset request" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/explore/embeddings"));
    expect((screen.getByLabelText("Query") as HTMLInputElement).value).toBe("");
    expect(screen.getByText(/Run the search to see/)).toBeTruthy();
  });
});

describe("Reranking explorer", () => {
  it("searches first and shows the search order, then reranks what the search found", async () => {
    const { fake, asked } = server();
    renderConsole(ROUTES, "/tables/docs/explore/reranking");
    const search = (await screen.findByRole("button", {
      name: "Search documents",
    })) as HTMLButtonElement;
    const rerank = screen.getByRole("button", { name: "Rerank results" }) as HTMLButtonElement;
    await waitFor(() =>
      expect(screen.getByRole("combobox", { name: "Reranking model" }).textContent).toBe(
        "mock-rerank"
      )
    );
    expect(rerank.disabled).toBe(true);
    fireEvent.change(screen.getByRole("textbox", { name: "Query" }), {
      target: { value: "honey" },
    });
    fireEvent.change(screen.getByLabelText("Field to rerank on"), { target: { value: "body" } });
    fireEvent.click(search);

    const order = await screen.findByRole("region", { name: "Search order" });
    expect(within(order).getAllByRole("listitem")).toHaveLength(2);
    expect(screen.queryByRole("region", { name: "Reranked order" })).toBeNull();
    expect(asked).toHaveLength(0);
    expect(fake.sent("POST", "/db/v1/tables/docs/query")[0]?.body).toMatchObject({
      semantic_search: "honey",
      indexes: ["by_meaning"],
    });

    await waitFor(() => expect(rerank.disabled).toBe(false));
    fireEvent.click(rerank);
    const reranked = await screen.findByRole("region", { name: "Reranked order" });
    expect(asked[0]).toEqual({
      path: "/ai/v1/rerank",
      body: {
        model: "mock-rerank",
        query: "honey",
        documents: ["Ants build nests. They carry leaves.", "Bees make honey."],
      },
    });
    // The model scored the second document higher, so it moved up one place.
    const items = within(reranked).getAllByRole("listitem");
    expect(items[0]?.textContent).toContain("doc-1");
    // A change of rank is plain text with a glyph that points its way, and no status color.
    const up = items[0]?.querySelector('[data-slot="rank-change"]') as HTMLElement;
    expect(up.textContent).toBe("▲Up 1");
    expect(up.querySelector('[aria-hidden="true"]')?.textContent).toBe("▲");
    expect(up.querySelector("[data-status]")).toBeNull();
    expect(up.closest("[data-status]")).toBeNull();
    expect(items[1]?.querySelector('[data-slot="rank-change"]')?.textContent).toBe("▼Down 1");
    expect(within(order).getAllByRole("progressbar")[0]?.getAttribute("aria-label")).toBe(
      "Search score, 100% of the highest"
    );
    expect(address()).toContain("step=rerank");
    const facts = document.querySelector('[data-slot="workbench-facts"]');
    expect(facts?.textContent).toContain("Modelmock-rerank");
  });

  it("shows both orders in a table, and the request and response of both steps as Raw", async () => {
    server();
    renderConsole(
      ROUTES,
      "/tables/docs/explore/reranking?q=honey&model=mock-rerank&limit=10&step=rerank&view=table"
    );
    await press("Search documents");
    await press("Rerank results");
    const table = await screen.findByRole("table", { name: "Reranked documents" });
    const rows = within(table).getAllByRole("row");
    expect(rows[1]?.textContent).toContain("Up 1");
    expect(rows[1]?.querySelector('[data-slot="rank-change"]')?.textContent).toBe("▲Up 1");
    expect(rows[1]?.querySelector("[data-status]")).toBeNull();
    expect(screen.getByRole("button", { name: "Copy documents" })).toBeTruthy();
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    await waitFor(() => expect(address()).toContain("view=raw"));
    const request = screen.getByRole("group", { name: "Request" }).textContent ?? "";
    expect(request).toContain('"search"');
    expect(request).toContain('"documents"');
    expect(screen.getByRole("group", { name: "Response" }).textContent).toContain('"rerank"');
  });

  it("asks for the search again when its fields changed after it ran", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/explore/reranking?q=honey&model=mock-rerank&limit=10");
    await press("Search documents");
    await screen.findByRole("region", { name: "Search order" });
    fireEvent.change(screen.getByRole("textbox", { name: "Query" }), {
      target: { value: "nests" },
    });
    expect(screen.getByText(/the search fields changed/)).toBeTruthy();
    expect(
      (screen.getByRole("button", { name: "Rerank results" }) as HTMLButtonElement).disabled
    ).toBe(true);
  });

  it("holds the run until a model is named, on a connection that lists none", async () => {
    models.reranker = [];
    server({ ...DOCS, indexes: { full_text_index_v0: { type: "full_text" } } });
    renderConsole(ROUTES, "/tables/docs/explore/reranking?q=honey&limit=10");
    await press("Search documents");
    await screen.findByRole("region", { name: "Search order" });
    expect(screen.getByText("Choose a reranking model.")).toBeTruthy();
    expect(screen.getByText(/lists no reranking model/)).toBeTruthy();
    expect(screen.getByText(/so the search is a full-text search/)).toBeTruthy();
  });

  it("says that models are off, keeps the search, and retries the reranking", async () => {
    const { asked } = server(DOCS, () => ({
      status: 403,
      body: { error: { code: "PublicInferenceDisabled", message: "set public_inference.enabled" } },
    }));
    renderConsole(
      ROUTES,
      "/tables/docs/explore/reranking?q=honey&model=mock-rerank&limit=10&step=rerank"
    );
    await press("Search documents");
    await press("Rerank results");
    expect(await screen.findByText("Unable to rerank these results")).toBeTruthy();
    expect(screen.getByText(/public inference is turned off/)).toBeTruthy();
    expect(screen.getByText(/public_inference\.enabled/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(asked).toHaveLength(2));
  });

  it("says so when the search finds nothing, and runs no model", async () => {
    const { asked } = server({ ...DOCS, documents: [] });
    renderConsole(
      ROUTES,
      "/tables/docs/explore/reranking?q=honey&model=mock-rerank&limit=10&step=rerank"
    );
    await press("Search documents");
    expect(await screen.findAllByText("The search found no documents to rerank.")).toBeTruthy();
    expect(asked).toHaveLength(0);
  });

  it("fills both steps in from the address, and runs neither until asked", async () => {
    const { fake, asked } = server();
    renderConsole(
      ROUTES,
      "/tables/docs/explore/reranking?q=honey&model=mock-rerank&limit=10&field=body&step=rerank"
    );
    await waitFor(() =>
      expect((screen.getByRole("textbox", { name: "Query" }) as HTMLInputElement).value).toBe(
        "honey"
      )
    );
    await moment();
    expect(fake.sent("POST", "/db/v1/tables/docs/query")).toHaveLength(0);
    expect(asked).toHaveLength(0);
    expect(screen.queryByRole("region", { name: "Search order" })).toBeNull();
    await press("Search documents");
    await screen.findByRole("region", { name: "Search order" });
    expect(fake.sent("POST", "/db/v1/tables/docs/query")).toHaveLength(1);
    expect(asked).toHaveLength(0);
    await press("Rerank results");
    await screen.findByRole("region", { name: "Reranked order" });
    expect(asked).toHaveLength(1);
    expect(asked[0]?.body.query).toBe("honey");
  });
});

describe("Chunking explorer", () => {
  it("finds documents first, then chunks the ones picked, one request for each", async () => {
    const { fake, asked } = server();
    renderConsole(ROUTES, "/tables/docs/explore/chunking");
    const find = await screen.findByRole("button", { name: "Find documents" });
    const chunk = screen.getByRole("button", { name: "Chunk documents" }) as HTMLButtonElement;
    expect(screen.getByText("Enter a query or a document key.")).toBeTruthy();
    expect(chunk.disabled).toBe(true);
    fireEvent.change(screen.getByRole("textbox", { name: "Query" }), {
      target: { value: "insects" },
    });
    fireEvent.click(find);

    const found = await screen.findByRole("list", { name: "Documents found" });
    expect(within(found).getAllByRole("listitem")).toHaveLength(2);
    expect(asked).toHaveLength(0);
    expect(fake.sent("POST", "/db/v1/tables/docs/query")[0]?.body).toEqual({
      full_text_search: { query: "insects" },
      limit: 3,
    });
    const picks = screen.getByRole("group", { name: "Documents to chunk" });
    expect(within(picks).getAllByRole("checkbox")).toHaveLength(2);
    // Only the second document is chunked.
    fireEvent.click(within(picks).getAllByRole("checkbox")[0] as HTMLElement);
    await waitFor(() => expect(chunk.disabled).toBe(false));
    fireEvent.click(chunk);

    expect(await screen.findByRole("list", { name: "Chunks of doc-1" })).toBeTruthy();
    expect(screen.queryByRole("list", { name: "Chunks of doc-0" })).toBeNull();
    expect(asked).toEqual([
      {
        path: "/ai/v1/chunk",
        body: {
          input: "Bees make honey.\n\nBees",
          config: {
            model: "fixed",
            text: { target_tokens: 500, overlap_tokens: 50, separator: "\n\n" },
            max_chunks: 50,
          },
        },
      },
    ]);
    expect(address()).toContain("step=chunk");
    expect(address()).toContain("pick=doc-1");
    expect(document.querySelector("mark")?.textContent).toBe("chunk 1Bees make");
  });

  it("chunks text entered in the form, and says how long it is", async () => {
    const { asked } = server();
    renderConsole(ROUTES, "/tables/docs/explore/chunking");
    fireEvent.click(await screen.findByRole("radio", { name: "Typed or pasted text" }));
    const run = screen.getByRole("button", { name: "Chunk text" });
    expect(screen.getByText("Enter the text to chunk.")).toBeTruthy();
    fireEvent.change(screen.getByRole("textbox", { name: "Text" }), {
      target: { value: "Ants build nests." },
    });
    expect(screen.getByText("17 characters, about 5 tokens.")).toBeTruthy();
    fireEvent.click(run);
    expect(await screen.findByRole("list", { name: "Chunks of the text" })).toBeTruthy();
    expect(asked[0]?.body.input).toBe("Ants build nests.");
    expect(address()).toContain("source=text");
  });

  it("keeps typed text out of the address, runs it again when asked, and keeps it as a draft", async () => {
    const { asked } = server();
    const view = renderConsole(ROUTES, "/tables/docs/explore/chunking");
    fireEvent.click(await screen.findByRole("radio", { name: "Typed or pasted text" }));
    fireEvent.change(screen.getByRole("textbox", { name: "Text" }), {
      target: { value: "marker-chunking-secret text" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Chunk text" }));
    expect(await screen.findByRole("list", { name: "Chunks of the text" })).toBeTruthy();
    expect(address()).toContain("source=text");
    expect(address()).not.toContain("marker-chunking-secret");
    expect(address()).not.toContain("text=");
    // Pressing the button again asks again.
    fireEvent.click(screen.getByRole("button", { name: "Chunk text" }));
    await waitFor(() => expect(asked).toHaveLength(2));
    // The page opened again at the same address shows the text, and runs nothing until asked.
    const at = address();
    view.unmount();
    renderConsole(ROUTES, at);
    expect(
      ((await screen.findByRole("textbox", { name: "Text" })) as HTMLTextAreaElement).value
    ).toBe("marker-chunking-secret text");
  });

  it("opens an older address that holds typed text, ignores it, and takes it out", async () => {
    server();
    renderConsole(
      ROUTES,
      "/tables/docs/explore/chunking?source=text&text=marker-old-text&model=fixed&target=500&overlap=50&separator=paragraph&chunks=50"
    );
    await waitFor(() => expect(address()).not.toContain("text=marker"));
    expect(address()).toContain("source=text");
    expect((screen.getByRole("textbox", { name: "Text" }) as HTMLTextAreaElement).value).toBe("");
    expect(screen.queryByRole("list", { name: "Chunks of the text" })).toBeNull();
  });

  it("loads a found document's text into the form to change it", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/explore/chunking?q=insects&documents=2&model=fixed");
    await press("Find documents");
    fireEvent.click(await screen.findByRole("button", { name: "Edit the text of doc-1" }));
    expect((screen.getByRole("textbox", { name: "Text" }) as HTMLTextAreaElement).value).toBe(
      "Bees make honey.\n\nBees"
    );
    expect(
      screen.getByRole("radio", { name: "Typed or pasted text" }).getAttribute("aria-checked")
    ).toBe("true");
  });

  it("copies the chunker configuration from the form before any run", async () => {
    server();
    const writeText = vi.fn((_text: string) => Promise.resolve());
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText } });
    renderConsole(ROUTES, "/tables/docs/explore/chunking");
    fireEvent.change(await screen.findByRole("textbox", { name: "Target tokens" }), {
      target: { value: "300" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Copy chunker configuration" }));
    await waitFor(() => expect(writeText).toHaveBeenCalled());
    expect(JSON.parse(writeText.mock.calls[0]?.[0] ?? "{}")).toMatchObject({
      strategy: "fixed",
      text: { target_tokens: 300 },
    });
  });

  it("gives the chunker configuration and Raw for chunks that were cut", async () => {
    server();
    renderConsole(
      ROUTES,
      "/tables/docs/explore/chunking?q=insects&documents=1&model=fixed&target=500&overlap=50&separator=paragraph&chunks=50&step=chunk&pick=doc-0"
    );
    await press("Find documents");
    await press("Chunk documents");
    await waitFor(() =>
      expect(document.querySelector("mark")?.textContent).toBe("chunk 1Ants buil")
    );
    expect(screen.getByRole("button", { name: "Copy chunks" })).toBeTruthy();
    fireEvent.click(screen.getByRole("radio", { name: "Configuration" }));
    await waitFor(() => expect(address()).toContain("view=configuration"));
    expect(document.querySelector("pre, code")?.textContent).toContain('"strategy": "fixed"');
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    await waitFor(() =>
      expect(screen.getByRole("group", { name: "Response" }).textContent).toContain('"find"')
    );
  });

  it("offers a threshold in place of the overlap and separator for a model", async () => {
    server();
    renderConsole(
      ROUTES,
      "/tables/docs/explore/chunking?q=insects&documents=1&model=mock-chunker&target=0&threshold=0.5&chunks=50"
    );
    await screen.findByRole("button", { name: "Chunk documents" });
    expect(screen.getByLabelText("Threshold")).toBeTruthy();
    expect(screen.queryByLabelText("Overlap tokens")).toBeNull();
    expect(screen.queryByLabelText("Separator")).toBeNull();
  });

  it("shows the server's message and retries the chunking when it fails", async () => {
    let refuse = true;
    const { asked } = server(DOCS, () =>
      refuse
        ? { status: 400, body: { error: "target_tokens too small" } }
        : {
            status: 200,
            body: { model: "fixed", data: [{ id: 0, text: "Ants", start_char: 0, end_char: 4 }] },
          }
    );
    renderConsole(
      ROUTES,
      "/tables/docs/explore/chunking?q=insects&documents=1&model=fixed&step=chunk&pick=doc-0"
    );
    await press("Find documents");
    await press("Chunk documents");
    expect(await screen.findByText("Unable to chunk these documents")).toBeTruthy();
    expect(screen.getByText(/target_tokens too small/)).toBeTruthy();
    expect(screen.getByRole("list", { name: "Documents found" })).toBeTruthy();
    refuse = false;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("list", { name: "Chunks of doc-0" })).toBeTruthy();
    expect(asked).toHaveLength(2);
  });
});
