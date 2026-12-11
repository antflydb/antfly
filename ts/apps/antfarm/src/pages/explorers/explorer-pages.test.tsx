import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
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
    expect(await screen.findByText("Unable to run this search")).toBeTruthy();
    expect(screen.getByText(/still building/)).toBeTruthy();
  });

  it("empties the form and the address on Reset request", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/explore/embeddings?q=insects&index=by_meaning&limit=10");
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
    expect(items[0]?.textContent).toContain("Up 1");
    expect(items[1]?.textContent).toContain("Down 1");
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
    const table = await screen.findByRole("table", { name: "Reranked documents" });
    const rows = within(table).getAllByRole("row");
    expect(rows[1]?.textContent).toContain("Up 1");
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
    expect(await screen.findAllByText("The search found no documents to rerank.")).toBeTruthy();
    expect(asked).toHaveLength(0);
  });
});

describe("Chunking explorer", () => {
  it("chunks the documents a query finds, one request for each", async () => {
    const { fake, asked } = server();
    renderConsole(ROUTES, "/tables/docs/explore/chunking");
    const run = await screen.findByRole("button", { name: "Chunk documents" });
    expect(screen.getByText("Enter a query or a document key.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Query"), { target: { value: "insects" } });
    fireEvent.click(run);

    expect(await screen.findByRole("table", { name: "Chunks of doc-0" })).toBeTruthy();
    expect(screen.getByRole("table", { name: "Chunks of doc-1" })).toBeTruthy();
    expect(fake.sent("POST", "/db/v1/tables/docs/query")[0]?.body).toEqual({
      full_text_search: { query: "insects" },
      limit: 3,
    });
    expect(asked).toHaveLength(2);
    expect(asked[0]).toEqual({
      path: "/ai/v1/chunk",
      body: {
        input: "Ants build nests. They carry leaves.\n\nAnts",
        config: {
          model: "fixed",
          text: { target_tokens: 500, overlap_tokens: 50, separator: "\n\n" },
          max_chunks: 50,
        },
      },
    });
    expect(address()).toContain("q=insects");
  });

  it("draws the chunks in the text and gives the chunker configuration", async () => {
    server();
    renderConsole(
      ROUTES,
      "/tables/docs/explore/chunking?q=insects&documents=1&model=fixed&target=500&overlap=50&separator=paragraph&chunks=50&view=text"
    );
    await waitFor(() =>
      expect(document.querySelector("mark")?.textContent).toBe("chunk 1Ants buil")
    );
    fireEvent.click(screen.getByRole("radio", { name: "Configuration" }));
    await waitFor(() => expect(address()).toContain("view=configuration"));
    const copy = await screen.findByRole("button", { name: "Copy chunker configuration" });
    expect(copy).toBeTruthy();
    expect(document.querySelector("pre, code")?.textContent).toContain('"strategy": "fixed"');
  });

  it("offers a threshold in place of the separator for a model", async () => {
    server();
    renderConsole(
      ROUTES,
      "/tables/docs/explore/chunking?q=insects&documents=1&model=mock-chunker&target=0&threshold=0.5&chunks=50"
    );
    await screen.findByRole("button", { name: "Chunk documents" });
    expect(screen.getByLabelText("Threshold")).toBeTruthy();
    expect(screen.queryByLabelText("Overlap tokens")).toBeNull();
  });
});
