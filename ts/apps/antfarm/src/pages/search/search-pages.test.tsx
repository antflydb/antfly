import { AntflyClient } from "@antfly/sdk";
import { act, cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { useNavigate } from "react-router-dom";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { SearchComponentPage } from "./SearchComponentPage";
import { SearchPage } from "./SearchPage";

vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => true, credentials: null }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));
vi.mock("@/hooks/use-generator-preference", () => ({
  useGeneratorPreference: () => ({ dashboardGenerator: null, setDashboardGenerator: () => {} }),
}));
// The choice of a model has its own tests. Here it stands as its name.
vi.mock("@/components/generator/GeneratorSelector", () => ({
  GENERATOR_DEFAULT_CONFIG: { provider: "openai", model: "gpt-4.1" },
  QUERY_BUILDER_PROVIDERS: [],
  getInheritedGeneratorLabels: () => ({ label: "Server default", description: "" }),
  formatGeneratorSummary: (config: { provider: string; model: string }) =>
    `${config.provider}/${config.model}`,
  GeneratorSelector: () => <p>Generator</p>,
}));
// The working component searches on its own. Here each part stands as its name and what it was given.
// The query box is a field that starts at what it was given and says what is typed into it.
vi.mock("@antfly/components", async () => {
  const { Input } =
    await vi.importActual<typeof import("@antfly/design-system")>("@antfly/design-system");
  const part = (name: string) => (props: Record<string, unknown>) => (
    <div data-part={name} data-props={JSON.stringify({ ...props, children: undefined })}>
      {props.children as React.ReactNode}
    </div>
  );
  const QueryBox = (props: {
    initialValue?: string;
    onInputChange?: (value: string) => void;
    children?: React.ReactNode;
  }) => (
    <div data-part="QueryBox" data-props={JSON.stringify({ initialValue: props.initialValue })}>
      <Input
        aria-label="Preview query"
        defaultValue={props.initialValue}
        onChange={(event) => props.onInputChange?.(event.target.value)}
      />
      {props.children}
    </div>
  );
  return {
    Antfly: part("Antfly"),
    QueryBox,
    Autosuggest: part("Autosuggest"),
    Facet: part("Facet"),
    Results: part("Results"),
  };
});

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
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = {
  "/tables/:tableName/search": <SearchPage />,
  "/tables/:tableName/search/component": <SearchComponentPage />,
};

const DOCS = {
  schema: {
    version: 1,
    document_schemas: {
      article: {
        schema: {
          type: "object",
          properties: { title: { type: "string" }, words: { type: "integer" } },
        },
      },
    },
  },
  indexes: {
    full_text_index_v1: { type: "full_text" },
    by_meaning: { type: "embeddings", embedder: { provider: "ollama", model: "all-minilm" } },
  },
  documents: [
    { _id: "river-1", title: "Cold river", words: 12 },
    { _id: "hill-2", title: "Green hill", words: 30 },
  ],
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

/** The requests the page sent to run a search. */
function searches(server: ReturnType<typeof fakeTablesServer>) {
  return (
    server.requests
      .filter((request) => request.method === "POST" && request.path.endsWith("/tables/docs/query"))
      .map((request) => request.body as Record<string, unknown>)
      // Tables counts a table's documents with a query that returns none.
      .filter((body) => body.count !== true)
  );
}

async function ready() {
  return screen.findByRole("button", { name: "Run search" });
}

/** Waits a moment, long enough for a search the page sent by itself to arrive. */
function moment() {
  return new Promise((resolve) => setTimeout(resolve, 300));
}

/** Buttons that move through the history, as the browser's do. */
function History() {
  const navigate = useNavigate();
  return (
    <>
      <button type="button" onClick={() => navigate(-1)}>
        Go back
      </button>
      <button type="button" onClick={() => navigate(1)}>
        Go forward
      </button>
    </>
  );
}

const WITH_HISTORY = {
  "/tables/:tableName/search": (
    <>
      <SearchPage />
      <History />
    </>
  ),
};

describe("Search", () => {
  it("says what running shows, then runs a full-text search and keeps it in the address", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search");
    const run = await ready();
    expect(screen.getByText("Run the search to see the documents it matches.")).toBeTruthy();
    expect(searches(server)).toHaveLength(0);

    fireEvent.change(screen.getByLabelText("Query"), { target: { value: "river" } });
    expect(screen.getByText("This runs a full-text search.")).toBeTruthy();
    fireEvent.click(run);
    const results = await screen.findByRole("list", { name: "Results" });
    expect(within(results).getAllByRole("listitem")).toHaveLength(2);
    expect(address()).toBe("/tables/docs/search?q=river");
    expect(searches(server)).toEqual([{ full_text_search: { query: "river" }, limit: 10 }]);
    expect(screen.getAllByText(/2 of 2 matching documents/).length).toBeGreaterThan(0);

    // Running the same request again asks the server again.
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    await waitFor(() => expect(searches(server)).toHaveLength(2));
  });

  it("restores the request from the address and runs it", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    const filter = JSON.stringify({ must: { conjuncts: [{ term: "river", field: "title" }] } });
    renderConsole(
      ROUTES,
      `/tables/docs/search?q=cold&limit=1&fields=title&filter=${encodeURIComponent(filter)}&order=words:desc&trace=1&view=table`
    );
    await screen.findByRole("table", { name: "Results" });
    expect((screen.getByLabelText("Query") as HTMLInputElement).value).toBe("cold");
    expect((screen.getByLabelText("Limit") as HTMLInputElement).value).toBe("1");
    expect((screen.getByLabelText("Fields to return") as HTMLInputElement).value).toBe("title");
    expect((screen.getByLabelText("Term") as HTMLInputElement).value).toBe("river");
    expect(searches(server)).toEqual([
      {
        full_text_search: { query: "cold" },
        fields: ["title"],
        filter_query: { must: { conjuncts: [{ term: "river", field: "title" }] } },
        order_by: [{ field: "words", desc: true }],
        limit: 1,
        profile: true,
      },
    ]);
  });

  it("runs a semantic search over the vector index the address names, with no offset", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?q=water&index=by_meaning&index=gone&offset=3");
    await screen.findByRole("list", { name: "Results" });
    expect(searches(server)).toEqual([
      { semantic_search: "water", indexes: ["by_meaning"], limit: 10 },
    ]);
    expect(screen.getByText("This runs a semantic search.")).toBeTruthy();
    expect((screen.getByLabelText("Offset") as HTMLInputElement).disabled).toBe(true);
    expect(screen.getByText("A semantic search has no offset.")).toBeTruthy();
  });

  it("previews and sends the cosine cutoff of only the selected index", async () => {
    const server = fakeTablesServer({
      docs: {
        ...DOCS,
        indexes: { ...DOCS.indexes, frames: { type: "embeddings", distance_metric: "cosine" } },
      },
    });
    renderConsole(
      ROUTES,
      "/tables/docs/search?q=water&index=by_meaning&index=frames&threshold=frames:0.7"
    );
    await screen.findByRole("list", { name: "Results" });
    expect((screen.getByLabelText("Similarity above for frames") as HTMLInputElement).value).toBe(
      "0.7"
    );
    expect(screen.getByText(/Cosine distance below 0.3/)).toBeTruthy();
    expect(searches(server)[0]).toMatchObject({
      index_distance_bounds: { frames: { max_distance: 0.3 } },
    });
  });

  it("keeps an invalid distance in the form until corrected instead of exporting an unbounded request", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?q=water&index=by_meaning&threshold=by_meaning:-1");
    const input = await screen.findByLabelText("Distance below for by_meaning");
    const edit = screen.getByRole("switch", { name: "Edit as JSON" });
    fireEvent.click(edit);
    expect(screen.queryByLabelText("Search request as JSON")).toBeNull();
    expect(searches(server)).toHaveLength(0);
    fireEvent.change(input, { target: { value: "0" } });
    fireEvent.click(edit);
    const editor = screen.getByLabelText("Search request as JSON") as HTMLTextAreaElement;
    expect(JSON.parse(editor.value).index_distance_bounds).toEqual({
      by_meaning: { max_distance: 0 },
    });
  });

  it("does not run a saved threshold if its dense index is gone", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?q=water&index=gone&threshold=gone:0.7");
    await ready();
    expect(screen.getByText(/threshold for gone requires a dense index/i)).toBeTruthy();
    expect(searches(server)).toHaveLength(0);
  });

  it("says a table has no vector index", async () => {
    fakeTablesServer({ docs: { ...DOCS, indexes: { full_text_index_v1: { type: "full_text" } } } });
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    expect(screen.getByText(/This table has no vector index/)).toBeTruthy();
  });

  it("sends a filter, an order and an aggregation built in the form", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    const must = screen.getByRole("group", { name: "Must match" });
    fireEvent.click(within(must).getByRole("button", { name: "Add condition" }));
    // A condition with no value holds the run button, with the reason.
    expect(screen.getByText("Enter a value for every filter condition.")).toBeTruthy();
    expect((screen.getByRole("button", { name: "Run search" }) as HTMLButtonElement).disabled).toBe(
      true
    );
    fireEvent.change(within(must).getByLabelText("Text"), { target: { value: "river" } });
    fireEvent.change(within(must).getByLabelText("Field"), { target: { value: "title" } });

    fireEvent.click(screen.getByRole("button", { name: "Add sort field" }));
    const order = screen.getByRole("list", { name: "Order" });
    fireEvent.change(within(order).getByLabelText("Field"), { target: { value: "words" } });

    fireEvent.click(screen.getByRole("button", { name: "Add aggregation" }));
    const aggregations = screen.getByRole("list", { name: "Aggregations" });
    fireEvent.change(within(aggregations).getByLabelText("Name"), {
      target: { value: "by_words" },
    });
    fireEvent.change(within(aggregations).getByLabelText("Field"), { target: { value: "words" } });

    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    await waitFor(() => expect(searches(server)).toHaveLength(1));
    expect(searches(server)[0]).toEqual({
      filter_query: { must: { conjuncts: [{ match: "river", field: "title" }] } },
      order_by: [{ field: "words", desc: false }],
      aggregations: { by_words: { type: "terms", field: "words", size: 10 } },
      limit: 10,
    });
    expect(address()).toContain("aggregations=");
    // The form keeps what was typed after the run.
    expect((within(must).getByLabelText("Text") as HTMLInputElement).value).toBe("river");

    fireEvent.click(within(must).getByRole("button", { name: /Remove condition/ }));
    expect(within(must).queryByLabelText("Text")).toBeNull();
  });

  it("runs the request with Ctrl+Enter inside the form", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    const query = screen.getByLabelText("Query");
    fireEvent.change(query, { target: { value: "hill" } });
    fireEvent.keyDown(query, { key: "Enter", ctrlKey: true });
    await waitFor(() => expect(searches(server)).toHaveLength(1));
    expect(address()).toBe("/tables/docs/search?q=hill");
  });

  it("shows the request as JSON, runs it, and takes it back into the form", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    fireEvent.change(screen.getByLabelText("Query"), { target: { value: "river" } });
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    const editor = screen.getByLabelText("Search request as JSON") as HTMLTextAreaElement;
    expect(JSON.parse(editor.value)).toEqual({ full_text_search: { query: "river" }, limit: 10 });
    expect(screen.queryByLabelText("Query")).toBeNull();

    fireEvent.change(editor, { target: { value: '{"limit": 1, "search_effort": 0.5}' } });
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    expect(screen.getByRole("alert").textContent).toContain(
      "The form has no fields for part of this request"
    );
    expect(screen.getByLabelText("Search request as JSON")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    await waitFor(() => expect(searches(server)).toEqual([{ limit: 1, search_effort: 0.5 }]));
    // The address names a request written as JSON, and never holds the JSON.
    expect(address()).toBe("/tables/docs/search?mode=json");

    // Running the same JSON again asks the server again, and other JSON runs as it is given.
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    await waitFor(() => expect(searches(server)).toHaveLength(2));
    fireEvent.change(screen.getByLabelText("Search request as JSON"), {
      target: { value: '{"limit": 2}' },
    });
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    await waitFor(() => expect(searches(server)).toHaveLength(3));
    expect(searches(server)[2]).toEqual({ limit: 2 });
    expect(address()).toBe("/tables/docs/search?mode=json");

    fireEvent.change(screen.getByLabelText("Search request as JSON"), {
      target: { value: '{"full_text_search": {"query": "hill"}, "limit": 2}' },
    });
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    expect((screen.getByLabelText("Query") as HTMLInputElement).value).toBe("hill");
    expect((screen.getByLabelText("Limit") as HTMLInputElement).value).toBe("2");

    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    fireEvent.change(screen.getByLabelText("Search request as JSON"), { target: { value: "[" } });
    expect(screen.getByText("Enter the request as one JSON object.")).toBeTruthy();
  });

  it("keeps the JSON of a run out of the address", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    fireEvent.change(screen.getByLabelText("Search request as JSON"), {
      target: { value: '{"full_text_search": {"query": "marker-search-secret"}, "limit": 1}' },
    });
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    await waitFor(() => expect(searches(server)).toHaveLength(1));
    expect(address()).not.toContain("marker-search-secret");
    expect(address()).not.toContain("request=");
  });

  it("shows the JSON editor at an address that names a JSON request, and runs nothing until asked", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?mode=json");
    await ready();
    const editor = screen.getByLabelText("Search request as JSON") as HTMLTextAreaElement;
    expect(searches(server)).toHaveLength(0);
    fireEvent.change(editor, { target: { value: '{"limit":1}' } });
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    const response = await screen.findByRole("list", { name: "Results" });
    expect(within(response).getAllByRole("listitem")).toHaveLength(1);
    expect(searches(server)).toEqual([{ limit: 1 }]);
  });

  it("opens an older address that holds a request's JSON, ignores it, and takes it out", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(
      ROUTES,
      `/tables/docs/search?request=${encodeURIComponent('{"secret":1}')}&view=table`
    );
    await ready();
    await waitFor(() => expect(address()).toBe("/tables/docs/search?view=table"));
    expect(screen.getByText("Run the search to see the documents it matches.")).toBeTruthy();
    expect(searches(server)).toHaveLength(0);
    expect(document.body.textContent).not.toContain("secret");
  });

  it("says a search matched nothing", async () => {
    fakeTablesServer({ docs: { ...DOCS, documents: [] } });
    renderConsole(ROUTES, "/tables/docs/search?q=nothing");
    expect(await screen.findByText("No documents match this search.")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Copy results" })).toBeNull();
  });

  it("says the server refused a search, keeps the form, and runs it again on retry", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    let refuse = true;
    server.override(({ method, path }) =>
      refuse && method === "POST" && path.endsWith("/tables/docs/query")
        ? { status: 422, body: { error: "unsupported_query_request", message: "secret detail" } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/docs/search?q=river&order=title:desc");
    expect(await screen.findByText("Unable to run this search")).toBeTruthy();
    expect(
      screen.getByText(
        "The server did not accept this search. Check the query, the filters, the order and the aggregations."
      )
    ).toBeTruthy();
    // The sentence is the page's own, and what the server said is data under it.
    expect(screen.getByRole("alert").textContent).not.toContain("secret detail");
    expect(screen.getByRole("group", { name: "Server message" }).textContent).toContain(
      "secret detail"
    );
    expect((screen.getByLabelText("Query") as HTMLInputElement).value).toBe("river");
    refuse = false;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("list", { name: "Results" })).toBeTruthy();
  });

  it("shows what the server said about a refused request that was written as JSON", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ method, path }) =>
      method === "POST" && path.endsWith("/tables/docs/query")
        ? { status: 400, body: { error: 'unknown field "limt"' } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/docs/search?mode=json");
    await ready();
    fireEvent.change(screen.getByLabelText("Search request as JSON"), {
      target: { value: '{"limt":1}' },
    });
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    expect(await screen.findByText("Unable to run this search")).toBeTruthy();
    // The sentence is the page's own, and the server's answer is data under it.
    expect(screen.getByRole("alert").textContent).not.toContain("limt");
    const data = screen.getByRole("group", { name: "Server message" });
    expect(JSON.parse(data.textContent ?? "")).toEqual({ error: 'unknown field "limt"' });
    expect(screen.getByRole("button", { name: "Retry" })).toBeTruthy();
  });

  it("does not show the server's answer when a session has ended", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ method, path }) =>
      method === "POST" && path.endsWith("/tables/docs/query")
        ? { status: 401, body: { error: "unauthorized" } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/docs/search");
    fireEvent.change(await screen.findByLabelText("Query"), { target: { value: "river" } });
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    expect(await screen.findByText("Unable to run this search")).toBeTruthy();
    expect(screen.queryByRole("group", { name: "Server message" })).toBeNull();
  });

  it("keeps the request when the view changes, and names the view in the address", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?q=river");
    await screen.findByRole("list", { name: "Results" });
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    const request = await screen.findByRole("group", { name: "Request" });
    expect(JSON.parse(request.textContent ?? "")).toEqual({
      full_text_search: { query: "river" },
      limit: 10,
    });
    expect(screen.getByRole("group", { name: "Response" })).toBeTruthy();
    expect(address()).toBe("/tables/docs/search?q=river&view=raw");
    fireEvent.click(screen.getByRole("radio", { name: "Table" }));
    await screen.findByRole("table", { name: "Results" });
    expect(address()).toBe("/tables/docs/search?q=river&view=table");
    fireEvent.click(screen.getByRole("radio", { name: "List" }));
    await screen.findByRole("list", { name: "Results" });
    expect(address()).toBe("/tables/docs/search?q=river");
  });

  it("has a model write the filters, and uses them when asked", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ method, path }) =>
      method === "POST" && path.endsWith("/agents/query-builder")
        ? {
            status: 200,
            body: {
              query: { term: "river", field: "title" },
              explanation: "Matches the title.",
              confidence: 0.85,
              warnings: ["No field named words was used."],
            },
          }
        : undefined
    );
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    const write = screen.getByRole("button", { name: "Write filters" }) as HTMLButtonElement;
    expect(write.disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Describe a search"), {
      target: { value: "articles about rivers" },
    });
    fireEvent.click(write);
    expect(await screen.findByText("Matches the title.")).toBeTruthy();
    expect(screen.getByText(/High confidence \(85%\)/)).toBeTruthy();
    expect(screen.getByText("No field named words was used.")).toBeTruthy();
    expect(
      server.requests.find((request) => request.path.endsWith("/agents/query-builder"))?.body
    ).toEqual({
      intent: "articles about rivers",
      table: "docs",
      schema_fields: ["title", "words"],
    });

    // The filters the search has now stand beside the ones the model wrote.
    const now = screen.getByRole("group", { name: "Current filters" });
    const proposed = screen.getByRole("group", { name: "Proposed filters" });
    expect(now.textContent).toContain("{}");
    expect(screen.getByText("The search has no filters now.")).toBeTruthy();
    expect(proposed.textContent).toContain('"term": "river"');
    expect(now.compareDocumentPosition(proposed) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Use filters" }));
    expect((screen.getByLabelText("Term") as HTMLInputElement).value).toBe("river");
    expect(screen.queryByText("Matches the title.")).toBeNull();

    // A second proposal is compared with the filters that were just used.
    fireEvent.click(screen.getByRole("button", { name: "Write filters" }));
    await screen.findByText("Matches the title.");
    expect(screen.getByRole("group", { name: "Current filters" }).textContent).toContain(
      '"term": "river"'
    );
    expect(screen.queryByText("The search has no filters now.")).toBeNull();
    expect(screen.getAllByRole("button", { name: "Use filters" })).toHaveLength(1);
  });

  it("says a model could not write the filters", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ path }) =>
      path.endsWith("/agents/query-builder")
        ? { status: 503, body: { error: "no model" } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    fireEvent.change(screen.getByLabelText("Describe a search"), { target: { value: "rivers" } });
    fireEvent.click(screen.getByRole("button", { name: "Write filters" }));
    expect(await screen.findByText("Unable to write filters")).toBeTruthy();
    expect(screen.getByRole("alert").textContent).toContain(
      "The server is busy. Try again in a moment."
    );
    // What the server said is shown as data, and the filters can be asked for again.
    expect(screen.getByRole("group", { name: "Server message" }).textContent).toContain("no model");
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() =>
      expect(
        server.requests.filter((request) => request.path.endsWith("/agents/query-builder"))
      ).toHaveLength(2)
    );
  });

  it("uses the filters the model wrote and runs the search with them", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ method, path }) =>
      method === "POST" && path.endsWith("/agents/query-builder")
        ? { status: 200, body: { query: { term: "river", field: "title" } } }
        : undefined
    );
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    fireEvent.change(screen.getByLabelText("Describe a search"), { target: { value: "rivers" } });
    fireEvent.click(screen.getByRole("button", { name: "Write filters" }));
    fireEvent.click(await screen.findByRole("button", { name: "Use filters and run" }));
    await waitFor(() => expect(searches(server)).toHaveLength(1));
    expect(searches(server)[0]).toEqual({
      filter_query: { term: "river", field: "title" },
      limit: 10,
    });
    expect((screen.getByLabelText("Term") as HTMLInputElement).value).toBe("river");
    expect(address()).toContain("filter=");
  });

  it("states the facts of a run, and copies and exports the result", async () => {
    fakeTablesServer({ docs: DOCS });
    const blobs: Blob[] = [];
    const { createObjectURL, revokeObjectURL } = URL;
    URL.createObjectURL = (blob: Blob) => {
      blobs.push(blob);
      return "blob:results";
    };
    URL.revokeObjectURL = () => {};
    const click = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    renderConsole(ROUTES, "/tables/docs/search?q=water&index=by_meaning");
    await screen.findByRole("list", { name: "Results" });
    expect(screen.getByText("Documents")).toBeTruthy();
    expect(screen.getByText("2 of 2")).toBeTruthy();
    // The model that embedded the query of a semantic search is named.
    expect(screen.getByText("all-minilm")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Copy results" })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Export results as CSV" }));
    fireEvent.click(screen.getByRole("button", { name: "Export results as JSON" }));
    expect(click).toHaveBeenCalledTimes(2);
    expect(await (blobs[0] as Blob).text()).toContain("_id,_score");
    expect(JSON.parse(await (blobs[1] as Blob).text()).hits.hits).toHaveLength(2);
    click.mockRestore();
    URL.createObjectURL = createObjectURL;
    URL.revokeObjectURL = revokeObjectURL;
  });

  it("keeps the fields chosen and the order across runs", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?q=river");
    await screen.findByRole("list", { name: "Results" });
    expect(screen.getByRole("combobox", { name: "Sort results by" }).textContent).toContain(
      "Relevance"
    );
    fireEvent.click(screen.getByRole("combobox", { name: "Visible fields" }));
    fireEvent.click(await screen.findByRole("option", { name: "words" }));
    expect(screen.getByRole("combobox", { name: "Visible fields" }).textContent).toContain(
      "2 of 3 fields"
    );
    fireEvent.change(screen.getByLabelText("Query"), { target: { value: "hill" } });
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/search?q=hill"));
    await screen.findByRole("list", { name: "Results" });
    expect(screen.getByRole("combobox", { name: "Visible fields" }).textContent).toContain(
      "2 of 3 fields"
    );
  });

  it("says beside the run button what running does, and the query says what it takes", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    expect(
      screen.getByText("With no query and no filters, this returns the table's documents.")
    ).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Query"), { target: { value: "river" } });
    expect(screen.getByText("This runs a full-text search.")).toBeTruthy();
    expect((screen.getByLabelText("Query") as HTMLInputElement).placeholder).toBe(
      "Words to search for"
    );
  });

  it("offers the fields of the schema, with each type on hover", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search");
    await ready();
    const add = screen.getByRole("button", { name: "Add field words" });
    expect(add.getAttribute("title")).toBe("integer");
    fireEvent.click(add);
    expect((screen.getByLabelText("Fields to return") as HTMLInputElement).value).toBe("words");
    fireEvent.click(screen.getByRole("button", { name: "Add sort field" }));
    const order = screen.getByRole("list", { name: "Order" });
    fireEvent.click(within(order).getByRole("button", { name: "Sort by field title" }));
    expect((within(order).getByLabelText("Field") as HTMLInputElement).value).toBe("title");
    expect(within(order).queryByRole("button", { name: "Sort by field title" })).toBeNull();
  });

  it("shows all contributions for the same page hit from one dense index", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    const contributions = [
      { position: 1, rank: 1, score: 0.85, contribution: 0.25 },
      { position: 1, rank: 2, score: 0.75, contribution: 0.15 },
    ];
    const result = {
      hits: { total: { value: 1, relation: "exact" }, hits: [{ _id: "doc-a", _score: 0.4 }] },
      profile: { dense_indexes: { by_meaning: { page_hits: 1, contributions } } },
    };
    server.override(({ method, path }) =>
      method === "POST" && path.endsWith("/tables/docs/query")
        ? { status: 200, body: { responses: [result] } }
        : undefined
    );
    const errors = vi.spyOn(console, "error");
    try {
      renderConsole(ROUTES, "/tables/docs/search?q=river&index=by_meaning&trace=1");
      const scores = await screen.findByRole("table", { name: "Vector scores before reranking" });
      expect(within(scores).getAllByText("doc-a")).toHaveLength(2);
      expect(within(scores).getAllByText("by_meaning")).toHaveLength(2);
      expect(errors.mock.calls.flat().join(" ")).not.toMatch(/same key/i);
    } finally {
      errors.mockRestore();
    }
  });

  it("shows the trace under the documents", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?q=river&trace=1");
    await screen.findByRole("list", { name: "Results" });
    expect(
      screen.getByRole("checkbox", { name: "Include a trace of how the search was run" })
    ).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Trace" })).toBeTruthy();
  });

  it("resets the request to an empty form", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search?q=river");
    await screen.findByRole("list", { name: "Results" });
    fireEvent.click(screen.getByRole("button", { name: "Reset request" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/search"));
    expect((screen.getByLabelText("Query") as HTMLInputElement).value).toBe("");
    expect(screen.getByText("Run the search to see the documents it matches.")).toBeTruthy();
  });

  it("shows a search that only reads the table again when the history returns to it", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    renderConsole(WITH_HISTORY, "/tables/docs/search?q=river");
    await screen.findByRole("list", { name: "Results" });
    expect(searches(server)).toHaveLength(1);
    fireEvent.change(screen.getByLabelText("Query"), { target: { value: "hill" } });
    fireEvent.click(await ready());
    await waitFor(() => expect(searches(server)).toHaveLength(2));
    expect(address()).toBe("/tables/docs/search?q=hill");

    fireEvent.click(screen.getByRole("button", { name: "Go back" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/search?q=river"));
    await waitFor(() =>
      expect((screen.getByLabelText("Query") as HTMLInputElement).value).toBe("river")
    );
    // The result the page had is shown again, without asking the server again.
    expect(screen.getByRole("list", { name: "Results" })).toBeTruthy();
    await moment();
    expect(searches(server)).toHaveLength(2);
  });

  it("waits for the person before it runs a request with a model of its own again", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    const reranked = {
      full_text_search: { query: "river" },
      reranker: { provider: "ollama", model: "mock-rerank", field: "title" },
      limit: 2,
    };
    renderConsole(WITH_HISTORY, "/tables/docs/search");
    await ready();
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    fireEvent.change(screen.getByLabelText("Search request as JSON"), {
      target: { value: JSON.stringify(reranked) },
    });
    fireEvent.click(await ready());
    await waitFor(() => expect(searches(server)).toHaveLength(1));
    expect(address()).toBe("/tables/docs/search?mode=json");

    fireEvent.click(screen.getByRole("button", { name: "Go back" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/search"));
    fireEvent.click(screen.getByRole("button", { name: "Go forward" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/search?mode=json"));
    // The request is on the page, and nothing is sent until the person runs it.
    await waitFor(() =>
      expect(
        JSON.parse((screen.getByLabelText("Search request as JSON") as HTMLTextAreaElement).value)
      ).toEqual(reranked)
    );
    await moment();
    expect(searches(server)).toHaveLength(1);
    expect(screen.queryByRole("list", { name: "Results" })).toBeNull();

    fireEvent.click(await ready());
    await waitFor(() => expect(searches(server)).toHaveLength(2));
    expect(searches(server)[1]).toEqual(reranked);
  });

  it("offers a retry when the table's indexes cannot be loaded", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ method, path }) =>
      method === "GET" && path.endsWith("/tables/docs/indexes") ? { status: 500 } : undefined
    );
    renderConsole(ROUTES, "/tables/docs/search");
    expect(await screen.findByText("Unable to load this table's indexes")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Run search" })).toBeNull();
  });

  it("says a table is not there", async () => {
    fakeTablesServer({});
    renderConsole(ROUTES, "/tables/gone/search");
    expect(await screen.findByRole("heading", { name: "Table not found" })).toBeTruthy();
  });
});

describe("Search component", () => {
  function part(name: string): HTMLElement | null {
    return document.querySelector(`[data-part="${name}"]`);
  }
  function props(name: string): Record<string, unknown> {
    return JSON.parse((part(name) as HTMLElement).dataset.props ?? "{}");
  }

  it("runs as the form changes, keeps the component in the address, and shows its code", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search/component");
    await screen.findByRole("heading", { level: 1, name: "Search component" });
    // There is no build step: the page runs when a field changes.
    expect(screen.queryByRole("button", { name: "Build component" })).toBeNull();
    expect(screen.getByText("Enter a field to search.")).toBeTruthy();
    expect(screen.getByText(/the component is shown here to try/)).toBeTruthy();

    const add = screen.getByRole("button", { name: "Add title to Search fields" });
    // The field's type is shown on hover.
    expect(add.getAttribute("title")).toBe("string");
    fireEvent.click(add);
    expect((screen.getByLabelText("Search fields") as HTMLInputElement).value).toBe("title");
    await waitFor(() => expect(part("Antfly")).toBeTruthy());
    expect(props("Antfly")).toMatchObject({
      url: `${window.location.origin}/db/v1`,
      table: "docs",
    });
    expect(address()).toContain("/tables/docs/search/component?component=");

    fireEvent.click(screen.getByRole("button", { name: "Add facet" }));
    fireEvent.change(screen.getByLabelText("Facet title"), { target: { value: "Words" } });
    fireEvent.click(screen.getByRole("button", { name: "Facet on field words" }));
    await waitFor(() => expect(document.querySelectorAll('[data-part="Facet"]')).toHaveLength(1));
    expect(props("Results")).toMatchObject({ fields: ["title"], itemsPerPage: 10 });
    // The facts of the component stand above it.
    const facts = screen
      .getByText("Search fields", { selector: "dt" })
      .closest("dl") as HTMLElement;
    expect(facts.textContent).toContain("Text");
    expect(facts.textContent).toContain("Facets1");

    fireEvent.click(screen.getByRole("radio", { name: "Code" }));
    const code = await screen.findByRole("group", { name: "React code" });
    expect(code.textContent).toContain('fields={["title"]}');
    expect(code.textContent).toContain('placeholder={"Filter Words..."}');
    expect(address()).toContain("view=code");
    expect(screen.getByRole("button", { name: "Copy code" })).toBeTruthy();

    // The code stays while the form cannot build a component, and follows it again once it can.
    fireEvent.change(screen.getByLabelText("Search fields"), { target: { value: "" } });
    expect(screen.getByText("Enter a field to search.")).toBeTruthy();
    expect(screen.getByRole("group", { name: "React code" }).textContent).toContain(
      'fields={["title"]}'
    );
    fireEvent.change(screen.getByLabelText("Search fields"), { target: { value: "words" } });
    await waitFor(() =>
      expect(screen.getByRole("group", { name: "React code" }).textContent).toContain(
        'fields={["words"]}'
      )
    );
  });

  it("builds the component once a person pauses typing, and announces only the built one", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/search/component");
    await screen.findByRole("heading", { level: 1, name: "Search component" });
    const line = document.querySelector('[data-slot="workbench-run"]') as HTMLElement;
    expect(line.textContent).toBe("Enter a field to search.");
    // The line changes as the form is filled in, so it is not read out at each key.
    expect(line.hasAttribute("role")).toBe(false);
    vi.useFakeTimers();
    try {
      const fields = screen.getByLabelText("Search fields");
      for (const typed of ["t", "ti", "tit", "titl", "title"]) {
        fireEvent.change(fields, { target: { value: typed } });
        act(() => vi.advanceTimersByTime(100));
      }
      // Nothing is built while the person is still typing.
      expect(address()).toBe("/tables/docs/search/component");
      act(() => vi.advanceTimersByTime(400));
    } finally {
      vi.useRealTimers();
    }
    await waitFor(() => expect(part("Antfly")).toBeTruthy());
    expect(props("Results")).toMatchObject({ fields: ["title"] });
    const announced = document.querySelector('[data-slot="workbench-announcement"]');
    expect(announced?.textContent).toBe("A text search of docs.");
  });

  it("keeps what was typed into the preview when the form changes", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(
      ROUTES,
      `/tables/docs/search/component?component=${encodeURIComponent(JSON.stringify({ searchFields: "title" }))}`
    );
    // The address takes the whole component the form builds from it.
    await waitFor(() => expect(address()).toContain("showFacets"));
    const query = await screen.findByLabelText("Preview query");
    fireEvent.change(query, { target: { value: "cold river" } });
    fireEvent.change(screen.getByLabelText("Search fields"), { target: { value: "title, words" } });
    await waitFor(() => expect(props("Results")).toMatchObject({ fields: ["title", "words"] }));
    // The component was built again, and its query box starts at what was typed.
    expect(screen.getByLabelText("Preview query")).not.toBe(query);
    expect((screen.getByLabelText("Preview query") as HTMLInputElement).value).toBe("cold river");
  });

  it("shows the component as it is built in the Raw view", async () => {
    fakeTablesServer({ docs: DOCS });
    const component = JSON.stringify({ searchFields: "title" });
    renderConsole(
      ROUTES,
      `/tables/docs/search/component?component=${encodeURIComponent(component)}&view=raw`
    );
    const request = await screen.findByRole("group", { name: "Request" });
    expect(JSON.parse(request.textContent ?? "")).toMatchObject({
      table: "docs",
      searchFields: ["title"],
    });
  });

  it("resets the component to an empty form", async () => {
    fakeTablesServer({ docs: DOCS });
    const component = JSON.stringify({ searchFields: "title" });
    renderConsole(
      ROUTES,
      `/tables/docs/search/component?component=${encodeURIComponent(component)}`
    );
    await waitFor(() => expect(part("Antfly")).toBeTruthy());
    fireEvent.click(screen.getByRole("button", { name: "Reset component" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/search/component"));
    expect((screen.getByLabelText("Search fields") as HTMLInputElement).value).toBe("");
    expect(part("Antfly")).toBeNull();
  });

  it("restores the component from the address", async () => {
    fakeTablesServer({ docs: DOCS });
    const component = JSON.stringify({
      semantic: true,
      vectorIndexes: ["by_meaning"],
      limit: "7",
      showFacets: false,
    });
    renderConsole(
      ROUTES,
      `/tables/docs/search/component?component=${encodeURIComponent(component)}&view=code`
    );
    const code = await screen.findByRole("group", { name: "React code" });
    expect(code.textContent).toContain('semanticIndexes={["by_meaning"]}');
    expect((screen.getByLabelText("Result limit") as HTMLInputElement).value).toBe("7");
    expect(screen.getByText("A semantic search has no pages.")).toBeTruthy();
  });

  it("says a table has no vector index for a semantic component", async () => {
    fakeTablesServer({ docs: { ...DOCS, indexes: { full_text_index_v1: { type: "full_text" } } } });
    const component = JSON.stringify({ semantic: true });
    renderConsole(
      ROUTES,
      `/tables/docs/search/component?component=${encodeURIComponent(component)}`
    );
    await screen.findByRole("heading", { level: 1, name: "Search component" });
    expect(screen.getByText(/This table has no vector index/)).toBeTruthy();
    expect(screen.getByText("Choose a vector index to search.")).toBeTruthy();
  });
});
