import type { IndexStatus, QueryResult, TableStatus } from "@antfly/sdk";
import { describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  addField,
  aggregationOutcomes,
  aggregationRows,
  aggregationsRequest,
  defaultResultOrder,
  emptySearchForm,
  formatSearchTime,
  formOfRequest,
  formProblem,
  fullTextIndexes,
  hitPreview,
  newAggregationRow,
  newOrderRow,
  orderHits,
  readSearchDraft,
  readSearchView,
  requestOfForm,
  requestOfJson,
  resultFields,
  resultsCsv,
  type SearchContext,
  type SearchForm,
  schemaFields,
  searchCount,
  searchErrorMessage,
  searchKind,
  searchModels,
  searchOnlyReadsServer,
  searchParamsOfDraft,
  searchPath,
  searchRefusalData,
  searchRequestKey,
  searchSummary,
  splitFields,
  vectorIndexes,
  withLiveIndexes,
} from "./search";
import { groupFromQuery, queryFromGroup } from "./search-filters";

const TABLE = {
  name: "docs",
  schema: {
    version: 1,
    document_schemas: {
      article: {
        schema: {
          type: "object",
          properties: {
            title: { type: "string", "x-antfly-types": ["text", "keyword"] },
            body: { type: "string" },
            vector: { type: "array", "x-antfly-types": ["embedding"] },
            secret: { type: "string", "x-antfly-index": false },
            name: { type: "string", "x-antfly-types": ["search_as_you_type"] },
          },
        },
      },
    },
  },
} as unknown as TableStatus;

const INDEXES = [
  { config: { name: "full_text_index_v1", type: "full_text" } },
  { config: { name: "by_meaning", type: "embeddings", embedder: { model: "all-minilm" } } },
  { config: { name: "links", type: "graph" } },
] as unknown as IndexStatus[];

const CONTEXT: SearchContext = { table: TABLE, indexes: INDEXES };

function form(change: Partial<SearchForm> = {}): SearchForm {
  return { ...emptySearchForm(), ...change };
}

describe("the fields and indexes of a table", () => {
  it("offers each way a field is indexed, and leaves out what cannot be searched", () => {
    const fields = schemaFields(TABLE);
    expect(fields.returnable).toEqual(["body", "name", "title"]);
    expect(fields.searchable).toEqual([
      { name: "body", label: "body" },
      { name: "name", label: "name (text)" },
      { name: "name__2gram", label: "name (as you type)" },
      { name: "title", label: "title (text)" },
      { name: "title__keyword", label: "title (keyword)" },
    ]);
    expect(fields.types.title).toBe("string, indexed as text and keyword");
    expect(fields.types.title__keyword).toBe("string, indexed as text and keyword");
    expect(fields.types.body).toBe("string");
    expect(fields.types.name__2gram).toBe("string, indexed as search as you type");
    expect(schemaFields(null)).toEqual({ searchable: [], returnable: [], types: {} });
  });

  it("names a vector index with its model", () => {
    expect(vectorIndexes(INDEXES)).toEqual([
      { name: "by_meaning", label: "by_meaning (all-minilm)", metric: "l2_squared" },
    ]);
    expect(fullTextIndexes(INDEXES)).toEqual([
      { name: "full_text_index_v1", label: "full_text_index_v1" },
    ]);
  });

  it("drops an index the table no longer has", () => {
    const held = form({ vectorIndexes: ["by_meaning", "gone"], fullTextIndex: "old" });
    expect(withLiveIndexes(held, INDEXES)).toMatchObject({
      vectorIndexes: ["by_meaning"],
      fullTextIndex: "",
    });
    const kept = form({ vectorIndexes: ["by_meaning"] });
    expect(withLiveIndexes(kept, INDEXES)).toBe(kept);
  });
});

describe("the request of the form", () => {
  it("is a match of every document when the form is empty", () => {
    expect(requestOfForm(form(), CONTEXT)).toEqual({ request: { limit: 10 }, needs: null });
    expect(searchKind(form())).toBe("browse");
  });

  it("keeps each cutoff with its index through JSON and the address", () => {
    const context = {
      ...CONTEXT,
      indexes: [
        ...INDEXES,
        {
          config: { name: "frames", type: "embeddings", distance_metric: "cosine" },
        } as unknown as IndexStatus,
      ],
    };
    const draft = form({
      query: "headshot",
      vectorIndexes: ["frames", "by_meaning"],
      thresholds: { frames: "0.70" },
    });
    const { request, needs } = requestOfForm(draft, context);
    expect(needs).toBeNull();
    expect(request.index_distance_bounds).toEqual({ frames: { max_distance: 0.3 } });
    expect(searchOnlyReadsServer(request)).toBe(true);
    const restored = formOfRequest(request, context);
    expect(restored.form?.thresholds).toEqual({ frames: "0.7" });
    const fromLink = readSearchDraft(searchParamsOfDraft({ mode: "form", form: draft }));
    expect(fromLink?.mode === "form" && fromLink.form.thresholds).toEqual(draft.thresholds);
    expect(
      requestOfForm({ ...draft, thresholds: { frames: "1", by_meaning: "0" } }, context).request
        .index_distance_bounds
    ).toEqual({ frames: { max_distance: 0 }, by_meaning: { max_distance: 0 } });
    expect(requestOfForm({ ...draft, thresholds: { frames: "1.1" } }, context).needs).toContain(
      "frames"
    );
    expect(
      requestOfForm({ ...draft, vectorIndexes: ["by_meaning"] }, context).request
        .index_distance_bounds
    ).toBeUndefined();
  });

  it("is a full-text search with a query, and a semantic search with a vector index", () => {
    expect(requestOfForm(form({ query: "river" }), CONTEXT).request).toEqual({
      full_text_search: { query: "river" },
      limit: 10,
    });
    expect(
      requestOfForm(form({ query: "river", vectorIndexes: ["by_meaning"], offset: "5" }), CONTEXT)
        .request
    ).toEqual({ semantic_search: "river", indexes: ["by_meaning"], limit: 10 });
    expect(searchKind(form({ query: "river", vectorIndexes: ["by_meaning"] }))).toBe("semantic");
  });

  it("carries the fields, the filter, the limit, the offset, the order, the aggregations and the trace", () => {
    const aggregation = {
      ...newAggregationRow(),
      name: "by_category",
      field: "category",
      size: "5",
    };
    const ranges = {
      ...newAggregationRow(),
      name: "lengths",
      type: "range" as const,
      field: "words",
      ranges: [{ id: "r", name: "short", from: "", to: "100" }],
    };
    const held = form({
      fields: "title, body,title",
      filter: groupFromQuery({ term: "river", field: "category" }),
      limit: "5",
      offset: "10",
      order: [{ ...newOrderRow(), field: "words", descending: true }],
      aggregations: [aggregation, ranges],
      trace: true,
    });
    expect(requestOfForm(held, CONTEXT)).toEqual({
      needs: null,
      request: {
        fields: ["title", "body"],
        filter_query: { term: "river", field: "category" },
        limit: 5,
        offset: 10,
        order_by: [{ field: "words", desc: true }],
        aggregations: {
          by_category: { type: "terms", field: "category", size: 5 },
          lengths: { type: "range", field: "words", ranges: [{ name: "short", to: 100 }] },
        },
        profile: true,
      },
    });
    expect(searchKind(held)).toBe("filter");
  });

  it("says what the form still needs", () => {
    expect(formProblem(form({ limit: "0" }))).toBe("Enter the limit as a whole number above zero.");
    expect(formProblem(form({ offset: "-1" }))).toBe("Enter the offset as a whole number.");
    expect(formProblem(form({ order: [newOrderRow()] }))).toBe(
      "Enter a field for every sort field."
    );
    expect(formProblem(form({ aggregations: [newAggregationRow()] }))).toBe(
      "Enter a name for every aggregation."
    );
    const named = { ...newAggregationRow(), name: "a", field: "f" };
    expect(formProblem(form({ aggregations: [named, { ...named, id: "other" }] }))).toBe(
      "Give every aggregation its own name."
    );
    expect(formProblem(form({ aggregations: [{ ...named, type: "range" }] }))).toBe(
      "Enter a name for every range."
    );
    expect(formProblem(form({ aggregations: [named] }))).toBeNull();
  });

  it("reads the aggregations of a request, and refuses the ones the form has no fields for", () => {
    const aggregations = {
      by_day: { type: "date_histogram", field: "day", calendar_interval: "week" },
      spread: { type: "histogram", field: "words", interval: 50 },
      when: { type: "date_range", field: "day", date_ranges: [{ name: "old", to: "2020-01-01" }] },
      total: { type: "sum", field: "words" },
    };
    const rows = aggregationRows(aggregations);
    expect(rows).toHaveLength(4);
    expect(aggregationsRequest(rows ?? [])).toEqual(aggregations);
    expect(aggregationRows({ a: { type: "geohash_grid", field: "at" } })).toBeNull();
    expect(
      aggregationRows({ a: { type: "terms", field: "f", size: 3, sub_aggregations: {} } })
    ).toBeNull();
  });
});

describe("a request that only reads the server", () => {
  it("is any request the form builds: full-text, semantic and hybrid", () => {
    const form = (patch: Partial<SearchForm>) =>
      requestOfForm({ ...emptySearchForm(), ...patch }, CONTEXT).request;
    expect(searchOnlyReadsServer(form({ query: "river" }))).toBe(true);
    expect(searchOnlyReadsServer(form({ query: "river", vectorIndexes: ["by_meaning"] }))).toBe(
      true
    );
    expect(
      searchOnlyReadsServer({
        full_text_search: { query: "river" },
        semantic_search: "river",
        indexes: ["by_meaning"],
        filter_query: { term: "a", field: "title" },
        order_by: [{ field: "title", desc: true }],
        aggregations: {},
        profile: true,
        limit: 3,
      })
    ).toBe(true);
  });

  it("is not a request with a generator, an answer, a reranker, an evaluation or a part it does not know", () => {
    const base = { full_text_search: { query: "river" }, limit: 3 };
    for (const part of [
      { generator: { provider: "openai", model: "gpt-4.1" } },
      { answer: { generator: { provider: "ollama", model: "m" } } },
      { reranker: { provider: "ollama", model: "mock-rerank" } },
      { rerank: [{ model: "mock-rerank" }] },
      { evaluate: { judge: { provider: "openai", model: "m" } } },
      { embedding_template: "{{query}}" },
      { foreign_sources: { orders: {} } },
      { something_new: true },
    ]) {
      expect(searchOnlyReadsServer({ ...base, ...part } as never)).toBe(false);
    }
  });
});

describe("a request written as JSON", () => {
  it("is taken up by the form when the form sends the same request back", () => {
    const request = {
      full_text_search: { query: "river" },
      filter_query: { must: { conjuncts: [{ term: "a" }] } },
      order_by: [{ field: "words", desc: false }],
      limit: 4,
    };
    const taken = formOfRequest(request, CONTEXT);
    expect(taken.form).toMatchObject({ query: "river", limit: "4" });
    expect(taken.form && requestOfForm(taken.form, CONTEXT).request).toEqual(request);
  });

  it("is refused by the form when part of it would be lost", () => {
    expect(formOfRequest({ limit: 4, search_effort: 0.5 }, CONTEXT).refused).toContain(
      "The form has no fields for part of this request"
    );
    expect(
      formOfRequest(
        { limit: 4, aggregations: { a: { type: "geohash_grid", field: "at" } } },
        CONTEXT
      ).refused
    ).toBeTruthy();
  });

  it("must be one JSON object", () => {
    expect(requestOfJson("[1]", CONTEXT)).toEqual({
      request: null,
      needs: "Enter the request as one JSON object.",
    });
    expect(requestOfJson('{"limit": 2}', CONTEXT)).toEqual({ request: { limit: 2 }, needs: null });
  });
});

describe("the request in the address", () => {
  it("holds no request before the first run", () => {
    expect(readSearchDraft(new URLSearchParams("view=table"))).toBeNull();
    expect(searchPath("docs")).toBe("/tables/docs/search");
  });

  it("holds the form, and reads it back", () => {
    const held = form({
      query: "cold river",
      vectorIndexes: ["by_meaning", "other"],
      fullTextIndex: "named",
      fields: "title, body",
      filter: groupFromQuery({ must: { conjuncts: [{ match: "a", field: "title" }] } }),
      limit: "5",
      offset: "2",
      order: [{ id: "o", field: "words", descending: true }],
      aggregations: [{ ...newAggregationRow(), name: "by", field: "category", size: "3" }],
      trace: true,
    });
    const params = searchParamsOfDraft({ mode: "form", form: held });
    expect(params.get("q")).toBe("cold river");
    expect(params.getAll("index")).toEqual(["by_meaning", "other"]);
    expect(params.get("order")).toBe("words:desc");
    const read = readSearchDraft(new URLSearchParams(params.toString()));
    expect(read?.mode).toBe("form");
    const back = read?.mode === "form" ? read.form : form();
    expect(requestOfForm(back, CONTEXT)).toEqual(requestOfForm(held, CONTEXT));
    expect(queryFromGroup(back.filter)).toEqual(queryFromGroup(held.filter));
    expect(back).toMatchObject({ fullTextIndex: "named", fields: "title, body", trace: true });
  });

  it("names the query even when it is empty, so a search of every document can be linked to", () => {
    const path = searchPath("docs", { mode: "form", form: form() }, "table");
    expect(path).toBe("/tables/docs/search?q=&view=table");
    expect(readSearchDraft(new URLSearchParams("q="))?.mode).toBe("form");
  });

  it("names a request written as JSON, and never holds its JSON", () => {
    const json = '{"full_text_search": {"query": "marker-search-json"}}';
    const params = searchParamsOfDraft({ mode: "json", json });
    expect(params.toString()).toBe("mode=json");
    expect(params.toString()).not.toContain("marker-search-json");
    expect(readSearchDraft(params, null)).toBeNull();
    expect(readSearchDraft(params, json)).toEqual({ mode: "json", json });
  });

  it("ignores the JSON an older address held", () => {
    const params = new URLSearchParams(`request=${encodeURIComponent('{"limit":2}')}`);
    expect(readSearchDraft(params, null)).toBeNull();
    expect(searchRequestKey(params)).toBe("");
  });

  it("tells two requests apart without the view", () => {
    expect(searchRequestKey(new URLSearchParams("q=a&view=json"))).toBe(
      searchRequestKey(new URLSearchParams("view=table&q=a"))
    );
    expect(searchRequestKey(new URLSearchParams("q=a"))).not.toBe(
      searchRequestKey(new URLSearchParams("q=b"))
    );
  });

  it("reads the view, and takes the list for one it does not have", () => {
    expect(readSearchView(new URLSearchParams("view=table"))).toBe("table");
    expect(readSearchView(new URLSearchParams("view=raw"))).toBe("raw");
    // The JSON view of an older address is the raw view.
    expect(readSearchView(new URLSearchParams("view=json"))).toBe("raw");
    // The trace is shown under the documents.
    expect(readSearchView(new URLSearchParams("view=trace"))).toBe("list");
    expect(readSearchView(new URLSearchParams("view=cards"))).toBe("list");
  });
});

describe("a result", () => {
  const result = {
    took: 3,
    hits: {
      total: { value: 41, relation: "exact" },
      hits: [
        { _id: "b", _score: 1, _source: { title: "B", tags: ["x"] } },
        { _id: "a", _score: 2, _source: { title: 'A "quoted"', words: 7 } },
      ],
    },
    aggregations: {
      by: {
        buckets: [
          { key: "x", doc_count: 3 },
          { key: "1", key_as_string: "one", doc_count: 1 },
        ],
      },
      total: { value: 19.456 },
      spread: { count: 2, min: 1, max: 9, sum: 10, avg: 5 },
    },
  } as unknown as QueryResult;

  it("is summed up in one line", () => {
    expect(searchSummary(result)).toBe("2 of 41 matching documents, in 3 ms.");
    expect(
      searchSummary({
        hits: { total: { value: 1, relation: "gte" }, hits: [{ _id: "a", _score: 1 }] },
      } as QueryResult)
    ).toBe("1 of at least 1 matching document.");
    expect(formatSearchTime(0)).toBe("under 1 ms");
    expect(formatSearchTime(1500)).toBe("1.5 s");
  });

  it("names its fields and orders its hits", () => {
    expect(resultFields(result)).toEqual(["tags", "title", "words"]);
    const hits = result.hits?.hits ?? [];
    expect(orderHits(hits, "relevance").map((hit) => hit._id)).toEqual(["a", "b"]);
    expect(orderHits(hits, "key").map((hit) => hit._id)).toEqual(["a", "b"]);
    expect(orderHits(hits, "returned").map((hit) => hit._id)).toEqual(["b", "a"]);
    expect(hitPreview(hits[0] as never)).toBe("B");
    expect(hitPreview({ _id: "c", _score: 0, _source: { words: 3 } })).toBeNull();
  });

  it("is exported as CSV with every field quoted", () => {
    expect(resultsCsv(result)).toBe(
      '_id,_score,tags,title,words\n"b",1,"[""x""]","B",\n"a",2,,"A ""quoted""","7"'
    );
  });

  it("shapes its aggregations as buckets and measures", () => {
    expect(aggregationOutcomes(result)).toEqual([
      {
        name: "by",
        kind: "buckets",
        buckets: [
          { label: "x", count: 3 },
          { label: "one", count: 1 },
        ],
      },
      { name: "total", kind: "measures", measures: [{ label: "Value", value: 19.456 }] },
      {
        name: "spread",
        kind: "measures",
        measures: [
          { label: "Count", value: 2 },
          { label: "Lowest", value: 1 },
          { label: "Highest", value: 9 },
          { label: "Sum", value: 10 },
          { label: "Average", value: 5 },
        ],
      },
    ]);
  });
});

describe("words", () => {
  it("reads the fields typed with commas", () => {
    expect(splitFields(" title, body ,,title")).toEqual(["title", "body"]);
    expect(addField("title", "body")).toBe("title, body");
    expect(addField("title, ", "title")).toBe("title");
  });

  it("chooses the sentence of a failure by its status, and never shows the server's text", () => {
    const refusal = (status: number) => new ApiRequestError("unsupported query filter", status);
    expect(searchErrorMessage("search", refusal(422))).toContain("did not accept this search");
    expect(searchErrorMessage("search", refusal(400))).toContain("did not accept this search");
    expect(searchErrorMessage("search", refusal(404))).toContain("no longer exists");
    expect(searchErrorMessage("search", refusal(403))).toContain("not allowed");
    expect(searchErrorMessage("search", refusal(500))).toBe(
      "The search could not be run. Retry in a moment."
    );
    expect(searchErrorMessage("describe", refusal(422))).toContain(
      "Describe the search another way"
    );
    expect(searchErrorMessage("describe", refusal(503))).toBe(
      "The server is busy. Try again in a moment."
    );
  });
});

describe("the facts of a run", () => {
  it("counts the documents shown and the documents matched", () => {
    const hits = [{ _id: "a" }, { _id: "b" }];
    expect(searchCount({ hits: { hits, total: { value: 41, relation: "eq" } } } as never)).toBe(
      "2 of 41"
    );
    expect(searchCount({ hits: { hits, total: { value: 1000, relation: "gte" } } } as never)).toBe(
      "2 of at least 1,000"
    );
  });

  it("names the model that embedded the query of a semantic search", () => {
    const semantic = requestOfForm(form({ query: "ada", vectorIndexes: ["by_meaning"] }), CONTEXT);
    expect(searchModels(semantic.request, INDEXES)).toBe("all-minilm");
    const fullText = requestOfForm(form({ query: "ada" }), CONTEXT);
    expect(searchModels(fullText.request, INDEXES)).toBeNull();
  });

  it("orders by relevance unless the request names an order", () => {
    expect(defaultResultOrder(requestOfForm(form(), CONTEXT).request)).toBe("relevance");
    expect(defaultResultOrder({ order_by: [{ field: "year" }] } as never)).toBe("returned");
  });
});

describe("what the server said", () => {
  it("is kept for a refused request and for a server error, but not for a sign-in", () => {
    const refused = Object.assign(new Error("bad"), { status: 400, body: "field nope unknown" });
    expect(searchRefusalData(refused)).toContain("field nope unknown");
    const failed = Object.assign(new Error("boom"), { status: 500, body: "index closed" });
    expect(searchRefusalData(failed)).toBe("index closed");
    const signIn = Object.assign(new Error("who"), { status: 401, body: "token expired" });
    expect(searchRefusalData(signIn)).toBeNull();
  });
});
