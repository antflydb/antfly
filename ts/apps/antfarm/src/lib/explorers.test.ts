import { describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  chunkedIn,
  chunkerConfigurationJson,
  chunkerSettings,
  chunkingParams,
  chunkNumbers,
  defaultChunkingForm,
  defaultEmbeddingForm,
  defaultRerankingForm,
  documentPreview,
  documentText,
  embeddingExplorerPath,
  embeddingJson,
  embeddingParams,
  embeddingRequest,
  embeddingRows,
  explorerErrorMessage,
  explorerFailureData,
  FIXED_CHUNKER,
  findRequest,
  movedStatus,
  pickedDocuments,
  readChunkingForm,
  readEmbeddingForm,
  readRerankingForm,
  readView,
  rerankedIn,
  rerankingParams,
  rerankingRows,
  rerankingSearch,
  rerankingStep,
  searchOrderRows,
  TEXT_ADDRESS_LIMIT,
  textChunks,
  textRequest,
  textSize,
} from "./explorers";

describe("the embedding explorer's request", () => {
  it("says what is missing before it can run", () => {
    expect(embeddingRequest(defaultEmbeddingForm("")).needs).toBe("Choose a vector index.");
    expect(embeddingRequest(defaultEmbeddingForm("by_meaning")).needs).toBe("Enter a query.");
    expect(embeddingRequest({ index: "by_meaning", query: "ants", limit: "500" }).needs).toContain(
      "from 1 to 100"
    );
  });

  it("is a semantic search of one index, and goes to the address and back", () => {
    const form = { index: "by_meaning", query: " ants ", limit: "5" };
    expect(embeddingRequest(form).request).toEqual({
      semantic_search: "ants",
      indexes: ["by_meaning"],
      limit: 5,
    });
    const params = embeddingParams(form);
    expect(params.toString()).toBe("q=ants&index=by_meaning&limit=5");
    expect(readEmbeddingForm(params)).toEqual({ index: "by_meaning", query: "ants", limit: "5" });
    expect(readEmbeddingForm(new URLSearchParams("index=by_meaning"))).toBeNull();
    expect(embeddingExplorerPath("docs", form, "raw")).toBe(
      "/tables/docs/explore/embeddings?q=ants&index=by_meaning&limit=5&view=raw"
    );
  });

  it("ranks its rows and shows each score as a share of the highest", () => {
    const rows = embeddingRows([
      { _id: "a", _score: 0.8, _source: { title: "First" }, _index_scores: { by_meaning: 0.8 } },
      { _id: "b", _score: 0.4, _source: {} },
    ] as never);
    expect(rows.map((row) => [row.rank, row.key, row.share])).toEqual([
      [1, "a", 1],
      [2, "b", 0.5],
    ]);
    expect(rows[0]?.preview).toEqual({ title: "First", fields: [] });
    expect(rows[0]?.rawScores).toEqual({ _score: 0.8, _index_scores: { by_meaning: 0.8 } });
    expect(JSON.parse(embeddingJson(rows))[0]).toEqual({
      rank: 1,
      key: "a",
      score: 0.8,
      index_scores: { by_meaning: 0.8 },
    });
  });
});

describe("the reranking explorer's request", () => {
  it("searches first, by words when no index is chosen, and needs a model to rerank", () => {
    expect(rerankingSearch(defaultRerankingForm("", "")).needs).toBe("Enter a query.");
    const form = { index: "", query: "q", model: "", field: " body ", limit: "3" };
    expect(rerankingSearch(form).request).toEqual({
      full_text_search: { query: "q" },
      limit: 3,
    });
    expect(rerankingStep(form).needs).toBe("Choose a reranking model.");
    expect(rerankingStep({ ...form, model: "reranker" }).request).toEqual({
      query: "q",
      model: "reranker",
      field: "body",
    });
    expect(rerankingSearch({ ...form, limit: "80" }).needs).toContain("from 1 to 50");
  });

  it("goes to the address and back, and names the second step once it has run", () => {
    const form = { index: "by_meaning", query: "q", model: "a/b", field: "body", limit: "3" };
    const params = rerankingParams(form);
    expect(params.toString()).toBe("q=q&index=by_meaning&model=a%2Fb&field=body&limit=3");
    expect(readRerankingForm(params)).toEqual(form);
    expect(rerankedIn(params)).toBe(false);
    const reranked = rerankingParams(form, true);
    expect(rerankedIn(reranked)).toBe(true);
    expect(readRerankingForm(reranked)).toEqual(form);
  });

  it("orders documents by the model's score and says how far each moved", () => {
    const hits = [
      { _id: "a", _score: 3, _source: {} },
      { _id: "b", _score: 2, _source: {} },
      { _id: "c", _score: 1, _source: {} },
    ] as never;
    expect(searchOrderRows(hits).map((row) => [row.key, row.position, row.share])).toEqual([
      ["a", 1, 1],
      ["b", 2, 2 / 3],
      ["c", 3, 1 / 3],
    ]);
    const rows = rerankingRows(hits, [0.1, 0.9, 0.5]);
    expect(rows.map((row) => [row.key, row.position, row.searchPosition, row.moved])).toEqual([
      ["b", 1, 2, 1],
      ["c", 2, 3, 1],
      ["a", 3, 1, -2],
    ]);
    expect(rows[2]?.searchShare).toBe(1);
    expect(movedStatus(2)).toEqual({ kind: "ok", label: "Up 2" });
    expect(movedStatus(-1)).toEqual({ kind: "error", label: "Down 1" });
    expect(movedStatus(0)).toEqual({ kind: "neutral", label: "Same" });
  });
});

describe("the chunking explorer's request", () => {
  it("finds documents by a query, or names one by its key", () => {
    expect(findRequest(defaultChunkingForm()).needs).toBe("Enter a query or a document key.");
    expect(findRequest({ ...defaultChunkingForm(), query: "ants" }).request).toEqual({
      search: { full_text_search: { query: "ants" }, limit: 3 },
      key: "",
    });
    expect(findRequest({ ...defaultChunkingForm(), key: "doc-1" }).request).toEqual({
      search: null,
      key: "doc-1",
    });
    expect(chunkerSettings(defaultChunkingForm()).settings).toEqual({
      model: FIXED_CHUNKER,
      text: { target_tokens: 500, overlap_tokens: 50, separator: "\n\n" },
      max_chunks: 50,
    });
  });

  it("chunks text entered in the form, once there is some", () => {
    const form = { ...defaultChunkingForm(), source: "text" as const };
    expect(textRequest(form).needs).toBe("Enter the text to chunk.");
    expect(textRequest({ ...form, text: "Ants." }).request?.text).toBe("Ants.");
    expect(textSize("Ants build.")).toBe("11 characters, about 3 tokens");
  });

  it("sends a threshold for a model, and holds a number out of range", () => {
    const model = { ...defaultChunkingForm(), model: "semantic", target: "0" };
    expect(chunkerSettings(model).settings?.threshold).toBe(0.5);
    expect(chunkerSettings({ ...model, threshold: "2" }).needs).toBe(
      "Enter a threshold from 0 to 1."
    );
    expect(chunkerSettings({ ...defaultChunkingForm(), target: "10" }).needs).toContain(
      "from 50 to 2000"
    );
  });

  it("keeps long typed text whole in this browser and its start in the address", () => {
    localStorage.clear();
    const long = "word ".repeat(TEXT_ADDRESS_LIMIT);
    const form = { ...defaultChunkingForm(), source: "text" as const, text: long };
    const params = chunkingParams(form);
    expect(params.get("text")).toHaveLength(TEXT_ADDRESS_LIMIT);
    expect(params.get("text-length")).toBe(`${long.length}`);
    expect(readChunkingForm(params)?.text).toBe(long);
    expect(chunkedIn(params)).toBe(true);
    // Another browser holds only the start: it is loaded and waits for a run.
    localStorage.clear();
    expect(readChunkingForm(params)?.text).toBe(long.slice(0, TEXT_ADDRESS_LIMIT));
    expect(chunkedIn(params)).toBe(false);
  });

  it("goes to the address and back, with the documents picked once they were chunked", () => {
    const form = { ...defaultChunkingForm(), query: "ants", separator: ". ", documents: "2" };
    const params = chunkingParams(form);
    expect(params.get("separator")).toBe("sentence");
    expect(readChunkingForm(params)).toEqual(form);
    expect(chunkedIn(params)).toBe(false);
    const picked = chunkingParams({ ...form, picks: ["a", "b,c"] }, true);
    expect(chunkedIn(picked)).toBe(true);
    expect(readChunkingForm(picked)?.picks).toEqual(["a", "b,c"]);
    const text = { ...defaultChunkingForm(), source: "text" as const, text: "One.\n\nTwo." };
    const textParams = chunkingParams(text);
    expect(chunkedIn(textParams)).toBe(true);
    expect(readChunkingForm(textParams)).toEqual(text);
    expect(readChunkingForm(new URLSearchParams("model=fixed"))).toBeNull();
  });

  it("chunks every document found until the person picks", () => {
    const found = [
      { key: "a", text: "A", preview: { title: null, fields: [] } },
      { key: "b", text: "B", preview: { title: null, fields: [] } },
    ];
    expect(pickedDocuments(found, null)).toHaveLength(2);
    expect(pickedDocuments(found, ["b"]).map((document) => document.key)).toEqual(["b"]);
  });

  it("writes the chunker as an index takes it", () => {
    const settings = chunkerSettings(defaultChunkingForm()).settings;
    expect(JSON.parse(chunkerConfigurationJson(settings as never))).toMatchObject({
      provider: "antfly",
      strategy: "fixed",
      max_chunks: 50,
    });
  });

  it("reads the text chunks of an answer, and numbers them as the text draws them", () => {
    const chunks = textChunks({
      data: [
        { id: 0, text: "One.", start_char: 0, end_char: 4 },
        { id: 1, mime_type: "audio/wav" },
        { id: 2, text: "Two.", start_char: 6, end_char: 10 },
        { id: 3, text: "wo", start_char: 7, end_char: 9 },
      ],
    } as never);
    expect(chunks.map((chunk) => chunk.id)).toEqual(["0", "2", "3"]);
    expect(chunkNumbers({ key: "", text: "One.  Two.", chunks })).toEqual([1, 2, null]);
  });
});

describe("the text of a document", () => {
  it("is the named field, or its text fields, or the document as JSON", () => {
    expect(documentText({ title: "T", body: "B", n: 1 })).toBe("B\n\nT");
    expect(documentText({ title: "T", body: "B" }, "title")).toBe("T");
    expect(documentText({ n: 1 }, "n")).toBe("1");
    expect(documentText({ n: 1 }, "missing")).toBe("");
    expect(documentText({ n: 1 })).toBe('{\n  "n": 1\n}');
  });
});

describe("the view of a result", () => {
  it("is the first view unless the address names another, or Raw", () => {
    const views = [{ value: "table" }, { value: "text" }] as const;
    expect(readView(new URLSearchParams(""), views)).toBe("table");
    expect(readView(new URLSearchParams("view=text"), views)).toBe("text");
    expect(readView(new URLSearchParams("view=raw"), views)).toBe("raw");
    expect(readView(new URLSearchParams("view=other"), views)).toBe("table");
  });
});

describe("a document in a row", () => {
  it("shows the text that names it and two more short text fields", () => {
    expect(
      documentPreview({
        id: "a1",
        title: "Meadow",
        body: "Water and weather.",
        _hidden: "no",
        slug: "meadow-1",
        words: 106,
      })
    ).toEqual({
      title: "Meadow",
      fields: [
        { name: "id", value: "a1" },
        { name: "body", value: "Water and weather." },
      ],
    });
    expect(documentPreview({ words: 3 })).toEqual({ title: null, fields: [] });
  });
});

describe("the server's message for a failed request", () => {
  it("is the body the server answered with, except for an ended session", () => {
    expect(
      explorerFailureData(new ApiRequestError("HTTP 400", 400, { error: "bad model" }))
    ).toEqual({ label: "The server's message", value: '{\n  "error": "bad model"\n}' });
    expect(explorerFailureData(new ApiRequestError("HTTP 500", 500, "panic"))?.value).toBe("panic");
    expect(explorerFailureData(new ApiRequestError("HTTP 401", 401, "expired"))).toBeNull();
    expect(explorerFailureData(new ApiRequestError("HTTP 502", 502))).toBeNull();
  });
});

describe("what an explorer says when a request fails", () => {
  it("says so when the server does not run models for the console", () => {
    const off = new ApiRequestError("HTTP 403", 403, {
      error: { code: "PublicInferenceDisabled", message: "set public_inference.enabled" },
    });
    expect(explorerErrorMessage("rerank", off)).toContain("public inference is turned off");
    expect(explorerErrorMessage("rerank", off)).not.toContain("public_inference.enabled");
  });

  it("uses the search's own sentence for a failure of a search", () => {
    const refused = new ApiRequestError("HTTP 400", 400);
    expect(explorerErrorMessage("search", refused)).toContain("did not accept this search");
    expect(explorerErrorMessage("chunk", refused)).toContain("chunking model");
  });

  it("never shows the server's text", () => {
    const error = new ApiRequestError("HTTP 500", 500, { error: "panic: nil model" });
    expect(explorerErrorMessage("rerank", error)).toBe(
      "The results could not be reranked. Retry in a moment."
    );
    expect(explorerErrorMessage("search", new ApiRequestError("x", 401))).toContain(
      "Sign in again"
    );
  });
});
