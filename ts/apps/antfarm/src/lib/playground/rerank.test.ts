import { beforeEach, describe, expect, it } from "vitest";
import {
  defaultRerankForm,
  RERANK_SAMPLE,
  type RerankRun,
  readPartialRerankForm,
  readRerankForm,
  rerankDocument,
  rerankJson,
  rerankParams,
  rerankRequest,
  rerankRows,
} from "./rerank";

const sample = () => ({
  model: "mock-rerank",
  query: RERANK_SAMPLE.query,
  documents: RERANK_SAMPLE.documents.map((text) => rerankDocument(text)),
});

describe("rerank request", () => {
  it("names what is missing", () => {
    expect(rerankRequest(defaultRerankForm()).needs).toBe("Choose a reranking model.");
    expect(rerankRequest({ ...defaultRerankForm(), model: "m" }).needs).toBe("Enter a query.");
    expect(rerankRequest({ ...defaultRerankForm(), model: "m", query: "q" }).needs).toBe(
      "Enter at least one document."
    );
  });

  it("leaves empty documents out", () => {
    const form = { ...sample(), documents: [rerankDocument("one"), rerankDocument("  ")] };
    expect(rerankRequest(form).request).toEqual({
      model: "mock-rerank",
      query: RERANK_SAMPLE.query,
      documents: ["one"],
    });
  });
});

describe("rerank address", () => {
  beforeEach(() => localStorage.clear());

  it("round-trips a request through the address", () => {
    const params = rerankParams(sample());
    params.set("model", "mock-rerank");
    const read = readRerankForm(params);
    expect(read?.query).toBe(RERANK_SAMPLE.query);
    expect(read?.documents.map((document) => document.text)).toEqual(RERANK_SAMPLE.documents);
  });

  it("does not run an address without a query", () => {
    expect(readRerankForm(new URLSearchParams("doc=one"))).toBe(null);
  });

  it("loads the start of long documents and does not run them", () => {
    const long = { ...sample(), documents: [rerankDocument("x".repeat(3000))] };
    const params = rerankParams(long);
    localStorage.clear();
    expect(readRerankForm(params)).toBe(null);
    expect(readPartialRerankForm(params)?.documents[0]?.text.length).toBeLessThan(3000);
  });
});

describe("rerank result", () => {
  const run: RerankRun = {
    sent: { model: "m", query: "q", documents: ["first", "second", "third"] },
    answer: {
      model: "m",
      data: [
        { index: 0, score: 0.1 },
        { index: 1, score: 0.9 },
        { index: 2, score: 0.5 },
      ],
    } as RerankRun["answer"],
    took: 10,
  };

  it("orders documents by score with their original positions", () => {
    const rows = rerankRows(run);
    expect(rows.map((row) => [row.rank, row.position, row.moved, row.text])).toEqual([
      [1, 2, 1, "second"],
      [2, 3, 1, "third"],
      [3, 1, -2, "first"],
    ]);
    expect(rows[0]?.share).toBe(1);
  });

  it("copies the rows as JSON", () => {
    expect(JSON.parse(rerankJson(rerankRows(run)))[0]).toEqual({
      rank: 1,
      original_position: 2,
      score: 0.9,
      document: "second",
    });
  });
});
