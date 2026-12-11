import { beforeEach, describe, expect, it } from "vitest";
import {
  cosineSimilarity,
  defaultEmbedForm,
  EMBED_SAMPLE,
  type EmbedRun,
  embedDocument,
  embedJson,
  embedParams,
  embedRequest,
  embedResult,
  embedVectors,
  preferredEmbedder,
  readEmbedForm,
  readPartialEmbedForm,
  sparklineValues,
} from "./embed";

const sample = () => ({
  model: "mock-embed",
  query: EMBED_SAMPLE.query,
  documents: EMBED_SAMPLE.documents.map((text) => embedDocument(text)),
});

describe("embed request", () => {
  it("names what is missing", () => {
    expect(embedRequest(defaultEmbedForm()).needs).toBe("Choose an embedding model.");
    expect(embedRequest({ ...defaultEmbedForm(), model: "m" }).needs).toBe("Enter a query.");
    expect(embedRequest({ ...defaultEmbedForm(), model: "m", query: "q" }).needs).toBe(
      "Enter at least one document."
    );
  });

  it("sends the query first, and leaves empty documents out", () => {
    const form = { ...sample(), documents: [embedDocument("one"), embedDocument("  ")] };
    expect(embedRequest(form).request).toEqual({
      model: "mock-embed",
      input: [EMBED_SAMPLE.query, "one"],
    });
  });

  it("prefers a small BGE model", () => {
    expect(preferredEmbedder(["a", "BAAI/bge-small-en-v1.5"])).toBe("BAAI/bge-small-en-v1.5");
    expect(preferredEmbedder(["a"])).toBeUndefined();
  });
});

describe("embed address", () => {
  beforeEach(() => localStorage.clear());

  it("round-trips a request through the address", () => {
    const params = embedParams(sample());
    params.set("model", "mock-embed");
    const read = readEmbedForm(params);
    expect(read?.model).toBe("mock-embed");
    expect(read?.query).toBe(EMBED_SAMPLE.query);
    expect(read?.documents.map((document) => document.text)).toEqual(EMBED_SAMPLE.documents);
  });

  it("loads the start of long documents and does not run them", () => {
    const params = embedParams({ ...sample(), documents: [embedDocument("x".repeat(3000))] });
    expect(readEmbedForm(params)?.documents[0]?.text.length).toBe(3000);
    localStorage.clear();
    expect(readEmbedForm(params)).toBe(null);
    expect(readPartialEmbedForm(params)?.documents[0]?.text.length).toBeLessThan(3000);
  });
});

describe("embed result", () => {
  const run: EmbedRun = {
    sent: { model: "m", input: ["query", "far", "near", "opposite"] },
    answer: {
      object: "list",
      model: "m",
      // Out of order: the vectors are put back in the order of the texts sent.
      data: [
        { index: 2, embedding: [0.9, 0.1] },
        { index: 0, embedding: [1, 0] },
        { index: 3, embedding: [-1, 0] },
        { index: 1, embedding: [0, 1] },
      ],
    } as EmbedRun["answer"],
    took: 10,
  };

  it("measures cosine similarity", () => {
    expect(cosineSimilarity([1, 0], [1, 0])).toBe(1);
    expect(cosineSimilarity([1, 0], [0, 1])).toBe(0);
    expect(cosineSimilarity([1, 0], [-1, 0])).toBe(-1);
    expect(cosineSimilarity([0, 0], [1, 0])).toBe(0);
  });

  it("ranks the documents by similarity to the query, with their original positions", () => {
    expect(embedVectors(run.answer)[0]).toEqual([1, 0]);
    const result = embedResult(run);
    expect(result.dimensions).toBe(2);
    expect(result.rows.map((row) => [row.rank, row.position, row.text])).toEqual([
      [1, 2, "near"],
      [2, 1, "far"],
      [3, 3, "opposite"],
    ]);
    expect(result.rows[0]?.share).toBe(1);
    expect(result.rows[2]?.share).toBe(0);
  });

  it("draws the first sixty dimensions, scaled to the largest by size", () => {
    const vector = Array.from({ length: 100 }, (_, at) => (at === 3 ? -0.5 : 0.1));
    const { values, largest } = sparklineValues(vector);
    expect(values).toHaveLength(60);
    expect(largest).toBe(0.5);
  });

  it("copies the rows as JSON", () => {
    expect(JSON.parse(embedJson(embedResult(run).rows))[0]).toEqual({
      rank: 1,
      original_position: 2,
      similarity: cosineSimilarity([1, 0], [0.9, 0.1]),
      document: "near",
    });
  });
});
