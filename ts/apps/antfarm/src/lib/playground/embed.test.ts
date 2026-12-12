import { describe, expect, it } from "vitest";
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
  it("holds the query and never the documents", () => {
    const form = { ...sample(), documents: [embedDocument("marker-embed-document")] };
    const params = embedParams(form);
    expect(params.get("q")).toBe(EMBED_SAMPLE.query);
    expect(params.toString()).not.toContain("marker-embed-document");
    expect(params.has("doc")).toBe(false);
  });

  it("reads a request back with the documents of the form held", () => {
    const params = embedParams(sample());
    params.set("model", "mock-embed");
    const read = readEmbedForm(params, sample());
    expect(read?.model).toBe("mock-embed");
    expect(read?.query).toBe(EMBED_SAMPLE.query);
    expect(read?.documents.map((document) => document.text)).toEqual(EMBED_SAMPLE.documents);
  });

  it("holds no request without a form held, and gives the query to a form with no documents", () => {
    const params = embedParams(sample());
    expect(readEmbedForm(params, null)).toBe(null);
    const empty = readEmbedForm(params, defaultEmbedForm());
    expect(empty?.query).toBe(EMBED_SAMPLE.query);
    expect(empty && embedRequest(empty).request).toBe(null);
  });

  it("ignores documents an older address held", () => {
    const params = new URLSearchParams({ q: "plants", doc: "marker-old-document" });
    expect(readEmbedForm(params, null)).toBe(null);
    expect(JSON.stringify(readEmbedForm(params, sample()))).not.toContain("marker-old-document");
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
