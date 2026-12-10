import { describe, expect, it } from "vitest";
import { answerRetrieval } from "../src/answer-retrieval.js";

describe("answerRetrieval", () => {
  it("ranks semantic retrieval with one retriever per index and filters with query", () => {
    const request = answerRetrieval("docs", "How do I configure OAuth?", {
      semanticIndexes: ["body", "title"],
      filterQuery: { term: { field: "kind", value: "guide" } },
      exclusionQuery: { term: { field: "status", value: "draft" } },
    });
    expect(request.queries).toEqual([
      {
        table: "docs",
        retrievers: {
          body: { semantic: { index: "body", text: "How do I configure OAuth?" } },
          title: { semantic: { index: "title", text: "How do I configure OAuth?" } },
        },
        fields: undefined,
        limit: 10,
        query: {
          bool: {
            filter: [{ term: { field: "kind", value: "guide" } }],
            must_not: [{ term: { field: "status", value: "draft" } }],
          },
        },
      },
    ]);
    expect(request.queries?.[0]).not.toHaveProperty("semantic_search");
  });

  it("keeps planned retrieval's indexes as its scope", () => {
    const request = answerRetrieval("docs", "q", {
      retrievalMode: "planned",
      semanticIndexes: ["body"],
      filterQuery: { term: { field: "kind", value: "guide" } },
      exclusionQuery: { term: { field: "status", value: "draft" } },
    });
    expect(request.queries?.[0]).toMatchObject({ table: "docs", indexes: ["body"] });
    expect(request.queries?.[0]).not.toHaveProperty("retrievers");
    expect(request.queries?.[0]?.query).toBeUndefined();
    expect(request.queries?.[0]?.filter_query).toEqual({ term: { field: "kind", value: "guide" } });
    expect(request.queries?.[0]?.exclusion_query).toEqual({
      term: { field: "status", value: "draft" },
    });
    expect(request.max_internal_iterations).toBe(8);
  });
});
