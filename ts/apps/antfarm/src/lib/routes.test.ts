import { describe, expect, it } from "vitest";
import { movedAddress, parseTableRoute, tablePagePath, tablePath } from "./routes";

describe("addresses", () => {
  it("encodes a table name in its address and reads it back", () => {
    expect(tablePath("my docs")).toBe("/tables/my%20docs");
    expect(tablePagePath("docs", "overview")).toBe("/tables/docs");
    expect(tablePagePath("docs", "answerPipeline")).toBe("/tables/docs/ask/pipeline");
    expect(parseTableRoute("/tables/my%20docs/indexes/")).toEqual({
      table: "my docs",
      rest: "indexes",
    });
  });

  it("does not take Create table or an instance page for a table", () => {
    expect(parseTableRoute("/tables/new")).toBeNull();
    expect(parseTableRoute("/secrets")).toBeNull();
    expect(parseTableRoute("/")).toBeNull();
  });
});

describe("old addresses", () => {
  it.each([
    ["/create", "", "/tables/new"],
    ["/tables/docs", "?section=overview", "/tables/docs"],
    ["/tables/docs", "?section=indexes", "/tables/docs/indexes"],
    ["/tables/docs", "?section=schema", "/tables/docs/settings"],
    ["/tables/docs", "?section=semantic", "/tables/docs/search"],
    ["/tables/docs", "?section=faceted", "/tables/docs/search/component"],
    ["/tables/docs", "?section=graph", "/tables/docs/graph-index"],
    ["/tables/docs", "?section=time-series", "/tables/docs/time-series"],
    ["/tables/docs", "?section=bulk", "/tables/docs/documents/upload"],
    ["/tables/docs", "?section=document-builder", "/tables/docs/documents/new"],
    ["/tables/docs", "?section=artifacts", "/tables/docs/artifacts"],
    ["/tables/docs", "?section=privacy", "/tables/docs/privacy"],
    ["/tables/docs", "?section=reprocess", "/tables/docs/reprocess/new"],
    ["/data/playground/chat", "?table=docs", "/tables/docs/ask"],
    ["/data/playground/rag", "?table=docs", "/tables/docs/ask/pipeline"],
    ["/data/playground/evals", "?table=docs", "/tables/docs/evals"],
    ["/data/playground/embed", "?table=docs", "/tables/docs/explore/embeddings"],
    ["/data/playground/rerank", "?table=docs", "/tables/docs/explore/reranking"],
    ["/data/playground/chunk", "?table=docs", "/tables/docs/explore/chunking"],
    ["/inference/models", "", "/models"],
    ["/inference/gateway", "", "/gateway"],
    ["/inference/playground/chunk", "", "/tools/chunk"],
    ["/inference/playground/extract", "", "/tools/extract"],
    ["/inference/playground/rerank", "", "/tools/rerank"],
    ["/inference/playground/kg", "", "/tools/knowledge-graph"],
    ["/inference/playground/embed", "", "/tools/embed"],
    ["/inference/playground/read", "", "/tools/read"],
    ["/inference/playground/transcribe", "", "/tools/transcribe"],
  ])("%s%s leads to %s", (pathname, search, expected) => {
    expect(movedAddress(pathname, search)).toBe(expected);
  });

  it("keeps the rest of the query string", () => {
    expect(movedAddress("/data/playground/chat", "?table=docs&index=semantic")).toBe(
      "/tables/docs/ask?index=semantic"
    );
    expect(movedAddress("/tables/docs", "?section=semantic&index=semantic")).toBe(
      "/tables/docs/search?index=semantic"
    );
    expect(movedAddress("/inference/playground/read", "?model=a%2Fb&connection=local")).toBe(
      "/tools/read?model=a%2Fb&connection=local"
    );
    expect(movedAddress("/inference/gateway", "?model=embedders%2Fnew")).toBe(
      "/gateway?model=embedders%2Fnew"
    );
  });

  it("sends a table page with no table to Tables", () => {
    expect(movedAddress("/data/playground/chat", "")).toBe("/");
    expect(movedAddress("/data/playground/evals", "?index=semantic")).toBe("/");
  });

  it("sends an unknown section to the table's Overview", () => {
    expect(movedAddress("/tables/docs", "?section=nothing")).toBe("/tables/docs");
  });

  it("has no new address for a removed route or a current one", () => {
    for (const removed of [
      "/inference/playground/rewrite",
      "/retrieval",
      "/retrieval/search",
      "/retrieval/ask",
      "/retrieval/evaluate",
      "/retrieval/graph",
      "/ingest",
      "/ingest/upload",
      "/ingest/manual",
      "/ingest/artifacts",
      "/ingest/reprocess",
    ]) {
      expect(movedAddress(removed, "")).toBeNull();
    }
    expect(movedAddress("/tables/docs/search", "?index=semantic")).toBeNull();
    expect(movedAddress("/secrets", "")).toBeNull();
  });
});
