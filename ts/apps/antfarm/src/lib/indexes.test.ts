import { describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  createIndexPath,
  type Index,
  indexConfigurationJson,
  indexDimension,
  indexError,
  indexErrorMessage,
  indexedCount,
  indexesPath,
  indexModel,
  indexName,
  indexNameError,
  indexPath,
  indexProvider,
  indexSize,
  indexStatus,
  indexType,
  indexVersion,
  isBuiltInIndex,
} from "./indexes";

function index(config: Record<string, unknown>, status: Record<string, unknown> = {}): Index {
  return { config, status, shard_status: {} } as unknown as Index;
}

const vector = index(
  {
    name: "by_meaning",
    type: "embeddings",
    dimension: 384,
    embedder: { provider: "ollama", model: "all-minilm" },
  },
  { index_type: "embeddings", total_indexed: 1200, disk_usage: 4096 }
);
const builtIn = index({ name: "full_text_index_v2", type: "full_text" }, { total_indexed: 7 });

describe("index addresses", () => {
  it("puts an index's pages under its table", () => {
    expect(indexesPath("docs")).toBe("/tables/docs/indexes");
    expect(createIndexPath("docs")).toBe("/tables/docs/indexes/new");
    expect(indexPath("docs", "by meaning")).toBe("/tables/docs/indexes/by%20meaning");
  });
});

describe("how an index reads", () => {
  it("names its type in words", () => {
    expect(indexType(vector)).toBe("Vector");
    expect(indexType(builtIn)).toBe("Full-text");
    expect(indexType(index({ name: "g", type: "graph" }))).toBe("Graph");
    expect(indexType(index({ name: "a", type: "algebraic" }))).toBe("Algebraic");
    expect(indexType(index({ name: "n", type: "new_kind" }))).toBe("New kind");
  });

  it("gives its provider, model and dimension, for an index that embeds", () => {
    expect(indexName(vector)).toBe("by_meaning");
    expect(indexProvider(vector)).toBe("Ollama");
    expect(indexModel(vector)).toBe("all-minilm");
    expect(indexDimension(vector)).toBe(384);
    expect(indexProvider(builtIn)).toBeNull();
    expect(indexModel(builtIn)).toBeNull();
    expect(indexDimension(builtIn)).toBeNull();
  });

  it("gives how much it holds, when the server says", () => {
    expect(indexedCount(vector)).toBe(1200);
    expect(indexSize(vector)).toBe(4096);
    expect(indexSize(builtIn)).toBeNull();
    expect(indexedCount(index({ name: "g", type: "graph" }))).toBeNull();
  });

  it("reads the version from the name of an index the table built", () => {
    expect(indexVersion(builtIn)).toBe(2);
    expect(indexVersion(vector)).toBeNull();
    expect(isBuiltInIndex(builtIn)).toBe(true);
    expect(isBuiltInIndex(vector)).toBe(false);
  });

  it("shows its configuration as JSON", () => {
    expect(JSON.parse(indexConfigurationJson(builtIn))).toEqual({
      name: "full_text_index_v2",
      type: "full_text",
    });
  });
});

describe("an index's status", () => {
  it("is Ready unless the server says otherwise", () => {
    expect(indexStatus(vector)).toEqual({ kind: "ok", label: "Ready" });
    expect(indexStatus(index({}, { readiness_state: "ready" })).label).toBe("Ready");
  });

  it("is Building while it catches up", () => {
    expect(indexStatus(index({}, { rebuilding: true }))).toEqual({
      kind: "info",
      label: "Building",
    });
    expect(indexStatus(index({}, { backfill_active: true })).label).toBe("Building");
    expect(indexStatus(index({}, { readiness_state: "pending" })).label).toBe("Building");
  });

  it("is Partial or Failed when the server reports it", () => {
    expect(indexStatus(index({}, { readiness_state: "queryable_partial" }))).toEqual({
      kind: "warn",
      label: "Partial",
    });
    expect(indexStatus(index({}, { readiness_state: "failed" })).label).toBe("Failed");
    const failed = index({}, { error: "model not found", rebuilding: true });
    expect(indexStatus(failed)).toEqual({ kind: "error", label: "Failed" });
    expect(indexError(failed)).toBe("model not found");
    expect(indexError(vector)).toBeNull();
  });
});

describe("an index's name", () => {
  it("accepts letters, numbers, dashes and underscores", () => {
    expect(indexNameError("by_title-2")).toBeNull();
  });

  it("says what is wrong with any other name", () => {
    expect(indexNameError(" ")).toBe("Enter an index name.");
    expect(indexNameError("a.b")).toContain("cannot be used");
    expect(indexNameError("new")).toContain('"new"');
    expect(indexNameError("NEW")).toBe('An index cannot be named "NEW".');
  });
});

describe("what a failed request says", () => {
  it("chooses a sentence by the status and what was being done", () => {
    expect(indexErrorMessage("create", new ApiRequestError("x", 409))).toBe(
      "An index with this name already exists."
    );
    expect(indexErrorMessage("create", new ApiRequestError("x", 400))).toContain(
      "did not accept this index"
    );
    expect(indexErrorMessage("drop", new ApiRequestError("x", 404))).toBe(
      "This index no longer exists."
    );
    expect(indexErrorMessage("load", new ApiRequestError("x", 403))).toContain("not allowed");
  });

  it("says it is not known whether a drop was applied", () => {
    const unknown = Object.assign(new ApiRequestError("x", 503), { mutationOutcome: "unknown" });
    expect(indexErrorMessage("drop", unknown)).toBe(
      "It is not known whether this index was dropped. Retry to read the index again and see whether it is still here."
    );
  });

  it("names what the client refused before sending, without its text", () => {
    expect(indexErrorMessage("create", new TypeError("edge_types[0].field is required"))).toBe(
      "This index configuration cannot be used. Check its sources and fields."
    );
    const busy = Object.assign(new Error("code 17"), {
      name: "IndexMutationTemporarilyUnavailableError",
    });
    expect(indexErrorMessage("create", busy)).toContain("cannot change indexes right now");
  });
});
