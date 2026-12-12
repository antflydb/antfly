import { beforeEach, describe, expect, it } from "vitest";
import { clearUnownedDrafts, draftKey, setDraftOwner } from "./drafts";
import { chunkingParams, defaultChunkingForm, readChunkingForm } from "./explorers";
import { keepDraft, readDraft } from "./model-playground";

beforeEach(() => {
  localStorage.clear();
  setDraftOwner("/reset", null);
});

describe("drafts", () => {
  it("are kept for one server and one person", () => {
    setDraftOwner("/db/v1", "ada");
    keepDraft("rerank", { query: "ada's" });
    setDraftOwner("/db/v1", null);
    expect(readDraft("rerank")).toBe(null);
    setDraftOwner("http://other/db/v1", null);
    keepDraft("rerank", { query: "anyone's" });
    setDraftOwner("/db/v1", null);
    expect(readDraft("rerank")).toBe(null);
  });

  it("of a person who signs out are removed", () => {
    setDraftOwner("/db/v1", "ada");
    keepDraft("rerank", { query: "ada's" });
    setDraftOwner("/db/v1", null);
    setDraftOwner("/db/v1", "ada");
    expect(readDraft("rerank")).toBe(null);
    expect(Object.keys(localStorage)).toEqual([]);
  });

  it("of a person replaced by another account are removed", () => {
    setDraftOwner("/db/v1", "ada");
    keepDraft("embed", { text: "ada's" });
    setDraftOwner("/db/v1", "bob");
    expect(readDraft("embed")).toBe(null);
    setDraftOwner("/db/v1", "ada");
    expect(readDraft("embed")).toBe(null);
  });

  it("of a server without sign-in stay when nobody signs in", () => {
    setDraftOwner("/db/v1", null);
    keepDraft("rerank", { query: "q" });
    setDraftOwner("/db/v1", null);
    expect(readDraft("rerank")).toEqual({ query: "q" });
  });

  it("under keys no page reads are removed, and the others stay", () => {
    setDraftOwner("/db/v1", "ada");
    localStorage.setItem("antfarm.tools.rerank.draft", "{}");
    localStorage.setItem(draftKey("tools.rerank.draft"), "{}");
    keepDraft("rerank", { query: "q" });
    clearUnownedDrafts();
    expect(Object.keys(localStorage)).toEqual([draftKey("playground.rerank.draft")]);
    expect(readDraft("rerank")).toEqual({ query: "q" });
  });

  it("hold a long chunking text under the owner's key", () => {
    setDraftOwner("/db/v1", "ada");
    const text = "x".repeat(3000);
    const params = chunkingParams({ ...defaultChunkingForm(), source: "text", text });
    expect(readChunkingForm(params)?.text).toBe(text);
    setDraftOwner("/db/v1", "bob");
    expect(readChunkingForm(params)?.text).toBe(text.slice(0, 2000));
  });
});
