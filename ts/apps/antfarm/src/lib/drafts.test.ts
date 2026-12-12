import { beforeEach, describe, expect, it } from "vitest";
import {
  clearUnownedDrafts,
  draftKey,
  draftsPersist,
  keptKey,
  resetDraftsForTest,
  setDraftOwner,
} from "./drafts";
import { createEvalSet, readEvalSets } from "./eval-sets";
import { keepChunkingText, readChunkingText } from "./explorers";
import { readWriteRecord, storeWriteRecord, writeRecordKey } from "./graph-query";
import { keepDraft, readDraft } from "./model-playground";

const ada = { username: "ada" };
const bob = { username: "bob" };

beforeEach(() => {
  localStorage.clear();
  resetDraftsForTest();
});

/** A page loaded again: what was kept in memory is gone. */
function reload() {
  resetDraftsForTest();
}

describe("drafts", () => {
  it("are kept for one server and one person", () => {
    setDraftOwner("/db/v1", ada);
    keepDraft("rerank", { query: "ada's" });
    setDraftOwner("/db/v1", "nobody");
    expect(readDraft("rerank")).toBe(null);
    setDraftOwner("http://other/db/v1", "nobody");
    keepDraft("rerank", { query: "anyone's" });
    setDraftOwner("/db/v1", "nobody");
    expect(readDraft("rerank")).toBe(null);
  });

  it("of a person who signs out are removed", () => {
    setDraftOwner("/db/v1", ada);
    keepDraft("rerank", { query: "ada's" });
    setDraftOwner("/db/v1", "none");
    setDraftOwner("/db/v1", ada);
    expect(readDraft("rerank")).toBe(null);
    expect(Object.keys(localStorage)).toEqual([]);
  });

  it("of a person replaced by another account are removed", () => {
    setDraftOwner("/db/v1", ada);
    keepDraft("embed", { text: "ada's" });
    setDraftOwner("/db/v1", bob);
    expect(readDraft("embed")).toBe(null);
    setDraftOwner("/db/v1", ada);
    expect(readDraft("embed")).toBe(null);
  });

  it("of a signed-in person stay through a reload", () => {
    setDraftOwner("/db/v1", ada);
    keepDraft("embed", { text: "ada's" });
    reload();
    setDraftOwner("/db/v1", ada);
    expect(readDraft("embed")).toEqual({ text: "ada's" });
  });

  it("of a server without sign-in stay when nobody signs in", () => {
    setDraftOwner("/db/v1", "nobody");
    keepDraft("rerank", { query: "q" });
    reload();
    setDraftOwner("/db/v1", "nobody");
    expect(readDraft("rerank")).toEqual({ query: "q" });
  });

  it("under keys no page reads are removed, and the others stay", () => {
    setDraftOwner("/db/v1", ada);
    localStorage.setItem("antfarm.tools.rerank.draft", "{}");
    localStorage.setItem(draftKey("tools.rerank.draft"), "{}");
    localStorage.setItem(draftKey("playground.embed.address-doc"), "[]");
    localStorage.setItem(draftKey("chunking.text"), "text");
    keepDraft("rerank", { query: "q" });
    clearUnownedDrafts();
    expect(Object.keys(localStorage)).toEqual([draftKey("playground.rerank.draft")]);
    expect(readDraft("rerank")).toEqual({ query: "q" });
  });

  it("remove the gateway's request body an earlier build kept, for every owner, when the console starts", () => {
    const body = JSON.stringify({ model: "generators/chat", request: '{"api_key":"k"}' });
    const signedIn = `antfarm.drafts:${JSON.stringify(["/db/v1", "ada"])}:playground.gateway.draft`;
    const open = `antfarm.drafts:${JSON.stringify(["/db/v1", null])}:playground.gateway.draft`;
    localStorage.setItem(signedIn, body);
    localStorage.setItem(open, body);
    setDraftOwner("/db/v1", "nobody");
    keepDraft("rerank", { query: "q" });
    expect(Object.keys(localStorage)).toEqual([draftKey("playground.rerank.draft")]);
  });

  it("hold the chunking text under the owner's key", () => {
    setDraftOwner("/db/v1", ada);
    const text = "x".repeat(3000);
    keepChunkingText(text);
    reload();
    setDraftOwner("/db/v1", ada);
    expect(readChunkingText()).toBe(text);
    setDraftOwner("/db/v1", bob);
    expect(readChunkingText()).toBe("");
  });
});

describe("drafts when who is signed in is not known", () => {
  it("are kept in memory for the page and never in the browser's storage", () => {
    setDraftOwner("/db/v1", "unknown");
    expect(draftsPersist()).toBe(false);
    keepDraft("embed", { documents: ["alice's private document"] });
    expect(readDraft("embed")).toEqual({ documents: ["alice's private document"] });
    expect(Object.keys(localStorage)).toEqual([]);
    // Another account signs in through the page that loads the console, which loads Antfarm again.
    reload();
    setDraftOwner("/db/v1", "unknown");
    expect(readDraft("embed")).toBe(null);
  });

  it("are not read from the browser's storage", () => {
    setDraftOwner("/db/v1", "nobody");
    keepDraft("embed", { documents: ["kept"] });
    reload();
    setDraftOwner("http://other/db/v1", "unknown");
    localStorage.setItem(draftKey("playground.embed.draft"), '{"documents":["planted"]}');
    expect(readDraft("embed")).toBe(null);
  });

  it("remove what earlier versions kept for every account when the console starts", () => {
    localStorage.setItem(
      `antfarm.drafts:${JSON.stringify(["/db/v1", null])}:playground.embed.draft`,
      "{}"
    );
    localStorage.setItem(`antfarm.kept:${JSON.stringify(["/db/v1", null])}:eval-sets`, "{}");
    localStorage.setItem("antfarm-eval-sets", "{}");
    localStorage.setItem("antfly:graph-write:/db/v1", "{}");
    localStorage.setItem("antfly:graph-write:/db/v1:principal:ada", "{}");
    localStorage.setItem("theme", "dark");
    setDraftOwner("/db/v1", "unknown");
    expect(Object.keys(localStorage).sort()).toEqual([
      "antfly:graph-write:/db/v1:principal:ada",
      "theme",
    ]);
  });

  it("keep eval sets and the record of a graph write in memory", () => {
    setDraftOwner("/db/v1", "unknown");
    createEvalSet("private");
    expect(readEvalSets().map((set) => set.name)).toEqual(["private"]);
    const key = writeRecordKey("/db/v1", null);
    const record = { id: "a".repeat(32), graph: "g", disposition: "active" };
    storeWriteRecord(key, record);
    expect(readWriteRecord(key)).toEqual(record);
    expect(Object.keys(localStorage)).toEqual([]);
    reload();
    setDraftOwner("/db/v1", "unknown");
    expect(readEvalSets()).toEqual([]);
    expect(readWriteRecord(key)).toBeNull();
  });
});

describe("eval sets", () => {
  it("are kept for one server and one person, and stay when the person signs out", () => {
    setDraftOwner("/db/v1", ada);
    createEvalSet("ada's");
    setDraftOwner("/db/v1", bob);
    expect(readEvalSets()).toEqual([]);
    setDraftOwner("/db/v1", "none");
    setDraftOwner("/db/v1", ada);
    expect(readEvalSets().map((set) => set.name)).toEqual(["ada's"]);
  });

  it("kept for everyone before become those of a server that asks nobody to sign in", () => {
    localStorage.setItem(
      "antfarm-eval-sets",
      JSON.stringify({ old: { name: "old", createdAt: "", items: [] } })
    );
    setDraftOwner("/db/v1", ada);
    expect(readEvalSets()).toEqual([]);
    setDraftOwner("/db/v1", "nobody");
    expect(readEvalSets().map((set) => set.name)).toEqual(["old"]);
    expect(localStorage.getItem("antfarm-eval-sets")).toBeNull();
    expect(localStorage.getItem(keptKey("eval-sets"))).not.toBeNull();
  });
});
