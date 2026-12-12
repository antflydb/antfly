import { describe, expect, it } from "vitest";
import { entryContainsText, paletteScore, rankEntries } from "./palette-match";

describe("paletteScore", () => {
  it("matches an entry by the name of its sidebar group", () => {
    expect(paletteScore("Chunk text", "playground", ["Model playground"])).toBeGreaterThan(0);
    expect(paletteScore("Chunk text", "Model play", ["Model playground"])).toBeGreaterThan(0);
  });

  it("ranks a match by name above a match by group alone", () => {
    const byName = paletteScore("Models", "models", ["Models"]);
    const byGroup = paletteScore("Runtime profile", "models", ["Models"]);
    expect(byGroup).toBeGreaterThan(0);
    expect(byName).toBeGreaterThan(byGroup);

    // A weak match inside a name still ranks above a group's name.
    const weakName = paletteScore("Reprocess table", "table");
    const groupOnly = paletteScore("Indexes", "table", ["Table"]);
    expect(groupOnly).toBeGreaterThan(0);
    expect(weakName).toBeGreaterThan(groupOnly);
  });

  it("hides an entry whose name and group do not match", () => {
    expect(paletteScore("Chunk text", "secrets", ["Model playground"])).toBe(0);
    expect(paletteScore("Secrets", "playground")).toBe(0);
  });

  it("keeps every entry when nothing is typed", () => {
    expect(paletteScore("Secrets", "", ["Instance"])).toBeGreaterThan(0);
  });
});

describe("entryContainsText", () => {
  it("finds the text in the entry's name or its group's name, in any case", () => {
    expect(entryContainsText({ label: "Embed", group: "Model playground" }, "PLAYGROUND")).toBe(
      true
    );
    expect(entryContainsText({ label: "Embed", group: "Model playground" }, "emb")).toBe(true);
    expect(entryContainsText({ label: "Embed", group: "Model playground" }, "sql")).toBe(false);
    expect(entryContainsText({ label: "Toggle theme" }, "playground")).toBe(false);
  });

  it("finds every entry when nothing is typed", () => {
    expect(entryContainsText({ label: "Secrets" }, "")).toBe(true);
  });
});

describe("rankEntries", () => {
  const entries = [
    { label: "Overview", group: "Table" },
    { label: "Indexes", group: "Table" },
    { label: "Search", group: "Retrieval" },
    { label: "Reprocess table" },
  ];

  it("puts the entries matched by name before those matched by group", () => {
    expect(rankEntries(entries, "table").map((entry) => entry.label)).toEqual([
      "Reprocess table",
      "Overview",
      "Indexes",
      "Search",
    ]);
  });

  it("keeps the sidebar's order when nothing is typed", () => {
    expect(rankEntries(entries, "")).toBe(entries);
  });
});
