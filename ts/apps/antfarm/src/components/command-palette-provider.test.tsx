import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { commandIndex } from "@/data/commands";
import { CommandPaletteProvider } from "./command-palette-provider";

const setTheme = vi.hoisted(() => vi.fn());
vi.mock("@/hooks/use-theme", () => ({ useTheme: () => ({ theme: "light", setTheme }) }));
const apiConfig = vi.hoisted(() => ({
  inferenceUrl: (operation: string) => `/ai/v1/${operation}`,
}));
vi.mock("@/hooks/use-api-config", () => ({ useApiConfig: () => apiConfig }));

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
  Element.prototype.scrollIntoView ??= () => {};
});

afterEach(() => {
  cleanup();
  setTheme.mockClear();
});

function Address() {
  const { pathname } = useLocation();
  return <output data-testid="address">{pathname}</output>;
}

function openPalette(address: string) {
  render(
    <MemoryRouter initialEntries={[address]}>
      <CommandPaletteProvider>
        <Address />
      </CommandPaletteProvider>
    </MemoryRouter>
  );
  fireEvent.keyDown(document, { key: "k", metaKey: true });
  return screen.getByRole("dialog");
}

function entries(dialog: HTMLElement): string[] {
  return within(dialog)
    .getAllByRole("option")
    .map((option) => option.textContent ?? "");
}

describe("the command palette", () => {
  it("lists the instance's sidebar items, Create table and Toggle theme", () => {
    const dialog = openPalette("/secrets");
    expect(entries(dialog)).toEqual([
      "Tables",
      "Graphs",
      "Graph query",
      "SQL",
      "Models",
      "Runtime profile",
      "Connections",
      "Inference gateway",
      "Chunk text",
      "Extract",
      "Rerank",
      "Knowledge graph",
      "Embed",
      "Read image",
      "Transcribe",
      "Cluster",
      "Users",
      "Secrets",
      "Create table",
      "Toggle theme",
    ]);
  });

  it("matches by meaning only to its own entries, under the names it shows them by", () => {
    const shown = entries(openPalette("/secrets"));
    expect(commandIndex.commands.map((command) => command.label).sort()).toEqual(shown.sort());
  });

  it("adds the table's sidebar items and its three actions inside a table", () => {
    const dialog = openPalette("/tables/docs/search");
    const list = entries(dialog);
    expect(list.slice(0, 18)).toEqual([
      "Overview",
      "Indexes",
      "Artifacts",
      "Privacy",
      "Settings",
      "Search",
      "Search component",
      "Ask",
      "Answer pipeline",
      "Time series",
      "Graph index",
      "Eval sets",
      "Embeddings",
      "Reranking",
      "Chunking",
      "Upload documents",
      "Add document",
      "Create index",
    ]);
    expect(list).toContain("Secrets");
  });

  it("has none of the entries that led to removed routes", () => {
    const list = entries(openPalette("/tables/docs"));
    for (const removed of [
      "Ask Questions",
      "Evaluate Retrieval",
      "Graph Retrieval",
      "Upload Data",
      "Manual Entry",
      "Reprocess",
    ]) {
      expect(list).not.toContain(removed);
    }
  });

  it.each([
    ["/secrets", "Runtime profile", "/runtime-profile"],
    ["/secrets", "Create table", "/tables/new"],
    ["/tables/docs/search", "Answer pipeline", "/tables/docs/ask/pipeline"],
    ["/tables/docs/search", "Upload documents", "/tables/docs/documents/upload"],
    ["/tables/docs/search", "Create index", "/tables/docs/indexes/new"],
  ])("from %s, %s opens %s", (from, entry, address) => {
    const dialog = openPalette(from);
    fireEvent.click(within(dialog).getByRole("option", { name: entry }));
    expect(screen.getByTestId("address").textContent).toBe(address);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("changes the theme", () => {
    const dialog = openPalette("/");
    fireEvent.click(within(dialog).getByRole("option", { name: "Toggle theme" }));
    expect(setTheme).toHaveBeenCalledWith("dark");
  });
});
