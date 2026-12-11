import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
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

  it("adds the table's sidebar items and its actions inside a table, under Current table", () => {
    const dialog = openPalette("/tables/docs/search");
    expect(within(dialog).getByText("Current table: docs")).toBeTruthy();
    const list = entries(dialog);
    expect(list.slice(0, 19)).toEqual([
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
      "Reprocess table",
    ]);
    expect(list).toContain("Secrets");
  });

  it("keeps the table last opened under Current table on a page outside it", () => {
    const dialog = openPalette("/tables/docs/search");
    fireEvent.click(within(dialog).getByRole("option", { name: "Secrets" }));
    expect(screen.getByTestId("address").textContent).toBe("/secrets");
    fireEvent.keyDown(document, { key: "k", metaKey: true });
    const again = screen.getByRole("dialog");
    expect(within(again).getByText("Current table: docs")).toBeTruthy();
    expect(entries(again).slice(0, 5)).toEqual([
      "Open docs",
      "Search docs",
      "Ask docs",
      "Upload documents to docs",
      "Create index for docs",
    ]);
    fireEvent.click(within(again).getByRole("option", { name: "Search docs" }));
    expect(screen.getByTestId("address").textContent).toBe("/tables/docs/search");
  });

  it("has no Current table before a table is opened", () => {
    const dialog = openPalette("/secrets");
    expect(within(dialog).queryByText(/Current table/)).toBeNull();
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

  it("finds the pages of a sidebar group by the group's name", () => {
    const dialog = openPalette("/secrets");
    fireEvent.change(within(dialog).getByRole("combobox"), { target: { value: "playground" } });
    expect(entries(dialog)).toEqual([
      "Chunk text",
      "Extract",
      "Rerank",
      "Knowledge graph",
      "Embed",
      "Read image",
      "Transcribe",
    ]);
  });

  it("lists a page matched by its name before the pages matched by their group's name", () => {
    const dialog = openPalette("/secrets");
    fireEvent.change(within(dialog).getByRole("combobox"), { target: { value: "models" } });
    const list = entries(dialog);
    expect(list[0]).toBe("Models");
    expect(list).toEqual(
      expect.arrayContaining(["Runtime profile", "Connections", "Inference gateway"])
    );
    expect(list).not.toContain("Secrets");
  });

  it("finds a table's pages by their group's name", () => {
    const dialog = openPalette("/tables/docs/search");
    fireEvent.change(within(dialog).getByRole("combobox"), { target: { value: "retrieval" } });
    expect(entries(dialog)).toEqual([
      "Search",
      "Search component",
      "Ask",
      "Answer pipeline",
      "Time series",
      "Graph index",
      "Eval sets",
    ]);
  });

  it("lists a table's entry named with the text before the pages of the group of that name", async () => {
    const dialog = openPalette("/tables/docs/search");
    // Entries hidden by one text keep their ranked place when the next text shows them.
    fireEvent.change(within(dialog).getByRole("combobox"), { target: { value: "retrieval" } });
    // "Overview" is in the group "Table", above "Reprocess table" in the sidebar.
    fireEvent.change(within(dialog).getByRole("combobox"), { target: { value: "table" } });
    await waitFor(() =>
      expect(entries(dialog).slice(0, 6)).toEqual([
        "Reprocess table",
        "Overview",
        "Indexes",
        "Artifacts",
        "Privacy",
        "Settings",
      ])
    );
  });

  it("changes the theme", () => {
    const dialog = openPalette("/");
    fireEvent.click(within(dialog).getByRole("option", { name: "Toggle theme" }));
    expect(setTheme).toHaveBeenCalledWith("dark");
  });
});
