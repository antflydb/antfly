import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useTable } from "@/hooks/use-table";
import { TableProvider } from "./table-provider";

const api = vi.hoisted(() => ({ indexes: { list: vi.fn() } }));
vi.mock("@/hooks/use-api-config", () => ({ useApi: () => api }));
const tables = vi.hoisted(() => ({
  list: [] as Array<{ name: string }>,
  asked: [] as boolean[],
}));
vi.mock("@/hooks/use-tables", () => ({
  useTables: (options: { enabled?: boolean } = {}) => {
    const enabled = options.enabled ?? true;
    tables.asked.push(enabled);
    return { tables: enabled ? tables.list : [], isLoading: false };
  },
}));
const auth = vi.hoisted(() => ({ isAuthenticated: true, isLoading: false }));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => auth }));
vi.mock("@/config/products", () => ({ isProductEnabled: () => true }));

afterEach(() => {
  cleanup();
  vi.resetAllMocks();
  tables.list = [];
  tables.asked = [];
  auth.isAuthenticated = true;
  auth.isLoading = false;
});
function Consumer() {
  const context = useTable();
  const location = useLocation();
  return (
    <>
      <output data-testid="context">
        {JSON.stringify({
          index: context.selectedIndex,
          indexes: context.embeddingIndexes,
          loading: context.isLoadingIndexes,
          search: location.search,
          pathname: location.pathname,
          table: context.selectedTable,
        })}
      </output>
      <button type="button" onClick={() => context.setSelectedTable("other")}>
        Switch table
      </button>
    </>
  );
}
function setup() {
  tables.list = [{ name: "docs" }, { name: "other" }];
  return render(
    <MemoryRouter initialEntries={["/tables/docs/evals?index=second"]}>
      <TableProvider>
        <Consumer />
      </TableProvider>
    </MemoryRouter>
  );
}
function state() {
  return JSON.parse(screen.getByTestId("context").textContent || "{}");
}
function index(name: string) {
  return { config: { name, type: "aknn" } };
}

describe("table request context", () => {
  it("preserves a compatible index deep link without reloading indexes", async () => {
    api.indexes.list.mockResolvedValue([index("first"), index("second")]);
    setup();
    await waitFor(() => expect(state().indexes).toEqual(["first", "second"]));
    expect(state().index).toBe("second");
    expect(api.indexes.list).toHaveBeenCalledTimes(1);
  });

  it("leaves the address alone under a table that no longer exists", async () => {
    api.indexes.list.mockResolvedValue([]);
    render(
      <MemoryRouter initialEntries={["/tables/deleted/search"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    await waitFor(() => expect(state().loading).toBe(false));
    // The page under the table says the table is not found.
    expect(state()).toMatchObject({ pathname: "/tables/deleted/search", table: "deleted" });
  });

  it("asks for no indexes and leaves the address alone on a page built from a template", async () => {
    api.indexes.list.mockResolvedValue([index("first")]);
    tables.list = [{ name: "docs" }];
    render(
      <MemoryRouter initialEntries={["/tables/docs/indexes?sort=name"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    await waitFor(() => expect(state().loading).toBe(false));
    expect(state()).toMatchObject({
      pathname: "/tables/docs/indexes",
      search: "?sort=name",
      table: "docs",
      index: "",
    });
    expect(api.indexes.list).not.toHaveBeenCalled();
  });

  it("leaves an index in the address of a page built from a template to that page", async () => {
    api.indexes.list.mockResolvedValue([index("first")]);
    tables.list = [{ name: "docs" }];
    render(
      <MemoryRouter initialEntries={["/tables/docs/ask?index=titles"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    await waitFor(() => expect(state().loading).toBe(false));
    expect(state()).toMatchObject({ pathname: "/tables/docs/ask", search: "?index=titles" });
    expect(api.indexes.list).not.toHaveBeenCalled();
  });

  it("selects no table and leaves the address alone outside a table", async () => {
    api.indexes.list.mockResolvedValue([]);
    tables.list = [{ name: "docs" }];
    render(
      <MemoryRouter initialEntries={["/secrets"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    await waitFor(() => expect(state().loading).toBe(false));
    expect(state()).toMatchObject({ pathname: "/secrets", search: "", table: "" });
    expect(api.indexes.list).not.toHaveBeenCalled();
  });

  it("discards a slow response after switching tables and selects a compatible index", async () => {
    let resolveOld: (value: unknown) => void = () => {};
    api.indexes.list.mockImplementation((table: string) =>
      table === "docs"
        ? new Promise((resolve) => {
            resolveOld = resolve;
          })
        : Promise.resolve([index("other-embedding")])
    );
    setup();
    await waitFor(() => expect(api.indexes.list).toHaveBeenCalledWith("docs"));
    act(() => screen.getByRole("button", { name: "Switch table" }).click());
    await waitFor(() => expect(state().index).toBe("other-embedding"));
    await act(async () => resolveOld([index("stale")]));
    expect(state().indexes).toEqual(["other-embedding"]);
    expect(state().pathname).toBe("/tables/other/evals");
    expect(state().search).toContain("index=other-embedding");
    expect(api.indexes.list).toHaveBeenCalledTimes(2);
  });

  it("asks for no tables until the person has signed in", async () => {
    auth.isAuthenticated = false;
    const tree = () => (
      <MemoryRouter initialEntries={["/login"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    const view = render(tree());
    await act(async () => {});
    expect(tables.asked.every((enabled) => !enabled)).toBe(true);
    auth.isAuthenticated = true;
    view.rerender(tree());
    await waitFor(() => expect(tables.asked.at(-1)).toBe(true));
  });
});
