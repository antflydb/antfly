import { act, cleanup, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useTable } from "@/hooks/use-table";
import { TableProvider } from "./table-provider";

const api = vi.hoisted(() => ({
  tables: { list: vi.fn() },
  indexes: { list: vi.fn() },
}));
vi.mock("@/hooks/use-api-config", () => ({ useApi: () => api }));
const auth = vi.hoisted(() => ({ isAuthenticated: true, isLoading: false }));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => auth }));
vi.mock("@/config/products", () => ({ isProductEnabled: () => true }));

afterEach(() => {
  cleanup();
  vi.resetAllMocks();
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
  api.tables.list.mockResolvedValue([{ name: "docs" }, { name: "other" }]);
  return render(
    <MemoryRouter initialEntries={["/tables/docs/ask?index=second"]}>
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

  it("returns to the table list when the selected table no longer exists", async () => {
    api.tables.list.mockResolvedValue([]);
    api.indexes.list.mockResolvedValue([]);
    render(
      <MemoryRouter initialEntries={["/tables/deleted/search"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    await waitFor(() => expect(state().pathname).toBe("/"));
    expect(state().table).toBe("");
    expect(state().search).not.toContain("table=");
  });

  it("moves to a table that exists, on the same page, when the one in the address is gone", async () => {
    api.indexes.list.mockResolvedValue([]);
    api.tables.list.mockResolvedValue([{ name: "docs" }]);
    render(
      <MemoryRouter initialEntries={["/tables/deleted/search"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    await waitFor(() => expect(state().pathname).toBe("/tables/docs/search"));
    expect(state().table).toBe("docs");
  });

  it("selects no table and leaves the address alone outside a table", async () => {
    api.indexes.list.mockResolvedValue([]);
    api.tables.list.mockResolvedValue([{ name: "docs" }]);
    render(
      <MemoryRouter initialEntries={["/secrets"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    await waitFor(() => expect(api.tables.list).toHaveBeenCalled());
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
    expect(state().pathname).toBe("/tables/other/ask");
    expect(state().search).toContain("index=other-embedding");
    expect(api.indexes.list).toHaveBeenCalledTimes(2);
  });

  it("asks the server for nothing until the person has signed in", async () => {
    auth.isAuthenticated = false;
    api.tables.list.mockResolvedValue([{ name: "docs" }]);
    const tree = () => (
      <MemoryRouter initialEntries={["/login"]}>
        <TableProvider>
          <Consumer />
        </TableProvider>
      </MemoryRouter>
    );
    const view = render(tree());
    await act(async () => {});
    expect(api.tables.list).not.toHaveBeenCalled();
    auth.isAuthenticated = true;
    view.rerender(tree());
    await waitFor(() => expect(api.tables.list).toHaveBeenCalledTimes(1));
  });
});
