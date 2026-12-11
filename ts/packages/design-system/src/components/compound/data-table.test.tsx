import "@testing-library/jest-dom/vitest";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { ConsoleProvider } from "@/console/provider";
import type { DataTableSortableColumn } from "@/index";
import {
  type ColumnDef,
  DataTable,
  DataTableSortButton,
  type PaginationState,
  type SortingState,
} from "./data-table";

interface Index {
  name: string;
  kind: string;
  documents: number | null;
}

const indexes: Index[] = [
  { name: "item 10", kind: "Vector", documents: 40 },
  { name: "Item 9", kind: "text", documents: null },
  { name: "alpha", kind: "Vector", documents: 7 },
  { name: "Beta", kind: "Text", documents: 120 },
];

const columns: ColumnDef<Index>[] = [
  { accessorKey: "name", header: "Name", enableSorting: true },
  { accessorKey: "kind", header: "Kind", enableSorting: true },
  { accessorKey: "documents", header: "Documents", enableSorting: true },
  { id: "note", header: "Note", cell: () => "n/a" },
];

const headers = () => screen.getAllByRole("columnheader");
const names = () =>
  screen
    .getAllByRole("row")
    .slice(1)
    .map((row) => within(row).getAllByRole("cell")[0]?.textContent);

describe("DataTable", () => {
  it("names the table and its column headers", () => {
    render(<DataTable label="Indexes" columns={columns} data={indexes} />);
    expect(screen.getByRole("table", { name: "Indexes" })).toBeVisible();
    for (const header of headers()) expect(header).toHaveAttribute("scope", "col");
  });

  it("names a sort header by its label alone, with the action in its title", () => {
    render(<DataTable label="Indexes" columns={columns} data={indexes} />);
    // The header read out with each cell is the column's name and nothing more.
    expect(screen.getByRole("columnheader", { name: "Name" })).toBeVisible();
    const button = screen.getByRole("button", { name: "Name" });
    expect(button).toHaveAttribute("title", "Sort ascending");
    expect(button).toHaveAccessibleDescription("Sort ascending");
    expect(button.querySelector("svg")).toHaveAttribute("aria-hidden", "true");
    // A column that does not sort has a plain header and says nothing about order.
    const note = screen.getByRole("columnheader", { name: "Note" });
    expect(within(note).queryByRole("button")).not.toBeInTheDocument();
    expect(headers().map((header) => header.getAttribute("aria-sort"))).toEqual([
      "none",
      "none",
      "none",
      null,
    ]);
  });

  it("goes ascending, descending, then back to the order the rows came in", async () => {
    const user = userEvent.setup();
    render(<DataTable label="Indexes" columns={columns} data={indexes} />);
    expect(names()).toEqual(["item 10", "Item 9", "alpha", "Beta"]);

    await user.click(screen.getByRole("button", { name: "Name" }));
    // Text sorts without regard to case, and the numbers in it sort as numbers.
    expect(names()).toEqual(["alpha", "Beta", "Item 9", "item 10"]);
    expect(headers()[0]).toHaveAttribute("aria-sort", "ascending");
    expect(screen.getByRole("button", { name: "Name" })).toHaveAttribute(
      "title",
      "Sort descending"
    );

    await user.click(screen.getByRole("button", { name: "Name" }));
    expect(names()).toEqual(["item 10", "Item 9", "Beta", "alpha"]);
    expect(headers()[0]).toHaveAttribute("aria-sort", "descending");
    expect(screen.getByRole("button", { name: "Name" })).toHaveAttribute("title", "Clear sort");

    await user.click(screen.getByRole("button", { name: "Name" }));
    expect(names()).toEqual(["item 10", "Item 9", "alpha", "Beta"]);
    expect(headers()[0]).toHaveAttribute("aria-sort", "none");
    // The header keeps the focus through all three.
    expect(screen.getByRole("button", { name: "Name" })).toHaveFocus();
  });

  it("puts missing values last in both directions, and leaves equal rows in their own order", async () => {
    const user = userEvent.setup();
    render(<DataTable label="Indexes" columns={columns} data={indexes} />);

    await user.click(screen.getByRole("button", { name: "Documents" }));
    expect(names()).toEqual(["alpha", "item 10", "Beta", "Item 9"]);
    await user.click(screen.getByRole("button", { name: "Documents" }));
    expect(names()).toEqual(["Beta", "item 10", "alpha", "Item 9"]);

    // "Vector" twice and "text" twice: each pair keeps the order it came in.
    await user.click(screen.getByRole("button", { name: "Kind" }));
    expect(names()).toEqual(["Item 9", "Beta", "item 10", "alpha"]);
    // One column sorts at a time.
    expect(headers().map((header) => header.getAttribute("aria-sort"))).toEqual([
      "none",
      "ascending",
      "none",
      null,
    ]);
  });

  it("takes its order from the caller when the order is controlled", async () => {
    const user = userEvent.setup();
    const seen = vi.fn();
    function Controlled() {
      const [sorting, setSorting] = useState<SortingState>([{ id: "name", desc: true }]);
      return (
        <DataTable
          label="Indexes"
          columns={columns}
          data={indexes}
          sorting={sorting}
          onSortingChange={(update) => {
            const next = typeof update === "function" ? update(sorting) : update;
            seen(next);
            setSorting(next);
          }}
        />
      );
    }
    render(<Controlled />);
    expect(names()).toEqual(["item 10", "Item 9", "Beta", "alpha"]);
    expect(headers()[0]).toHaveAttribute("aria-sort", "descending");

    await user.click(screen.getByRole("button", { name: "Name" }));
    expect(seen).toHaveBeenLastCalledWith([]);
    await user.click(screen.getByRole("button", { name: "Kind" }));
    expect(seen).toHaveBeenLastCalledWith([{ id: "kind", desc: false }]);
  });

  it("does not move when the caller ignores a change of order", async () => {
    const user = userEvent.setup();
    render(
      <DataTable
        label="Indexes"
        columns={columns}
        data={indexes}
        sorting={[]}
        onSortingChange={vi.fn()}
      />
    );
    await user.click(screen.getByRole("button", { name: "Name" }));
    expect(names()).toEqual(["item 10", "Item 9", "alpha", "Beta"]);
  });

  it("keeps a column's own sorting function", async () => {
    const user = userEvent.setup();
    const byLength: ColumnDef<Index>[] = [
      {
        accessorKey: "name",
        header: "Name",
        enableSorting: true,
        sortingFn: (a, b) => a.original.name.length - b.original.name.length,
      },
    ];
    render(<DataTable label="Indexes" columns={byLength} data={indexes} />);
    await user.click(screen.getByRole("button", { name: "Name" }));
    expect(names()).toEqual(["Beta", "alpha", "Item 9", "item 10"]);
  });

  it("says the order on a header that draws its own sort button", async () => {
    const user = userEvent.setup();
    const own: ColumnDef<Index>[] = [
      {
        accessorKey: "name",
        header: ({ column }) => <DataTableSortButton column={column}>Name</DataTableSortButton>,
      },
    ];
    render(<DataTable label="Indexes" columns={own} data={indexes} />);
    await user.click(screen.getByRole("button", { name: "Name" }));
    expect(screen.getByRole("columnheader", { name: "Name" })).toHaveAttribute(
      "aria-sort",
      "ascending"
    );
    expect(names()).toEqual(["alpha", "Beta", "Item 9", "item 10"]);
  });

  describe("paging", () => {
    it("keeps its own page and draws its pager only when there is more than one page", async () => {
      const user = userEvent.setup();
      const { rerender } = render(
        <DataTable label="Indexes" columns={columns} data={indexes} pageSize={3} />
      );
      expect(names()).toEqual(["item 10", "Item 9", "alpha"]);
      expect(screen.getByText("Page 1 of 2")).toBeVisible();
      expect(screen.getByRole("button", { name: "Previous page" })).toBeDisabled();
      await user.click(screen.getByRole("button", { name: "Next page" }));
      expect(names()).toEqual(["Beta"]);
      expect(screen.getByText("Page 2 of 2")).toBeVisible();

      rerender(<DataTable label="Indexes" columns={columns} data={indexes} pageSize={10} />);
      expect(screen.queryByRole("button", { name: "Next page" })).not.toBeInTheDocument();
    });

    it("sorts every row before it cuts the page", async () => {
      const user = userEvent.setup();
      render(<DataTable label="Indexes" columns={columns} data={indexes} pageSize={2} />);
      await user.click(screen.getByRole("button", { name: "Name" }));
      expect(names()).toEqual(["alpha", "Beta"]);
    });

    it("cuts the page the caller names and draws no pager when the page is controlled", () => {
      const onPaginationChange = vi.fn();
      const page = (pagination: PaginationState) => (
        <DataTable
          label="Indexes"
          columns={columns}
          data={indexes}
          pagination={pagination}
          onPaginationChange={onPaginationChange}
        />
      );
      const { rerender } = render(page({ pageIndex: 0, pageSize: 3 }));
      expect(names()).toEqual(["item 10", "Item 9", "alpha"]);
      expect(screen.queryByText(/^Page /)).not.toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Next page" })).not.toBeInTheDocument();

      rerender(page({ pageIndex: 1, pageSize: 3 }));
      expect(names()).toEqual(["Beta"]);
      // The table never moves a page it does not keep.
      expect(onPaginationChange).not.toHaveBeenCalled();
    });

    describe("with a filter, when the caller keeps the page", () => {
      function Paged({
        start,
        onCount,
        onPage,
      }: {
        start: number;
        onCount?: (count: number) => void;
        onPage?: (page: PaginationState) => void;
      }) {
        const [pagination, setPagination] = useState<PaginationState>({
          pageIndex: start,
          pageSize: 2,
        });
        return (
          <DataTable
            label="Indexes"
            columns={columns}
            data={indexes}
            filterColumn="name"
            filterPlaceholder="Filter indexes by name"
            pagination={pagination}
            onPaginationChange={(update) => {
              const next = typeof update === "function" ? update(pagination) : update;
              onPage?.(next);
              setPagination(next);
            }}
            onFilteredRowCountChange={onCount}
          />
        );
      }

      it("goes back to the first page when the filter changes", async () => {
        const user = userEvent.setup();
        const onPage = vi.fn();
        render(<Paged start={1} onPage={onPage} />);
        expect(names()).toEqual(["alpha", "Beta"]);
        await user.type(screen.getByRole("textbox", { name: "Filter indexes by name" }), "a");
        expect(onPage).toHaveBeenCalledExactlyOnceWith({ pageIndex: 0, pageSize: 2 });
        // "alpha" and "Beta" match, and both are shown.
        expect(names()).toEqual(["alpha", "Beta"]);
        expect(screen.queryByText("No results.")).not.toBeInTheDocument();
      });

      it("draws the last page that has rows when the caller's page is past the end", async () => {
        const user = userEvent.setup();
        // A caller that ignores the change of page.
        render(
          <DataTable
            label="Indexes"
            columns={columns}
            data={indexes}
            filterColumn="name"
            filterPlaceholder="Filter indexes by name"
            pagination={{ pageIndex: 1, pageSize: 2 }}
            onPaginationChange={vi.fn()}
          />
        );
        await user.type(screen.getByRole("textbox", { name: "Filter indexes by name" }), "item");
        expect(names()).toEqual(["item 10", "Item 9"]);
        expect(screen.queryByText("No results.")).not.toBeInTheDocument();
      });

      it("tells the caller how many rows are left, so it can draw its pager", async () => {
        const user = userEvent.setup();
        const onCount = vi.fn();
        render(<Paged start={0} onCount={onCount} />);
        expect(onCount).toHaveBeenLastCalledWith(4);
        await user.type(screen.getByRole("textbox", { name: "Filter indexes by name" }), "item");
        expect(onCount).toHaveBeenLastCalledWith(2);
        await user.clear(screen.getByRole("textbox", { name: "Filter indexes by name" }));
        expect(onCount).toHaveBeenLastCalledWith(4);
      });

      it("does not move a page that is already the first", async () => {
        const user = userEvent.setup();
        const onPage = vi.fn();
        render(<Paged start={0} onPage={onPage} />);
        await user.type(screen.getByRole("textbox", { name: "Filter indexes by name" }), "a");
        expect(onPage).not.toHaveBeenCalled();
      });
    });

    it("shows every row it is given when it does not paginate", () => {
      render(
        <DataTable label="Indexes" columns={columns} data={indexes} pageSize={2} paginate={false} />
      );
      expect(names()).toHaveLength(4);
      expect(screen.queryByText(/^Page /)).not.toBeInTheDocument();
    });
  });

  it("has a border unless it is told to be flat", () => {
    const { rerender } = render(<DataTable label="Indexes" columns={columns} data={indexes} />);
    const wrapper = () =>
      screen.getByRole("table").closest("[data-slot=table-container]")
        ?.parentElement as HTMLElement;
    expect(wrapper().className).toContain("border");
    rerender(<DataTable label="Indexes" columns={columns} data={indexes} bordered={false} />);
    expect(wrapper().className).not.toContain("border");
  });

  it("can be drawn without a label", () => {
    render(<DataTable columns={columns} data={indexes} />);
    expect(screen.getByRole("table")).not.toHaveAttribute("aria-label");
  });

  it("keeps a control in another cell above the row link, so it takes its own click", async () => {
    const user = userEvent.setup();
    const onRebuild = vi.fn();
    const withButton: ColumnDef<Index>[] = [
      { accessorKey: "name", header: "Name" },
      { accessorKey: "kind", header: "Kind" },
      {
        id: "rebuild",
        header: "Rebuild",
        cell: ({ row }) => (
          <button type="button" onClick={() => onRebuild(row.original.name)}>
            Rebuild index
          </button>
        ),
      },
    ];
    render(
      <DataTable
        label="Indexes"
        columns={withButton}
        data={indexes}
        rowHref={(index) => `/indexes/${index.name}`}
      />
    );
    const row = screen.getAllByRole("row")[3] as HTMLElement;
    const button = within(row).getByRole("button", { name: "Rebuild index" });
    // The link's overlay covers the row. A cell that is not the link's raises
    // the controls inside it above the overlay.
    const cell = button.closest("td") as HTMLElement;
    expect(cell.className).toContain("z-10");
    expect(cell.className).toMatch(/button[^\s]*\]:relative/);
    expect(within(row).getByRole("link").closest("td")?.className).not.toContain("z-10");
    await user.click(button);
    expect(onRebuild).toHaveBeenCalledExactlyOnceWith("alpha");
  });

  it("raises nothing when a row is not a link", () => {
    render(<DataTable label="Indexes" columns={columns} data={indexes} />);
    const row = screen.getAllByRole("row")[1] as HTMLElement;
    for (const cell of within(row).getAllByRole("cell")) {
      expect(cell.className).not.toContain("z-10");
    }
  });

  it("makes each row one link, drawn with the app's link", () => {
    render(
      <ConsoleProvider
        Link={({ href, ...props }) => <a data-router="yes" href={`/base${href}`} {...props} />}
        navigate={vi.fn()}
        pathname="/indexes"
      >
        <DataTable
          label="Indexes"
          columns={columns}
          data={indexes}
          rowHref={(index) => `/indexes/${index.name}`}
        />
      </ConsoleProvider>
    );
    const row = screen.getAllByRole("row")[3] as HTMLElement;
    const links = within(row).getAllByRole("link");
    expect(links).toHaveLength(1);
    expect(links[0]).toHaveTextContent("alpha");
    expect(links[0]).toHaveAttribute("href", "/base/indexes/alpha");
    expect(links[0]).toHaveAttribute("data-router", "yes");
    // The link is in the first column and stretches over the row.
    expect(links[0]?.closest("td")).toBe(within(row).getAllByRole("cell")[0]);
    expect(row).toHaveClass("relative");
  });

  it("puts the row link in the column it is told to", () => {
    render(
      <DataTable
        label="Indexes"
        columns={columns}
        data={indexes}
        rowHref={(index) => `/indexes/${index.name}`}
        rowLinkColumn="kind"
      />
    );
    const row = screen.getAllByRole("row")[1] as HTMLElement;
    expect(within(row).getByRole("link")).toHaveTextContent("Vector");
  });

  it("filters by one column and says so when nothing is left", async () => {
    const user = userEvent.setup();
    render(
      <DataTable
        label="Indexes"
        columns={columns}
        data={indexes}
        filterColumn="name"
        filterPlaceholder="Filter indexes by name"
        emptyMessage="No indexes found."
      />
    );
    await user.type(screen.getByRole("textbox", { name: "Filter indexes by name" }), "item");
    expect(names()).toEqual(["item 10", "Item 9"]);
    await user.type(screen.getByRole("textbox", { name: "Filter indexes by name" }), "zzz");
    expect(screen.getByText("No indexes found.")).toBeVisible();
  });
});

describe("DataTableSortButton", () => {
  // A column built by hand, with only the members a caller outside TanStack
  // has. It compiles against the type the package entry exports.
  function handColumn(initial: false | "asc" | "desc") {
    let direction = initial;
    const toggleSorting = vi.fn((desc?: boolean) => {
      direction = desc ? "desc" : "asc";
    });
    const column: DataTableSortableColumn = {
      getIsSorted: () => direction,
      toggleSorting,
    };
    return { column, toggleSorting };
  }

  it("accepts a column without clearSorting", () => {
    const withClear: DataTableSortableColumn = {
      getIsSorted: () => false,
      toggleSorting: () => {},
      clearSorting: () => {},
    };
    render(
      <>
        <DataTableSortButton column={handColumn(false).column}>Name</DataTableSortButton>
        <DataTableSortButton column={withClear}>Kind</DataTableSortButton>
      </>
    );
    expect(screen.getByRole("button", { name: "Name" })).toHaveAttribute(
      "title",
      "Sort ascending"
    );
  });

  it("goes from descending back to ascending when the column cannot clear its sort", async () => {
    const user = userEvent.setup();
    const { column, toggleSorting } = handColumn("desc");
    render(<DataTableSortButton column={column}>Name</DataTableSortButton>);
    const button = screen.getByRole("button", { name: "Name" });
    expect(button).toHaveAttribute("title", "Sort ascending");
    await user.click(button);
    expect(toggleSorting).toHaveBeenCalledWith(false);
  });

  it("clears the sort from descending when the column can", async () => {
    const user = userEvent.setup();
    const clearSorting = vi.fn();
    const toggleSorting = vi.fn();
    render(
      <DataTableSortButton column={{ getIsSorted: () => "desc", toggleSorting, clearSorting }}>
        Name
      </DataTableSortButton>
    );
    const button = screen.getByRole("button", { name: "Name" });
    expect(button).toHaveAttribute("title", "Clear sort");
    await user.click(button);
    expect(clearSorting).toHaveBeenCalledOnce();
    expect(toggleSorting).not.toHaveBeenCalled();
  });
});
