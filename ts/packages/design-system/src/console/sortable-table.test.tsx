import "@testing-library/jest-dom/vitest";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { LinkTable, ListPage, type Sorters, sortDate, sortList } from "./index";
import { navigate, TestConsole } from "./test-support/console";

interface Key {
  id: string;
  name: string;
  active: boolean;
  note: string;
  created: string;
}

const keys: Key[] = [
  { id: "k1", name: "Staging", active: false, note: "For tests", created: "2024-03-01T00:00:00Z" },
  { id: "k2", name: "analytics", active: true, note: "", created: "2024-01-01T00:00:00Z" },
  { id: "k3", name: "Production", active: true, note: "Live", created: "2024-02-01T00:00:00Z" },
];

const sorters: Sorters<Key> = {
  name: (key) => key.name,
  status: (key) => (key.active ? "Active" : "Revoked"),
  created: (key) => sortDate(key.created),
};

/** A list page at an address. */
function Keys({
  searchParams,
  sortable = true,
}: {
  searchParams: URLSearchParams;
  sortable?: boolean;
}) {
  const sorted = sortList(keys, sorters, searchParams, "/keys");
  return (
    <ListPage title="Keys" empty="No keys yet.">
      <LinkTable
        label="Keys"
        rows={sorted.rows}
        rowKey={(key) => key.id}
        href={(key) => `/keys/${key.id}`}
        name={(key) => key.name}
        status={(key) =>
          key.active ? { kind: "ok", label: "Active" } : { kind: "neutral", label: "Revoked" }
        }
        columns={[
          { header: "Note", cell: (key) => key.note },
          { header: "Created", sortKey: "created", cell: (key) => key.created },
        ]}
        rowActions={() => [{ label: "Revoke key", onSelect: vi.fn() }]}
        sort={sortable ? sorted.sort : undefined}
      />
    </ListPage>
  );
}

function renderAt(query: string, props: { sortable?: boolean } = {}) {
  // The address changes in place: the page renders again and nothing is mounted anew.
  return render(
    <TestConsole initial={query ? `/keys?${query}` : "/keys"}>
      {(address) => <Keys searchParams={address.searchParams} {...props} />}
    </TestConsole>
  );
}

const headers = () => screen.getAllByRole("columnheader");
const names = () =>
  screen
    .getAllByRole("row")
    .slice(1)
    .map((row) => within(row).getByRole("link").textContent);

describe("LinkTable, sorting", () => {
  it("makes a button of each header the list sorts by, and of no other", () => {
    renderAt("");

    expect(headers().map((header) => header.textContent)).toEqual([
      "Name",
      "Status",
      "Note",
      "Created",
      "Actions",
    ]);
    expect(headers().map((header) => within(header).queryByRole("button")?.title)).toEqual([
      "Sort ascending",
      "Sort ascending",
      undefined,
      "Sort ascending",
      undefined,
    ]);
    // The header that is read out with each cell is the column's name and nothing more.
    expect(
      headers()
        .map((header) => header)
        .slice(0, 4)
    ).toEqual([
      screen.getByRole("columnheader", { name: "Name" }),
      screen.getByRole("columnheader", { name: "Status" }),
      screen.getByRole("columnheader", { name: "Note" }),
      screen.getByRole("columnheader", { name: "Created" }),
    ]);
    expect(screen.getByRole("button", { name: "Name" })).toHaveAccessibleDescription(
      "Sort ascending"
    );
    // A header that does not sort says nothing about order.
    expect(headers().map((header) => header.getAttribute("aria-sort"))).toEqual([
      "none",
      "none",
      null,
      "none",
      null,
    ]);
    expect(names()).toEqual(["Staging", "analytics", "Production"]);
  });

  it("says the order on the sorted header only, and what the next click does", () => {
    renderAt("sort=created&dir=desc");

    expect(headers().map((header) => header.getAttribute("aria-sort"))).toEqual([
      "none",
      "none",
      null,
      "descending",
      null,
    ]);
    expect(
      screen.getByRole("button", { name: "Created", description: "Clear sort" })
    ).toBeVisible();
    expect(
      screen.getByRole("button", { name: "Name", description: "Sort ascending" })
    ).toBeVisible();
    expect(names()).toEqual(["Staging", "Production", "analytics"]);
  });

  it("goes ascending, descending, then back to the list's own order", async () => {
    const user = userEvent.setup();
    renderAt("page=2");

    await user.click(screen.getByRole("button", { name: "Name", description: "Sort ascending" }));
    expect(navigate).toHaveBeenLastCalledWith("/keys?sort=name&dir=asc", { replace: true });
    expect(names()).toEqual(["analytics", "Production", "Staging"]);
    expect(headers()[0]).toHaveAttribute("aria-sort", "ascending");

    await user.click(screen.getByRole("button", { name: "Name", description: "Sort descending" }));
    expect(navigate).toHaveBeenLastCalledWith("/keys?sort=name&dir=desc", { replace: true });
    expect(names()).toEqual(["Staging", "Production", "analytics"]);
    expect(headers()[0]).toHaveAttribute("aria-sort", "descending");

    await user.click(screen.getByRole("button", { name: "Name", description: "Clear sort" }));
    expect(navigate).toHaveBeenLastCalledWith("/keys", { replace: true });
    expect(names()).toEqual(["Staging", "analytics", "Production"]);
    expect(headers()[0]).toHaveAttribute("aria-sort", "none");
  });

  it("sorts one column at a time", async () => {
    const user = userEvent.setup();
    renderAt("sort=name&dir=desc");

    await user.click(screen.getByRole("button", { name: "Status", description: "Sort ascending" }));
    expect(navigate).toHaveBeenLastCalledWith("/keys?sort=status&dir=asc", { replace: true });
    expect(headers().map((header) => header.getAttribute("aria-sort"))).toEqual([
      "none",
      "ascending",
      null,
      "none",
      null,
    ]);
    // The two active keys keep the list's own order.
    expect(names()).toEqual(["analytics", "Production", "Staging"]);
  });

  it("sorts from the keyboard, and the header keeps the focus", async () => {
    const user = userEvent.setup();
    renderAt("");

    await user.tab();
    expect(
      screen.getByRole("button", { name: "Name", description: "Sort ascending" })
    ).toHaveFocus();
    await user.keyboard("{Enter}");
    const sorted = screen.getByRole("button", { name: "Name", description: "Sort descending" });
    expect(sorted).toHaveFocus();
    expect(names()).toEqual(["analytics", "Production", "Staging"]);

    await user.keyboard(" ");
    expect(screen.getByRole("button", { name: "Name", description: "Clear sort" })).toHaveFocus();
    expect(names()).toEqual(["Staging", "Production", "analytics"]);

    // Each header is one tab stop, before the rows.
    await user.tab();
    expect(
      screen.getByRole("button", { name: "Status", description: "Sort ascending" })
    ).toHaveFocus();
    await user.tab();
    expect(
      screen.getByRole("button", { name: "Created", description: "Sort ascending" })
    ).toHaveFocus();
    await user.tab();
    expect(screen.getByRole("link", { name: "Staging" })).toHaveFocus();
  });

  it("announces nothing beyond the header's own state", async () => {
    const user = userEvent.setup();
    renderAt("");
    await user.click(screen.getByRole("button", { name: "Name", description: "Sort ascending" }));

    // The provider's region for a new page stays empty: a sort order is not a new page.
    const arrival = document.querySelector('[data-slot="page-arrival"]');
    expect(arrival).toBeEmptyDOMElement();
    expect(screen.queryAllByRole("status").filter((region) => region !== arrival)).toEqual([]);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(
      Array.from(document.querySelectorAll("[aria-live]")).filter((region) => region !== arrival)
    ).toEqual([]);
  });

  it("keeps each row one link, with its status and its row actions", () => {
    renderAt("sort=name&dir=asc");

    const row = screen.getByRole("link", { name: "analytics" }).closest("tr") as HTMLElement;
    expect(within(row).getByRole("link")).toHaveAttribute("href", "/keys/k2");
    expect(within(row).getByText("Active")).toBeVisible();
    expect(within(row).getByRole("button", { name: "More actions for analytics" })).toBeVisible();
  });

  it("has plain headers when the table is given no order", () => {
    renderAt("", { sortable: false });

    for (const header of headers()) {
      expect(header).not.toHaveAttribute("aria-sort");
      expect(within(header).queryByRole("button")).not.toBeInTheDocument();
    }
  });
});
