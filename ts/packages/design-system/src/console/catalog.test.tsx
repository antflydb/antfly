import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { Catalog, CatalogEntry, CatalogGroup, CatalogPage, LinkTable, ListPage } from "./index";

const published = vi.hoisted(() => vi.fn());
vi.mock("./breadcrumb", () => ({ usePublishPageBreadcrumb: published }));

const logo = <svg data-testid="logo" aria-hidden="true" />;

function entries() {
  return [
    <CatalogGroup key="chat" title="Chat">
      <CatalogEntry
        logo={logo}
        name="Northwind"
        line="Messages of one account."
        count="2 connected"
        href="/new/northwind"
      />
      <CatalogEntry
        logo={logo}
        name="Contoso"
        line="Channels of one server."
        href="/new/contoso"
        unavailableReason="Admins can add this."
      />
      <CatalogEntry logo={logo} name="Fabrikam" line="Chats of one tenant." href="/new/fabrikam" />
    </CatalogGroup>,
    <CatalogGroup key="code" title="Code">
      <CatalogEntry logo={logo} name="Tailspin" line="Repositories." href="/new/tailspin" />
    </CatalogGroup>,
  ];
}

function simpleCatalog() {
  return <Catalog title="Add a thing">{entries()}</Catalog>;
}

describe("Catalog", () => {
  it("names the catalog with a section heading and each category with a heading below it", () => {
    render(simpleCatalog());

    const catalog = screen.getByRole("region", { name: "Add a thing" });
    expect(within(catalog).getByRole("heading", { level: 2, name: "Add a thing" })).toBeVisible();
    expect(
      within(catalog)
        .getAllByRole("heading", { level: 3 })
        .map((heading) => heading.textContent)
    ).toEqual(["Chat", "Code"]);
    expect(screen.queryByRole("heading", { level: 1 })).not.toBeInTheDocument();
  });

  it("shows each entry as one link holding the logo, the name, one line and the count", () => {
    render(simpleCatalog());

    const list = screen.getByRole("list", { name: "Chat" });
    expect(within(list).getAllByRole("listitem")).toHaveLength(3);
    const tile = within(list).getByRole("link", { name: /^Northwind/ });
    expect(tile).toHaveAttribute("href", "/new/northwind");
    expect(tile).toHaveTextContent("Messages of one account.");
    expect(tile).toHaveTextContent("2 connected");
    expect(within(tile).getByTestId("logo")).toBeInTheDocument();
    // The whole tile is the link: nothing else in it can be focused or pressed.
    expect(tile.closest("li")?.querySelectorAll("a, button, input, select, textarea")).toHaveLength(
      1
    );
    expect(
      within(screen.getByRole("link", { name: /^Fabrikam/ })).queryByText(/connected/)
    ).toBeNull();
  });

  it("holds no buttons, menus or forms", () => {
    render(simpleCatalog());

    const catalog = screen.getByRole("region", { name: "Add a thing" });
    expect(within(catalog).queryByRole("button")).not.toBeInTheDocument();
    expect(within(catalog).queryByRole("menu")).not.toBeInTheDocument();
    expect(catalog.querySelector("form, input, select")).toBeNull();
  });

  it("keeps an entry that cannot be added, not as a link to follow, with the reason tied to it", () => {
    render(simpleCatalog());

    const tile = screen.getByRole("link", { name: /^Contoso/ });
    expect(tile).not.toHaveAttribute("href");
    expect(tile).toHaveAttribute("aria-disabled", "true");
    expect(tile).toHaveAccessibleDescription("Admins can add this.");
    expect(within(tile).getByText("Admins can add this.")).toBeVisible();
    // It stays in the order of the keyboard, between the tiles beside it.
    expect(tile).toHaveAttribute("tabindex", "0");
    expect(tile).not.toHaveAttribute("disabled");
    // It keeps its place among the others.
    const names = within(screen.getByRole("list", { name: "Chat" }))
      .getAllByRole("listitem")
      .map((item) => item.querySelector('[data-slot="item-title"]')?.textContent);
    expect(names).toEqual(["Northwind", "Contoso", "Fabrikam"]);
  });

  it("reaches an entry that cannot be added with the keyboard, and does not follow it", async () => {
    const user = userEvent.setup();
    render(simpleCatalog());
    await user.tab();
    expect(screen.getByRole("link", { name: /^Northwind/ })).toHaveFocus();
    await user.tab();
    const tile = screen.getByRole("link", { name: /^Contoso/ });
    expect(tile).toHaveFocus();
    expect(tile).toHaveAccessibleDescription("Admins can add this.");
    await user.keyboard("{Enter}");
    expect(tile).toHaveFocus();
    await user.tab();
    expect(screen.getByRole("link", { name: /^Fabrikam/ })).toHaveFocus();
  });

  it("gives every tile one width and leaves a short last row short", () => {
    render(simpleCatalog());

    for (const name of ["Chat", "Code"]) {
      const list = screen.getByRole("list", { name });
      expect(list.className).toContain("grid-cols-[repeat(auto-fill,");
      expect(list.className).not.toContain("auto-fit");
    }
    // A category of one has one tile: nothing is added to fill the row.
    expect(
      within(screen.getByRole("list", { name: "Code" })).getAllByRole("listitem")
    ).toHaveLength(1);
  });

  it("shows a focus ring on a tile, which is a single tab stop", () => {
    render(simpleCatalog());

    const tile = screen.getByRole("link", { name: /^Northwind/ });
    expect(tile.className).toContain("focus-visible:ring-2");
    expect(tile).not.toHaveAttribute("tabindex");
    expect(tile.querySelector("[tabindex]")).toBeNull();
  });

  it("has no search and no category filter", () => {
    render(simpleCatalog());

    expect(screen.queryByRole("searchbox")).not.toBeInTheDocument();
    expect(screen.queryByRole("combobox")).not.toBeInTheDocument();
  });

  it("accepts only categories, and a category accepts only entries", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() =>
      render(
        <Catalog title="Add a thing">
          <div>Something else</div>
        </Catalog>
      )
    ).toThrow(/Catalog accepts only/);
    expect(() =>
      render(
        <Catalog title="Add a thing">
          <CatalogGroup title="Chat">
            <button type="button">Add</button>
          </CatalogGroup>
        </Catalog>
      )
    ).toThrow(/CatalogGroup accepts only/);
    quiet.mockRestore();
  });
});

describe("CatalogPage", () => {
  it("has the page title, a cancel link and the catalog, and publishes the title", () => {
    render(
      <CatalogPage title="Add thing" description="Choose a product." cancelHref="/things">
        {simpleCatalog()}
      </CatalogPage>
    );

    expect(screen.getAllByRole("heading", { level: 1 })).toHaveLength(1);
    expect(screen.getByRole("heading", { level: 1, name: "Add thing" })).toBeVisible();
    expect(screen.getByText("Choose a product.")).toBeVisible();
    expect(screen.getByRole("link", { name: "Cancel" })).toHaveAttribute("href", "/things");
    expect(screen.getByRole("region", { name: "Add a thing" })).toBeVisible();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
    expect(published).toHaveBeenCalledWith("Add thing");
  });

  it("shows one notice in place of the catalog, and keeps Cancel", () => {
    render(
      <CatalogPage title="Add thing" cancelHref="/things" notice="You may not add things.">
        {simpleCatalog()}
      </CatalogPage>
    );

    expect(screen.getByText("You may not add things.")).toBeVisible();
    expect(screen.queryByRole("region", { name: "Add a thing" })).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Cancel" })).toBeVisible();
  });

  it("shows a skeleton while loading and an error with a retry when loading fails", () => {
    const onRetry = vi.fn();
    const first = render(
      <CatalogPage title="Add thing" cancelHref="/things" loading>
        {simpleCatalog()}
      </CatalogPage>
    );
    expect(screen.getByRole("status", { name: "Loading" })).toBeVisible();
    expect(screen.queryByRole("region", { name: "Add a thing" })).not.toBeInTheDocument();
    first.unmount();

    render(
      <CatalogPage
        title="Add thing"
        cancelHref="/things"
        error={{ message: "Try again.", onRetry }}
      >
        {simpleCatalog()}
      </CatalogPage>
    );
    expect(screen.getByText("Try again.")).toBeVisible();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledOnce();
  });

  it("accepts exactly one catalog", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() =>
      render(
        <CatalogPage title="Add thing" cancelHref="/things">
          <p>Not a catalog</p>
        </CatalogPage>
      )
    ).toThrow(/CatalogPage accepts only/);
    expect(() =>
      render(
        <CatalogPage title="Add thing" cancelHref="/things">
          {simpleCatalog()}
          {simpleCatalog()}
        </CatalogPage>
      )
    ).toThrow(/exactly one catalog/);
    quiet.mockRestore();
  });
});

describe("ListPage with a catalog", () => {
  interface Thing {
    id: string;
    name: string;
  }
  const table = (rows: Thing[]) => (
    <LinkTable
      label="Things"
      rows={rows}
      rowKey={(thing) => thing.id}
      href={(thing) => `/things/${thing.id}`}
      name={(thing) => thing.name}
      status={() => ({ kind: "ok", label: "Connected" })}
      columns={[]}
    />
  );
  const things: Thing[] = [{ id: "t1", name: "First" }];

  it("puts the rows under Your {nouns}, the catalog after them, and has no create button", () => {
    render(
      <ListPage title="Things" catalog={simpleCatalog()}>
        {table(things)}
      </ListPage>
    );

    expect(screen.getByRole("heading", { level: 1, name: "Things" })).toBeVisible();
    expect(
      screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
    ).toEqual(["Your things", "Add a thing"]);
    const rows = screen.getByRole("region", { name: "Your things" });
    expect(within(rows).getByRole("table", { name: "Things" })).toBeVisible();
    const catalog = screen.getByRole("region", { name: "Add a thing" });
    expect(rows.compareDocumentPosition(catalog) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(
      document.querySelector('a[data-variant="default"], button[data-variant="default"]')
    ).toBeNull();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("leaves the rows section out when there are none, with no empty state", () => {
    render(
      <ListPage title="Things" catalog={simpleCatalog()}>
        {table([])}
      </ListPage>
    );

    expect(screen.queryByRole("heading", { name: "Your things" })).not.toBeInTheDocument();
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    expect(screen.queryByText(/yet/)).not.toBeInTheDocument();
    expect(screen.getByRole("region", { name: "Add a thing" })).toBeVisible();
  });

  it("keeps loading, error, notice and incomplete as on any list", () => {
    const loading = render(
      <ListPage title="Things" catalog={simpleCatalog()} loading>
        {table([])}
      </ListPage>
    );
    expect(screen.getByRole("status", { name: "Loading" })).toBeVisible();
    expect(screen.queryByRole("region", { name: "Add a thing" })).not.toBeInTheDocument();
    loading.unmount();

    const failed = render(
      <ListPage title="Things" catalog={simpleCatalog()} error={{ onRetry: vi.fn() }}>
        {table([])}
      </ListPage>
    );
    expect(screen.getByText("Unable to load things")).toBeVisible();
    expect(screen.queryByRole("region", { name: "Add a thing" })).not.toBeInTheDocument();
    failed.unmount();

    const refused = render(
      <ListPage title="Things" catalog={simpleCatalog()} notice="You may not see things.">
        {table(things)}
      </ListPage>
    );
    expect(screen.getByText("You may not see things.")).toBeVisible();
    expect(screen.queryByRole("region", { name: "Add a thing" })).not.toBeInTheDocument();
    refused.unmount();

    render(
      <ListPage
        title="Things"
        catalog={simpleCatalog()}
        incomplete={{ message: "Part is missing.", onRetry: vi.fn() }}
      >
        {table(things)}
      </ListPage>
    );
    expect(screen.getByText("Part is missing.")).toBeVisible();
    expect(screen.getByRole("table", { name: "Things" })).toBeVisible();
    expect(screen.getByRole("region", { name: "Add a thing" })).toBeVisible();
  });

  it("does not accept a create button and a catalog together", () => {
    const both = (
      // @ts-expect-error A list has a create button or a catalog, never both.
      <ListPage title="Things" catalog={simpleCatalog()} create={{ label: "Add", href: "/new" }}>
        {table(things)}
      </ListPage>
    );
    expect(both).toBeTruthy();
  });

  it("accepts exactly one catalog, and nothing else in its place", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() =>
      render(
        <ListPage title="Things" catalog={<p>Not a catalog</p>}>
          {table(things)}
        </ListPage>
      )
    ).toThrow(/ListPage accepts only/);
    quiet.mockRestore();
  });
});
