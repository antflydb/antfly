import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { usePageBreadcrumb } from "./breadcrumb";
import { LinkTable, ListPage, RecordsTable } from "./index";

interface Key {
  id: string;
  name: string;
  prefix: string;
  active: boolean;
}

const keys: Key[] = [
  { id: "k1", name: "Production", prefix: "af_live_1", active: true },
  { id: "k2", name: "Staging", prefix: "af_live_2", active: false },
];

function keysTable(rows: Key[]) {
  return (
    <LinkTable
      label="Keys"
      rows={rows}
      rowKey={(key) => key.id}
      href={(key) => `/keys/${key.id}`}
      name={(key) => key.name}
      nameDetail={(key) => key.prefix}
      status={(key) =>
        key.active ? { kind: "ok", label: "Active" } : { kind: "neutral", label: "Revoked" }
      }
      columns={[{ header: "Kind", cell: () => "Server" }]}
    />
  );
}

const create = { label: "Create key", href: "/keys/new" };
const empty = "No keys yet. Create one to connect an application to this table.";

function Trail() {
  return <output data-testid="trail">{JSON.stringify(usePageBreadcrumb("/"))}</output>;
}

describe("ListPage", () => {
  it("renders one title, one solid create action, and the rest after it", () => {
    render(
      <ListPage
        title="Keys"
        create={create}
        more={[{ label: "Export keys", onSelect: vi.fn() }]}
        empty={empty}
      >
        {keysTable(keys)}
      </ListPage>
    );

    expect(screen.getAllByRole("heading", { level: 1 })).toHaveLength(1);
    expect(screen.getByRole("heading", { level: 1, name: "Keys" })).toBeInTheDocument();

    const createLinks = screen.getAllByRole("link", { name: "Create key" });
    expect(createLinks).toHaveLength(1);
    expect(createLinks[0]).toHaveAttribute("href", "/keys/new");
    expect(createLinks[0]).toHaveAttribute("data-variant", "default");

    // One other action is a plain button with its own name, after the create button.
    const more = screen.getByRole("button", { name: "Export keys" });
    expect(more).toHaveAttribute("data-variant", "outline");
    expect(
      (createLinks[0] as HTMLElement).compareDocumentPosition(more) &
        Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "More actions" })).not.toBeInTheDocument();
    expect(document.querySelectorAll('[data-variant="default"]')).toHaveLength(1);
  });

  it("makes each row one link to the detail page, name first and status second", () => {
    render(
      <ListPage title="Keys" create={create} empty={empty}>
        {keysTable(keys)}
      </ListPage>
    );

    const table = screen.getByRole("table", { name: "Keys" });
    const headers = within(table).getAllByRole("columnheader");
    expect(headers.map((header) => header.textContent)).toEqual(["Name", "Status", "Kind"]);

    const rows = within(table).getAllByRole("row").slice(1);
    expect(rows).toHaveLength(2);
    const first = rows[0] as HTMLElement;
    const links = within(first).getAllByRole("link");
    expect(links).toHaveLength(1);
    expect(links[0]).toHaveAttribute("href", "/keys/k1");
    expect(links[0]).toHaveTextContent("Production");
    // The link stretches over the row, so the whole row is the target.
    expect(first.className).toContain("relative");
    expect(links[0]?.className).toContain("after:absolute");
    expect(links[0]?.className).toContain("after:inset-0");

    const cells = within(first).getAllByRole("cell");
    expect(cells[0]).toHaveTextContent("Production");
    expect(cells[0]).toHaveTextContent("af_live_1");
    expect(cells[1]).toHaveTextContent("Active");
  });

  it("shows one sentence and the create action when the list is empty", () => {
    render(
      <ListPage title="Keys" create={create} empty={empty}>
        {keysTable([])}
      </ListPage>
    );

    expect(screen.getByText(empty)).toBeInTheDocument();
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    expect(screen.getAllByRole("link", { name: "Create key" })).toHaveLength(1);
  });

  it("shows a create action that is unavailable as disabled with its reason", () => {
    render(
      <ListPage
        title="Keys"
        create={{ ...create, unavailableReason: "Only admins can create keys." }}
        empty={empty}
      >
        {keysTable(keys)}
      </ListPage>
    );

    const button = screen.getByRole("button", { name: "Create key" });
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription("Only admins can create keys.");
  });

  it("renders records as rows that are not links", () => {
    render(
      <ListPage title="Requests" empty="Requests appear here after the first query.">
        <RecordsTable
          label="Requests"
          rows={[{ id: "r1", duration: "12 ms" }]}
          rowKey={(request) => request.id}
          columns={[{ header: "Duration", cell: (request) => request.duration }]}
        />
      </ListPage>
    );

    const table = screen.getByRole("table", { name: "Requests" });
    expect(within(table).queryByRole("link")).not.toBeInTheDocument();
    expect(within(table).getByText("12 ms")).toBeInTheDocument();
  });

  it("shows pagination only when there is more than one page", () => {
    const { rerender } = render(
      <ListPage
        title="Keys"
        empty={empty}
        pagination={{ page: 1, pageCount: 1, hrefForPage: (page) => `?page=${page}` }}
      >
        {keysTable(keys)}
      </ListPage>
    );
    expect(screen.queryByRole("navigation", { name: "Pages" })).not.toBeInTheDocument();

    rerender(
      <ListPage
        title="Keys"
        empty={empty}
        pagination={{ page: 1, pageCount: 3, hrefForPage: (page) => `?page=${page}` }}
      >
        {keysTable(keys)}
      </ListPage>
    );
    const pages = screen.getByRole("navigation", { name: "Pages" });
    expect(within(pages).getByRole("link", { name: "Next page" })).toHaveAttribute(
      "href",
      "?page=2"
    );
    expect(within(pages).getByRole("button", { name: "Previous page" })).toBeDisabled();
  });

  it("keeps filters and says nothing matches when a filter empties the list", () => {
    render(
      <ListPage
        title="Keys"
        create={create}
        empty={empty}
        filtered
        filters={<input aria-label="Search keys" />}
      >
        {keysTable([])}
      </ListPage>
    );

    expect(screen.getByLabelText("Search keys")).toBeInTheDocument();
    expect(screen.getByText("Nothing matches these filters.")).toBeInTheDocument();
    expect(screen.queryByText(empty)).not.toBeInTheDocument();
  });

  it("shows a skeleton while loading and an alert with retry on error", () => {
    const onRetry = vi.fn();
    const { rerender } = render(
      <ListPage title="Keys" empty={empty} loading>
        {keysTable([])}
      </ListPage>
    );
    expect(screen.getByRole("status", { name: "Loading" })).toBeInTheDocument();
    expect(screen.queryByText(empty)).not.toBeInTheDocument();

    rerender(
      <ListPage title="Keys" empty={empty} error={{ message: "Request failed", onRetry }}>
        {keysTable([])}
      </ListPage>
    );
    expect(screen.getByRole("alert")).toHaveTextContent("Unable to load keys");
    screen.getByRole("button", { name: "Retry" }).click();
    expect(onRetry).toHaveBeenCalledTimes(1);
  });

  it.each([
    ["OAuth clients", "Unable to load OAuth clients"],
    ["API tokens", "Unable to load API tokens"],
    ["Group mappings", "Unable to load group mappings"],
  ])("names a %s list that failed as its title is written", (title, sentence) => {
    render(
      <ListPage title={title} empty={empty} error={{ message: "Try again.", onRetry: vi.fn() }}>
        {keysTable([])}
      </ListPage>
    );
    expect(screen.getByRole("alert")).toHaveTextContent(sentence);
  });

  it("rejects children that are not a table", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(() =>
      render(
        <ListPage title="Keys" empty={empty}>
          <form />
        </ListPage>
      )
    ).toThrow(/ListPage accepts only/);
    quiet.mockRestore();
  });

  it("shows one notice in place of the table and the button when the list may not be read", () => {
    render(
      <ListPage
        title="Keys"
        create={{ label: "Create key", href: "/keys/new" }}
        more={[{ label: "Export keys", onSelect: vi.fn() }]}
        empty="No keys yet."
        notice="You do not have permission to see the keys of this table."
      >
        {keysTable(keys)}
      </ListPage>
    );

    expect(screen.getByRole("heading", { level: 1, name: "Keys" })).toBeVisible();
    expect(
      screen.getByText("You do not have permission to see the keys of this table.")
    ).toBeVisible();
    expect(document.querySelectorAll('[data-slot="console-page-notice"]')).toHaveLength(1);
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    expect(screen.queryByText("No keys yet.")).not.toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "Create key" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "More actions" })).not.toBeInTheDocument();
  });

  it("creates through a confirmation it renders itself when the noun has nothing to fill in", async () => {
    const onConfirm = vi.fn().mockResolvedValueOnce(false).mockResolvedValueOnce(true);
    render(
      <ListPage
        title="Backups"
        create={{
          label: "Create backup",
          confirm: {
            title: "Create a backup of Production?",
            consequence: "Backups are billed as object storage while they are kept.",
            onConfirm,
          },
        }}
        empty="No backups yet."
      >
        {keysTable(keys)}
      </ListPage>
    );

    const button = screen.getByRole("button", { name: "Create backup" });
    expect(button).toHaveAttribute("data-variant", "default");
    expect(screen.queryByRole("link", { name: "Create backup" })).not.toBeInTheDocument();
    fireEvent.click(button);

    const dialog = screen.getByRole("alertdialog");
    expect(within(dialog).getByText("Create a backup of Production?")).toBeVisible();
    expect(dialog).toHaveTextContent("Backups are billed as object storage while they are kept.");
    expect(onConfirm).not.toHaveBeenCalled();

    // A create that fails leaves the confirmation open, and one that succeeds closes it.
    const confirm = within(dialog).getByRole("button", { name: "Create backup" });
    await act(async () => {
      fireEvent.click(confirm);
    });
    expect(onConfirm).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("alertdialog")).toBeVisible();
    await act(async () => {
      fireEvent.click(
        within(screen.getByRole("alertdialog")).getByRole("button", { name: "Create backup" })
      );
    });
    expect(onConfirm).toHaveBeenCalledTimes(2);
    expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument();
  });

  it("does not open the confirmation from a create button that is unavailable", () => {
    render(
      <ListPage
        title="Backups"
        create={{
          label: "Create backup",
          unavailableReason: "A backup is already in progress.",
          confirm: { title: "Create?", consequence: "It costs.", onConfirm: vi.fn() },
        }}
        empty="No backups yet."
      >
        {keysTable(keys)}
      </ListPage>
    );
    const button = screen.getByRole("button", { name: "Create backup" });
    expect(button).toBeDisabled();
    fireEvent.click(button);
    expect(screen.queryByRole("alertdialog")).not.toBeInTheDocument();
  });

  it("puts two or more other actions behind a three-dot button named More actions, which comes last", async () => {
    render(
      <ListPage
        title="Keys"
        create={create}
        more={[
          { label: "Export keys", onSelect: vi.fn() },
          { label: "Import keys", href: "/keys/import" },
        ]}
        empty={empty}
      >
        {keysTable(keys)}
      </ListPage>
    );

    const trigger = screen.getByRole("button", { name: "More actions" });
    expect(trigger).toHaveAttribute("title", "More actions");
    expect(
      screen.getByRole("link", { name: "Create key" }).compareDocumentPosition(trigger) &
        Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Export keys" })).not.toBeInTheDocument();
    fireEvent.keyDown(trigger, { key: "Enter" });
    const menu = await screen.findByRole("menu");
    expect(
      within(menu)
        .getAllByRole("menuitem")
        .map((item) => item.textContent)
    ).toEqual(["Export keys", "Import keys"]);
  });

  it("keeps a row's actions a menu even when there is one, named for its row", async () => {
    const onRevoke = vi.fn();
    render(
      <ListPage title="Keys" empty={empty}>
        <LinkTable
          label="Keys"
          rows={keys}
          rowKey={(key) => key.id}
          href={(key) => `/keys/${key.id}`}
          name={(key) => key.name}
          rowActions={() => [{ label: "Revoke key", onSelect: onRevoke }]}
        />
      </ListPage>
    );

    // Rows line up: no row shows its one action as a button of its own.
    expect(screen.queryByRole("button", { name: "Revoke key" })).not.toBeInTheDocument();
    const trigger = screen.getByRole("button", { name: "More actions for Production" });
    expect(screen.getByRole("button", { name: "More actions for Staging" })).toBeInTheDocument();
    fireEvent.keyDown(trigger, { key: "Enter" });
    fireEvent.click(await screen.findByRole("menuitem", { name: "Revoke key" }));
    expect(onRevoke).toHaveBeenCalledOnce();
  });

  it("names itself in the breadcrumb only when it sits below a sidebar item", () => {
    const view = render(
      <>
        <ListPage title="Backups" empty="No backups yet.">
          {keysTable(keys)}
        </ListPage>
        <Trail />
      </>
    );
    expect(screen.getByTestId("trail")).toHaveTextContent("null");

    view.rerender(
      <>
        <ListPage title="Restores" parents={[]} empty="No restores yet.">
          {keysTable(keys)}
        </ListPage>
        <Trail />
      </>
    );
    expect(JSON.parse(screen.getByTestId("trail").textContent ?? "null")).toEqual([
      { label: "Restores" },
    ]);
  });
});
