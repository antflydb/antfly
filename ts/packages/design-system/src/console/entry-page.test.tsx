import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { CreatePage, EntryPage, Step } from "./index";

describe("EntryPage", () => {
  it("says one thing and offers one solid action, with at most one other", () => {
    const accept = vi.fn();
    render(
      <EntryPage
        title="Join Acme as a developer"
        sentence="You will join as alex@example.com."
        primaryAction={{ label: "Join cluster", onSelect: accept }}
        secondaryAction={{ label: "Back to tables", href: "/" }}
      />
    );
    expect(screen.getByRole("heading", { level: 1 })).toHaveTextContent("Join Acme as a developer");
    // The sentence is in a live region, so a change of state is announced.
    expect(screen.getByRole("status")).toHaveTextContent("You will join as alex@example.com.");
    expect(document.querySelectorAll('[data-variant="default"]')).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: "Join cluster" }));
    expect(accept).toHaveBeenCalledOnce();
    // A way back carries the arrow every way back does.
    const back = screen.getByRole("link", { name: "Back to tables" });
    expect(back).toHaveAttribute("href", "/");
    expect(back.querySelector("svg")).not.toBeNull();
    expect(document.querySelector('[data-slot="console-page"]')).not.toBeNull();
  });

  it("shows only a skeleton and what it is doing while it finds its state", () => {
    render(
      <EntryPage
        title="Join cluster"
        sentence="Checking this cluster."
        loading
        primaryAction={{ label: "Join cluster", onSelect: () => undefined }}
      />
    );
    expect(screen.getByRole("status")).toHaveTextContent("Checking this cluster.");
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("shows an error with a retry in place of everything below the title", () => {
    const retry = vi.fn();
    render(
      <EntryPage
        title="Welcome to Antfly"
        sentence="Never shown with the error."
        loadError={{
          title: "Unable to load your clusters",
          message: "Your clusters could not be loaded. Try again.",
          onRetry: retry,
        }}
        primaryAction={{ label: "Create cluster", href: "/clusters/new" }}
      />
    );
    expect(screen.getByRole("alert")).toHaveTextContent("Unable to load your clusters");
    expect(screen.queryByText("Never shown with the error.")).not.toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "Create cluster" })).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(retry).toHaveBeenCalledOnce();
  });

  it("lists rows as stacked lines, each with one link named for its row", () => {
    render(
      <EntryPage
        title="Welcome to Antfly"
        rows={{
          label: "Clusters",
          more: (hidden) => `${hidden} more`,
          items: [
            {
              id: "1",
              name: "Acme",
              details: ["Developer", "Added by Alex"],
              action: { label: "Open cluster", href: "/clusters/1" },
            },
            {
              id: "2",
              name: "Beta",
              details: [],
              action: { label: "Open cluster", href: "/clusters/2" },
            },
          ],
        }}
      />
    );
    const rows = within(screen.getByRole("list", { name: "Clusters" })).getAllByRole("listitem");
    expect(rows).toHaveLength(2);
    expect(rows[0]).toHaveTextContent("Developer · Added by Alex");
    expect(screen.getByRole("link", { name: "Open cluster: Acme" })).toHaveAttribute(
      "href",
      "/clusters/1"
    );
    expect(screen.getByRole("link", { name: "Open cluster: Beta" })).toBeVisible();
    // Rows are lines and not tiles or a table.
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    expect(document.querySelector('[data-slot="card"]')).toBeNull();
  });

  it("offers the same action once for each of several things, none of them solid", () => {
    render(
      <EntryPage
        title="Choose a provider to open Acme"
        choices={[
          { id: "northwind", label: "Continue with Northwind", onSelect: () => undefined },
          { id: "contoso", label: "Continue with Contoso", onSelect: () => undefined },
        ]}
      />
    );
    expect(screen.getAllByRole("button")).toHaveLength(2);
    expect(document.querySelectorAll('[data-variant="default"]')).toHaveLength(0);
  });

  it("makes a single choice the solid button", () => {
    render(
      <EntryPage
        title="Choose a provider to open Acme"
        choices={[{ id: "northwind", label: "Continue with Northwind", onSelect: () => undefined }]}
      />
    );
    expect(document.querySelectorAll('[data-variant="default"]')).toHaveLength(1);
  });

  it("tells two choices with the same words apart by their IDs", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const first = vi.fn();
    const second = vi.fn();
    render(
      <EntryPage
        title="Choose a provider to open Acme"
        choices={[
          { id: "idp-1", label: "Continue with Northwind", onSelect: first },
          { id: "idp-2", label: "Continue with Northwind", onSelect: second },
        ]}
      />
    );
    const buttons = screen.getAllByRole("button", { name: "Continue with Northwind" });
    expect(buttons).toHaveLength(2);
    fireEvent.click(buttons[1] as HTMLElement);
    expect(second).toHaveBeenCalledOnce();
    expect(first).not.toHaveBeenCalled();
    // React was given a key for each, so it warns of no collision.
    expect(quiet.mock.calls.flat().join(" ")).not.toMatch(/same key/);
    quiet.mockRestore();
  });

  it("refuses choices beside a primary action", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() =>
      render(
        <EntryPage
          title="Both"
          primaryAction={{ label: "Join cluster", onSelect: () => undefined }}
          choices={[
            { id: "northwind", label: "Continue with Northwind", onSelect: () => undefined },
          ]}
        />
      )
    ).toThrow(/choices or one primary action/);
    quiet.mockRestore();
  });

  it("shows the first twenty rows of a longer list and says how many more there are", () => {
    const rows = (count: number) => ({
      label: "Clusters",
      items: Array.from({ length: count }, (_, index) => ({
        id: String(index),
        name: `Cluster ${index + 1}`,
        details: [],
        action: { label: "Open cluster", href: `/clusters/${index}` },
      })),
      more: (hidden: number) => `${hidden} more are not shown.`,
    });
    // How many rows there are is data: no number of them is an error.
    const { rerender } = render(<EntryPage title="Welcome" rows={rows(23)} />);
    const shown = within(screen.getByRole("list", { name: "Clusters" })).getAllByRole("listitem");
    expect(shown).toHaveLength(20);
    expect(shown[0]).toHaveTextContent("Cluster 1");
    expect(shown[19]).toHaveTextContent("Cluster 20");
    expect(screen.getByText("3 more are not shown.")).toBeVisible();

    rerender(<EntryPage title="Welcome" rows={rows(20)} />);
    expect(screen.getAllByRole("listitem")).toHaveLength(20);
    expect(screen.queryByText(/more are not shown/)).not.toBeInTheDocument();
  });

  it("offers a way on beside the retry when what failed to load is not needed for it", () => {
    render(
      <EntryPage
        title="Welcome to Antfly"
        loadError={{
          title: "Unable to load your clusters",
          message: "Your clusters could not be loaded. Try again.",
          onRetry: () => undefined,
          otherwise: { label: "Create cluster", href: "/clusters/new" },
        }}
      />
    );
    expect(screen.getByRole("button", { name: "Retry" })).toBeVisible();
    expect(screen.getByRole("link", { name: "Create cluster" })).toHaveAttribute(
      "href",
      "/clusters/new"
    );
  });

  it("moves focus to an alert that appears after the person acted, and not to one it opened with", () => {
    const { rerender } = render(<EntryPage title="Join Acme" alert={null} />);
    rerender(<EntryPage title="Join Acme" alert={{ kind: "error", message: "It failed." }} />);
    expect(screen.getByRole("alert")).toHaveFocus();
  });
});

describe("CreatePage, refused for something fixed elsewhere", () => {
  const page = (actions: number) => (
    <CreatePage
      title="Create cluster"
      cancelHref="/welcome"
      submit={{ label: "Create cluster" }}
      onSubmit={() => undefined}
      blocked={{
        message: "Change your account's access first.",
        actions: Array.from({ length: actions }, (_, index) => ({
          label: `Fix ${index + 1}`,
          onSelect: () => undefined,
        })),
      }}
    >
      <Step title="Cluster">
        <p>Fields</p>
      </Step>
    </CreatePage>
  );

  it("shows the explanation where the error is, focused, with its ways to fix it as outline buttons", () => {
    Element.prototype.scrollIntoView = () => undefined;
    render(page(2));
    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("Change your account's access first.");
    expect(alert).toHaveFocus();
    const blocked = document.querySelector('[data-slot="create-blocked"]') as HTMLElement;
    expect(
      within(blocked)
        .getAllByRole("button")
        .map((button) => button.getAttribute("data-variant"))
    ).toEqual(["outline", "outline"]);
    // The page keeps its one solid button.
    expect(document.querySelectorAll('[data-variant="default"]')).toHaveLength(1);
  });

  it("refuses more than two ways to fix it", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() => render(page(3))).toThrow(/at most 2 ways to fix/);
    quiet.mockRestore();
  });
});

describe("CreatePage, with nowhere to cancel to", () => {
  const step = (
    <Step title="Cluster">
      <p>Fields</p>
    </Step>
  );

  it("shows the way out in place of Cancel", () => {
    const signOut = vi.fn();
    render(
      <CreatePage
        title="Create cluster"
        exit={{ label: "Sign out", onSelect: signOut }}
        submit={{ label: "Create cluster" }}
        onSubmit={() => undefined}
      >
        {step}
      </CreatePage>
    );
    expect(screen.queryByRole("link", { name: "Cancel" })).not.toBeInTheDocument();
    const out = screen.getByRole("button", { name: "Sign out" });
    expect(out).toHaveAttribute("data-variant", "outline");
    fireEvent.click(out);
    expect(signOut).toHaveBeenCalledOnce();
  });

  it("refuses a page with both, and a page with neither", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const base = {
      title: "Create cluster",
      submit: { label: "Create cluster" },
      onSubmit: () => undefined,
    };
    expect(() => render(<CreatePage {...base}>{step}</CreatePage>)).toThrow(
      /a way to cancel or a way out/
    );
    expect(() =>
      render(
        <CreatePage
          {...base}
          cancelHref="/welcome"
          exit={{ label: "Sign out", onSelect: () => undefined }}
        >
          {step}
        </CreatePage>
      )
    ).toThrow(/a way to cancel or a way out/);
    quiet.mockRestore();
  });
});
