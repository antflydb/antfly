import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import { CreatePage, type EntryForm, EntryPage, Step } from "./index";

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

describe("EntryPage with a form", () => {
  function SignIn({ onSubmit = vi.fn(), ...form }: Partial<EntryForm>) {
    const [username, setUsername] = useState("");
    const [password, setPassword] = useState("");
    return (
      <EntryPage
        title="Sign in to Antfly"
        form={{
          fields: (
            <>
              <label>
                Username
                <input value={username} onChange={(event) => setUsername(event.target.value)} />
              </label>
              <label>
                Password
                <input
                  type="password"
                  value={password}
                  onChange={(event) => setPassword(event.target.value)}
                />
              </label>
            </>
          ),
          submit: { label: "Sign in" },
          onSubmit,
          ...form,
        }}
      />
    );
  }

  it("holds one short form whose submit is the page's one solid button", async () => {
    const user = userEvent.setup();
    const onSubmit = vi.fn();
    render(<SignIn onSubmit={onSubmit} />);
    const form = screen.getByRole("form", { name: "Sign in to Antfly" });
    const submit = within(form).getByRole("button", { name: "Sign in" });
    expect(submit).toHaveAttribute("type", "submit");
    expect([...document.querySelectorAll('[data-variant="default"]')]).toEqual([submit]);
    // The fields come before the button.
    const password = within(form).getByLabelText("Password");
    expect(
      password.compareDocumentPosition(submit) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();

    await user.type(within(form).getByLabelText("Username"), "admin");
    await user.click(submit);
    expect(onSubmit).toHaveBeenCalledTimes(1);
    // Enter in a field submits, as a short form does.
    await user.type(password, "secret{Enter}");
    expect(onSubmit).toHaveBeenCalledTimes(2);
  });

  it("shows why a submit was refused above the form, focused, with the form as it was filled in", async () => {
    const user = userEvent.setup();
    function Page() {
      const [error, setError] = useState<string | null>(null);
      return (
        <SignIn
          error={error}
          onSubmit={() => setError("The username or password is not correct.")}
        />
      );
    }
    render(<Page />);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    await user.type(screen.getByLabelText("Username"), "admin");
    await user.type(screen.getByLabelText("Password"), "wrong");
    await user.click(screen.getByRole("button", { name: "Sign in" }));

    const alert = screen.getByRole("alert");
    expect(alert).toHaveTextContent("The username or password is not correct.");
    expect(alert).toHaveFocus();
    const username = screen.getByLabelText("Username");
    expect(alert.compareDocumentPosition(username) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(username).toHaveValue("admin");
    expect(screen.getByLabelText("Password")).toHaveValue("wrong");
    expect(screen.getByRole("button", { name: "Sign in" })).toBeEnabled();
  });

  it("holds the fields and the submit while the submit is under way", () => {
    const onSubmit = vi.fn();
    render(<SignIn onSubmit={onSubmit} submit={{ label: "Sign in", pending: true }} />);
    const submit = screen.getByRole("button", { name: "Sign in" });
    expect(submit).toBeDisabled();
    expect(submit).toHaveAttribute("aria-busy", "true");
    expect(screen.getByLabelText("Username")).toBeDisabled();
    fireEvent.submit(screen.getByRole("form", { name: "Sign in to Antfly" }));
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it("shows the submit disabled with its reason when it cannot be used", () => {
    const onSubmit = vi.fn();
    render(
      <SignIn
        onSubmit={onSubmit}
        submit={{ label: "Sign in", unavailableReason: "The server cannot be reached." }}
      />
    );
    const submit = screen.getByRole("button", { name: "Sign in" });
    expect(submit).toBeDisabled();
    expect(submit).toHaveAccessibleDescription("The server cannot be reached.");
    fireEvent.submit(screen.getByRole("form", { name: "Sign in to Antfly" }));
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it("says one line under the button when it has a hint", () => {
    render(<SignIn hint="Default credentials: admin / admin" />);
    const hint = screen.getByText("Default credentials: admin / admin");
    const submit = screen.getByRole("button", { name: "Sign in" });
    expect(submit.compareDocumentPosition(hint) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("keeps the one other action beside the submit, as an outline button", () => {
    render(
      <EntryPage
        title="Sign in to Antfly"
        form={{
          fields: <input aria-label="Username" />,
          submit: { label: "Sign in" },
          onSubmit: vi.fn(),
        }}
        secondaryAction={{ label: "Open docs", href: "/docs" }}
      />
    );
    expect(screen.getByRole("link", { name: "Open docs" })).toHaveAttribute(
      "data-variant",
      "outline"
    );
    expect(document.querySelectorAll('[data-variant="default"]')).toHaveLength(1);
  });

  it("shows no form while the page finds its state, or when it could not", () => {
    const { rerender } = render(<SignIn />);
    expect(screen.getByRole("form", { name: "Sign in to Antfly" })).toBeVisible();
    const form = {
      fields: <input aria-label="Username" />,
      submit: { label: "Sign in" },
      onSubmit: vi.fn(),
    };
    rerender(<EntryPage title="Sign in to Antfly" loading form={form} />);
    expect(screen.queryByRole("form")).not.toBeInTheDocument();
    rerender(
      <EntryPage
        title="Sign in to Antfly"
        loadError={{ title: "Unable to reach the server", message: "Try again.", onRetry: vi.fn() }}
        form={form}
      />
    );
    expect(screen.queryByRole("form")).not.toBeInTheDocument();
  });

  it("refuses a second solid button beside the form's submit", () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    const form = {
      fields: <input aria-label="Username" />,
      submit: { label: "Sign in" },
      onSubmit: vi.fn(),
    };
    expect(() =>
      render(
        <EntryPage
          title="Sign in to Antfly"
          form={form}
          primaryAction={{ label: "Continue", href: "/" }}
        />
      )
    ).toThrow(/See DESIGN\.md\.$/);
    expect(() =>
      render(
        <EntryPage
          title="Sign in to Antfly"
          form={form}
          choices={[{ id: "a", label: "Sign in with A", onSelect: vi.fn() }]}
        />
      )
    ).toThrow(/See DESIGN\.md\.$/);
    error.mockRestore();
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
