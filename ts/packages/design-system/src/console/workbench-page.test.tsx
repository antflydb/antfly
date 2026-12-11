import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useState } from "react";
import { describe, expect, it, vi } from "vitest";
import {
  type PageAction,
  RecordsTable,
  usePageBreadcrumb,
  WorkbenchPage,
  type WorkbenchPageProps,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
  type WorkbenchResultProps,
} from "./index";
import { navigate, TestConsole } from "./test-support/console";

const before = "Running a search shows the documents that match, best first.";

function hits(names: string[]) {
  return (
    <RecordsTable
      label="Documents"
      rows={names.map((name) => ({ name }))}
      rowKey={(row) => row.name}
      columns={[{ header: "Document", cell: (row) => row.name }]}
    />
  );
}

function page(
  props: Partial<WorkbenchPageProps> = {},
  result: Partial<WorkbenchResultProps> & { content?: ReactNode } = {}
) {
  const { content, ...resultProps } = result;
  return (
    <WorkbenchPage
      title="Search"
      run={{ label: "Run search" }}
      onRun={vi.fn()}
      onCancel={vi.fn()}
      {...props}
    >
      <WorkbenchResult before={before} {...resultProps}>
        {content}
      </WorkbenchResult>
      <WorkbenchRequest options={<input aria-label="Limit" defaultValue="10" />}>
        <input aria-label="Query" />
      </WorkbenchRequest>
    </WorkbenchPage>
  );
}

describe("WorkbenchPage", () => {
  it("is one column: the request, the run button, then the result", () => {
    render(page());

    expect(screen.getAllByRole("heading", { level: 1 })).toHaveLength(1);
    expect(screen.getByRole("heading", { level: 1, name: "Search" })).toBeVisible();
    const query = screen.getByRole("textbox", { name: "Query" });
    const run = screen.getByRole("button", { name: "Run search" });
    const result = screen.getByRole("region", { name: "Result" });
    // The template orders its sections, whatever order the page wrote them in.
    expect(query.compareDocumentPosition(run) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(run.compareDocumentPosition(result) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(run.closest("form")).toBe(query.closest("form"));
    expect(result.closest("form")).toBeNull();
  });

  it("has one solid button, the run button, and none in the header", () => {
    render(
      page({
        actions: [{ label: "Open docs", href: "/docs" }],
        menu: [
          { label: "Copy request", onSelect: vi.fn() },
          { label: "Reset request", onSelect: vi.fn() },
        ],
      })
    );
    const solid = [...document.querySelectorAll("[data-variant=default]")];
    expect(solid).toEqual([screen.getByRole("button", { name: "Run search" })]);
    const header = document.querySelector("[data-slot=dashboard-page-actions]") as HTMLElement;
    expect(within(header).getByRole("link", { name: "Open docs" })).toHaveAttribute(
      "data-variant",
      "outline"
    );
    expect(within(header).getByRole("button", { name: "More actions" })).toBeVisible();
  });

  it("keeps rarely changed options in a closed group inside the request, with their values", () => {
    render(page());
    const options = screen.getByText("Options").closest("details") as HTMLDetailsElement;
    expect(options.open).toBe(false);
    expect(options.closest("form")).not.toBeNull();
    // A closed group still holds its fields, so their values are part of the request.
    expect(within(options).getByLabelText("Limit", { selector: "input" })).toHaveValue("10");
  });

  it("says what running shows before the first run", () => {
    render(page());
    const result = screen.getByRole("region", { name: "Result" });
    expect(result).toHaveTextContent(before);
    expect(result).not.toHaveAttribute("aria-busy");
    expect(within(result).queryByRole("table")).not.toBeInTheDocument();
  });

  it("runs from the button and from Enter in a field", () => {
    const onRun = vi.fn();
    render(page({ onRun }));
    fireEvent.click(screen.getByRole("button", { name: "Run search" }));
    expect(onRun).toHaveBeenCalledTimes(1);
    fireEvent.submit(screen.getByRole("textbox", { name: "Query" }).closest("form") as HTMLElement);
    expect(onRun).toHaveBeenCalledTimes(2);
  });

  it("holds the button, with the sentence, while something is still needed", () => {
    const onRun = vi.fn();
    render(page({ onRun, run: { label: "Run search", needs: "Enter a query." } }));
    const run = screen.getByRole("button", { name: "Run search" });
    expect(run).toBeDisabled();
    expect(run).toHaveAccessibleDescription("Enter a query.");
    fireEvent.submit(run.closest("form") as HTMLElement);
    expect(onRun).not.toHaveBeenCalled();
  });

  it("shows the button disabled with its reason when the person may not run", () => {
    render(
      page({ run: { label: "Run search", unavailableReason: "Only administrators can search." } })
    );
    const run = screen.getByRole("button", { name: "Run search" });
    expect(run).toBeDisabled();
    expect(run).toHaveAccessibleDescription("Only administrators can search.");
  });

  it("becomes Cancel request while the request runs, in place, and shows a skeleton", async () => {
    const user = userEvent.setup();
    const onCancel = vi.fn();
    function Page() {
      const [running, setRunning] = useState(false);
      return page(
        {
          run: { label: "Run search", running },
          onRun: () => setRunning(true),
          onCancel: () => {
            onCancel();
            setRunning(false);
          },
        },
        { content: running ? null : undefined }
      );
    }
    render(<Page />);

    const run = screen.getByRole("button", { name: "Run search" });
    await user.type(screen.getByRole("textbox", { name: "Query" }), "ants");
    await user.click(run);

    const cancel = screen.getByRole("button", { name: "Cancel request" });
    // The same button, so the focus stays where the person left it.
    expect(cancel).toBe(run);
    expect(cancel).toHaveFocus();
    expect(screen.queryByRole("button", { name: "Run search" })).not.toBeInTheDocument();
    const result = screen.getByRole("region", { name: "Result" });
    expect(result).toHaveAttribute("aria-busy", "true");
    expect(within(result).getByRole("status", { name: "Loading" })).toBeVisible();
    expect(result).not.toHaveTextContent(before);

    // Enter in a field does not start a second request.
    await user.type(screen.getByRole("textbox", { name: "Query" }), "{Enter}");
    expect(screen.getByRole("button", { name: "Cancel request" })).toBeVisible();

    await user.click(cancel);
    expect(onCancel).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "Run search" })).toHaveFocus();
    // The request stays as it was filled in after a cancellation.
    expect(screen.getByRole("textbox", { name: "Query" })).toHaveValue("ants");
    expect(screen.getByRole("region", { name: "Result" })).toHaveTextContent(before);
  });

  it("shows the shape the page gives while the request runs", () => {
    render(
      page(
        { run: { label: "Run search", running: true } },
        { skeleton: <div data-testid="shape" />, content: hits(["old"]) }
      )
    );
    expect(screen.getByTestId("shape")).toBeVisible();
    // The previous result is not left under a request that is running.
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
  });

  it("shows a result that arrives in parts as it arrives", () => {
    render(
      page(
        { run: { label: "Run search", running: true } },
        { partial: true, content: hits(["first part"]) }
      )
    );
    const result = screen.getByRole("region", { name: "Result" });
    expect(result).toHaveAttribute("aria-busy", "true");
    expect(within(result).getByRole("cell", { name: "first part" })).toBeVisible();
    expect(within(result).queryByRole("status", { name: "Loading" })).not.toBeInTheDocument();
  });

  it("keeps a result that arrived in parts in place when the run ends", () => {
    const parts = (
      <details>
        <summary>Sources</summary>
        <p>river-1</p>
      </details>
    );
    const { rerender } = render(
      page({ run: { label: "Run search", running: true } }, { partial: true, content: parts })
    );
    const opened = screen.getByText("Sources").closest("details") as HTMLDetailsElement;
    opened.open = true;
    rerender(page({}, { partial: true, content: parts }));
    // It is the same element, still open: the result was not drawn again.
    expect(screen.getByText("Sources").closest("details")).toBe(opened);
    expect(opened.open).toBe(true);
  });

  it("replaces the previous result with the new one, and says a line about it", () => {
    const { rerender } = render(page({}, { content: hits(["a"]), summary: "1 document in 3 ms" }));
    expect(screen.getAllByRole("table")).toHaveLength(1);
    // The line is shown once. The announcement of it is not drawn.
    expect(screen.getByText("1 document in 3 ms", { ignore: ".sr-only" })).toBeVisible();

    rerender(page({}, { content: hits(["b", "c"]), summary: "2 documents in 4 ms" }));
    expect(screen.getAllByRole("table")).toHaveLength(1);
    expect(screen.queryByRole("cell", { name: "a" })).not.toBeInTheDocument();
    expect(screen.getByRole("cell", { name: "c" })).toBeVisible();
    expect(screen.queryByText(before)).not.toBeInTheDocument();
  });

  it("says in one sentence that a request returned nothing, in place of the result", () => {
    render(page({}, { empty: "No documents match this query.", content: hits([]) }));
    const result = screen.getByRole("region", { name: "Result" });
    expect(within(result).getByRole("status")).toHaveTextContent("No documents match this query.");
    expect(within(result).queryByRole("table")).not.toBeInTheDocument();
  });

  it("announces a result and the sentence for nothing through one region that is there first", () => {
    const announcer = () =>
      document.querySelector("[data-slot=workbench-announcement]") as HTMLElement;
    const { rerender } = render(page());
    // The region exists, empty, before there is anything to say.
    const region = announcer();
    expect(region).toHaveAttribute("role", "status");
    expect(region).toBeEmptyDOMElement();

    rerender(page({ run: { label: "Run search", running: true } }));
    expect(announcer()).toBe(region);
    expect(region).toBeEmptyDOMElement();

    rerender(page({}, { content: hits(["a"]), summary: "1 document in 3 ms" }));
    expect(announcer()).toBe(region);
    expect(region).toHaveTextContent("1 document in 3 ms");

    rerender(page({}, { content: hits(["a"]) }));
    expect(region).toHaveTextContent("The result is shown.");

    rerender(page({}, { empty: "No documents match this query." }));
    expect(announcer()).toBe(region);
    expect(region).toHaveTextContent("No documents match this query.");
    // The sentence is on the page once.
    expect(screen.getAllByText("No documents match this query.")).toHaveLength(1);

    rerender(page({}, { error: { title: "The search failed" } }));
    expect(announcer()).toBe(region);
    expect(region).toBeEmptyDOMElement();
  });

  it("moves the focus to the run button when a retry starts a run", async () => {
    const user = userEvent.setup();
    function Page() {
      const [state, setState] = useState<"failed" | "running">("failed");
      return page(
        {
          run: { label: "Run search", running: state === "running" },
          onRun: () => setState("running"),
        },
        { error: state === "failed" ? { title: "The search failed" } : null }
      );
    }
    render(<Page />);
    await user.click(screen.getByRole("button", { name: "Retry" }));
    // The retry is gone with the alert. The focus is on the button that stops the run.
    expect(screen.queryByRole("button", { name: "Retry" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Cancel request" })).toHaveFocus();
  });

  it("moves the focus from a retry to the run button that was held until the run began", async () => {
    const user = userEvent.setup();
    function Page() {
      const [state, setState] = useState<"failed" | "running">("failed");
      return page(
        {
          run: { label: "Run search", running: state === "running", needs: "Enter a query." },
          onRun: () => setState("running"),
        },
        { error: state === "failed" ? { title: "The search failed" } : null }
      );
    }
    render(<Page />);
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(screen.getByRole("button", { name: "Cancel request" })).toHaveFocus();
  });

  it("keeps Cancel request usable when the person could not start another run", () => {
    const onCancel = vi.fn();
    render(
      page({
        onCancel,
        run: {
          label: "Run search",
          running: true,
          unavailableReason: "Only administrators can search.",
        },
      })
    );
    const cancel = screen.getByRole("button", { name: "Cancel request" });
    expect(cancel).toBeEnabled();
    expect(screen.queryByText("Only administrators can search.")).not.toBeInTheDocument();
    fireEvent.click(cancel);
    expect(onCancel).toHaveBeenCalledTimes(1);
  });

  it("takes an empty sentence of what is needed as nothing needed", () => {
    const onRun = vi.fn();
    render(page({ onRun, run: { label: "Run search", needs: "" } }));
    const run = screen.getByRole("button", { name: "Run search" });
    expect(run).toBeEnabled();
    expect(run).not.toHaveAttribute("aria-describedby");
    fireEvent.click(run);
    expect(onRun).toHaveBeenCalledTimes(1);
  });

  describe("Cmd+Enter and Ctrl+Enter", () => {
    it("run the request from anywhere inside the request form", () => {
      const onRun = vi.fn();
      render(page({ onRun }));
      fireEvent.keyDown(screen.getByRole("textbox", { name: "Query" }), {
        key: "Enter",
        metaKey: true,
      });
      expect(onRun).toHaveBeenCalledTimes(1);
      // From an option as well, and with Ctrl.
      fireEvent.keyDown(screen.getByRole("textbox", { name: "Limit" }), {
        key: "Enter",
        ctrlKey: true,
      });
      expect(onRun).toHaveBeenCalledTimes(2);
      // Enter alone is left to the form.
      fireEvent.keyDown(screen.getByRole("textbox", { name: "Query" }), { key: "Enter" });
      expect(onRun).toHaveBeenCalledTimes(2);
    });

    it("do nothing while the request runs or the run button is held", () => {
      const onRun = vi.fn();
      const press = () =>
        fireEvent.keyDown(screen.getByRole("textbox", { name: "Query" }), {
          key: "Enter",
          metaKey: true,
        });
      const { rerender } = render(page({ onRun, run: { label: "Run search", running: true } }));
      press();
      rerender(page({ onRun, run: { label: "Run search", needs: "Enter a query." } }));
      press();
      rerender(
        page({ onRun, run: { label: "Run search", unavailableReason: "Only administrators." } })
      );
      press();
      expect(onRun).not.toHaveBeenCalled();
    });

    it("do nothing outside the request form", () => {
      const onRun = vi.fn();
      render(page({ onRun }, { content: hits(["a"]) }));
      fireEvent.keyDown(screen.getByRole("cell", { name: "a" }), { key: "Enter", metaKey: true });
      expect(onRun).not.toHaveBeenCalled();
    });
  });

  it("shows a failed request as an alert with a retry that runs it again", () => {
    const onRun = vi.fn();
    render(
      page(
        { onRun },
        {
          error: { title: "The search failed", message: "The index is still building." },
          content: hits(["stale"]),
        }
      )
    );
    const result = screen.getByRole("region", { name: "Result" });
    expect(within(result).getByRole("alert")).toHaveTextContent(
      "The search failedThe index is still building."
    );
    expect(within(result).queryByRole("table")).not.toBeInTheDocument();
    fireEvent.click(within(result).getByRole("button", { name: "Retry" }));
    expect(onRun).toHaveBeenCalledTimes(1);
    // The request is still there to change before the retry.
    expect(screen.getByRole("textbox", { name: "Query" })).toBeVisible();
  });

  it("shows the server's message for a refused request as data under the alert, when given", () => {
    const { rerender } = render(
      page({}, { error: { title: "The search failed", message: "The server refused it." } })
    );
    const result = screen.getByRole("region", { name: "Result" });
    expect(within(result).queryByRole("group")).not.toBeInTheDocument();

    rerender(
      page(
        {},
        {
          error: {
            title: "The search failed",
            message: "The server refused it.",
            data: { label: "Server message", value: '{"error":"unknown field limt"}' },
          },
        }
      )
    );
    const alert = within(result).getByRole("alert");
    const data = within(result).getByRole("group", { name: "Server message" });
    expect(data).toHaveTextContent('{"error":"unknown field limt"}');
    // The message is data: it is outside the alert, after it and before the retry.
    expect(alert).not.toContainElement(data);
    expect(alert.compareDocumentPosition(data) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    const retry = within(result).getByRole("button", { name: "Retry" });
    expect(data.compareDocumentPosition(retry) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(within(result).getByRole("button", { name: "Copy server message" })).toBeVisible();
  });

  it("leaves the retry out of a failure that may have been applied", () => {
    const onRun = vi.fn();
    render(
      page(
        { onRun },
        {
          error: {
            title: "The statement was not confirmed",
            message: "It is not known whether it was applied.",
            unconfirmed: true,
          },
        }
      )
    );
    const result = screen.getByRole("region", { name: "Result" });
    expect(within(result).getByRole("alert")).toHaveTextContent("not known whether");
    expect(within(result).queryByRole("button", { name: "Retry" })).not.toBeInTheDocument();
    expect(onRun).not.toHaveBeenCalled();
  });

  it("shows one sentence and the fix in place of the request when something is missing", () => {
    const action: PageAction = { label: "Create index", href: "/tables/orders/indexes/new" };
    render(page({ missing: { sentence: "This table has no index to search.", action } }));
    expect(screen.getByText("This table has no index to search.")).toBeVisible();
    expect(screen.getByRole("link", { name: "Create index" })).toHaveAttribute(
      "href",
      "/tables/orders/indexes/new"
    );
    expect(screen.queryByRole("textbox", { name: "Query" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Run search" })).not.toBeInTheDocument();
    expect(screen.queryByRole("region", { name: "Result" })).not.toBeInTheDocument();
    // The fix is not a second solid button.
    expect(document.querySelector("[data-variant=default]")).toBeNull();
  });

  it("shows an error with a retry in place of the request when it could not be loaded", () => {
    const onRetry = vi.fn();
    render(page({ loadError: { title: "Unable to load tables", onRetry } }));
    expect(screen.getByRole("alert")).toHaveTextContent("Unable to load tables");
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("button", { name: "Run search" })).not.toBeInTheDocument();
  });

  it("shows one notice in place of everything when the person may not use it", () => {
    render(
      page({
        notice: "You do not have permission to search this table.",
        description: "Find documents.",
        actions: [{ label: "Open docs", href: "/docs" }],
      })
    );
    expect(screen.getByRole("heading", { level: 1, name: "Search" })).toBeVisible();
    expect(screen.getByText("You do not have permission to search this table.")).toBeVisible();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
    expect(screen.queryByText("Find documents.")).not.toBeInTheDocument();
  });

  it("names itself in the breadcrumb only when it sits under an object", () => {
    function Trail() {
      return <output data-testid="trail">{JSON.stringify(usePageBreadcrumb("/"))}</output>;
    }
    const { rerender } = render(
      <TestConsole>
        {page()}
        <Trail />
      </TestConsole>
    );
    expect(screen.getByTestId("trail")).toHaveTextContent("null");
    rerender(
      <TestConsole>
        {page({ parents: [{ label: "orders", href: "/tables/orders" }] })}
        <Trail />
      </TestConsole>
    );
    expect(screen.getByTestId("trail")).toHaveTextContent(
      JSON.stringify([{ label: "orders", href: "/tables/orders" }, { label: "Search" }])
    );
  });

  describe("misuse", () => {
    const quiet = () => vi.spyOn(console, "error").mockImplementation(() => undefined);

    it("refuses anything but one request and one result", () => {
      const spy = quiet();
      expect(() =>
        render(
          <WorkbenchPage
            title="Search"
            run={{ label: "Run search" }}
            onRun={vi.fn()}
            onCancel={vi.fn()}
          >
            <WorkbenchRequest>
              <input aria-label="Query" />
            </WorkbenchRequest>
          </WorkbenchPage>
        )
      ).toThrow("WorkbenchPage has exactly one request and one result. See DESIGN.md.");
      expect(() =>
        render(
          <WorkbenchPage
            title="Search"
            run={{ label: "Run search" }}
            onRun={vi.fn()}
            onCancel={vi.fn()}
          >
            <WorkbenchRequest>
              <input aria-label="Query" />
            </WorkbenchRequest>
            <WorkbenchResult before={before} />
            <WorkbenchResult before={before} />
          </WorkbenchPage>
        )
      ).toThrow("exactly one request and one result");
      expect(() =>
        render(
          <WorkbenchPage
            title="Search"
            run={{ label: "Run search" }}
            onRun={vi.fn()}
            onCancel={vi.fn()}
          >
            <WorkbenchRequest>
              <input aria-label="Query" />
            </WorkbenchRequest>
            <WorkbenchResult before={before} />
            <p>Something else</p>
          </WorkbenchPage>
        )
      ).toThrow("WorkbenchPage accepts only these sections as children");
      spy.mockRestore();
    });

    it("refuses a run button that does not name the action and the noun", () => {
      const spy = quiet();
      expect(() => render(page({ run: { label: "Run" } }))).toThrow(
        "The run button names the action and the noun"
      );
      spy.mockRestore();
    });

    it("refuses a result outside a workbench", () => {
      const spy = quiet();
      expect(() => render(<WorkbenchResult before={before} />)).toThrow(
        "WorkbenchResult is a section of WorkbenchPage. See DESIGN.md."
      );
      spy.mockRestore();
    });
  });
});

describe("WorkbenchResult views", () => {
  const views = (value: string) => ({
    value,
    options: [
      { value: "table", label: "Table" },
      { value: "graph", label: "Graph" },
      { value: "json", label: "JSON" },
    ],
    hrefFor: (view: string) => (view === "table" ? "/sql" : `/sql?view=${view}`),
  });

  function Sql({ address }: { address: URL }) {
    const view = address.searchParams.get("view") ?? "table";
    return (
      <WorkbenchPage
        title="SQL"
        run={{ label: "Run statement" }}
        onRun={vi.fn()}
        onCancel={vi.fn()}
      >
        <WorkbenchRequest>
          <textarea aria-label="Statement" />
        </WorkbenchRequest>
        <WorkbenchResult before="Running a statement shows its rows." views={views(view)}>
          {view === "table" ? hits(["row"]) : <pre data-testid={view}>{view}</pre>}
        </WorkbenchResult>
      </WorkbenchPage>
    );
  }

  it("offers one control, named for the result, with the first view chosen", () => {
    render(<TestConsole initial="/sql">{(address) => <Sql address={address} />}</TestConsole>);
    const control = screen.getByRole("radiogroup", { name: "Result view" });
    const choices = within(control).getAllByRole("radio");
    expect(choices.map((choice) => choice.textContent)).toEqual(["Table", "Graph", "JSON"]);
    expect(choices.map((choice) => choice.getAttribute("aria-checked"))).toEqual([
      "true",
      "false",
      "false",
    ]);
    // The control is not a set of tabs: the page has none.
    expect(screen.queryByRole("tablist")).not.toBeInTheDocument();
    expect(screen.getByRole("table", { name: "Documents" })).toBeVisible();
  });

  it("keeps the chosen view in the address, in place, and draws the same result another way", async () => {
    const user = userEvent.setup();
    render(<TestConsole initial="/sql">{(address) => <Sql address={address} />}</TestConsole>);

    await user.click(screen.getByRole("radio", { name: "JSON" }));
    expect(navigate).toHaveBeenLastCalledWith("/sql?view=json", { replace: true });
    expect(screen.getByTestId("json")).toBeVisible();
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    expect(screen.getByRole("radio", { name: "JSON" })).toHaveFocus();

    // Pressing the chosen view again changes nothing: one view is always chosen.
    await user.click(screen.getByRole("radio", { name: "JSON" }));
    expect(navigate).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("radio", { name: "JSON" })).toHaveAttribute("aria-checked", "true");

    await user.click(screen.getByRole("radio", { name: "Table" }));
    expect(navigate).toHaveBeenLastCalledWith("/sql", { replace: true });
    expect(screen.getByRole("table", { name: "Documents" })).toBeVisible();
  });

  it("is shown only with a result", () => {
    const { rerender } = render(page({}, { views: views("table") }));
    expect(screen.queryByRole("radiogroup", { name: "Result view" })).not.toBeInTheDocument();
    rerender(page({}, { views: views("table"), content: hits(["a"]) }));
    expect(screen.getByRole("radiogroup", { name: "Result view" })).toBeVisible();
    rerender(
      page({}, { views: views("table"), content: hits(["a"]), error: { title: "It failed" } })
    );
    expect(screen.queryByRole("radiogroup", { name: "Result view" })).not.toBeInTheDocument();
    rerender(
      page(
        { run: { label: "Run search", running: true } },
        { views: views("table"), content: hits(["a"]) }
      )
    );
    expect(screen.queryByRole("radiogroup", { name: "Result view" })).not.toBeInTheDocument();
  });

  it("refuses a control with one view, too many views, or a view it does not have", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const one = { ...views("table"), options: [{ value: "table", label: "Table" }] };
    expect(() => render(page({}, { views: one, content: hits(["a"]) }))).toThrow(
      "A result's view control offers 2 to 4 views. See DESIGN.md."
    );
    expect(() => render(page({}, { views: views("chart"), content: hits(["a"]) }))).toThrow(
      "A result's chosen view is one of its views. See DESIGN.md."
    );
    spy.mockRestore();
  });
});

describe("WorkbenchResult that is an exchange", () => {
  function turns(lines: string[]) {
    return (
      <ol aria-label="Conversation">
        {lines.map((line) => (
          <li key={line}>{line}</li>
        ))}
      </ol>
    );
  }
  const ask = { title: "Ask", run: { label: "Send question" } };

  it("has no Clear conversation before the first turn", () => {
    render(page(ask, { conversation: { onClear: vi.fn() } }));
    expect(screen.getByRole("region", { name: "Result" })).toHaveTextContent(before);
    expect(screen.queryByRole("button", { name: "Clear conversation" })).not.toBeInTheDocument();
  });

  it("keeps the earlier turns while the next one runs, and adds to them", () => {
    const onClear = vi.fn();
    const { rerender } = render(
      page(
        { ...ask, run: { label: "Send question", running: true } },
        { conversation: { onClear }, content: turns(["What is a table?"]) }
      )
    );
    const list = screen.getByRole("list", { name: "Conversation" });
    expect(within(list).getAllByRole("listitem")).toHaveLength(1);
    // The turn that is on its way is shown as a skeleton after the others.
    const loading = screen.getByRole("status", { name: "Loading" });
    expect(list.compareDocumentPosition(loading) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getByRole("button", { name: "Clear conversation" })).toBeDisabled();

    rerender(
      page(ask, {
        conversation: { onClear },
        content: turns(["What is a table?", "A table holds documents."]),
      })
    );
    expect(
      within(screen.getByRole("list", { name: "Conversation" })).getAllByRole("listitem")
    ).toHaveLength(2);
    fireEvent.click(screen.getByRole("button", { name: "Clear conversation" }));
    expect(onClear).toHaveBeenCalledTimes(1);
  });

  it("keeps the earlier turns above a turn that failed", () => {
    render(
      page(ask, {
        conversation: { onClear: vi.fn() },
        content: turns(["What is a table?"]),
        error: { title: "The question could not be answered" },
      })
    );
    expect(screen.getByRole("list", { name: "Conversation" })).toBeVisible();
    expect(screen.getByRole("alert")).toHaveTextContent("The question could not be answered");
    expect(screen.getByRole("button", { name: "Clear conversation" })).toBeEnabled();
  });

  it("keeps the earlier turns above the sentence for a turn that returned nothing", () => {
    render(
      page(ask, {
        conversation: { onClear: vi.fn() },
        content: turns(["What is a table?"]),
        empty: "The model returned no answer.",
      })
    );
    const list = screen.getByRole("list", { name: "Conversation" });
    expect(within(list).getAllByRole("listitem")).toHaveLength(1);
    const sentence = screen.getByText("The model returned no answer.");
    expect(list.compareDocumentPosition(sentence) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getByRole("button", { name: "Clear conversation" })).toBeEnabled();
  });
});

describe("WorkbenchPageSkeleton", () => {
  it("is the header, the request and the result, with no solid button", () => {
    render(<WorkbenchPageSkeleton />);
    expect(screen.getByRole("status", { name: "Loading" })).toBeVisible();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });
});
