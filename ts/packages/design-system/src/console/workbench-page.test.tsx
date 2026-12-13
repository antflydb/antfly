import "@testing-library/jest-dom/vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useState } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ListPage,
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
  it("puts the request, the run button, then the result in that order, as two labelled regions", () => {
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
    // The request is a landmark with a name, as the result is.
    expect(screen.getByRole("form", { name: "Request" })).toContainElement(query);
    expect(document.querySelector('[data-slot="workbench-regions"]')).toHaveAttribute(
      "data-layout",
      "beside"
    );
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
    const trigger = screen.getByRole("button", { name: "Options" });
    const options = trigger.closest('[data-slot="workbench-options"]') as HTMLElement;
    expect(trigger).toHaveAttribute("aria-expanded", "false");
    expect(options.closest("form")).not.toBeNull();
    // A closed group still holds its fields, so their values are part of the request.
    const limit = within(options).getByLabelText("Limit", { selector: "input" });
    expect(limit).toHaveValue("10");
    expect(limit.closest('[data-slot="collapsible-content"]')).toHaveAttribute(
      "data-state",
      "closed"
    );
  });

  it("opens the options with a button that says whether they are open, and does not run", () => {
    const onRun = vi.fn();
    render(page({ onRun }));
    const trigger = screen.getByRole("button", { name: "Options" });
    fireEvent.click(trigger);
    expect(trigger).toHaveAttribute("aria-expanded", "true");
    expect(
      screen.getByLabelText("Limit", { selector: "input" }).closest("[data-state]")
    ).toHaveAttribute("data-state", "open");
    expect(onRun).not.toHaveBeenCalled();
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

  it("says beside the run button what running does now, unless something is needed", () => {
    const status = "This runs a full-text search.";
    const { rerender } = render(page({ run: { label: "Run search", status } }));
    const run = screen.getByRole("button", { name: "Run search" });
    expect(run).toBeEnabled();
    expect(run).toHaveAccessibleDescription(status);
    rerender(page({ run: { label: "Run search", status, needs: "Enter a query." } }));
    expect(screen.queryByText(status)).toBeNull();
    expect(run).toHaveAccessibleDescription("Enter a query.");
    rerender(page({ run: { label: "Run search", status, running: true } }));
    expect(screen.queryByText(status)).toBeNull();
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

  it("shows the shape the page gives while the request runs and there is no previous result", () => {
    render(
      page(
        { run: { label: "Run search", running: true } },
        { skeleton: <div data-testid="shape" /> }
      )
    );
    expect(screen.getByTestId("shape")).toBeVisible();
  });

  it("keeps the previous result, marked, while the next run loads, with no skeleton", () => {
    const table = () => screen.getByRole("table");
    const { rerender } = render(page({}, { content: hits(["old"]), summary: "1 document" }));
    const first = table();
    // A page that takes its result away while it runs, and one that keeps giving it.
    for (const content of [undefined, hits(["old"])]) {
      rerender(
        page(
          { run: { label: "Run search", running: true } },
          { skeleton: <div data-testid="shape" />, content }
        )
      );
      expect(screen.queryByTestId("shape")).not.toBeInTheDocument();
      // The same table, so what a person opened in it and the focus stay.
      expect(table()).toBe(first);
      const body = document.querySelector('[data-slot="workbench-result-body"]');
      expect(body).toHaveAttribute("data-stale", "true");
      expect(body).toHaveAccessibleDescription(
        "This result is from the previous run. The next one is loading."
      );
      expect(screen.getByRole("region", { name: "Result" })).toHaveAttribute("aria-busy", "true");
      expect(document.querySelector('[data-slot="workbench-announcement"]')).toHaveTextContent(
        "Running. The result shown is from the previous run."
      );
    }
    rerender(page({}, { content: hits(["new"]), summary: "1 document" }));
    expect(table()).toBe(first);
    expect(screen.getByRole("cell", { name: "new" })).toBeVisible();
    expect(document.querySelector('[data-slot="workbench-stale"]')).toBeNull();
    expect(document.querySelector('[data-slot="workbench-result-body"]')).not.toHaveAttribute(
      "data-stale"
    );
  });

  it("lets go of the previous result a moment after the page takes its result away", async () => {
    const { rerender } = render(page({}, { content: hits(["old"]) }));
    rerender(page({}, {}));
    expect(await screen.findByText(before)).toBeVisible();
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    rerender(page({ run: { label: "Run search", running: true } }, {}));
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    expect(screen.getByRole("status", { name: "Loading" })).toBeVisible();
  });

  it("lets go of the previous result at once on a reset, also when the page clears it a render later", async () => {
    const user = userEvent.setup();
    function Page({ late }: { late: boolean }) {
      const [names, setNames] = useState<string[] | null>(["old"]);
      const clear = () => setNames(null);
      return page(
        {
          actions: [
            {
              label: "Reset request",
              onSelect: () => (late ? void setTimeout(clear, 0) : clear()),
            },
          ],
        },
        { content: names ? hits(names) : undefined }
      );
    }
    for (const late of [false, true]) {
      const { unmount } = render(<Page late={late} />);
      await user.click(screen.getByRole("button", { name: "Reset request" }));
      await waitFor(() => expect(screen.queryByRole("table")).not.toBeInTheDocument());
      // The sentence is there in the same render the table goes.
      expect(screen.getByText(before)).toBeVisible();
      unmount();
    }
  });

  it("keeps the previous result when the page clears it one render before the run starts", () => {
    const { rerender } = render(page({}, { content: hits(["old"]) }));
    const first = screen.getByRole("table");
    rerender(page({}, {}));
    expect(screen.getByRole("table")).toBe(first);
    rerender(page({ run: { label: "Run search", running: true } }, {}));
    expect(screen.getByRole("table")).toBe(first);
    expect(document.querySelector('[data-slot="workbench-result-body"]')).toHaveAttribute(
      "data-stale",
      "true"
    );
    rerender(page({}, { error: { title: "The search failed" } }));
    expect(screen.getByRole("table")).toBe(first);
  });

  it("keeps the copy of the previous result while it stands in under a failure", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    const copy = { label: "Copy documents", value: "old" };
    const { rerender } = render(page({}, { content: hits(["old"]), copy }));
    rerender(page({ run: { label: "Run search", running: true } }, {}));
    expect(screen.getByRole("button", { name: "Copy documents" })).toBeVisible();
    rerender(page({}, { error: { title: "The search failed" } }));
    await user.click(screen.getByRole("button", { name: "Copy documents" }));
    expect(writeText).toHaveBeenCalledWith("old");
  });

  it("shows what ran on a request that returned nothing", () => {
    render(
      page(
        {},
        {
          empty: "No documents match this query.",
          ran: { count: { label: "Documents", value: "0" }, time: "3 ms" },
        }
      )
    );
    const facts = document.querySelector('[data-slot="workbench-facts"]');
    expect(facts).toHaveTextContent("Documents0");
    expect(facts).toHaveTextContent("Time3 ms");
    expect(screen.getByText("No documents match this query.")).toBeVisible();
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

  it("starts one run on a double click, and does not stop it", () => {
    const onRun = vi.fn();
    const onCancel = vi.fn();
    function Page() {
      const [running, setRunning] = useState(false);
      return page({
        onCancel,
        onRun: () => {
          onRun();
          setRunning(true);
        },
        run: { label: "Run search", running },
      });
    }
    render(<Page />);
    const button = screen.getByRole("button", { name: "Run search" });
    // A double click is two clicks, the second with a count of two.
    fireEvent.click(button, { detail: 1 });
    fireEvent.click(button, { detail: 2 });
    fireEvent.dblClick(button);
    expect(onRun).toHaveBeenCalledTimes(1);
    expect(onCancel).not.toHaveBeenCalled();
    expect(button).toHaveTextContent("Cancel request");
    // A click of its own stops the run.
    fireEvent.click(button, { detail: 1 });
    expect(onCancel).toHaveBeenCalledTimes(1);
  });

  it("starts one run when the second click arrives before the page shows it running", () => {
    const onRun = vi.fn();
    render(page({ onRun }));
    const button = screen.getByRole("button", { name: "Run search" });
    fireEvent.click(button, { detail: 1 });
    fireEvent.click(button, { detail: 2 });
    expect(onRun).toHaveBeenCalledTimes(1);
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
    it("run the request from the request form", () => {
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

    it("run the request from anywhere on the page, once", () => {
      const onRun = vi.fn();
      render(
        page(
          { onRun, actions: [{ label: "Open docs", onSelect: vi.fn() }] },
          { content: hits(["a"]) }
        )
      );
      fireEvent.keyDown(screen.getByRole("cell", { name: "a" }), { key: "Enter", metaKey: true });
      expect(onRun).toHaveBeenCalledTimes(1);
      fireEvent.keyDown(document.body, { key: "Enter", ctrlKey: true });
      expect(onRun).toHaveBeenCalledTimes(2);
    });

    it("leave the key to a link, a button and another form, and do not take it", () => {
      const onRun = vi.fn();
      render(
        <>
          {page(
            { onRun, actions: [{ label: "Open docs", onSelect: vi.fn() }] },
            {
              content: (
                <a href="/docs" aria-label="Docs">
                  Docs
                </a>
              ),
            }
          )}
          <form aria-label="Other">
            <input aria-label="Elsewhere" />
          </form>
        </>
      );
      for (const target of [
        screen.getByRole("link", { name: "Docs" }),
        screen.getByRole("button", { name: "Open docs" }),
        screen.getByRole("textbox", { name: "Elsewhere" }),
      ]) {
        // fireEvent returns false when the key was taken.
        expect(fireEvent.keyDown(target, { key: "Enter", ctrlKey: true })).toBe(true);
        expect(fireEvent.keyDown(target, { key: "Enter", metaKey: true })).toBe(true);
      }
      expect(onRun).not.toHaveBeenCalled();
    });

    it("do not take the key when the request cannot run, or on a page with no run button", () => {
      const onRun = vi.fn();
      const { rerender } = render(
        page({ onRun, run: { label: "Run search", needs: "Enter a query." } })
      );
      expect(fireEvent.keyDown(document.body, { key: "Enter", ctrlKey: true })).toBe(true);
      rerender(page({ onRun, run: { label: "Run search", running: true } }));
      expect(fireEvent.keyDown(document.body, { key: "Enter", ctrlKey: true })).toBe(true);
      rerender(
        page({ onRun, run: { on: "change", request: "q", status: "Runs as you change it." } })
      );
      onRun.mockClear();
      expect(fireEvent.keyDown(document.body, { key: "Enter", ctrlKey: true })).toBe(true);
      expect(onRun).not.toHaveBeenCalled();
    });

    it("run the request from a select, which does not open", () => {
      const onRun = vi.fn();
      const opened = vi.fn();
      render(
        <WorkbenchPage
          title="Search"
          run={{ label: "Run search" }}
          onRun={onRun}
          onCancel={vi.fn()}
        >
          <WorkbenchRequest>
            {/* A select trigger opens on Enter unless the key was taken. */}
            <button
              type="button"
              role="combobox"
              aria-controls="indexes"
              aria-expanded="false"
              aria-label="Index"
              onKeyDown={(event) => {
                if (event.key === "Enter" && !event.defaultPrevented) opened();
              }}
            />
          </WorkbenchRequest>
          <WorkbenchResult before={before} />
        </WorkbenchPage>
      );
      fireEvent.keyDown(screen.getByRole("combobox", { name: "Index" }), {
        key: "Enter",
        metaKey: true,
      });
      expect(onRun).toHaveBeenCalledTimes(1);
      expect(opened).not.toHaveBeenCalled();
      // Enter alone is still the select's.
      fireEvent.keyDown(screen.getByRole("combobox", { name: "Index" }), { key: "Enter" });
      expect(opened).toHaveBeenCalledTimes(1);
      expect(onRun).toHaveBeenCalledTimes(1);
    });

    it("leave the key to a dialog that is open, and do nothing on a page with nothing to run", () => {
      const onRun = vi.fn();
      const { unmount } = render(
        <>
          {page({ onRun })}
          <div role="dialog" aria-label="Confirm">
            <input aria-label="Name" />
          </div>
        </>
      );
      fireEvent.keyDown(screen.getByRole("textbox", { name: "Name" }), {
        key: "Enter",
        metaKey: true,
      });
      expect(onRun).not.toHaveBeenCalled();
      unmount();
      render(page({ onRun, notice: "Only an administrator can search this table." }));
      fireEvent.keyDown(document.body, { key: "Enter", metaKey: true });
      expect(onRun).not.toHaveBeenCalled();
      // A page that is gone no longer listens.
      cleanup();
      fireEvent.keyDown(document.body, { key: "Enter", metaKey: true });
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
        }
      )
    );
    const result = screen.getByRole("region", { name: "Result" });
    expect(within(result).getByRole("alert")).toHaveTextContent(
      "The search failedThe index is still building."
    );
    expect(within(result).queryByRole("table")).not.toBeInTheDocument();
    expect(result).not.toHaveTextContent(before);
    fireEvent.click(within(result).getByRole("button", { name: "Retry" }));
    expect(onRun).toHaveBeenCalledTimes(1);
    // The request is still there to change before the retry.
    expect(screen.getByRole("textbox", { name: "Query" })).toBeVisible();
  });

  it("retries the step that failed when the page names it, and the run otherwise", () => {
    const onRun = vi.fn();
    const rerank = vi.fn();
    render(
      page({ onRun }, { error: { title: "Unable to rerank these results", onRetry: rerank } })
    );
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(rerank).toHaveBeenCalledTimes(1);
    expect(onRun).not.toHaveBeenCalled();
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

  it("keeps the previous result under the alert of a failed run, marked", () => {
    const failure = { error: { title: "The search failed" } };
    const { rerender } = render(page({}, { content: hits(["old"]) }));
    const first = screen.getByRole("table");
    // A page that takes its result away when it fails, and one that keeps giving it.
    for (const content of [undefined, hits(["old"])]) {
      rerender(page({}, { ...failure, content }));
      const alert = screen.getByRole("alert");
      expect(screen.getByRole("table")).toBe(first);
      expect(alert.compareDocumentPosition(first) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
      expect(document.querySelector('[data-slot="workbench-stale"]')).toHaveTextContent(
        "The result below is from the previous run."
      );
      expect(document.querySelector('[data-slot="workbench-result-body"]')).toHaveAttribute(
        "data-stale",
        "true"
      );
    }
    // Through the retry as well.
    rerender(page({ run: { label: "Run search", running: true } }, {}));
    expect(screen.getByRole("table")).toBe(first);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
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

  it("is shown with a result, and stays with the previous result of a run or a failure", () => {
    const { rerender } = render(page({}, { views: views("table") }));
    expect(screen.queryByRole("radiogroup", { name: "Result view" })).not.toBeInTheDocument();
    rerender(page({ run: { label: "Run search", running: true } }, { views: views("table") }));
    expect(screen.queryByRole("radiogroup", { name: "Result view" })).not.toBeInTheDocument();
    rerender(page({}, { views: views("table"), content: hits(["a"]) }));
    expect(screen.getByRole("radiogroup", { name: "Result view" })).toBeVisible();
    rerender(
      page({}, { views: views("table"), content: hits(["a"]), error: { title: "It failed" } })
    );
    expect(screen.getByRole("radiogroup", { name: "Result view" })).toBeVisible();
    rerender(
      page(
        { run: { label: "Run search", running: true } },
        { views: views("table"), content: hits(["a"]) }
      )
    );
    expect(screen.getByRole("radiogroup", { name: "Result view" })).toBeVisible();
    rerender(page({}, { views: views("table"), empty: "No documents match." }));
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

describe("WorkbenchPage frame", () => {
  const samples = [
    { name: "Legal contract", description: "Long clauses with numbered parts.", onSelect: vi.fn() },
    { name: "Support chat", description: "Short turns between two people.", onSelect: vi.fn() },
  ];

  it("has Load sample and the reset in the header, in that order, before the page's own actions", async () => {
    const user = userEvent.setup();
    const onReset = vi.fn();
    render(
      page({
        samples,
        reset: { label: "Reset request", onSelect: onReset },
        actions: [{ label: "Open docs", href: "/docs" }],
      })
    );
    const header = screen.getByRole("heading", { level: 1 }).parentElement
      ?.parentElement as HTMLElement;
    const names = [...header.querySelectorAll<HTMLElement>("button, a")].map(
      (control) => control.textContent
    );
    expect(names).toEqual(["Load sample", "Reset request", "Open docs"]);
    await user.click(within(header).getByRole("button", { name: "Reset request" }));
    expect(onReset).toHaveBeenCalledTimes(1);

    // Several samples are a menu, each with its name and one line.
    await user.click(within(header).getByRole("button", { name: "Load sample" }));
    const item = screen.getByRole("menuitem", { name: /Support chat/ });
    expect(item).toHaveTextContent("Short turns between two people.");
    await user.click(item);
    expect(samples[1]?.onSelect).toHaveBeenCalledTimes(1);
  });

  it("loads the one sample of a page from a plain button", async () => {
    const user = userEvent.setup();
    const onSelect = vi.fn();
    render(page({ samples: [{ name: "Invoice", onSelect }] }));
    const header = screen.getByRole("heading", { level: 1 }).parentElement
      ?.parentElement as HTMLElement;
    await user.click(within(header).getByRole("button", { name: "Load sample" }));
    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("menu")).not.toBeInTheDocument();
  });

  it("offers the samples under the sentence before the first run, as rows", async () => {
    const user = userEvent.setup();
    const { rerender } = render(page({ samples }));
    const list = screen.getByRole("list", { name: "Samples" });
    expect(within(list).getAllByRole("listitem")).toHaveLength(2);
    expect(list).toHaveTextContent("Long clauses with numbered parts.");
    await user.click(within(list).getByRole("button", { name: "Load sample: Legal contract" }));
    expect(samples[0]?.onSelect).toHaveBeenCalled();
    rerender(page({ samples }, { content: hits(["a"]) }));
    expect(screen.queryByRole("list", { name: "Samples" })).not.toBeInTheDocument();
  });

  it("shows the notice above a working request when the request can still be used", () => {
    const missing = {
      sentence: "This table has no vector index, so a search matches words.",
      action: { label: "Create index", href: "/indexes/new" },
    };
    const { rerender } = render(page({ missing: { ...missing, keepsRequest: true } }));
    const notice = document.querySelector('[data-slot="workbench-missing"]') as HTMLElement;
    expect(notice).toHaveTextContent(missing.sentence);
    expect(within(notice).getByRole("link", { name: "Create index" })).toBeVisible();
    const query = screen.getByRole("textbox", { name: "Query" });
    expect(notice.compareDocumentPosition(query) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getByRole("button", { name: "Run search" })).toBeEnabled();

    rerender(page({ missing }));
    expect(screen.queryByRole("textbox", { name: "Query" })).not.toBeInTheDocument();
    expect(screen.queryByRole("region", { name: "Result" })).not.toBeInTheDocument();
  });

  it("shows the details of what is missing between its sentence and its action", () => {
    render(
      page({
        missing: {
          sentence: "No reranking model is available.",
          action: { label: "Browse models", href: "/models" },
          keepsRequest: true,
          details: <p>antfly inference pull antflydb/mxbai-rerank-base-v1</p>,
        },
      })
    );
    const notice = document.querySelector('[data-slot="workbench-missing"]') as HTMLElement;
    const details = within(notice).getByText("antfly inference pull antflydb/mxbai-rerank-base-v1");
    const sentence = within(notice).getByText("No reranking model is available.");
    const action = within(notice).getByRole("link", { name: "Browse models" });
    expect(
      sentence.compareDocumentPosition(details) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(details.compareDocumentPosition(action) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getByRole("button", { name: "Run search" })).toBeEnabled();
  });

  it("shows what the workbench runs against after the fields, with the action that edits it", () => {
    render(
      <WorkbenchPage
        title="Evaluate"
        run={{ label: "Run evaluation" }}
        onRun={vi.fn()}
        onCancel={vi.fn()}
      >
        <WorkbenchRequest
          against={{
            title: "Items",
            edit: { label: "Edit items", href: "/evals/basics/items" },
            children: <ul aria-label="Questions" />,
          }}
        >
          <input aria-label="Model" />
        </WorkbenchRequest>
        <WorkbenchResult before={before} />
      </WorkbenchPage>
    );
    const against = screen.getByRole("region", { name: "Items" });
    expect(within(against).getByRole("link", { name: "Edit items" })).toHaveAttribute(
      "href",
      "/evals/basics/items"
    );
    expect(within(against).getByRole("list", { name: "Questions" })).toBeInTheDocument();
    const model = screen.getByRole("textbox", { name: "Model" });
    expect(model.compareDocumentPosition(against) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("refuses a reset that does not name what it resets, a sample without its line, and Load sample placed by the page", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() => render(page({ reset: { label: "Reset", onSelect: vi.fn() } }))).toThrow(
      /names what it resets/
    );
    expect(() =>
      render(
        page({
          samples: [
            { name: "One", onSelect: vi.fn() },
            { name: "Two", description: "Second.", onSelect: vi.fn() },
          ],
        })
      )
    ).toThrow(/one line saying what it holds/);
    expect(() => render(page({ actions: [{ label: "Load sample", onSelect: vi.fn() }] }))).toThrow(
      /the template places it/
    );
    expect(() => render(page({ menu: [{ label: "Load sample", onSelect: vi.fn() }] }))).toThrow(
      /the template places it/
    );
    spy.mockRestore();
  });
});

describe("WorkbenchPage that runs without the button", () => {
  afterEach(() => vi.useRealTimers());

  /** A change the person makes in the request, as typing in its field does. */
  const change = () => fireEvent.input(screen.getByRole("textbox", { name: "Query" }));

  it("runs when a field changes, and shows a status line where the button would be", () => {
    const onRun = vi.fn();
    const auto = (request: string, needs?: string) =>
      page({ run: { on: "change", request, needs }, onRun });
    const { rerender } = render(auto("", "Enter text to chunk."));
    expect(document.querySelectorAll('button[type="submit"]')).toHaveLength(0);
    const line = screen
      .getByRole("form", { name: "Request" })
      .querySelector('[data-slot="workbench-run"]');
    expect(line).toHaveAttribute("role", "status");
    expect(line).toHaveTextContent("Enter text to chunk.");
    expect(onRun).not.toHaveBeenCalled();

    change();
    rerender(auto("size=200"));
    expect(onRun).toHaveBeenCalledTimes(1);
    expect(line).toHaveTextContent("This page runs when a field changes.");
    // The same request is not run twice.
    rerender(auto("size=200"));
    expect(onRun).toHaveBeenCalledTimes(1);
    rerender(auto("size=300"));
    expect(onRun).toHaveBeenCalledTimes(2);
    rerender(page({ run: { on: "change", request: "size=300", running: true }, onRun }));
    expect(line).toHaveTextContent("Running.");
  });

  it("runs the request it opens with when the request only reads the server", () => {
    vi.useFakeTimers();
    const onChange = vi.fn();
    render(
      page({ run: { on: "change", request: "size=200", onlyReadsServer: true }, onRun: onChange })
    );
    expect(onChange).toHaveBeenCalledTimes(1);
    cleanup();

    const onTyping = vi.fn();
    const { rerender } = render(
      page({ run: { on: "typing", request: "q=ant", onlyReadsServer: true }, onRun: onTyping })
    );
    expect(onTyping).not.toHaveBeenCalled();
    act(() => vi.advanceTimersByTime(500));
    expect(onTyping).toHaveBeenCalledTimes(1);
    // A change the page makes by itself runs it too, as a change of the request.
    rerender(
      page({ run: { on: "typing", request: "q=ants", onlyReadsServer: true }, onRun: onTyping })
    );
    act(() => vi.advanceTimersByTime(500));
    expect(onTyping).toHaveBeenCalledTimes(2);
  });

  it("waits for the person when the request stops being one that only reads", () => {
    vi.useFakeTimers();
    const onRun = vi.fn();
    const { rerender } = render(
      page({ run: { on: "change", request: "a", onlyReadsServer: true }, onRun })
    );
    expect(onRun).toHaveBeenCalledTimes(1);
    rerender(page({ run: { on: "change", request: "a&generator=1" }, onRun }));
    act(() => vi.advanceTimersByTime(1000));
    expect(onRun).toHaveBeenCalledTimes(1);
  });

  it("never runs the request it opens with, from a link, a reload or the history", () => {
    vi.useFakeTimers();
    const onRun = vi.fn();
    const { rerender } = render(page({ run: { on: "change", request: "size=200" }, onRun }));
    act(() => vi.advanceTimersByTime(1000));
    expect(onRun).not.toHaveBeenCalled();
    rerender(page({ run: { on: "typing", request: "size=200" }, onRun }));
    act(() => vi.advanceTimersByTime(1000));
    expect(onRun).not.toHaveBeenCalled();
    // A change the page makes by itself, as a list that loads fills a field, does not run either.
    rerender(page({ run: { on: "change", request: "size=200&model=first" }, onRun }));
    act(() => vi.advanceTimersByTime(1000));
    expect(onRun).not.toHaveBeenCalled();
    // Moving the focus changes nothing.
    fireEvent.keyDown(screen.getByRole("textbox", { name: "Query" }), { key: "Tab" });
    rerender(page({ run: { on: "change", request: "size=300" }, onRun }));
    act(() => vi.advanceTimersByTime(1000));
    expect(onRun).not.toHaveBeenCalled();
  });

  it("starts running once the person changes something, in a field, a sample or a reset", () => {
    const onRun = vi.fn();
    const samples = [{ name: "short", onSelect: vi.fn() }];
    const auto = (request: string) =>
      page({
        run: { on: "change", request },
        onRun,
        samples,
        reset: { label: "Reset request", onSelect: vi.fn() },
      });
    const { rerender, unmount } = render(auto("a"));
    fireEvent.click(screen.getByRole("button", { name: "Load sample" }));
    rerender(auto("sample"));
    expect(onRun).toHaveBeenCalledTimes(1);
    unmount();

    const fresh = vi.fn();
    const again = (request: string) =>
      page({
        run: { on: "change", request },
        onRun: fresh,
        reset: { label: "Reset request", onSelect: vi.fn() },
      });
    const second = render(again("a"));
    fireEvent.click(screen.getByRole("button", { name: "Reset request" }));
    second.rerender(again(""));
    expect(fresh).toHaveBeenCalledTimes(1);
  });

  it("runs as the person types, once, after a short pause", () => {
    vi.useFakeTimers();
    const onRun = vi.fn();
    const typing = (request: string) => page({ run: { on: "typing", request }, onRun });
    const { rerender } = render(typing("a"));
    expect(document.querySelector('[data-slot="workbench-run"]')).toHaveTextContent(
      "This page runs as you type."
    );
    change();
    rerender(typing("an"));
    rerender(typing("ant"));
    act(() => vi.advanceTimersByTime(300));
    expect(onRun).not.toHaveBeenCalled();
    act(() => vi.advanceTimersByTime(200));
    expect(onRun).toHaveBeenCalledTimes(1);
  });

  it("announces a run as the person types only once it has settled", () => {
    const typing = (running: boolean, content?: ReactNode) =>
      page(
        { run: { on: "typing", request: "ant", running } },
        { content, summary: "2 documents match." }
      );
    const { rerender } = render(typing(false, hits(["a", "b"])));
    const line = document.querySelector('[data-slot="workbench-run"]') as HTMLElement;
    const announced = document.querySelector('[data-slot="workbench-announcement"]') as HTMLElement;
    // The line changes with each pause, so it is not a live region of its own.
    expect(line).not.toHaveAttribute("role");
    expect(line).not.toHaveAttribute("aria-live");
    expect(announced).toHaveTextContent("2 documents match.");

    // While the next run is out, the previous result stands and nothing is announced.
    rerender(typing(true));
    expect(line).toHaveTextContent("Running.");
    expect(screen.getByText("a")).toBeInTheDocument();
    expect(announced).toBeEmptyDOMElement();

    rerender(typing(false, hits(["a", "b"])));
    expect(announced).toHaveTextContent("2 documents match.");
    expect(document.querySelectorAll('[aria-live], [role="status"]')).toHaveLength(1);
  });

  it("leaves Cmd+Enter alone, having no run button", () => {
    const onRun = vi.fn();
    render(
      page({
        run: { on: "typing", request: "a", unavailableReason: "Only an editor can run this." },
        onRun,
      })
    );
    expect(fireEvent.keyDown(document.body, { key: "Enter", metaKey: true })).toBe(true);
    expect(onRun).not.toHaveBeenCalled();
    expect(document.querySelector('[data-slot="workbench-run"]')).toHaveTextContent(
      "Only an editor can run this."
    );
  });

  it("says how it runs in the page's own sentence, when the page gives one", () => {
    render(
      page({
        run: {
          on: "typing",
          request: "a",
          how: "This page runs as you type, and again every 10 seconds.",
        },
      })
    );
    expect(document.querySelector('[data-slot="workbench-run"]')).toHaveTextContent(
      "This page runs as you type, and again every 10 seconds."
    );
  });

  it("switches between the button and running without it, and runs what the form holds each time it switches", () => {
    vi.useFakeTimers();
    const onRun = vi.fn();
    const button = () => page({ run: { label: "Run search", request: "a" }, onRun });
    const typing = () => page({ run: { on: "typing", request: "a" }, onRun });
    const { rerender } = render(button());
    act(() => vi.advanceTimersByTime(500));
    expect(onRun).not.toHaveBeenCalled();
    // The person turns on what makes the page run without the button.
    change();
    rerender(typing());
    expect(screen.queryByRole("button", { name: "Run search" })).not.toBeInTheDocument();
    act(() => vi.advanceTimersByTime(500));
    expect(onRun).toHaveBeenCalledTimes(1);
    rerender(button());
    expect(screen.getByRole("button", { name: "Run search" })).toBeVisible();
    rerender(typing());
    act(() => vi.advanceTimersByTime(500));
    expect(onRun).toHaveBeenCalledTimes(2);
  });

  it("does not run when it switches from the button before the person has changed anything", () => {
    vi.useFakeTimers();
    const onRun = vi.fn();
    const { rerender } = render(page({ run: { label: "Run search", request: "a" }, onRun }));
    rerender(page({ run: { on: "typing", request: "a" }, onRun }));
    act(() => vi.advanceTimersByTime(500));
    expect(onRun).not.toHaveBeenCalled();
  });

  it("refuses a run button, another step, or no request", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() =>
      render(page({ run: { on: "typing", request: "a", label: "Run search" } }))
    ).toThrow(/has no run button/);
    expect(() =>
      render(
        page({
          run: { on: "change", request: "a", also: [{ label: "Explain search", onRun: vi.fn() }] },
        })
      )
    ).toThrow(/has no run button/);
    expect(() => render(page({ run: { on: "change" } }))).toThrow(/gives the request it runs on/);
    expect(() => render(page({ run: {} }))).toThrow(/names the action and the noun/);
    spy.mockRestore();
  });
});

describe("WorkbenchPage steps", () => {
  it("holds a second named step until the first has a result, with the reason", async () => {
    const user = userEvent.setup();
    const onRerank = vi.fn();
    const steps = (next: Partial<{ running: boolean; needs: string }> = {}) => ({
      run: {
        label: "Search documents",
        next: { label: "Rerank results", onRun: onRerank, ...next },
      },
    });
    const { rerender } = render(page(steps()));
    const rerank = screen.getByRole("button", { name: "Rerank results" });
    expect(rerank).toBeDisabled();
    expect(rerank).toHaveAccessibleDescription(
      '"Rerank results" needs the result of "Search documents".'
    );
    // One solid button: the second step is not a submit.
    expect(rerank).toHaveAttribute("type", "button");

    rerender(page(steps(), { content: hits(["a"]) }));
    expect(rerank).toBeEnabled();
    await user.click(rerank);
    expect(onRerank).toHaveBeenCalledTimes(1);

    rerender(page(steps({ needs: "Choose a reranking model." }), { content: hits(["a"]) }));
    expect(rerank).toBeDisabled();
    expect(rerank).toHaveAccessibleDescription("Choose a reranking model.");

    // While the second step runs it shows its own pending state, and the run button cancels.
    rerender(page(steps({ running: true }), { content: hits(["a"]) }));
    expect(rerank).toHaveAttribute("aria-busy", "true");
    expect(screen.getByRole("button", { name: "Cancel request" })).toBeEnabled();
    expect(screen.getByRole("cell", { name: "a" })).toBeVisible();
  });

  it("puts at most two plain buttons beside the run button, held when the run button is", async () => {
    const user = userEvent.setup();
    const onExplain = vi.fn();
    const also = [
      { label: "Explain statement", onRun: onExplain },
      { label: "Profile statement", onRun: vi.fn() },
    ];
    const { rerender } = render(page({ run: { label: "Run statement", also } }));
    const run = screen.getByRole("button", { name: "Run statement" });
    const explain = screen.getByRole("button", { name: "Explain statement" });
    expect(run.compareDocumentPosition(explain) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(explain.closest("form")).toBe(run.closest("form"));
    await user.click(explain);
    expect(onExplain).toHaveBeenCalledTimes(1);

    rerender(page({ run: { label: "Run statement", also, needs: "Enter a statement." } }));
    expect(explain).toBeDisabled();
    expect(screen.getByRole("button", { name: "Profile statement" })).toBeDisabled();
  });

  it("keeps a way to run that changes nothing available while the run button is not", () => {
    const also = [
      { label: "Explain statement", onRun: vi.fn(), changesNothing: true },
      { label: "Profile statement", onRun: vi.fn() },
    ];
    const held = "Inspect the last write before running another statement.";
    const { rerender } = render(
      page({ run: { label: "Run statement", also, unavailableReason: held } })
    );
    expect(screen.getByRole("button", { name: "Run statement" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Explain statement" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Profile statement" })).toBeDisabled();

    rerender(
      page({
        run: { label: "Run statement", also, unavailableReason: held, needs: "Enter a statement." },
      })
    );
    expect(screen.getByRole("button", { name: "Explain statement" })).toBeDisabled();
  });

  it("refuses three other ways to run, both kinds of step, and a one-word step", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const step = (label: string) => ({ label, onRun: vi.fn() });
    expect(() =>
      render(
        page({
          run: {
            label: "Run statement",
            also: [step("Explain statement"), step("Profile statement"), step("Trace statement")],
          },
        })
      )
    ).toThrow(/At most two buttons/);
    expect(() =>
      render(
        page({
          run: {
            label: "Run statement",
            next: step("Rerank results"),
            also: [step("Explain statement")],
          },
        })
      )
    ).toThrow(/never both/);
    expect(() =>
      render(page({ run: { label: "Run statement", also: [step("Explain")] } }))
    ).toThrow(/names the action and the noun/);
    spy.mockRestore();
  });
});

describe("WorkbenchPage layouts", () => {
  const regions = () => document.querySelector('[data-slot="workbench-regions"]') as HTMLElement;

  it("puts the request beside the result by default, and uses the full content width", () => {
    render(page());
    expect(regions()).toHaveAttribute("data-layout", "beside");
    expect(regions().className).toContain("@min-[60rem]:grid-cols-");
    const column = document.querySelector('[data-slot="console-page"]') as HTMLElement;
    expect(column.className).toContain("@container");
    expect(column.className).not.toContain("max-w-5xl");
  });

  describe("the shared left edge", () => {
    const column = () => document.querySelector('[data-slot="console-page"]') as HTMLElement;
    /** The classes that would move an element off the left edge of the one above it. */
    const moves =
      /(^|\s)(mx-auto|ms-auto|ml-auto|self-center|self-end|items-center|justify-center|p[xls]?-\d\S*)(\s|$)/;
    /** Every element from `from` up to the page column keeps to the column's left edge. */
    const keepsTheEdge = (from: Element) => {
      for (let at: Element | null = from; at && at !== column(); at = at.parentElement) {
        expect(at.className).not.toMatch(moves);
      }
      expect(column().className).not.toMatch(moves);
    };
    const pages = {
      beside: () => page(),
      stacked: () => page({ layout: "stacked" }),
      conversation: () => page({ layout: "conversation" }, { conversation: { onClear: vi.fn() } }),
    };

    it.each(
      Object.entries(pages)
    )("starts the title, the request and the result of a %s layout at the edge of the page column", (_layout, build) => {
      render(build());
      keepsTheEdge(screen.getByRole("heading", { level: 1 }));
      keepsTheEdge(document.querySelector('[data-slot="workbench-request"]') as Element);
      keepsTheEdge(document.querySelector('[data-slot="workbench-result-bar"]') as Element);
    });

    it("gives the three layouts one page column, and none of them centers it", () => {
      const columns = Object.values(pages).map((build) => {
        const { unmount } = render(build());
        const classes = column().className;
        unmount();
        return classes;
      });
      expect(new Set(columns).size).toBe(1);
      expect(columns[0]).not.toContain("mx-auto");
    });

    it("starts a list page at the same edge, in a column that is not centered", () => {
      render(
        <ListPage title="Keys" empty="No keys yet.">
          {hits(["a"])}
        </ListPage>
      );
      expect(column().className).not.toContain("mx-auto");
      keepsTheEdge(screen.getByRole("heading", { level: 1 }));
    });

    it("caps what a conversation reads at, from that edge, and leaves the result bar at full width", () => {
      render(pages.conversation());
      const request = document.querySelector('[data-slot="workbench-request"]') as HTMLElement;
      const result = screen.getByRole("region", { name: "Result" });
      expect(request.className).toContain("max-w-3xl");
      expect(result.className).toContain("[&>:not([data-slot=workbench-result-bar])]:max-w-3xl");
      expect(regions().className).not.toContain("max-w-");
    });

    it("keeps the notice, the load error and the missing sentence in the same column", () => {
      const states: Array<Partial<WorkbenchPageProps>> = [
        { notice: "You cannot use this page." },
        { loadError: { title: "Unable to load indexes", onRetry: vi.fn() } },
        { missing: { sentence: "No model.", action: { label: "Add model", href: "/models" } } },
      ];
      for (const layout of ["beside", "stacked", "conversation"] as const) {
        for (const state of states) {
          const { unmount } = render(
            page({ layout, ...state }, { conversation: { onClear: vi.fn() } })
          );
          expect(column().className).toBe("@container flex w-full min-w-0 flex-col gap-8");
          keepsTheEdge(screen.getByRole("heading", { level: 1 }));
          unmount();
        }
      }
    });
  });

  it("stacks the request over the result when the page declares it", () => {
    render(page({ layout: "stacked" }));
    expect(regions()).toHaveAttribute("data-layout", "stacked");
    expect(regions().className).not.toContain("grid-cols-");
    const query = screen.getByRole("textbox", { name: "Query" });
    const result = screen.getByRole("region", { name: "Result" });
    expect(query.compareDocumentPosition(result) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  describe("conversation", () => {
    const chat = (
      props: Partial<WorkbenchPageProps> = {},
      lines: string[] = [],
      result: Partial<WorkbenchResultProps> = {}
    ) => (
      <WorkbenchPage
        title="Ask"
        layout="conversation"
        run={{ label: "Ask question" }}
        onRun={vi.fn()}
        onCancel={vi.fn()}
        {...props}
      >
        <WorkbenchRequest>
          <textarea aria-label="Question" />
          <input aria-label="Topic" />
        </WorkbenchRequest>
        <WorkbenchResult
          title="Conversation"
          before="Asking shows the answer."
          conversation={{ onClear: vi.fn() }}
          {...result}
        >
          {lines.length > 0 ? (
            <ol>
              {lines.map((line) => (
                <li key={line}>{line}</li>
              ))}
            </ol>
          ) : undefined}
        </WorkbenchResult>
      </WorkbenchPage>
    );

    it("puts the turns first and the request under them, in the one column", () => {
      render(chat({}, ["What is an alate?"]));
      const turns = screen.getByRole("region", { name: "Conversation" });
      const question = screen.getByRole("textbox", { name: "Question" });
      expect(
        turns.compareDocumentPosition(question) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
      expect(regions()).toHaveAttribute("data-layout", "conversation");
    });

    it("sends on Enter in the composer, and leaves Shift+Enter and other fields alone", () => {
      const onRun = vi.fn();
      const { rerender } = render(chat({ onRun }));
      const question = screen.getByRole("textbox", { name: "Question" });
      expect(fireEvent.keyDown(question, { key: "Enter", shiftKey: true })).toBe(true);
      expect(onRun).not.toHaveBeenCalled();
      // Enter is taken, so it does not also start a new line.
      expect(fireEvent.keyDown(question, { key: "Enter" })).toBe(false);
      expect(onRun).toHaveBeenCalledTimes(1);
      fireEvent.keyDown(screen.getByRole("textbox", { name: "Topic" }), { key: "Enter" });
      expect(onRun).toHaveBeenCalledTimes(1);
      rerender(chat({ onRun, run: { label: "Ask question", needs: "Enter a question." } }));
      fireEvent.keyDown(question, { key: "Enter" });
      expect(onRun).toHaveBeenCalledTimes(1);
    });

    it("leaves Enter to a text area under Options", async () => {
      const onRun = vi.fn();
      render(
        <WorkbenchPage
          title="Ask"
          layout="conversation"
          run={{ label: "Ask question" }}
          onRun={onRun}
          onCancel={vi.fn()}
        >
          <WorkbenchRequest options={<textarea aria-label="System prompt" />}>
            <textarea aria-label="Question" />
          </WorkbenchRequest>
          <WorkbenchResult before={before} conversation={{ onClear: vi.fn() }} />
        </WorkbenchPage>
      );
      await userEvent.click(screen.getByRole("button", { name: "Options" }));
      const prompt = screen.getByRole("textbox", { name: "System prompt" });
      expect(fireEvent.keyDown(prompt, { key: "Enter" })).toBe(true);
      expect(onRun).not.toHaveBeenCalled();
      fireEvent.keyDown(screen.getByRole("textbox", { name: "Question" }), { key: "Enter" });
      expect(onRun).toHaveBeenCalledTimes(1);
    });

    it("does not send on Enter in another layout", () => {
      const onRun = vi.fn();
      render(
        <WorkbenchPage
          title="SQL"
          run={{ label: "Run statement" }}
          onRun={onRun}
          onCancel={vi.fn()}
        >
          <WorkbenchRequest>
            <textarea aria-label="Statement" />
          </WorkbenchRequest>
          <WorkbenchResult before={before} />
        </WorkbenchPage>
      );
      expect(
        fireEvent.keyDown(screen.getByRole("textbox", { name: "Statement" }), { key: "Enter" })
      ).toBe(true);
      expect(onRun).not.toHaveBeenCalled();
    });

    it("follows new turns in the message scroller, and adds no live region of its own", () => {
      const { rerender } = render(chat());
      expect(document.querySelector('[data-slot="message-scroller"]')).toBeNull();
      rerender(chat({}, ["What is an alate?"]));
      const viewport = screen.getByRole("region", { name: "Turns" });
      expect(viewport).toHaveAttribute("data-slot", "message-scroller-viewport");
      // The turns scroll in a labelled region the keyboard reaches, so it can be scrolled by keys.
      expect(viewport).toHaveAttribute("tabindex", "0");
      expect(viewport).toHaveTextContent("What is an alate?");
      expect(viewport.querySelector('[role="log"]')).toBeNull();
      rerender(chat({}, ["What is an alate?", "A winged ant."]));
      // The scroller stays mounted as turns are added, so it keeps its place.
      expect(screen.getByRole("region", { name: "Turns" })).toBe(viewport);
      expect(viewport).toHaveTextContent("A winged ant.");
    });

    describe("with turns the template draws", () => {
      const turns = [
        { id: "t1", asked: "What is an alate?", answer: <p>A winged ant.</p> },
        { id: "t2", asked: "When do they fly?" },
      ];
      const talk = (given = turns, props: Partial<WorkbenchPageProps> = {}, onClear = vi.fn()) =>
        chat(props, [], { conversation: { onClear, turns: given } });

      it("draws each turn as what was asked and its answer, in a list inside the scroller", () => {
        render(talk());
        const list = within(screen.getByRole("region", { name: "Turns" })).getByRole("list");
        const items = within(list).getAllByRole("listitem");
        expect(items).toHaveLength(2);
        const [first, second] = items as [HTMLElement, HTMLElement];
        const asked = first.querySelector('[data-slot="workbench-turn-asked"]') as HTMLElement;
        expect(asked).toHaveTextContent("Asked: What is an alate?");
        expect(asked.closest('[data-slot="message"]')).toHaveAttribute("data-align", "end");
        expect(first.querySelector('[data-slot="workbench-turn-answer"]')).toHaveTextContent(
          "Answer: A winged ant."
        );
        // A turn with no answer yet shows what was asked alone.
        expect(second.querySelector('[data-slot="workbench-turn-answer"]')).toBeNull();
        expect(second).toHaveAttribute("data-message-id", "t2");
      });

      it("shows what running shows while there are no turns, and offers the clear once there are", () => {
        const onClear = vi.fn();
        const { rerender } = render(talk([], {}, onClear));
        expect(screen.getByText("Asking shows the answer.")).toBeVisible();
        expect(screen.queryByRole("button", { name: "Clear conversation" })).toBeNull();
        rerender(talk(turns, {}, onClear));
        expect(screen.queryByText("Asking shows the answer.")).toBeNull();
        fireEvent.click(screen.getByRole("button", { name: "Clear conversation" }));
        expect(onClear).toHaveBeenCalledTimes(1);
      });

      it("draws the turns as a plain list in a layout that does not follow them", () => {
        render(talk(turns, { layout: "beside" }));
        expect(document.querySelector('[data-slot="message-scroller"]')).toBeNull();
        const list = document.querySelector('[data-slot="workbench-turns"]') as HTMLElement;
        expect(within(list).getAllByRole("listitem")).toHaveLength(2);
      });

      it("counts the turns as the result a second step waits for", () => {
        const next = { label: "Rerank results", onRun: vi.fn() };
        const { rerender } = render(talk([], { run: { label: "Ask question", next } }));
        expect(screen.getByRole("button", { name: "Rerank results" })).toBeDisabled();
        rerender(talk(turns, { run: { label: "Ask question", next } }));
        expect(screen.getByRole("button", { name: "Rerank results" })).toBeEnabled();
      });
    });

    it("refuses a result that is not an exchange", () => {
      const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
      expect(() => render(page({ layout: "conversation" }))).toThrow(/is an exchange/);
      spy.mockRestore();
    });
  });
});

describe("WorkbenchResult bar", () => {
  const order = (first: Element | null, second: Element | null) =>
    !!first &&
    !!second &&
    (first.compareDocumentPosition(second) & Node.DOCUMENT_POSITION_FOLLOWING) !== 0;
  const views = {
    value: "table",
    options: [
      { value: "table", label: "Table" },
      { value: "chunks", label: "Chunks" },
    ],
    hrefFor: (view: string) => `/chunk?view=${view}`,
  };

  it("breaks a long fact anywhere, so a narrow page does not cut it off", () => {
    render(
      <TestConsole>
        {page({}, { content: hits(["a"]), ran: { model: `org/reranker@${"f".repeat(40)}` } })}
      </TestConsole>
    );
    const value = document.querySelector('[data-slot="workbench-facts"] dd') as HTMLElement;
    expect(value).toHaveTextContent(`org/reranker@${"f".repeat(40)}`);
    expect(value.className).toContain("[overflow-wrap:anywhere]");
    expect(value.className).toContain("min-w-0");
  });

  it("has one order: the facts of what ran, the view control, the copy, then the page's actions", () => {
    render(
      <TestConsole>
        {page(
          {},
          {
            content: hits(["a"]),
            summary: "12 documents from bge-small in 31 ms",
            ran: {
              time: "31 ms",
              more: [{ label: "Cache", status: { kind: "ok", label: "Hit" } }],
              model: "bge-small",
              count: { label: "Documents", value: "12" },
            },
            views,
            actions: [{ label: "Export results", onSelect: vi.fn() }],
            copy: { label: "Copy results", value: "a" },
          }
        )}
      </TestConsole>
    );
    const bar = document.querySelector('[data-slot="workbench-result-bar"]') as HTMLElement;
    const terms = [...bar.querySelectorAll("dt")].map((term) => term.textContent);
    expect(terms).toEqual(["Documents", "Model", "Time", "Cache"]);
    expect(bar.querySelector("dl")).toHaveTextContent("Documents12Modelbge-smallTime31 msCacheHit");
    // A fact that is a status is drawn as a status. No other fact is colored.
    expect(bar.querySelectorAll("[data-status]")).toHaveLength(1);
    const control = within(bar).getByRole("radiogroup", { name: "Result view" });
    const copy = within(bar).getByRole("button", { name: "Copy results" });
    const exportButton = within(bar).getByRole("button", { name: "Export results" });
    expect(order(bar.querySelector("dl"), control)).toBe(true);
    expect(order(control, copy)).toBe(true);
    expect(order(copy, exportButton)).toBe(true);
    // With facts, the line is announced and not drawn a second time.
    expect(
      screen.queryByText("12 documents from bge-small in 31 ms", { ignore: ".sr-only" })
    ).toBeNull();
    expect(document.querySelector('[data-slot="workbench-announcement"]')).toHaveTextContent(
      "12 documents from bge-small in 31 ms"
    );
  });

  it("copies the result and says so", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    render(page({}, { content: hits(["a"]), copy: { label: "Copy transcript", value: "hello" } }));
    await user.click(screen.getByRole("button", { name: "Copy transcript" }));
    expect(writeText).toHaveBeenCalledWith("hello");
    expect(screen.getByRole("button", { name: "Copied" })).toBeVisible();
  });

  it("refuses a copy with another name, a copy among the page's actions, and too many", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const action = (label: string) => ({ label, onSelect: vi.fn() });
    expect(() =>
      render(page({}, { content: hits(["a"]), copy: { label: "Duplicate", value: "a" } }))
    ).toThrow(/Copy \{noun\}/);
    expect(() => render(page({}, { actions: [action("Copy rows")] }))).toThrow(/first/);
    expect(() =>
      render(page({}, { actions: ["Export A", "Export B", "Export C", "Export D"].map(action) }))
    ).toThrow(/at most 3 actions/);
    expect(() =>
      render(
        page({}, { ran: { more: ["A", "B", "C", "D"].map((label) => ({ label, value: "1" })) } })
      )
    ).toThrow(/at most 3 facts/);
    spy.mockRestore();
  });

  it("selects the part shown with a second control under the bar, kept in the address", async () => {
    const user = userEvent.setup();
    navigate.mockClear();
    render(
      <TestConsole>
        {page(
          {},
          {
            content: hits(["a"]),
            views,
            parts: {
              label: "Image",
              value: "1",
              options: [
                { value: "1", label: "Image 1" },
                { value: "2", label: "Image 2" },
              ],
              hrefFor: (part: string) => `/read?image=${part}`,
            },
          }
        )}
      </TestConsole>
    );
    const bar = document.querySelector('[data-slot="workbench-result-bar"]') as HTMLElement;
    const parts = screen.getByRole("radiogroup", { name: "Image" });
    expect(bar).not.toContainElement(parts);
    expect(order(bar, parts)).toBe(true);
    expect(screen.getByRole("radiogroup", { name: "Result view" })).not.toBe(parts);
    await user.click(within(parts).getByRole("radio", { name: "Image 2" }));
    expect(navigate).toHaveBeenLastCalledWith("/read?image=2", { replace: true });
  });

  it("refuses a selector with one part or a part it does not have", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const parts = (value: string, count: number) => ({
      label: "Image",
      value,
      options: Array.from({ length: count }, (_, at) => ({
        value: `${at + 1}`,
        label: `Image ${at + 1}`,
      })),
      hrefFor: () => "/",
    });
    expect(() => render(page({}, { parts: parts("1", 1) }))).toThrow(/at least two parts/);
    expect(() => render(page({}, { parts: parts("9", 2) }))).toThrow(/one of its parts/);
    spy.mockRestore();
  });

  it("holds controls that filter the shown result under the bar, with no run", async () => {
    const user = userEvent.setup();
    const onRun = vi.fn();
    function Page() {
      const [lowest, setLowest] = useState("");
      const names = ["ant", "bee"].filter((name) => name.includes(lowest));
      return page(
        { onRun },
        {
          content: hits(names),
          refine: (
            <input
              aria-label="Name contains"
              value={lowest}
              onChange={(event) => setLowest(event.target.value)}
            />
          ),
        }
      );
    }
    render(<Page />);
    const field = screen.getByRole("textbox", { name: "Name contains" });
    expect(field.closest("form")).toBeNull();
    await user.type(field, "be");
    expect(screen.queryByRole("cell", { name: "ant" })).not.toBeInTheDocument();
    expect(screen.getByRole("cell", { name: "bee" })).toBeVisible();
    expect(field).toHaveFocus();
    expect(onRun).not.toHaveBeenCalled();
  });

  it("shows the pending state of an action that adds to the result, and keeps the result and the focus", () => {
    const grow = (extending?: string) =>
      page(
        {},
        {
          extending,
          summary: "2 nodes",
          content: (
            <div>
              <button type="button">Expand neighbors</button>
              {hits(["ada"])}
            </div>
          ),
        }
      );
    const { rerender } = render(grow());
    const expand = screen.getByRole("button", { name: "Expand neighbors" });
    expand.focus();
    rerender(grow("Adding the neighbors of ada."));
    const result = screen.getByRole("region", { name: "Result" });
    expect(result).toHaveAttribute("aria-busy", "true");
    expect(document.querySelector('[data-slot="workbench-extending"]')).toHaveTextContent(
      "Adding the neighbors of ada."
    );
    expect(document.querySelector('[data-slot="workbench-announcement"]')).toHaveTextContent(
      "Adding the neighbors of ada."
    );
    // The result is neither blanked nor drawn again.
    expect(screen.getByRole("button", { name: "Expand neighbors" })).toBe(expand);
    expect(expand).toHaveFocus();
    expect(screen.getByRole("cell", { name: "ada" })).toBeVisible();
    expect(document.querySelector('[data-slot="workbench-stale"]')).toBeNull();
    rerender(grow());
    expect(result).not.toHaveAttribute("aria-busy");
    expect(expand).toHaveFocus();
  });
});

describe("WorkbenchResult raw view", () => {
  const raw = { request: '{"q":"ants"}' };

  it("is the last view, and shows the request before the first run", async () => {
    const user = userEvent.setup();
    render(page({}, { raw }));
    const control = screen.getByRole("radiogroup", { name: "Result view" });
    const options = within(control).getAllByRole("radio");
    expect(options.map((option) => option.textContent)).toEqual(["Result", "Raw"]);
    expect(screen.getByText(before)).toBeVisible();
    await user.click(options[1] as HTMLElement);
    expect(screen.getByRole("group", { name: "Request" })).toHaveTextContent('{"q":"ants"}');
    expect(screen.queryByRole("group", { name: "Response" })).not.toBeInTheDocument();
    expect(screen.queryByText(before)).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy request" })).toBeVisible();
  });

  it("shows the same request written another way after the request, each with its copy", async () => {
    const user = userEvent.setup();
    render(
      page(
        {},
        {
          raw: {
            ...raw,
            equivalents: [
              { label: "SQL", value: "SELECT 1", note: "It returns the rows that hold a value." },
            ],
          },
        }
      )
    );
    await user.click(screen.getByRole("radio", { name: "Raw" }));
    const request = screen.getByRole("group", { name: "Request" });
    const sql = screen.getByRole("group", { name: "SQL" });
    expect(sql).toHaveTextContent("SELECT 1");
    expect(request.compareDocumentPosition(sql) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.getByText("It returns the rows that hold a value.")).toBeVisible();
    expect(screen.getByRole("button", { name: "Copy SQL" })).toBeVisible();
  });

  it("draws the request and the response taller in the stacked layout", async () => {
    const user = userEvent.setup();
    const block = () => screen.getByRole("group", { name: "Request" }).getAttribute("class") ?? "";
    render(page({}, { raw }));
    await user.click(screen.getByRole("radio", { name: "Raw" }));
    expect(block()).toContain("max-h-64");
    cleanup();
    render(page({ layout: "stacked" }, { raw }));
    await user.click(screen.getByRole("radio", { name: "Raw" }));
    expect(block()).toContain("max-h-[32rem]");
    expect(block()).not.toContain("max-h-64");
  });

  it("has no control before the first run while the form holds no request", () => {
    render(page({}, { raw: { request: "" } }));
    expect(screen.queryByRole("radiogroup")).not.toBeInTheDocument();
  });

  it("shows the request and the response after a run, in place of the page's view", () => {
    const withViews = (value: string) => ({
      value,
      options: [
        { value: "table", label: "Table" },
        { value: "graph", label: "Graph" },
      ],
      hrefFor: (view: string) => `/sql?view=${view}`,
    });
    function Sql({ address }: { address: URL }) {
      return page(
        {},
        {
          content: hits(["row"]),
          views: withViews(address.searchParams.get("view") ?? "table"),
          raw: { ...raw, response: '{"hits":1}' },
          copy: { label: "Copy rows", value: "row" },
        }
      );
    }
    navigate.mockClear();
    render(<TestConsole initial="/sql">{(address) => <Sql address={address} />}</TestConsole>);
    const labels = screen.getAllByRole("radio").map((option) => option.textContent);
    expect(labels).toEqual(["Table", "Graph", "Raw"]);
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    // The page keeps "raw" in the address as it keeps its own views.
    expect(navigate).toHaveBeenLastCalledWith("/sql?view=raw", { replace: true });
    expect(screen.getByRole("group", { name: "Request" })).toHaveTextContent('{"q":"ants"}');
    expect(screen.getByRole("group", { name: "Response" })).toHaveTextContent('{"hits":1}');
    expect(screen.queryByRole("table")).not.toBeInTheDocument();
    // The actions on the drawn result go with it.
    expect(screen.queryByRole("button", { name: "Copy rows" })).not.toBeInTheDocument();
  });

  it("lets a page with one view of its own add it, and refuses a page view named Raw", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const one = { value: "text", options: [{ value: "text", label: "Text" }], hrefFor: () => "/" };
    render(page({}, { content: hits(["a"]), views: one, raw }));
    expect(screen.getAllByRole("radio").map((option) => option.textContent)).toEqual([
      "Text",
      "Raw",
    ]);
    cleanup();
    expect(() => render(page({}, { content: hits(["a"]), views: one }))).toThrow(/2 to 4 views/);
    expect(() =>
      render(
        page(
          {},
          {
            raw,
            views: { ...one, options: [...one.options, { value: "raw", label: "Raw" }] },
          }
        )
      )
    ).toThrow(/template's own/);
    spy.mockRestore();
  });
});

describe("WorkbenchResult comparison", () => {
  const keeping = (
    kept: boolean,
    extra: Partial<WorkbenchResultProps> & { content?: ReactNode } = {}
  ) => ({
    content: hits(["latest"]),
    summary: "1 document",
    keep: {
      request: "bge-reranker, limit 10",
      kept: kept
        ? { request: "minilm, limit 10", summary: "3 documents", children: hits(["earlier"]) }
        : null,
      onKeep: vi.fn(),
      onStop: vi.fn(),
    },
    ...extra,
  });

  it("offers Keep for comparison with a result, after the copy", async () => {
    const user = userEvent.setup();
    const props = keeping(false, { copy: { label: "Copy results", value: "a" } });
    const { rerender } = render(page({}, { ...props, content: undefined }));
    expect(screen.queryByRole("button", { name: "Keep for comparison" })).not.toBeInTheDocument();
    rerender(page({}, props));
    const keep = screen.getByRole("button", { name: "Keep for comparison" });
    const copy = screen.getByRole("button", { name: "Copy results" });
    expect(copy.compareDocumentPosition(keep) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    await user.click(keep);
    expect(props.keep.onKeep).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("region", { name: "Kept run" })).not.toBeInTheDocument();
    expect(screen.queryByRole("group", { name: "Latest run" })).not.toBeInTheDocument();
  });

  it("holds the kept run beside the latest, each a named region under its request, until Stop comparing", async () => {
    const user = userEvent.setup();
    const { rerender } = render(page({}, keeping(false)));
    const latestTable = screen.getByRole("table");
    const props = keeping(true);
    rerender(page({}, props));
    const kept = screen.getByRole("region", { name: "Kept run" });
    const latest = screen.getByRole("group", { name: "Latest run" });
    expect(kept).toHaveTextContent("minilm, limit 10");
    expect(kept).toHaveTextContent("3 documents");
    expect(within(kept).getByRole("cell", { name: "earlier" })).toBeVisible();
    expect(latest).toHaveTextContent("bge-reranker, limit 10");
    // The latest result is the same element it was, so it is not drawn again.
    expect(within(latest).getByRole("table")).toBe(latestTable);
    expect(kept.compareDocumentPosition(latest) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(document.querySelector('[data-slot="workbench-announcement"]')).toHaveTextContent(
      "1 document The kept run is shown beside it."
    );
    expect(screen.queryByRole("button", { name: "Keep for comparison" })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Stop comparing" }));
    expect(props.keep.onStop).toHaveBeenCalledTimes(1);
  });

  it("keeps the kept run beside the previous result while the next run loads", () => {
    const { rerender } = render(page({}, keeping(true)));
    rerender(
      page({ run: { label: "Run search", running: true } }, keeping(true, { content: undefined }))
    );
    expect(screen.getByRole("region", { name: "Kept run" })).toBeVisible();
    expect(
      within(screen.getByRole("group", { name: "Latest run" })).getByRole("table")
    ).toBeVisible();
    expect(document.querySelector('[data-slot="workbench-result-body"]')).toHaveAttribute(
      "data-stale"
    );
  });

  it("refuses a comparison without a line for each request, and one of an exchange", () => {
    const spy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const props = keeping(true);
    expect(() => render(page({}, { ...props, keep: { ...props.keep, request: " " } }))).toThrow(
      /one line that sums up its request/
    );
    expect(() =>
      render(
        page(
          {},
          {
            ...props,
            keep: { ...props.keep, kept: { request: "", children: hits(["earlier"]) } },
          }
        )
      )
    ).toThrow(/one line that sums up its request/);
    expect(() =>
      render(page({}, { ...keeping(false), conversation: { onClear: vi.fn() } }))
    ).toThrow(/not kept for comparison/);
    spy.mockRestore();
  });
});

describe("WorkbenchPageSkeleton", () => {
  it("is the header, the request and the result, with no solid button", () => {
    render(<WorkbenchPageSkeleton />);
    expect(screen.getByRole("status", { name: "Loading" })).toBeVisible();
    expect(screen.queryByRole("button")).not.toBeInTheDocument();
  });

  it("takes the layout the page declares", () => {
    const column = () => document.querySelector('[data-slot="console-page"]') as HTMLElement;
    const { rerender } = render(<WorkbenchPageSkeleton />);
    expect(column().innerHTML).toContain("@min-[60rem]:grid-cols-");
    rerender(<WorkbenchPageSkeleton layout="stacked" />);
    expect(column().innerHTML).not.toContain("grid-cols-");
    expect(column().className).toContain("@container");
    rerender(<WorkbenchPageSkeleton layout="conversation" />);
    // Every layout loads in the page column the page then keeps, read from its left edge.
    expect(column().className).toBe("@container flex w-full min-w-0 flex-col gap-8");
    expect(column().className).not.toContain("mx-auto");
    expect(column().innerHTML).toContain("max-w-3xl");
  });
});
