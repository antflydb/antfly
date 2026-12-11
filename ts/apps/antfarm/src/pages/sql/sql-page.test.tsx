import { SQLExecutionError, type SQLResponse } from "@antfly/sdk";
import { QueryClientProvider } from "@tanstack/react-query";
import {
  act,
  cleanup,
  fireEvent,
  renderHook,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { useSql } from "@/hooks/use-sql";
import { renderConsole, testQueryClient } from "@/test-support/console";
import { SqlPage } from "./SqlPage";

vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => true, credentials: null }),
}));
const mocks = vi.hoisted(() => ({ client: { executeSQL: vi.fn() } }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => mocks.client,
}));

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
  Element.prototype.scrollIntoView ??= () => {};
});

function response(overrides: Partial<SQLResponse> = {}): SQLResponse {
  return {
    columns: [],
    rows: [],
    rows_affected: 0,
    command_tag: "SELECT",
    transaction_status: "idle",
    ...overrides,
  };
}

function button(name: string): HTMLButtonElement {
  return screen.getByRole("button", { name });
}

function deferred() {
  let resolve!: (value: SQLResponse) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<SQLResponse>((ok, fail) => {
    resolve = ok;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

function open(at = "/sql") {
  return renderConsole({ "/sql": <SqlPage /> }, at);
}

/** The statements the page sent, in order. */
function sent() {
  return mocks.client.executeSQL.mock.calls.map(([request]) => request);
}

beforeEach(() => {
  mocks.client = { executeSQL: vi.fn().mockResolvedValue(response()) };
});
afterEach(() => cleanup());

describe("SQL", () => {
  it("runs the statement once, shows its rows and keeps the statement in the address", async () => {
    mocks.client.executeSQL.mockResolvedValue(
      response({
        columns: [
          { name: "id", type: "integer" },
          { name: "note", type: "string" },
        ],
        rows: [
          ["9007199254740993", null],
          ["2", "two\nlines"],
        ],
        sql_nulls: [
          [false, true],
          [false, false],
        ],
      })
    );
    open();
    expect(screen.getByText("Run the statement to see the rows it returns.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Statement"), { target: { value: "SELECT * FROM t" } });
    fireEvent.click(button("Run statement"));
    const table = await screen.findByRole("table", { name: "Rows" });
    const rows = within(table).getAllByRole("row");
    expect(rows[0]?.textContent).toBe("id (integer)note (string)");
    expect(rows[1]?.textContent).toBe("9007199254740993NULL");
    expect(address()).toBe("/sql?statement=SELECT+*+FROM+t");
    expect(sent()).toEqual([
      {
        statement: "SELECT * FROM t",
        parameters: [],
        database: "default",
        namespace: "public",
        session_id: undefined,
        limit: 128,
      },
    ]);
    expect(screen.getAllByText(/SELECT: 2 rows, 0 rows affected/).length).toBeGreaterThan(0);
    // The result bar holds the facts of what ran, the transaction drawn as a status.
    const facts = document.querySelector('[data-slot="workbench-facts"]') as HTMLElement;
    expect(within(facts).getByText("Rows").nextElementSibling?.textContent).toBe("2");
    expect(within(facts).getByText("Command").nextElementSibling?.textContent).toBe("SELECT");
    expect(within(facts).getByText("Affected").nextElementSibling?.textContent).toBe("0");
    expect(within(facts).getByText("Transaction").nextElementSibling?.textContent).toBe("None");
    expect(within(facts).getByText("Time")).toBeTruthy();
    // The statement needs the full width: the request stands over the result.
    expect(
      document.querySelector('[data-slot="workbench-regions"]')?.getAttribute("data-layout")
    ).toBe("stacked");
  });

  it("keeps the column names and types on a result with no rows", async () => {
    mocks.client.executeSQL.mockResolvedValue(
      response({
        columns: [
          { name: "id", type: "integer" },
          { name: "title", type: "string" },
        ],
      })
    );
    open();
    fireEvent.click(button("Run statement"));
    const table = await screen.findByRole("table", { name: "Rows" });
    const rows = within(table).getAllByRole("row");
    expect(rows).toHaveLength(1);
    expect(rows[0]?.textContent).toBe("id (integer)title (string)");
    expect(screen.getByText("This statement returned no rows.")).toBeTruthy();
  });

  it("names columns that share a name each in its place", async () => {
    mocks.client.executeSQL.mockResolvedValue(
      response({
        columns: [
          { name: "?column?", type: "integer" },
          { name: "?column?", type: "integer" },
        ],
        rows: [["1", "2"]],
      })
    );
    const errors = vi.spyOn(console, "error").mockImplementation(() => undefined);
    open();
    fireEvent.click(button("Run statement"));
    const table = await screen.findByRole("table", { name: "Rows" });
    expect(within(table).getAllByRole("columnheader")).toHaveLength(2);
    expect(within(table).getAllByRole("row")[1]?.textContent).toBe("12");
    expect(errors).not.toHaveBeenCalled();
    errors.mockRestore();
  });

  it("shows the request in Raw before the first run, and the response after it", async () => {
    mocks.client.executeSQL.mockResolvedValue(
      response({ columns: [{ name: "n", type: "integer" }], rows: [["1"]] })
    );
    open();
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    await waitFor(() => expect(address()).toContain("view=raw"));
    const request = screen.getByRole("group", { name: "Request" });
    expect(JSON.parse(request.textContent ?? "")).toMatchObject({
      statement: "SELECT 1",
      parameters: [],
      limit: 128,
    });
    expect(screen.queryByRole("group", { name: "Response" })).toBeNull();
    fireEvent.click(button("Run statement"));
    const answer = await screen.findByRole("group", { name: "Response" });
    expect(JSON.parse(answer.textContent ?? "")).toMatchObject({ command_tag: "SELECT" });
    // The JSON view is Raw now, and the page has no view of its own named JSON.
    expect(screen.queryByRole("radio", { name: "JSON" })).toBeNull();
  });

  it("copies the rows as text", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    mocks.client.executeSQL.mockResolvedValue(
      response({
        columns: [
          { name: "id", type: "integer" },
          { name: "note", type: "string" },
        ],
        rows: [["1", null]],
        sql_nulls: [[false, true]],
      })
    );
    open();
    fireEvent.click(button("Run statement"));
    await screen.findByRole("table", { name: "Rows" });
    fireEvent.click(button("Copy rows"));
    await waitFor(() => expect(writeText).toHaveBeenCalledWith("id\tnote\n1\tNULL"));
  });

  it("takes its statement from the address and does not run it", async () => {
    open("/sql?statement=DELETE+FROM+t&database=analytics");
    expect((screen.getByLabelText("Statement") as HTMLTextAreaElement).value).toBe("DELETE FROM t");
    expect((screen.getByLabelText("Database") as HTMLInputElement).value).toBe("analytics");
    await act(async () => {});
    expect(mocks.client.executeSQL).not.toHaveBeenCalled();
  });

  it("draws the graph values a result holds, and leaves out a cell that is SQL NULL", async () => {
    const node = {
      type: "node",
      value: {
        identity: { table: "docs", key: "a" },
        labels: ["Document"],
        properties: {
          type: "map",
          value: { count: { type: "integer", value: "9223372036854775807" } },
        },
      },
    };
    mocks.client.executeSQL.mockResolvedValue(
      response({
        columns: [{ name: "n", type: "json" }],
        rows: [[node], [node]],
        sql_nulls: [[false], [true]],
      })
    );
    open();
    fireEvent.click(button("Run statement"));
    fireEvent.click(await screen.findByRole("radio", { name: "Graph" }));
    await waitFor(() => expect(address()).toContain("view=graph"));
    expect(await screen.findByRole("img", { name: "SQL result graph" })).toBeTruthy();
    expect(screen.getByText("1 displayed nodes · 0 displayed relationships")).toBeTruthy();
    fireEvent.click(button("Inspect SQL node a"));
    expect(screen.getByLabelText("SQL graph entity").textContent).toContain("9223372036854775807");
    expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1);
  });

  it("offers no Graph view for a result with nothing to draw", async () => {
    mocks.client.executeSQL.mockResolvedValue(
      response({ columns: [{ name: "n", type: "integer" }], rows: [["1"]] })
    );
    open("/sql?view=graph");
    fireEvent.click(button("Run statement"));
    await screen.findByRole("table", { name: "Rows" });
    expect(screen.queryByRole("radio", { name: "Graph" })).toBeNull();
    expect(screen.getByRole("radio", { name: "Raw" })).toBeTruthy();
  });

  it("runs BEGIN, the statement and COMMIT in one session, database and namespace", async () => {
    mocks.client.executeSQL
      .mockResolvedValueOnce(
        response({
          command_tag: "BEGIN",
          session_id: "session-a",
          transaction_status: "in_transaction",
        })
      )
      .mockResolvedValueOnce(
        response({ session_id: "session-a", transaction_status: "in_transaction" })
      )
      .mockResolvedValueOnce(response({ command_tag: "COMMIT", transaction_id: "receipt-a" }));
    open();
    fireEvent.change(screen.getByLabelText("Database"), { target: { value: "analytics" } });
    fireEvent.click(button("Begin transaction"));
    expect(await screen.findByText(/A transaction is open in session session-a/)).toBeTruthy();
    expect((screen.getByLabelText("Database") as HTMLInputElement).disabled).toBe(true);
    expect((screen.getByLabelText("Namespace") as HTMLInputElement).disabled).toBe(true);
    fireEvent.click(button("Run statement"));
    await waitFor(() => expect(mocks.client.executeSQL).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(button("Run statement").disabled).toBe(false));
    // With a session open, the header offers the two ways to end it as buttons, outside a menu.
    expect(screen.queryByRole("button", { name: "More actions" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Begin transaction" })).toBeNull();
    expect(button("Roll back session")).toBeTruthy();
    fireEvent.click(button("Commit session"));
    expect(await screen.findByText("receipt-a")).toBeTruthy();
    expect(screen.queryByText(/session-a/)).toBeNull();
    expect((screen.getByLabelText("Database") as HTMLInputElement).disabled).toBe(false);
    expect(sent().map((request) => request.session_id)).toEqual([
      undefined,
      "session-a",
      "session-a",
    ]);
    expect(sent().map((request) => request.statement)).toEqual([
      "BEGIN ISOLATION LEVEL READ COMMITTED",
      "SELECT 1",
      "COMMIT",
    ]);
    expect(
      sent().every((request) => request.database === "analytics" && request.namespace === "public")
    ).toBe(true);
    // The statements of the header's actions are not kept in the address.
    expect(address()).toBe("/sql?statement=SELECT+1&database=analytics");
  });

  it("holds the run on parameters that are not a JSON array, and sends none with Begin transaction", async () => {
    mocks.client.executeSQL.mockResolvedValue(
      response({
        command_tag: "BEGIN",
        session_id: "session-b",
        transaction_status: "in_transaction",
      })
    );
    open();
    fireEvent.change(screen.getByLabelText("Positional parameters"), { target: { value: "{}" } });
    expect(button("Run statement").disabled).toBe(true);
    expect(screen.getByText(/must be a JSON array/)).toBeTruthy();
    fireEvent.click(button("Begin transaction"));
    await screen.findByText(/session-b/);
    expect(sent()[0]?.parameters).toEqual([]);
  });

  it("keeps a failed session for rollback, and shows the server's diagnostic as data", async () => {
    mocks.client.executeSQL
      .mockResolvedValueOnce(
        response({
          command_tag: "BEGIN",
          session_id: "session-c",
          transaction_status: "in_transaction",
        })
      )
      .mockRejectedValueOnce(
        new SQLExecutionError(409, {
          code: "40001",
          message: "serialization conflict",
          transaction_status: "failed",
          transaction_id: "receipt-c",
        })
      )
      .mockResolvedValueOnce(response({ command_tag: "ROLLBACK" }));
    open();
    fireEvent.click(button("Begin transaction"));
    await screen.findByText(/session-c/);
    fireEvent.click(button("Run statement"));
    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toContain("Unable to run this statement");
    expect(alert.textContent).not.toContain("serialization conflict");
    const data = screen.getByRole("group", { name: "Server diagnostic" });
    expect(data.textContent).toContain("40001: serialization conflict");
    expect(data.textContent).toContain("receipt-c");
    expect(screen.getByText(/session-c/)).toBeTruthy();
    fireEvent.click(button("Roll back session"));
    await waitFor(() => expect(screen.queryByText(/session-c/)).toBeNull());
    expect(sent()[2]).toMatchObject({
      statement: "ROLLBACK",
      session_id: "session-c",
      parameters: [],
    });
  });

  it("drops a session the server says is over", async () => {
    mocks.client.executeSQL
      .mockResolvedValueOnce(
        response({
          command_tag: "BEGIN",
          session_id: "expired",
          transaction_status: "in_transaction",
        })
      )
      .mockRejectedValueOnce(
        new SQLExecutionError(409, {
          code: "25P01",
          message: "session expired",
          transaction_status: "idle",
        })
      );
    open();
    fireEvent.click(button("Begin transaction"));
    await screen.findByText(/session expired/);
    fireEvent.click(button("Run statement"));
    await screen.findByRole("alert");
    expect(screen.queryByText(/in session expired/)).toBeNull();
    expect(button("Begin transaction").disabled).toBe(false);
  });

  it("does not replay a canceled statement, and holds new ones until the outcome is checked", async () => {
    const pending = deferred();
    mocks.client.executeSQL.mockReturnValueOnce(pending.promise);
    open();
    fireEvent.click(button("Run statement"));
    fireEvent.click(await screen.findByRole("button", { name: "Cancel request" }));
    const signal = mocks.client.executeSQL.mock.calls[0]?.[1].signal as AbortSignal;
    expect(signal.aborted).toBe(true);
    await act(async () => pending.reject(new DOMException("Canceled", "AbortError")));
    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toContain("This statement was not confirmed");
    expect(alert.textContent).toContain("do not run it again without checking");
    // An unconfirmed statement has no retry.
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    // The reason stands at the run button and at the header's action.
    expect(
      screen.getAllByText("The outcome of the last statement is not known.").length
    ).toBeGreaterThan(0);
    fireEvent.click(button("Run statement"));
    fireEvent.submit(screen.getByLabelText("Statement").closest("form") as HTMLFormElement);
    expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1);
    fireEvent.click(button("Allow new statements"));
    expect(screen.queryByText("The outcome of the last statement is not known.")).toBeNull();
    expect(screen.queryByRole("button", { name: "Allow new statements" })).toBeNull();
    expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1);
    fireEvent.click(button("Run statement"));
    await waitFor(() => expect(mocks.client.executeSQL).toHaveBeenCalledTimes(2));
  });

  it("holds new statements when the server does not know the outcome of a commit", async () => {
    mocks.client.executeSQL.mockRejectedValueOnce(
      new SQLExecutionError(409, {
        code: "40003",
        message: "commit outcome unknown",
        transaction_id: "receipt-unknown",
      })
    );
    open();
    fireEvent.click(button("Run statement"));
    await screen.findByRole("alert");
    expect(screen.getByRole("group", { name: "Server diagnostic" }).textContent).toContain(
      "receipt-unknown"
    );
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
    fireEvent.click(button("Begin transaction"));
    expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1);
  });

  it("reads a session that ended as a refusal, and lets the statement run again", async () => {
    mocks.client.executeSQL.mockRejectedValueOnce(
      Object.assign(new Error("SQL execution failed: 401"), { status: 401 })
    );
    open();
    fireEvent.click(button("Run statement"));
    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toContain("Your session has ended");
    fireEvent.click(button("Retry"));
    await waitFor(() => expect(mocks.client.executeSQL).toHaveBeenCalledTimes(2));
  });

  it("starts over on another connection: no session, no result, and a late answer is ignored", async () => {
    const old = deferred();
    mocks.client.executeSQL.mockReturnValueOnce(old.promise);
    const queries = testQueryClient();
    const hook = renderHook(() => useSql(), {
      wrapper: ({ children }: { children: ReactNode }) => (
        <QueryClientProvider client={queries}>{children}</QueryClientProvider>
      ),
    });
    const statement = { statement: "SELECT 1", parameters: [], database: "d", namespace: "n" };
    act(() => hook.result.current.run(statement));
    await waitFor(() => expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1));
    const signal = mocks.client.executeSQL.mock.calls[0]?.[1].signal as AbortSignal;

    mocks.client = { executeSQL: vi.fn().mockResolvedValue(response()) };
    hook.rerender();
    expect(signal.aborted).toBe(true);
    await act(async () =>
      old.resolve(response({ session_id: "old-session", command_tag: "OLD RESULT" }))
    );
    expect(hook.result.current.session).toBeUndefined();
    expect(hook.result.current.result).toBeUndefined();
    await waitFor(() => expect(hook.result.current.isRunning).toBe(false));
    act(() => hook.result.current.run(statement));
    await waitFor(() => expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1));
    expect(sent()[0]?.session_id).toBeUndefined();
  });

  it("stops waiting when the page is left", async () => {
    const pending = deferred();
    mocks.client.executeSQL.mockReturnValueOnce(pending.promise);
    const view = open();
    fireEvent.click(button("Run statement"));
    await waitFor(() => expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1));
    const signal = mocks.client.executeSQL.mock.calls[0]?.[1].signal as AbortSignal;
    view.unmount();
    expect(signal.aborted).toBe(true);
    await act(async () => pending.resolve(response({ session_id: "late" })));
    expect(mocks.client.executeSQL).toHaveBeenCalledTimes(1);
  });
});
