import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { createEvalSet, readEvalSets, SAMPLE_EVAL_SET } from "@/lib/eval-sets";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { AddEvalItemPage } from "./AddEvalItemPage";
import { CreateEvalSetPage } from "./CreateEvalSetPage";
import { EvalItemsPage } from "./EvalItemsPage";
import { EvalSetPage } from "./EvalSetPage";
import { EvalSetsPage } from "./EvalSetsPage";
import { EvaluatePage } from "./EvaluatePage";
import { ImportEvalSetPage } from "./ImportEvalSetPage";

vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => true, credentials: null }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));
vi.mock("@/hooks/use-generator-preference", () => ({
  useGeneratorPreference: () => ({ dashboardGenerator: null }),
}));
// The provider and model fields of a generator belong to another screen.
vi.mock("@/components/playground/GeneratorSelector", () => ({
  GENERATOR_DEFAULT_CONFIG: { provider: "openai", model: "gpt-4o-mini" },
  formatGeneratorSummary: (config: { provider: string; model: string }) =>
    `${config.provider}/${config.model}`,
  GeneratorSelector: ({
    defaultLabel,
    onChange,
  }: {
    defaultLabel: string;
    onChange: (value: unknown) => void;
  }) => (
    <div>
      <p>{defaultLabel}</p>
      <button type="button" onClick={() => onChange({ provider: "ollama", model: "llama3" })}>
        {`Choose llama3 for ${defaultLabel}`}
      </button>
    </div>
  ),
}));

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
  Element.prototype.scrollIntoView ??= () => {};
});

beforeEach(() => {
  localStorage.clear();
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = {
  "/tables/:tableName/evals": <EvalSetsPage />,
  "/tables/:tableName/evals/new": <CreateEvalSetPage />,
  "/tables/:tableName/evals/import": <ImportEvalSetPage />,
  "/tables/:tableName/evals/:setName": <EvalSetPage />,
  "/tables/:tableName/evals/:setName/items": <EvalItemsPage />,
  "/tables/:tableName/evals/:setName/items/new": <AddEvalItemPage />,
  "/tables/:tableName/evals/:setName/run": <EvaluatePage />,
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

/** A server of one table, whose retrieval agent answers from `answer`. */
function server(
  answer: (body: Record<string, unknown>) => { status: number; body: unknown } = () => ({
    status: 200,
    body: {
      generation: "Paris.",
      eval_result: {
        scores: { generation: { correctness: { score: 1, pass: true, reason: "Matches." } } },
      },
    },
  })
) {
  const fake = fakeTablesServer({
    docs: { indexes: { full_text_index_v0: { type: "full_text" } } },
  });
  const asked: Array<Record<string, unknown>> = [];
  fake.override(({ method, path, body }) => {
    if (method !== "POST" || !path.endsWith("/db/v1/agents/retrieval")) return undefined;
    asked.push(body as Record<string, unknown>);
    return answer(body as Record<string, unknown>);
  });
  return { fake, asked };
}

describe("Eval sets", () => {
  it("says what an eval set is for when this browser has none, and offers the create button", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/evals");
    expect(await screen.findByText(/No eval sets yet\./)).toBeTruthy();
    expect(screen.getByRole("link", { name: "Create eval set" }).getAttribute("href")).toBe(
      "/tables/docs/evals/new"
    );
    expect(screen.getByText(/kept in this browser/)).toBeTruthy();
  });

  it("lists the sets with their items, and each row opens its set", async () => {
    server();
    createEvalSet("Alpha", SAMPLE_EVAL_SET.items);
    createEvalSet("Beta");
    renderConsole(ROUTES, "/tables/docs/evals");
    const table = await screen.findByRole("table", { name: "Eval sets" });
    const rows = within(table).getAllByRole("row");
    expect(rows).toHaveLength(3);
    expect(rows[1]?.textContent).toContain("Alpha");
    expect(rows[1]?.textContent).toContain("3");
    expect(within(table).getByRole("link", { name: "Alpha" }).getAttribute("href")).toBe(
      "/tables/docs/evals/Alpha"
    );
  });
});

describe("Create eval set", () => {
  it("creates an empty set and lands on its page", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/evals/new");
    const create = (await screen.findByRole("button", {
      name: "Create eval set",
    })) as HTMLButtonElement;
    expect(create.disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Eval set name"), { target: { value: "Capitals" } });
    fireEvent.click(create);
    await waitFor(() => expect(address()).toBe("/tables/docs/evals/Capitals"));
    expect(readEvalSets().map((set) => set.name)).toEqual(["Capitals"]);
    expect(await screen.findByText(/This eval set has no items yet/)).toBeTruthy();
  });

  it("holds a name that is in use, with the reason", async () => {
    server();
    createEvalSet("Capitals");
    renderConsole(ROUTES, "/tables/docs/evals/new");
    await screen.findByRole("button", { name: "Create eval set" });
    fireEvent.change(screen.getByLabelText("Eval set name"), { target: { value: "Capitals" } });
    fireEvent.blur(screen.getByLabelText("Eval set name"));
    expect(screen.getAllByText(/already has an eval set with this name/).length).toBeGreaterThan(0);
    expect(
      (screen.getByRole("button", { name: "Create eval set" }) as HTMLButtonElement).disabled
    ).toBe(true);
  });
});

describe("Import eval set", () => {
  const choose = (text: string, name: string) =>
    fireEvent.change(screen.getByLabelText("JSON file"), {
      target: { files: [new File([text], name, { type: "application/json" })] },
    });

  it("previews the items of a promptfoo file and imports them under a name", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/evals/import");
    await screen.findByRole("button", { name: "Import eval set" });
    choose(
      JSON.stringify([
        { vars: { question: "Q1?", reference_answer: "A1" } },
        { vars: { question: "skipped" } },
      ]),
      "tests.json"
    );
    expect(await screen.findByText(/A promptfoo test file, with 1 item\./)).toBeTruthy();
    expect(screen.getByText(/1 entry holds no question/)).toBeTruthy();
    expect(screen.getByRole("table", { name: "Items found in the file" })).toBeTruthy();
    expect((screen.getByLabelText("Eval set name") as HTMLInputElement).value).toBe("tests");
    fireEvent.click(screen.getByRole("button", { name: "Import eval set" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/evals/tests"));
    expect(readEvalSets()[0]?.items.map((item) => item.question)).toEqual(["Q1?"]);
  });

  it("says what is wrong with a file that holds no eval set", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/evals/import");
    await screen.findByRole("button", { name: "Import eval set" });
    choose("not json", "bad.json");
    expect((await screen.findByRole("alert")).textContent).toBe("This file is not JSON.");
    expect(
      (screen.getByRole("button", { name: "Import eval set" }) as HTMLButtonElement).disabled
    ).toBe(true);
  });
});

describe("Eval set", () => {
  it("shows its facts and items, and holds Run evaluation on a set with no items", async () => {
    server();
    createEvalSet("Empty");
    renderConsole(ROUTES, "/tables/docs/evals/Empty");
    expect(await screen.findByRole("heading", { level: 1, name: "Empty" })).toBeTruthy();
    expect(screen.getByText("Add an item before running an evaluation.")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Add item" }).getAttribute("href")).toBe(
      "/tables/docs/evals/Empty/items/new"
    );
  });

  it("removes an item after a confirmation", async () => {
    server();
    createEvalSet("Capitals", SAMPLE_EVAL_SET.items);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals");
    const table = await screen.findByRole("table", { name: "Items" });
    expect(within(table).getAllByRole("row")).toHaveLength(4);
    fireEvent.click(
      screen.getByRole("button", { name: "Remove item: What is the capital of France?" })
    );
    const dialog = await screen.findByRole("alertdialog");
    expect(dialog.textContent).toContain("Remove this item from Capitals?");
    fireEvent.click(within(dialog).getByRole("button", { name: "Remove item" }));
    await waitFor(() => expect(readEvalSets()[0]?.items).toHaveLength(2));
    await waitFor(() =>
      expect(within(screen.getByRole("table", { name: "Items" })).getAllByRole("row")).toHaveLength(
        3
      )
    );
  });

  it("deletes the set after a confirmation and returns to the list", async () => {
    server();
    createEvalSet("Capitals", SAMPLE_EVAL_SET.items);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals");
    fireEvent.click(await screen.findByRole("button", { name: "Delete eval set" }));
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Delete eval set" }));
    await waitFor(() => expect(address()).toBe("/tables/docs/evals"));
    expect(readEvalSets()).toEqual([]);
  });

  it("links to every item when the set holds more than ten", async () => {
    server();
    createEvalSet(
      "Long",
      Array.from({ length: 12 }, (_, at) => ({ question: `Q${at}?`, referenceAnswer: `A${at}` }))
    );
    renderConsole(ROUTES, "/tables/docs/evals/Long");
    const table = await screen.findByRole("table", { name: "Items" });
    expect(within(table).getAllByRole("row")).toHaveLength(11);
    fireEvent.click(screen.getByRole("link", { name: /All items/ }));
    await waitFor(() => expect(address()).toBe("/tables/docs/evals/Long/items"));
    await waitFor(() =>
      expect(within(screen.getByRole("table", { name: "Items" })).getAllByRole("row")).toHaveLength(
        13
      )
    );
  });

  it("says so when this browser has no set with the name in the address", async () => {
    server();
    renderConsole(ROUTES, "/tables/docs/evals/Gone");
    expect(await screen.findByText("Eval set not found")).toBeTruthy();
    expect(screen.getByRole("link", { name: /Back to eval sets/ }).getAttribute("href")).toBe(
      "/tables/docs/evals"
    );
  });
});

describe("Add eval item", () => {
  it("adds a question with its expected answer and returns to the set", async () => {
    server();
    createEvalSet("Capitals");
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/items/new");
    const add = (await screen.findByRole("button", { name: "Add item" })) as HTMLButtonElement;
    expect(add.disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Question"), { target: { value: "Capital of Peru?" } });
    fireEvent.change(screen.getByLabelText("Expected answer"), { target: { value: "Lima." } });
    fireEvent.click(add);
    await waitFor(() => expect(address()).toBe("/tables/docs/evals/Capitals"));
    expect(readEvalSets()[0]?.items[0]).toMatchObject({
      question: "Capital of Peru?",
      referenceAnswer: "Lima.",
    });
  });
});

describe("Evaluate", () => {
  it("asks every question of the set, and shows each row and the summary", async () => {
    const { asked } = server();
    createEvalSet("Capitals", SAMPLE_EVAL_SET.items);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/run?view=table");
    const run = await screen.findByRole("button", { name: "Run evaluation" });
    expect(screen.getByText(/Run the evaluation to see/)).toBeTruthy();
    expect(asked).toHaveLength(0);
    fireEvent.click(run);

    const rows = await screen.findByRole("table", { name: "Evaluated questions" });
    await waitFor(() => expect(within(rows).getAllByRole("row")).toHaveLength(4));
    expect(asked).toHaveLength(3);
    expect(asked[0]).toMatchObject({
      query: "What is the capital of France?",
      stream: false,
      steps: { eval: { ground_truth: { expectations: "Paris is the capital of France." } } },
    });
    expect(asked[0]).not.toHaveProperty("generator");
    const summary = within(screen.getByRole("table", { name: "Summary" })).getAllByRole("row")[1];
    expect(summary?.textContent).toMatch(/^3300100%/);
    await waitFor(() => expect(screen.getAllByText(/3 of 3 passed/).length).toBeGreaterThan(0));
    // The result bar counts the questions and each outcome as a status.
    const facts = screen
      .getByRole("region", { name: "Evaluation" })
      .querySelector("dl") as HTMLElement;
    expect(within(facts).getByText("3 of 3")).toBeTruthy();
    expect(within(facts).getByText("Passed")).toBeTruthy();
    expect(within(facts).getByText("Server default")).toBeTruthy();
  });

  it("opens each result to its question, expected answer, answer and the judge's reasoning", async () => {
    server();
    createEvalSet("Capitals", [SAMPLE_EVAL_SET.items[0] as never]);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/run");
    fireEvent.click(await screen.findByRole("button", { name: "Run evaluation" }));
    const results = await screen.findByRole("list", { name: "Evaluated questions" });
    expect(await screen.findByText("Average score 100%.")).toBeTruthy();
    const row = within(results).getByRole("button", { name: /What is the capital of France\?/ });
    expect(row.textContent).toContain("Passed");
    expect(row.textContent).toContain("100%");
    fireEvent.click(row);
    expect(within(results).getByText("Expected answer")).toBeTruthy();
    expect(within(results).getByText("Paris is the capital of France.")).toBeTruthy();
    expect(within(results).getByText("Paris.")).toBeTruthy();
    expect(within(results).getByText("Matches.")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Copy results" })).toBeTruthy();

    // Raw holds the request of each item and what came back for it.
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    await waitFor(() => expect(address()).toContain("view=raw"));
    expect(screen.getByRole("group", { name: "Request" }).textContent).toContain(
      '"query": "What is the capital of France?"'
    );
    expect(screen.getByRole("group", { name: "Response" }).textContent).toContain(
      '"generation": "Paris."'
    );
  });

  it("shows the set's items beside the request, and opens another set or the sample", async () => {
    server();
    createEvalSet("Capitals", SAMPLE_EVAL_SET.items);
    createEvalSet("Rivers", [{ question: "Longest river?", referenceAnswer: "The Nile." }]);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/run?index=full_text_index_v0");
    await screen.findByRole("button", { name: "Run evaluation" });
    const items = screen.getByRole("region", { name: "Items" });
    expect(within(items).getByText("What is the capital of France?")).toBeTruthy();
    expect(within(items).getByRole("link", { name: "Edit items" }).getAttribute("href")).toBe(
      "/tables/docs/evals/Capitals/items"
    );

    fireEvent.click(screen.getByLabelText("Eval set"));
    fireEvent.click(await screen.findByRole("option", { name: "Rivers (1 item)" }));
    await waitFor(() =>
      expect(address()).toBe("/tables/docs/evals/Rivers/run?index=full_text_index_v0")
    );
    expect(await screen.findByText("Longest river?")).toBeTruthy();

    // The sample is created when this browser does not have it, and opened.
    fireEvent.click(screen.getByRole("button", { name: "Load sample" }));
    await waitFor(() =>
      expect(address()).toBe("/tables/docs/evals/Sample%20eval%20set/run?index=full_text_index_v0")
    );
    expect(readEvalSets().map((set) => set.name)).toContain("Sample eval set");
    expect(await screen.findByText("Who designed the Eiffel Tower?")).toBeTruthy();
  });

  it("keeps the result when an option changes, and Reset request takes it away", async () => {
    server();
    createEvalSet("Capitals", [SAMPLE_EVAL_SET.items[0] as never]);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/run");
    fireEvent.click(await screen.findByRole("button", { name: "Run evaluation" }));
    expect(await screen.findByText("Average score 100%.")).toBeTruthy();
    fireEvent.click(
      screen.getByRole("button", { name: "Choose llama3 for The default generator" })
    );
    await waitFor(() => expect(address()).toContain("provider=ollama&model=llama3"));
    expect(screen.getByText("Average score 100%.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Reset request" }));
    await waitFor(() => expect(screen.queryByText("Average score 100%.")).toBeNull());
    expect(screen.getByText(/Run the evaluation to see/)).toBeTruthy();
  });

  it("gives an item whose request was refused an error row, and goes on", async () => {
    let count = 0;
    const { asked } = server(() => {
      count += 1;
      return count === 1
        ? { status: 400, body: { error: "steps.generation requires a generator" } }
        : {
            status: 200,
            body: {
              generation: "x",
              eval_result: {
                scores: { generation: { correctness: { score: 0.2, pass: false, reason: "No." } } },
              },
            },
          };
    });
    createEvalSet("Capitals", SAMPLE_EVAL_SET.items.slice(0, 2));
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/run?view=table");
    fireEvent.click(await screen.findByRole("button", { name: "Run evaluation" }));
    const rows = await screen.findByRole("table", { name: "Evaluated questions" });
    await waitFor(() => expect(within(rows).getAllByRole("row")).toHaveLength(3));
    expect(asked).toHaveLength(2);
    expect(within(rows).getAllByRole("row")[1]?.textContent).toContain("Error");
    expect(within(rows).getAllByRole("row")[1]?.textContent).toContain(
      "did not accept this request"
    );
    expect(within(rows).getAllByRole("row")[2]?.textContent).toContain("Failed");
    // The row opens to what the server said, as data.
    fireEvent.click(screen.getByRole("radio", { name: "Results" }));
    const results = await screen.findByRole("list", { name: "Evaluated questions" });
    fireEvent.click(within(results).getAllByRole("button")[0] as HTMLElement);
    expect(within(results).getByRole("group", { name: "Server message" }).textContent).toContain(
      "steps.generation requires a generator"
    );
  });

  it("stops at a session that ended, with the error in place of the result", async () => {
    const { asked } = server(() => ({ status: 401, body: { error: "unauthorized" } }));
    createEvalSet("Capitals", SAMPLE_EVAL_SET.items);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/run");
    fireEvent.click(await screen.findByRole("button", { name: "Run evaluation" }));
    expect(await screen.findByText("Unable to run this evaluation")).toBeTruthy();
    expect(screen.getByText(/Your session has ended/)).toBeTruthy();
    expect(asked).toHaveLength(1);
  });

  it("keeps the rows that finished when it is canceled", async () => {
    let release: (() => void) | null = null;
    const fake = fakeTablesServer({
      docs: { indexes: { full_text_index_v0: { type: "full_text" } } },
    });
    let count = 0;
    const original = globalThis.fetch;
    vi.stubGlobal("fetch", async (input: Request | string | URL, init?: RequestInit) => {
      const url = typeof input === "object" && "url" in input ? input.url : String(input);
      if (!url.endsWith("/db/v1/agents/retrieval")) return original(input as never, init);
      count += 1;
      if (count === 1) {
        return new Response(
          JSON.stringify({
            generation: "Paris.",
            eval_result: {
              scores: { generation: { correctness: { score: 1, pass: true, reason: "Yes." } } },
            },
          }),
          { headers: { "Content-Type": "application/json" } }
        );
      }
      const signal = init?.signal ?? (input as Request).signal;
      return new Promise<Response>((_resolve, reject) => {
        release = () => reject(new DOMException("Aborted", "AbortError"));
        signal?.addEventListener("abort", () => release?.(), { once: true });
      });
    });
    void fake;
    createEvalSet("Capitals", SAMPLE_EVAL_SET.items);
    renderConsole(ROUTES, "/tables/docs/evals/Capitals/run");
    fireEvent.click(await screen.findByRole("button", { name: "Run evaluation" }));
    expect(await screen.findByText("Asking question 2 of 3.")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Cancel request" }));
    expect(await screen.findByText("Stopped. The items that finished are shown.")).toBeTruthy();
    const rows = screen.getByRole("list", { name: "Evaluated questions" });
    expect(within(rows).getAllByRole("listitem")).toHaveLength(1);
    expect(screen.getByRole("button", { name: "Run evaluation" })).toBeTruthy();
  });

  it("holds the run on a set with no items", async () => {
    server();
    createEvalSet("Empty");
    renderConsole(ROUTES, "/tables/docs/evals/Empty/run");
    const run = (await screen.findByRole("button", {
      name: "Run evaluation",
    })) as HTMLButtonElement;
    expect(run.disabled).toBe(true);
    expect(screen.getByText("Add an item to this eval set.")).toBeTruthy();
  });
});
