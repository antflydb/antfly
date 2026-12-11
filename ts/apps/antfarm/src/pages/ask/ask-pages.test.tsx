import { AntflyClient } from "@antfly/sdk";
import { act, cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { AnswerPipelinePage } from "./AnswerPipelinePage";
import { AskPage } from "./AskPage";

const auth = vi.hoisted(() => ({ allowed: true }));
vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => auth.allowed, credentials: null }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));
const preference = vi.hoisted(() => ({
  generator: { provider: "ollama", model: "llama3" } as Record<string, unknown> | null,
}));
vi.mock("@/hooks/use-generator-preference", () => ({
  useGeneratorPreference: () => ({
    dashboardGenerator: preference.generator,
    setDashboardGenerator: () => {},
  }),
}));
const chatgpt = vi.hoisted(() => ({ supported: false }));
vi.mock("@/components/chatgpt-provider", () => ({
  useChatGPT: () => ({
    supported: chatgpt.supported,
    unavailableMessage: "ChatGPT plans are turned off on this server.",
  }),
  chatGPTErrorMessage: () => "The ChatGPT connection could not be completed. Try again.",
}));
// The choice of a model has its own tests. Here two buttons stand for it.
vi.mock("@/components/playground/GeneratorSelector", () => ({
  GENERATOR_DEFAULT_CONFIG: { provider: "openai", model: "gpt-4.1", temperature: 0.7 },
  formatGeneratorSummary: (config: { provider: string; model: string }) =>
    `${config.provider}/${config.model}`,
  GeneratorSelector: ({ onChange }: { onChange: (value: unknown) => void }) => (
    <div>
      <button type="button" onClick={() => onChange({ provider: "openai", model: "gpt-4.1" })}>
        Choose OpenAI
      </button>
      <button type="button" onClick={() => onChange({ provider: "chatgpt", model: "gpt-5" })}>
        Choose a ChatGPT plan
      </button>
    </div>
  ),
}));
// Markdown has its own package. Here an answer stands as its text.
vi.mock("@/components/ai-elements/message", () => ({
  MessageResponse: ({ children }: { children: ReactNode }) => <div>{children}</div>,
}));

beforeAll(() => {
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  Element.prototype.releasePointerCapture ??= () => {};
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

beforeEach(() => {
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
  auth.allowed = true;
  preference.generator = { provider: "ollama", model: "llama3" };
  chatgpt.supported = false;
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = {
  "/tables/:tableName/ask": <AskPage />,
  "/tables/:tableName/ask/pipeline": <AnswerPipelinePage />,
};

const DOCS = {
  indexes: {
    full_text_index_v1: { type: "full_text" },
    by_meaning: { type: "embeddings", embedder: { provider: "ollama", model: "all-minilm" } },
    titles: { type: "embeddings" },
  },
  documents: [{ _id: "river-1", title: "Cold river" }],
};

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

/**
 * Answers the retrieval agent with an event stream the test writes to, and
 * records each request. Every other request goes to the fake tables server.
 */
function retrievalStream() {
  const answered = globalThis.fetch;
  const encoder = new TextEncoder();
  const asked: Array<Record<string, unknown>> = [];
  const streams: Array<{
    send: (event: string, data: unknown) => Promise<void>;
    close: () => Promise<void>;
    signal: AbortSignal | undefined;
  }> = [];
  let refuse: { status: number; body: unknown } | null = null;

  vi.stubGlobal("fetch", async (input: Request | string | URL, init?: RequestInit) => {
    const url = typeof input === "object" && "url" in input ? input.url : String(input);
    if (!new URL(url, "http://antfly.test").pathname.endsWith("/agents/retrieval")) {
      return answered(input, init);
    }
    asked.push(JSON.parse(String(init?.body)));
    if (refuse) {
      return new Response(JSON.stringify(refuse.body), {
        status: refuse.status,
        headers: { "Content-Type": "application/json" },
      });
    }
    let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
    const body = new ReadableStream<Uint8Array>({
      start(started) {
        controller = started;
      },
    });
    const signal = init?.signal ?? undefined;
    signal?.addEventListener("abort", () => {
      try {
        controller?.error(new DOMException("Aborted", "AbortError"));
      } catch {
        // The stream had already ended.
      }
    });
    streams.push({
      signal,
      send: async (event, data) => {
        await act(async () => {
          controller?.enqueue(encoder.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`));
          await new Promise((resolve) => setTimeout(resolve, 0));
        });
      },
      close: async () => {
        await act(async () => {
          try {
            controller?.close();
          } catch {
            // The page stopped reading after the last part.
          }
          await new Promise((resolve) => setTimeout(resolve, 0));
        });
      },
    });
    return new Response(body, { headers: { "Content-Type": "text/event-stream" } });
  });

  return {
    asked,
    streams,
    /** The stream of the question asked last, once its request has been sent. */
    latest: async () => {
      const count = asked.length;
      await waitFor(() => expect(streams.length).toBe(count));
      // biome-ignore lint/style/noNonNullAssertion: the wait above found it
      return streams.at(-1)!;
    },
    refuseWith: (status: number, body: unknown) => {
      refuse = { status, body };
    },
    accept: () => {
      refuse = null;
    },
  };
}

async function ready(run: string) {
  return (await screen.findByRole("button", { name: run })) as HTMLButtonElement;
}

/** The turns of the conversation, as the template draws them. */
function turns(): HTMLElement[] {
  return Array.from(document.querySelectorAll<HTMLElement>('[data-slot="workbench-turn"]'));
}

/** The turn that asked a question. */
function turnOf(question: string): HTMLElement {
  const found = turns().find((turn) =>
    turn.querySelector('[data-slot="workbench-turn-asked"]')?.textContent?.includes(question)
  );
  if (!found) throw new Error(`No turn asked "${question}".`);
  return found;
}

function typeQuestion(text: string) {
  fireEvent.change(screen.getByLabelText("Question"), { target: { value: text } });
}

describe("Ask", () => {
  it("says what asking shows, and holds the run button until a question is typed", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/ask");
    const run = await ready("Ask question");
    expect(run.disabled).toBe(true);
    expect(screen.getByText("Enter a question.")).toBeTruthy();
    expect(
      screen.getByText("Ask a question to see the answer and the documents it came from.")
    ).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Clear conversation" })).toBeNull();
    typeQuestion("Which rivers?");
    expect(run.disabled).toBe(false);
  });

  it("streams an answer into a turn, with its sources and follow-up questions", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));

    const stream = await agent.latest();
    expect(await screen.findByRole("button", { name: "Cancel request" })).toBeTruthy();
    expect(agent.asked[0]).toMatchObject({
      query: "Which rivers?",
      generator: { provider: "ollama", model: "llama3" },
      stream: true,
      queries: [
        { table: "docs", retrievers: { by_meaning: { semantic: { index: "by_meaning" } } } },
      ],
    });
    expect(agent.asked[0]).not.toHaveProperty("messages");

    await stream.send("hit", {
      _id: "river-1",
      _score: 0.91,
      _source: { title: "Cold river", url: "https://rivers.example/cold" },
    });
    await stream.send("generation", "The Cold ");
    // The words that have arrived are shown while the rest is on its way.
    const turn = turnOf("Which rivers?");
    expect(within(turn).getByText("The Cold")).toBeTruthy();
    await stream.send("generation", "river.");
    await stream.send("done", {
      status: "completed",
      hits: [
        {
          _id: "river-1",
          _score: 0.91,
          _source: { title: "Cold river", url: "https://rivers.example/cold" },
        },
      ],
      followup_questions: ["Which hills?"],
      generation_confidence: 0.82,
      context_relevance: 0.7,
    });
    await stream.close();

    await ready("Ask question");
    expect(within(turn).getByText("The Cold river.")).toBeTruthy();
    expect(within(turn).getByText("1 source")).toBeTruthy();
    expect(within(turn).getByText("river-1")).toBeTruthy();
    // A source with an address of its own opens it, under its title.
    const link = within(turn).getByRole("link", { name: "Cold river" });
    expect(link.getAttribute("href")).toBe("https://rivers.example/cold");
    expect(link.getAttribute("target")).toBe("_blank");
    expect(within(turn).getByText(/^Answered by ollama\/llama3 in /)).toBeTruthy();
    expect(
      within(turn).getByRole("progressbar", { name: "Confidence in the answer" })
    ).toBeTruthy();
    expect(within(turn).getByText("82%")).toBeTruthy();
    expect(within(turn).getByText("70%")).toBeTruthy();
    expect(screen.getAllByText("1 question asked.").length).toBeGreaterThan(0);
    // The result bar says how many were asked, and which model answered last.
    const facts = screen.getByRole("region", { name: "Conversation" });
    expect(within(facts).getByText("Questions")).toBeTruthy();
    expect(within(facts).getAllByText("ollama/llama3").length).toBeGreaterThan(0);
    // The field is ready for the next question.
    expect((screen.getByLabelText("Question") as HTMLTextAreaElement).value).toBe("");

    // A follow-up question asks itself, with the conversation so far as its history.
    fireEvent.click(screen.getByRole("button", { name: "Which hills?" }));
    const next = await agent.latest();
    expect(agent.asked[1]).toMatchObject({
      query: "Which hills?",
      messages: [
        { role: "user", content: "Which rivers?" },
        { role: "assistant", content: "The Cold river." },
      ],
    });
    // The earlier turn stays while the next one runs.
    expect(screen.getByText("The Cold river.")).toBeTruthy();
    await next.send("done", { status: "completed", hits: [], generation: "The Green hill." });
    await next.close();
    await ready("Ask question");
    expect(turns()).toHaveLength(2);
    expect(screen.getAllByText("2 questions asked.").length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Copy conversation" })).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Clear conversation" }));
    expect(turns()).toHaveLength(0);
    expect(
      screen.getByText("Ask a question to see the answer and the documents it came from.")
    ).toBeTruthy();
  });

  it("sends on Enter, keeps the settings a person tunes out of Options, and links to the pipeline", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask?index=titles&provider=openai&model=gpt-4.1");
    await ready("Ask question");
    const options = document.querySelector('[data-slot="workbench-options"]') as HTMLElement;
    for (const label of ["Index", "Result limit", "Classify the question"]) {
      expect(options.contains(screen.getByLabelText(label))).toBe(false);
    }
    expect(options.contains(screen.getByRole("button", { name: "Choose OpenAI" }))).toBe(false);
    expect(options.contains(screen.getByLabelText("System prompt"))).toBe(true);
    expect(screen.getByRole("link", { name: "Open answer pipeline" }).getAttribute("href")).toBe(
      "/tables/docs/ask/pipeline?index=titles&provider=openai&model=gpt-4.1"
    );

    typeQuestion("Which rivers?");
    // Enter in the system prompt starts a new line, and Enter in the question sends it.
    fireEvent.keyDown(screen.getByLabelText("System prompt"), { key: "Enter" });
    expect(agent.asked).toHaveLength(0);
    fireEvent.keyDown(screen.getByLabelText("Question"), { key: "Enter" });
    await agent.latest();
    expect(agent.asked[0]).toMatchObject({ query: "Which rivers?" });
  });

  it("shows the request before it is sent, and the request and response after, as Raw", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    const request = screen.getByRole("group", { name: "Request" });
    expect(request.textContent).toContain('"query": "Which rivers?"');
    expect(screen.queryByRole("group", { name: "Response" })).toBeNull();

    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    const stream = await agent.latest();
    await stream.send("generation", "The Cold ");
    await stream.send("generation", "river.");
    await stream.send("done", { status: "completed", hits: [] });
    await stream.close();
    await ready("Ask question");
    const response = screen.getByRole("group", { name: "Response" });
    // The pieces of the answer are joined, as they were read.
    expect(response.textContent).toContain('"data": "The Cold river."');
    expect(response.textContent).toContain('"event": "done"');
    expect(screen.getByRole("group", { name: "Request" }).textContent).toContain(
      '"query": "Which rivers?"'
    );
  });

  it("keeps what arrived and the question when the request is canceled", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("What happened?");
    fireEvent.keyDown(screen.getByLabelText("Question"), { key: "Enter", metaKey: true });
    const stream = await agent.latest();
    await stream.send("generation", "partial chat answer");
    expect(screen.getByText("partial chat answer")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Cancel request" }));
    await ready("Ask question");
    expect(stream.signal?.aborted).toBe(true);
    expect(screen.getByText("partial chat answer")).toBeTruthy();
    expect(screen.getByText("Stopped. What arrived before is shown.")).toBeTruthy();
    expect((screen.getByLabelText("Question") as HTMLTextAreaElement).value).toBe("What happened?");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("shows a refusal in place of the turn, keeps the question, and asks again on retry", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    agent.refuseWith(400, { error: "secret detail" });
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));

    expect(await screen.findByText("Unable to answer this question")).toBeTruthy();
    expect(
      screen.getByText(
        "The server did not accept this question. Check the generator and the options, then retry."
      )
    ).toBeTruthy();
    // What the server said is shown as data under the page's sentence.
    expect(screen.getByRole("group", { name: "Server message" }).textContent).toContain(
      "secret detail"
    );
    expect(turns()).toHaveLength(0);
    expect((screen.getByLabelText("Question") as HTMLTextAreaElement).value).toBe("Which rivers?");

    agent.accept();
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    const stream = await agent.latest();
    await stream.send("done", { status: "completed", hits: [], generation: "The Cold river." });
    await stream.close();
    expect(await screen.findByText("The Cold river.")).toBeTruthy();
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("says so when the generator fails in the middle of an answer", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    const stream = await agent.latest();
    await stream.send("error", { error: "ConnectionRefused" });
    expect(await screen.findByText("Unable to answer this question")).toBeTruthy();
    expect(screen.getByRole("alert").textContent).toContain(
      "The generator stopped before the answer was complete."
    );
    expect(screen.getByRole("group", { name: "Server message" }).textContent).toContain(
      "ConnectionRefused"
    );
  });

  it("says the model returned no answer", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    const stream = await agent.latest();
    await stream.send("done", { status: "completed", hits: [] });
    await stream.close();
    expect(await screen.findByText("The model returned no answer to this question.")).toBeTruthy();
  });

  it("asks an answer the model offers to a question it asked back", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("Which river?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    const stream = await agent.latest();
    await stream.send("done", {
      status: "awaiting_clarification",
      hits: [],
      questions: [{ question: "Which country?", options: ["Norway", "Chile"] }],
    });
    await stream.close();
    expect(await screen.findByText("Which country?")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Chile" }));
    await agent.latest();
    expect(agent.asked[1]).toMatchObject({ query: "Chile" });
  });

  it("keeps the index and a generator chosen here in the address, and keeps the conversation", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask?index=titles");
    await ready("Ask question");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    const stream = await agent.latest();
    expect(agent.asked[0]).toMatchObject({
      queries: [{ retrievers: { titles: { semantic: { index: "titles" } } } }],
    });
    await stream.send("done", { status: "completed", hits: [], generation: "The Cold river." });
    await stream.close();
    await screen.findByText("The Cold river.");

    fireEvent.click(screen.getByRole("button", { name: "Choose OpenAI" }));
    expect(address()).toBe("/tables/docs/ask?index=titles&provider=openai&model=gpt-4.1");
    // The conversation stays, and the next question is asked with the generator chosen.
    expect(turns()).toHaveLength(1);
    expect(screen.getByText("The Cold river.")).toBeTruthy();

    typeQuestion("Again?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    await agent.latest();
    expect(agent.asked[1]).toMatchObject({ generator: { provider: "openai", model: "gpt-4.1" } });
    expect(agent.asked[1]).toHaveProperty("messages");
  });

  it("has the model plan full-text searches for a table with no vector index", async () => {
    fakeTablesServer({ docs: { indexes: { full_text_index_v1: { type: "full_text" } } } });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    expect(
      screen.getByText("This table has no vector index, so the model plans full-text searches.")
    ).toBeTruthy();
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    await agent.latest();
    expect(agent.asked[0]).toMatchObject({
      max_internal_iterations: 8,
      tools: { enabled_tools: ["full_text_search", "add_filter"] },
    });
  });

  it("sends the options that are turned on", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    fireEvent.click(screen.getByLabelText("Classify the question"));
    fireEvent.click(screen.getByLabelText("Include the reasoning of the classification"));
    fireEvent.click(screen.getByLabelText("Suggest follow-up questions"));
    fireEvent.change(screen.getByLabelText("Follow-up questions"), { target: { value: "2" } });
    fireEvent.click(screen.getByLabelText("Rate confidence in the answer"));
    fireEvent.click(screen.getByLabelText("Let the model choose its tools"));
    fireEvent.click(screen.getByLabelText("Web search"));
    fireEvent.change(screen.getByLabelText("Result limit"), { target: { value: "4" } });
    fireEvent.change(screen.getByLabelText("System prompt"), { target: { value: "Be brief." } });
    fireEvent.change(screen.getByLabelText("Agent knowledge"), { target: { value: "Articles." } });
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Ask question" }));
    await agent.latest();
    expect(agent.asked[0]).toMatchObject({
      agent_knowledge: "Articles.",
      steps: {
        generation: { system_prompt: "Be brief." },
        classification: { with_reasoning: true },
        followup: { count: 2 },
        confidence: {},
      },
      queries: [{ limit: 4 }],
      max_internal_iterations: 5,
      tools: {
        enabled_tools: ["semantic_search", "full_text_search", "add_filter", "web_search"],
        max_tool_iterations: 5,
      },
    });

    // Resetting stops the question and puts the request back as it began.
    fireEvent.click(screen.getByRole("button", { name: "Reset request" }));
    await ready("Ask question");
    expect((screen.getByLabelText("Question") as HTMLTextAreaElement).value).toBe("");
    expect((screen.getByLabelText("Result limit") as HTMLInputElement).value).toBe("10");
    expect(screen.getByLabelText("Classify the question").getAttribute("aria-checked")).toBe(
      "false"
    );
  });

  it("holds the run button until a generator is chosen", async () => {
    preference.generator = null;
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/ask");
    const run = await ready("Ask question");
    typeQuestion("Which rivers?");
    expect(run.disabled).toBe(true);
    expect(screen.getByText("Choose a generator.")).toBeTruthy();
    // The request stays usable under the sentence, so a generator can be chosen here.
    expect(
      screen.getByText(
        "No generator is chosen. Choose one under Generator, or set a default generator in Preferences."
      )
    ).toBeTruthy();
    expect(screen.getByRole("link", { name: "Open Preferences" }).getAttribute("href")).toBe(
      "/preferences"
    );
    fireEvent.click(screen.getByRole("button", { name: "Choose OpenAI" }));
    expect(run.disabled).toBe(false);
    expect(screen.queryByRole("link", { name: "Open Preferences" })).toBeNull();
  });

  it("says why a ChatGPT plan cannot be used", async () => {
    fakeTablesServer({ docs: DOCS });
    renderConsole(ROUTES, "/tables/docs/ask");
    await ready("Ask question");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Choose a ChatGPT plan" }));
    expect((await ready("Ask question")).disabled).toBe(true);
    expect(screen.getByText("ChatGPT plans are turned off on this server.")).toBeTruthy();
  });

  it("offers a retry when the table's indexes cannot be loaded", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ method, path }) =>
      method === "GET" && path.endsWith("/tables/docs/indexes") ? { status: 500 } : undefined
    );
    renderConsole(ROUTES, "/tables/docs/ask");
    expect(await screen.findByText("Unable to load this table's indexes")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Ask question" })).toBeNull();
  });

  it("shows one notice to a person who may not read the table", async () => {
    const server = fakeTablesServer({ docs: DOCS });
    server.override(({ method, path }) =>
      method === "GET" && path.endsWith("/tables/docs") ? { status: 403 } : undefined
    );
    renderConsole(ROUTES, "/tables/docs/ask");
    expect(
      await screen.findByText(
        "Your account may not read this table. Ask an administrator for the Read permission on it."
      )
    ).toBeTruthy();
    expect(screen.queryByLabelText("Question")).toBeNull();
  });

  it("says a table is not there", async () => {
    fakeTablesServer({});
    renderConsole(ROUTES, "/tables/gone/ask");
    expect(await screen.findByRole("heading", { name: "Table not found" })).toBeTruthy();
  });
});

describe("Answer pipeline", () => {
  async function runPipeline(agent: ReturnType<typeof retrievalStream>) {
    await ready("Run pipeline");
    fireEvent.click(screen.getByLabelText("Classify the question"));
    fireEvent.click(screen.getByLabelText("Suggest follow-up questions"));
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Run pipeline" }));
    return agent.latest();
  }

  it("reads the trace from top to bottom in the Answer view, with its facts in the result bar", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask/pipeline?index=titles");
    await ready("Run pipeline");
    expect(screen.getByRole("link", { name: "Open Ask" }).getAttribute("href")).toBe(
      "/tables/docs/ask?index=titles"
    );
    const options = document.querySelector('[data-slot="workbench-options"]') as HTMLElement;
    expect(options.contains(screen.getByLabelText("Classify the question"))).toBe(false);
    expect(options.contains(screen.getByLabelText("System prompt"))).toBe(true);
    fireEvent.click(screen.getByLabelText("Rate confidence in the answer"));
    const stream = await runPipeline(agent);
    await stream.send("classification", {
      strategy: "simple",
      semantic_mode: "rewrite",
      semantic_query: "cold rivers",
    });
    await stream.send("step_completed", {
      id: "s1",
      kind: "tool_call",
      name: "semantic_search",
      action: "cold rivers",
      status: "success",
    });
    const hit = {
      _id: "river-1",
      _score: 0.91,
      _source: { title: "Cold river", url: "https://rivers.example/cold" },
    };
    await stream.send("hit", hit);
    await stream.send("done", {
      status: "completed",
      hits: [hit],
      generation: "The Cold river.",
      followup_questions: ["Which hills?"],
      generation_confidence: 0.82,
      context_relevance: 0.48,
    });
    await stream.close();
    await ready("Run pipeline");

    const answer = document.querySelector('[data-slot="pipeline-answer"]') as HTMLElement;
    const headings = within(answer)
      .getAllByRole("heading")
      .map((heading) => heading.textContent);
    expect(headings).toEqual([
      "Classification",
      "Answer",
      "Confidence",
      "Agent steps",
      "Put a question in the request",
      "Retrieved documents",
    ]);
    expect(within(answer).getByText("cold rivers", { selector: "dd" })).toBeTruthy();
    expect(within(answer).getByText("The Cold river.")).toBeTruthy();
    expect(
      within(answer).getByRole("progressbar", { name: "Relevance of the context" })
    ).toBeTruthy();
    expect(within(answer).getByText(/1 tool call/)).toBeTruthy();
    expect(within(answer).getByRole("link", { name: "Cold river" }).getAttribute("href")).toBe(
      "https://rivers.example/cold"
    );
    expect(within(answer).getByText("river-1")).toBeTruthy();
    expect(within(answer).getByText("Score 0.9100")).toBeTruthy();

    const trace = screen.getByRole("region", { name: "Trace" });
    expect(within(trace).getByText("Documents")).toBeTruthy();
    expect(within(trace).getByText("Done")).toBeTruthy();
    expect(within(trace).getByText("High, 82%")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Copy answer" })).toBeTruthy();

    fireEvent.click(screen.getByRole("radio", { name: "Raw" }));
    expect(address()).toBe("/tables/docs/ask/pipeline?index=titles&view=raw");
    expect(screen.getByRole("group", { name: "Request" }).textContent).toContain(
      '"query": "Which rivers?"'
    );
    expect(screen.getByRole("group", { name: "Response" }).textContent).toContain(
      '"event": "classification"'
    );
  });

  it("says what running shows, then lists each step as it comes", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask/pipeline?view=steps");
    await ready("Run pipeline");
    expect(
      screen.getByText("Run the pipeline to see the steps that answer the question.")
    ).toBeTruthy();
    const stream = await runPipeline(agent);

    const table = await screen.findByRole("table", { name: "Pipeline steps" });
    const rowOf = (step: string) =>
      within(table).getByRole("cell", { name: step }).closest("tr") as HTMLElement;
    expect(within(rowOf("Classification")).getByText("Running")).toBeTruthy();
    expect(within(rowOf("Generation")).getByText("Waiting")).toBeTruthy();

    await stream.send("classification", { strategy: "simple", semantic_mode: "rewrite" });
    expect(within(rowOf("Classification")).getByText("Done")).toBeTruthy();
    expect(within(rowOf("Search")).getByText("Running")).toBeTruthy();
    await stream.send("hit", { _id: "river-1", _score: 0.91, _source: { title: "Cold river" } });
    await stream.send("generation", "partial RAG answer");
    expect(screen.getByText("partial RAG answer")).toBeTruthy();
    expect(within(rowOf("Generation")).getByText("Running")).toBeTruthy();
    await stream.send("done", {
      status: "completed",
      hits: [{ _id: "river-1", _score: 0.91, _source: { title: "Cold river" } }],
      generation: "The Cold river.",
      followup_questions: ["Which hills?"],
    });
    await stream.close();

    await ready("Run pipeline");
    expect(within(rowOf("Generation")).getByText("Done")).toBeTruthy();
    expect(within(rowOf("Search")).getByText("1 document")).toBeTruthy();
    expect(within(rowOf("Follow-up questions")).getByText("1 question")).toBeTruthy();
    expect(screen.getByText("The Cold river.")).toBeTruthy();
    expect(
      screen.getAllByText(/^Answered in .* with ollama\/llama3 from 1 document\.$/).length
    ).toBeGreaterThan(0);
    // The question stays: a pipeline is run again on the same question.
    expect((screen.getByLabelText("Question") as HTMLTextAreaElement).value).toBe("Which rivers?");

    // A follow-up question is put in the request, and is not asked by itself.
    fireEvent.click(screen.getByRole("button", { name: "Which hills?" }));
    expect((screen.getByLabelText("Question") as HTMLTextAreaElement).value).toBe("Which hills?");
    expect(agent.asked).toHaveLength(1);
  });

  it("draws the same trace as a diagram, and keeps the view in the address", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask/pipeline");
    const stream = await runPipeline(agent);
    await stream.send("classification", { strategy: "simple", semantic_mode: "rewrite" });
    await stream.send("done", { status: "completed", hits: [], generation: "The Cold river." });
    await stream.close();
    await ready("Run pipeline");

    fireEvent.click(screen.getByRole("radio", { name: "Diagram" }));
    const diagram = await screen.findByRole("group", { name: "Pipeline diagram" });
    expect(address()).toBe("/tables/docs/ask/pipeline?view=diagram");
    expect(screen.queryByRole("table", { name: "Pipeline steps" })).toBeNull();

    fireEvent.click(within(diagram).getByRole("button", { name: /Classification/ }));
    expect(screen.getByRole("heading", { name: "Classification" })).toBeTruthy();
    expect(screen.getByText("simple")).toBeTruthy();
    fireEvent.click(within(diagram).getByRole("button", { name: /Generation/ }));
    expect(screen.getByText("The Cold river.")).toBeTruthy();
  });

  it("keeps what arrived when the request is canceled", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    renderConsole(ROUTES, "/tables/docs/ask/pipeline");
    const stream = await runPipeline(agent);
    await stream.send("generation", "partial RAG answer");
    fireEvent.click(screen.getByRole("button", { name: "Cancel request" }));
    await ready("Run pipeline");
    expect(stream.signal?.aborted).toBe(true);
    expect(screen.getByText("partial RAG answer")).toBeTruthy();
    expect(screen.getByText("Stopped. What arrived before is shown.")).toBeTruthy();
    expect(screen.getAllByText(/^Stopped after /).length).toBeGreaterThan(0);
  });

  for (const setting of ["Result limit", "System prompt"] as const) {
    it(`keeps the trace when the ${setting.toLowerCase()} changes, and runs the next with it`, async () => {
      fakeTablesServer({ docs: DOCS });
      const agent = retrievalStream();
      renderConsole(ROUTES, "/tables/docs/ask/pipeline?view=raw");
      const stream = await runPipeline(agent);
      await stream.send("done", { status: "completed", hits: [], generation: "The first run." });
      await stream.close();
      await ready("Run pipeline");

      fireEvent.change(screen.getByLabelText(setting), {
        target: { value: setting === "Result limit" ? "20" : "Be concise." },
      });
      // Raw shows the request the form now holds, which has not been sent.
      expect(screen.queryByRole("group", { name: "Response" })).toBeNull();
      fireEvent.click(screen.getByRole("radio", { name: "Answer" }));
      expect(screen.getByText("The first run.")).toBeTruthy();

      fireEvent.click(screen.getByRole("button", { name: "Run pipeline" }));
      await agent.latest();
      expect(agent.asked).toHaveLength(2);
      expect(agent.asked[1]).toMatchObject(
        setting === "Result limit"
          ? { queries: [{ limit: 20 }] }
          : { steps: { generation: { system_prompt: "Be concise." } } }
      );
    });
  }

  it("shows a refusal with a retry in place of the trace", async () => {
    fakeTablesServer({ docs: DOCS });
    const agent = retrievalStream();
    agent.refuseWith(503, { error: "busy" });
    renderConsole(ROUTES, "/tables/docs/ask/pipeline");
    await ready("Run pipeline");
    typeQuestion("Which rivers?");
    fireEvent.click(screen.getByRole("button", { name: "Run pipeline" }));
    expect(await screen.findByText("Unable to run this pipeline")).toBeTruthy();
    expect(screen.getByText("The model is busy. Try again in a moment.")).toBeTruthy();
    expect(screen.getByRole("group", { name: "Server message" }).textContent).toContain("busy");
    expect(screen.getByRole("button", { name: "Retry" })).toBeTruthy();
  });
});
