import type { GeneratorConfig, RetrievalAgentResult } from "@antfly/sdk";
import { describe, expect, it } from "vitest";
import { ApiRequestError } from "@/lib/api-request";
import {
  type AskEvent,
  type AskTurn,
  applyAskEvent,
  askAddressParams,
  askErrorMessage,
  askFailureData,
  askHistory,
  askOptionsKey,
  askRequest,
  confidenceStatus,
  defaultAskOptions,
  generatorName,
  newAskTurn,
  numberWithin,
  pipelineSteps,
  readAskGenerator,
  readAskIndex,
  readPipelineView,
  turnIsEmpty,
  turnRaw,
} from "./ask";

const GENERATOR = { provider: "ollama", model: "llama3" } as GeneratorConfig;
const INDEXES = [
  { name: "by_meaning", label: "by_meaning (all-minilm)" },
  { name: "titles", label: "titles" },
];

function play(turn: AskTurn, events: Array<[number, AskEvent]>): AskTurn {
  return events.reduce((held, [at, event]) => applyAskEvent(held, event, at), turn);
}

const done = (result: Partial<RetrievalAgentResult> = {}): AskEvent => ({
  type: "done",
  result: { status: "completed", hits: [], ...result } as RetrievalAgentResult,
});

describe("the request for a question", () => {
  it("searches the chosen vector index by meaning, with the generation step alone", () => {
    const request = askRequest("docs", "Which rivers?", defaultAskOptions("by_meaning"), GENERATOR);
    expect(request).toEqual({
      query: "Which rivers?",
      generator: GENERATOR,
      stream: true,
      steps: { generation: {} },
      queries: [
        {
          table: "docs",
          retrievers: { by_meaning: { semantic: { index: "by_meaning", text: "Which rivers?" } } },
          fields: undefined,
          limit: 10,
          query: undefined,
        },
      ],
      max_internal_iterations: undefined,
      tools: undefined,
    });
  });

  it("has the model plan full-text searches when no vector index is chosen", () => {
    const request = askRequest("docs", "Which rivers?", defaultAskOptions(""), GENERATOR);
    expect(request.queries?.[0]).toMatchObject({ table: "docs", limit: 10 });
    expect(request.queries?.[0]).not.toHaveProperty("retrievers");
    expect(request.max_internal_iterations).toBe(8);
    expect(request.tools).toEqual({ enabled_tools: ["full_text_search", "add_filter"] });
  });

  it("carries every option that is turned on, with numbers inside their limits", () => {
    const request = askRequest(
      "docs",
      "Which rivers?",
      {
        ...defaultAskOptions("by_meaning"),
        limit: "500",
        classification: true,
        reasoning: true,
        followUps: true,
        followUpCount: "0",
        confidence: true,
        agentic: true,
        toolRounds: "not a number",
        tools: ["semantic_search", "web_search"],
        systemPrompt: " Be brief. ",
        agentKnowledge: "The table holds articles.",
        generationContext: "Plain words.",
      },
      GENERATOR
    );
    expect(request.steps).toEqual({
      generation: { system_prompt: "Be brief.", generation_context: "Plain words." },
      classification: { with_reasoning: true },
      followup: { count: 1 },
      confidence: {},
    });
    expect(request.agent_knowledge).toBe("The table holds articles.");
    expect(request.queries?.[0]?.limit).toBe(50);
    expect(request.max_internal_iterations).toBe(5);
    expect(request.tools).toEqual({
      enabled_tools: ["semantic_search", "web_search"],
      max_tool_iterations: 5,
    });
  });

  it("sends the earlier turns as the history of the conversation", () => {
    const first = play(newAskTurn("turn-1", "First?", defaultAskOptions(), GENERATOR, 0), [
      [1, { type: "answer", text: "One." }],
      [2, done()],
    ]);
    const stopped = newAskTurn("turn-2", "Second?", defaultAskOptions(), GENERATOR, 3);
    expect(askHistory([first, stopped])).toEqual([
      { role: "user", content: "First?" },
      { role: "assistant", content: "One." },
      { role: "user", content: "Second?" },
    ]);
    expect(
      askRequest("docs", "Third?", defaultAskOptions("by_meaning"), GENERATOR, [first]).messages
    ).toHaveLength(2);
  });

  it("keeps a typed number inside its limits", () => {
    const limits = { min: 1, max: 50, fallback: 10 };
    expect(numberWithin("7", limits)).toBe(7);
    expect(numberWithin("0", limits)).toBe(1);
    expect(numberWithin("900", limits)).toBe(50);
    expect(numberWithin("", limits)).toBe(10);
  });

  it("tells a change of the source from a change of any option", () => {
    const base = defaultAskOptions("by_meaning");
    const limited = { ...base, limit: "20" };
    expect(askOptionsKey(limited, "source")).toBe(askOptionsKey(base, "source"));
    expect(askOptionsKey(limited, "all")).not.toBe(askOptionsKey(base, "all"));
    expect(askOptionsKey({ ...base, index: "titles" }, "source")).not.toBe(
      askOptionsKey(base, "source")
    );
  });
});

describe("a turn as its answer arrives", () => {
  const options = { ...defaultAskOptions("by_meaning"), classification: true, followUps: true };

  it("adds each part, and the last part fills in what did not arrive in pieces", () => {
    const turn = play(newAskTurn("turn-1", "Which rivers?", options, GENERATOR, 100), [
      [
        120,
        { type: "classification", data: { strategy: "simple", semantic_mode: "rewrite" } as never },
      ],
      [150, { type: "hit", hit: { _id: "river-1", _score: 0.9, _source: {} } }],
      [200, { type: "answer", text: "The Cold " }],
      [260, { type: "answer", text: "river." }],
      [300, { type: "follow-up", question: "Which hills?" }],
      [
        400,
        done({
          hits: [{ _id: "river-1", _score: 0.9, _source: {} }],
          generation_confidence: 0.82,
          context_relevance: 0.7,
        }),
      ],
    ]);
    expect(turn.answer).toBe("The Cold river.");
    expect(turn.status).toBe("done");
    expect(turn.hits).toHaveLength(1);
    expect(turn.followUps).toEqual(["Which hills?"]);
    expect(turn.confidence).toEqual({ generation_confidence: 0.82, context_relevance: 0.7 });
    expect(turn.generator).toBe("ollama/llama3");
    expect(turnIsEmpty(turn)).toBe(false);

    const steps = pipelineSteps(turn, { ...options, confidence: true });
    expect(steps.map((step) => [step.id, step.status, step.duration, step.outcome])).toEqual([
      ["classification", "complete", 20, "simple, rewrite"],
      ["search", "complete", 80, "1 document"],
      ["generation", "complete", 200, "ollama/llama3"],
      ["confidence", "complete", 0, "Answer 82%, context 70%"],
      ["followup", "complete", 100, "1 question"],
    ]);
  });

  it("takes the whole answer from an answer that arrives at once", () => {
    const turn = play(newAskTurn("turn-1", "Q?", defaultAskOptions(), GENERATOR, 0), [
      [50, done({ generation: "Whole answer", followup_questions: ["Next?"] })],
    ]);
    expect(turn.answer).toBe("Whole answer");
    expect(turn.followUps).toEqual(["Next?"]);
    expect(pipelineSteps(turn, defaultAskOptions()).map((step) => step.status)).toEqual([
      "complete",
      "complete",
    ]);
  });

  it("counts tool calls, and drops a step from the running ones when it ends", () => {
    const turn = play(newAskTurn("turn-1", "Q?", defaultAskOptions(), GENERATOR, 0), [
      [1, { type: "step-started", step: { id: "s1", kind: "tool_call", name: "search" } as never }],
      [2, { type: "reasoning", text: "Looking." }],
      [
        3,
        { type: "step-completed", step: { id: "s1", kind: "tool_call", name: "search" } as never },
      ],
    ]);
    expect(turn.activeSteps).toEqual([]);
    expect(turn.steps).toHaveLength(1);
    expect(turn.toolCalls).toBe(1);
    expect(turn.reasoning).toBe("Looking.");
  });

  it("keeps what arrived when it is stopped, and marks the steps that did not finish", () => {
    const turn = play(newAskTurn("turn-1", "Q?", options, GENERATOR, 0), [
      [10, { type: "classification", data: { strategy: "simple" } as never }],
      [20, { type: "answer", text: "Partial" }],
      [30, { type: "stopped" }],
    ]);
    expect(turn.status).toBe("stopped");
    expect(turn.answer).toBe("Partial");
    expect(pipelineSteps(turn, options).map((step) => [step.id, step.status])).toEqual([
      ["classification", "complete"],
      ["search", "complete"],
      ["generation", "skipped"],
      ["followup", "skipped"],
    ]);
  });

  it("marks the step that was running when the request failed", () => {
    const turn = play(newAskTurn("turn-1", "Q?", defaultAskOptions(), GENERATOR, 0), [
      [30, { type: "failed" }],
    ]);
    expect(pipelineSteps(turn, defaultAskOptions()).map((step) => step.status)).toEqual([
      "error",
      "skipped",
    ]);
  });

  it("says an ended turn with no words and no question back is empty", () => {
    const empty = play(newAskTurn("turn-1", "Q?", defaultAskOptions(), GENERATOR, 0), [
      [5, done()],
    ]);
    expect(turnIsEmpty(empty)).toBe(true);
    const asking = play(newAskTurn("turn-1", "Q?", defaultAskOptions(), GENERATOR, 0), [
      [5, done({ questions: [{ question: "Which year?" } as never] })],
    ]);
    expect(turnIsEmpty(asking)).toBe(false);
    expect(asking.clarification?.question).toBe("Which year?");
  });
});

describe("the address", () => {
  it("reads the index it names, and falls back to the first vector index", () => {
    expect(readAskIndex(new URLSearchParams("index=titles"), INDEXES)).toBe("titles");
    expect(readAskIndex(new URLSearchParams("index=gone"), INDEXES)).toBe("by_meaning");
    expect(readAskIndex(new URLSearchParams(""), INDEXES)).toBe("by_meaning");
    expect(readAskIndex(new URLSearchParams("retrieval=planned"), INDEXES)).toBe("");
    expect(readAskIndex(new URLSearchParams("index=titles"), [])).toBe("");
  });

  it("keeps the index and a generator chosen on the page, and never a key", () => {
    const params = new URLSearchParams("view=diagram&index=old");
    const generator = {
      provider: "openai",
      model: "gpt-4.1",
      api_key: "secret",
    } as GeneratorConfig;
    expect(askAddressParams(params, { index: "titles", generator }, INDEXES).toString()).toBe(
      "view=diagram&index=titles&provider=openai&model=gpt-4.1"
    );
    // The first vector index and the default generator need no words in the address.
    expect(
      askAddressParams(params, { index: "by_meaning", generator: null }, INDEXES).toString()
    ).toBe("view=diagram");
    expect(askAddressParams(params, { index: "", generator: null }, INDEXES).toString()).toBe(
      "view=diagram&retrieval=planned"
    );
    expect(askAddressParams(params, { index: "", generator: null }, []).toString()).toBe(
      "view=diagram"
    );
  });

  it("reads a generator from its provider and model", () => {
    const base = { provider: "openai", model: "gpt-4.1", temperature: 0.7 } as GeneratorConfig;
    expect(readAskGenerator(new URLSearchParams("provider=ollama&model=llama3"), base)).toEqual({
      provider: "ollama",
      model: "llama3",
      temperature: 0.7,
    });
    expect(readAskGenerator(new URLSearchParams("provider=ollama"), base)).toBeNull();
    expect(generatorName(null)).toBeNull();
  });

  it("reads the view of a trace", () => {
    expect(readPipelineView(new URLSearchParams("view=diagram"))).toBe("diagram");
    expect(readPipelineView(new URLSearchParams("view=steps"))).toBe("steps");
    expect(readPipelineView(new URLSearchParams("view=raw"))).toBe("raw");
    expect(readPipelineView(new URLSearchParams("view=other"))).toBe("answer");
  });
});

describe("what a failed question says", () => {
  it("chooses a sentence by status, which never holds the server's text", () => {
    const refused = new ApiRequestError("HTTP 400", 400, { error: "secret detail" });
    expect(askErrorMessage("ask", refused)).toBe(
      "The server did not accept this question. Check the generator and the options, then retry."
    );
    expect(askErrorMessage("ask", new ApiRequestError("HTTP 401", 401))).toBe(
      "Your session has ended. Sign in again, then retry."
    );
    expect(askErrorMessage("ask", new ApiRequestError("HTTP 503", 503))).toBe(
      "The model is busy. Try again in a moment."
    );
    expect(askErrorMessage("ask", new Error("ConnectionRefused"))).toBe(
      "The generator stopped before the answer was complete. Check that the generator can be reached, then retry."
    );
    expect(askErrorMessage("load", new ApiRequestError("HTTP 500", 500))).toBe(
      "The table's indexes could not be loaded. Retry in a moment."
    );
  });

  it("gives what the server said as data, apart from the sentence", () => {
    const refused = new ApiRequestError("HTTP 400", 400, { error: "secret detail" });
    expect(askFailureData(refused)).toBe('{\n  "error": "secret detail"\n}');
    expect(askFailureData(new ApiRequestError("HTTP 401", 401, { error: "x" }))).toBeNull();
    expect(askFailureData(new ApiRequestError("HTTP 500", 500))).toBeNull();
    expect(askFailureData(new Error("ConnectionRefused"))).toBe("ConnectionRefused");
    expect(askFailureData(new DOMException("Aborted", "AbortError"))).toBeNull();
  });

  it("uses the sentence of a ChatGPT plan for its failures", () => {
    expect(
      askErrorMessage("ask", new Error("ChatGPTDisabled"), () => "ChatGPT is off on this server.")
    ).toBe("ChatGPT is off on this server.");
  });
});

describe("what a turn sent and received", () => {
  it("keeps the request it was sent with, and joins the pieces of text that arrive", () => {
    const options = defaultAskOptions("by_meaning");
    const generator = { provider: "ollama", model: "llama3" } as GeneratorConfig;
    const sent = askRequest("docs", "Which rivers?", options, generator);
    let turn = newAskTurn("t", "Which rivers?", options, generator, 0, sent);
    turn = applyAskEvent(turn, { type: "answer", text: "The Cold " }, 1);
    turn = applyAskEvent(turn, { type: "answer", text: "river." }, 2);
    turn = applyAskEvent(
      turn,
      { type: "done", result: { status: "completed" } as RetrievalAgentResult },
      3
    );
    expect(turn.received).toEqual([
      { event: "generation", data: "The Cold river." },
      { event: "done", data: { status: "completed" } },
    ]);
    const raw = turnRaw(turn);
    expect(JSON.parse(raw.request ?? "")).toMatchObject({ query: "Which rivers?" });
    expect(JSON.parse(raw.response ?? "")).toHaveLength(2);
  });
});

describe("the status of a trace", () => {
  it("rates confidence above 70% as high and at 40% or under as low", () => {
    expect(confidenceStatus(0.82)).toEqual({ kind: "ok", label: "High, 82%" });
    expect(confidenceStatus(0.5)).toEqual({ kind: "warn", label: "Medium, 50%" });
    expect(confidenceStatus(0.4)).toEqual({ kind: "error", label: "Low, 40%" });
  });
});
