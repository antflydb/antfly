/**
 * How a question to a table reads on its pages: the options of the request,
 * the request it sends, the turn an answer arrives into, the steps that
 * answered it, its address and what to say when it fails. Ask and Answer
 * pipeline both ask with what is here.
 *
 * The request is streamed through `@antfly/sdk`'s shared client, which
 * carries the signed-in person's session.
 */

import {
  type AgentQuestion,
  type AgentStep,
  answerRetrieval,
  type ChatMessage,
  type ChatToolName,
  type ClassificationTransformationResult,
  type GenerationConfidence,
  type GeneratorConfig,
  type IndexStatus,
  type QueryHit,
  type RetrievalAgentRequest,
  type RetrievalAgentResult,
  type SSEStepStarted,
} from "@antfly/sdk";
import { sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import { type SearchIndex, vectorIndexes } from "@/lib/search";
import type { TablesApi } from "@/lib/tables";

// The options of a question.

/** The tools a model may pick from in agentic mode. */
export const ASK_TOOLS: ReadonlyArray<{ name: ChatToolName; label: string; description: string }> =
  [
    {
      name: "semantic_search",
      label: "Semantic search",
      description: "Finds documents by meaning, with a vector index.",
    },
    {
      name: "full_text_search",
      label: "Full-text search",
      description: "Finds documents by the words they hold.",
    },
    { name: "add_filter", label: "Add filter", description: "Narrows a search by a field." },
    {
      name: "ask_clarification",
      label: "Ask for clarification",
      description: "Asks you a question before it answers.",
    },
    { name: "web_search", label: "Web search", description: "Searches the web." },
  ];

export const DEFAULT_ASK_TOOLS: ChatToolName[] = [
  "semantic_search",
  "full_text_search",
  "add_filter",
];

/** The limits of the number fields, stated at each field. */
export const ASK_LIMITS = {
  results: { min: 1, max: 50, fallback: 10 },
  followUps: { min: 1, max: 10, fallback: 3 },
  toolRounds: { min: 1, max: 20, fallback: 5 },
} as const;

export interface AskOptions {
  /** The vector index the question is searched in, or "" when the model plans full-text searches. */
  index: string;
  /** The generator chosen on the page, or null for the one in Preferences. */
  generator: GeneratorConfig | null;
  /** The number fields hold what was typed. A request takes each inside its limits. */
  limit: string;
  classification: boolean;
  /** Asks the classification step to say why. */
  reasoning: boolean;
  followUps: boolean;
  followUpCount: string;
  confidence: boolean;
  agentic: boolean;
  toolRounds: string;
  tools: ChatToolName[];
  systemPrompt: string;
  agentKnowledge: string;
  generationContext: string;
}

export function defaultAskOptions(
  index = "",
  generator: GeneratorConfig | null = null
): AskOptions {
  return {
    index,
    generator,
    limit: String(ASK_LIMITS.results.fallback),
    classification: false,
    reasoning: false,
    followUps: false,
    followUpCount: String(ASK_LIMITS.followUps.fallback),
    confidence: false,
    agentic: false,
    toolRounds: String(ASK_LIMITS.toolRounds.fallback),
    tools: [...DEFAULT_ASK_TOOLS],
    systemPrompt: "",
    agentKnowledge: "",
    generationContext: "",
  };
}

/** A number typed into a field, kept inside the field's limits. */
export function numberWithin(
  text: string,
  limits: { min: number; max: number; fallback: number }
): number {
  const parsed = Number.parseInt(text, 10);
  if (Number.isNaN(parsed)) return limits.fallback;
  return Math.min(limits.max, Math.max(limits.min, parsed));
}

/**
 * The parts of the options that change what a request asks. A conversation
 * belongs to one index and one generator, and a pipeline result to all of it.
 */
export function askOptionsKey(options: AskOptions, parts: "source" | "all"): string {
  if (parts === "source") return JSON.stringify([options.index, options.generator]);
  return JSON.stringify(options);
}

// The indexes a question can be searched in.

/** The vector indexes of a table, which a question can be searched in by meaning. */
export function askIndexes(indexes: IndexStatus[]): SearchIndex[] {
  return vectorIndexes(indexes);
}

/** What the index field calls having the model plan full-text searches. */
export const PLANNED_RETRIEVAL_LABEL = "No vector index: the model plans full-text searches";

// The generator.

/** Said above the request while no generator is chosen and none is set in Preferences. */
export const NO_GENERATOR =
  "No generator is chosen. Choose one under Generator, or set a default generator in Preferences.";

/** What the run button needs while no generator is chosen. */
export const CHOOSE_GENERATOR = "Choose a generator.";

/** "ollama/llama3", or null when no model is named. */
export function generatorName(generator: GeneratorConfig | null): string | null {
  if (!generator) return null;
  const model = "model" in generator ? generator.model : undefined;
  return model ? `${generator.provider}/${model}` : generator.provider;
}

// The request.

/** One turn of a conversation: a question and what has arrived of its answer. */
export interface AskTurn {
  id: string;
  question: string;
  answer: string;
  hits: QueryHit[];
  followUps: string[];
  classification: ClassificationTransformationResult | null;
  confidence: GenerationConfidence | null;
  /** A question the model asks back before it can answer. */
  clarification: AgentQuestion | null;
  /** The model's reasoning, as text. */
  reasoning: string;
  /** The tool calls and other steps that have finished. */
  steps: AgentStep[];
  /** The steps that are running. */
  activeSteps: SSEStepStarted[];
  toolCalls: number;
  /** "running" until the answer is whole, was stopped, or failed. */
  status: "running" | "done" | "stopped" | "failed";
  /** The generator that answered, as it is named: "ollama/llama3". */
  generator: string | null;
  /** When each step of the pipeline began and ended, in milliseconds. */
  marks: Partial<Record<PipelineStepId, { start?: number; end?: number }>>;
  startedAt: number;
  endedAt: number | null;
  /** The request as it was sent, or null before it is. */
  request: RetrievalAgentRequest | null;
  /** The events of the response as they arrived, with the pieces of text joined. */
  received: AskReceived[];
}

/** One event of a streamed answer, named as the server names it. */
export interface AskReceived {
  event: string;
  data: unknown;
}

export function newAskTurn(
  id: string,
  question: string,
  options: AskOptions,
  generator: GeneratorConfig | null,
  now: number,
  request: RetrievalAgentRequest | null = null
): AskTurn {
  return {
    id,
    question,
    answer: "",
    hits: [],
    followUps: [],
    classification: null,
    confidence: null,
    clarification: null,
    reasoning: "",
    steps: [],
    activeSteps: [],
    toolCalls: 0,
    status: "running",
    generator: generatorName(generator),
    marks: { [options.classification ? "classification" : "search"]: { start: now } },
    startedAt: now,
    endedAt: null,
    request,
    received: [],
  };
}

/** The earlier turns as the messages the model reads before the new question. */
export function askHistory(turns: AskTurn[]): ChatMessage[] {
  const messages: ChatMessage[] = [];
  for (const turn of turns) {
    messages.push({ role: "user", content: turn.question });
    if (turn.answer) messages.push({ role: "assistant", content: turn.answer });
  }
  return messages;
}

/** The request for one question, as the API takes it. */
export function askRequest(
  table: string,
  question: string,
  options: AskOptions,
  generator: GeneratorConfig,
  history: AskTurn[] = []
): RetrievalAgentRequest {
  const generation = {
    ...(options.systemPrompt.trim() ? { system_prompt: options.systemPrompt.trim() } : {}),
    ...(options.generationContext.trim()
      ? { generation_context: options.generationContext.trim() }
      : {}),
  };
  const messages = askHistory(history);
  const toolRounds = numberWithin(options.toolRounds, ASK_LIMITS.toolRounds);
  return {
    query: question,
    generator,
    ...(options.agentKnowledge.trim() ? { agent_knowledge: options.agentKnowledge.trim() } : {}),
    stream: true,
    ...(messages.length > 0 ? { messages } : {}),
    steps: {
      generation,
      ...(options.classification
        ? { classification: options.reasoning ? { with_reasoning: true } : {} }
        : {}),
      ...(options.followUps
        ? { followup: { count: numberWithin(options.followUpCount, ASK_LIMITS.followUps) } }
        : {}),
      ...(options.confidence ? { confidence: {} } : {}),
    },
    ...answerRetrieval(table, question, {
      semanticIndexes: options.index ? [options.index] : undefined,
      limit: numberWithin(options.limit, ASK_LIMITS.results),
      ...(options.agentic
        ? {
            maxInternalIterations: toolRounds,
            tools: { enabled_tools: options.tools, max_tool_iterations: toolRounds },
          }
        : {}),
    }),
  };
}

// What arrives.

export type AskEvent =
  | { type: "classification"; data: ClassificationTransformationResult }
  | { type: "hit"; hit: QueryHit }
  | { type: "reasoning"; text: string }
  | { type: "step-started"; step: SSEStepStarted }
  | { type: "step-completed"; step: AgentStep }
  | { type: "answer"; text: string }
  | { type: "confidence"; data: GenerationConfidence }
  | { type: "follow-up"; question: string }
  | { type: "done"; result: RetrievalAgentResult }
  | { type: "stopped" }
  | { type: "failed" };

function mark(
  marks: AskTurn["marks"],
  step: PipelineStepId,
  edge: "start" | "end",
  now: number,
  replace = false
): AskTurn["marks"] {
  const held = marks[step] ?? {};
  if (held[edge] !== undefined && !replace) return marks;
  return { ...marks, [step]: { ...held, [edge]: now } };
}

const RECEIVED_NAMES: Partial<Record<AskEvent["type"], string>> = {
  classification: "classification",
  hit: "hit",
  reasoning: "reasoning",
  "step-started": "step_started",
  "step-completed": "step_completed",
  answer: "generation",
  confidence: "confidence",
  "follow-up": "followup",
  done: "done",
};

function receivedData(event: AskEvent): unknown {
  switch (event.type) {
    case "classification":
    case "confidence":
      return event.data;
    case "hit":
      return event.hit;
    case "reasoning":
    case "answer":
      return event.text;
    case "step-started":
    case "step-completed":
      return event.step;
    case "follow-up":
      return event.question;
    case "done":
      return event.result;
    default:
      return null;
  }
}

/** The events received so far with one more, joining a piece of text to the one before. */
function receive(received: AskReceived[], event: AskEvent): AskReceived[] {
  const name = RECEIVED_NAMES[event.type];
  if (!name) return received;
  const data = receivedData(event);
  const previous = received.at(-1);
  if (
    previous &&
    previous.event === name &&
    typeof previous.data === "string" &&
    typeof data === "string"
  ) {
    return [...received.slice(0, -1), { event: name, data: previous.data + data }];
  }
  return [...received, { event: name, data }];
}

/** The turn after one more part of its answer has arrived. */
export function applyAskEvent(turn: AskTurn, event: AskEvent, now: number): AskTurn {
  return applyAskPart({ ...turn, received: receive(turn.received, event) }, event, now);
}

function applyAskPart(turn: AskTurn, event: AskEvent, now: number): AskTurn {
  switch (event.type) {
    case "classification":
      return {
        ...turn,
        classification: event.data,
        marks: mark(mark(turn.marks, "classification", "end", now), "search", "start", now),
      };
    case "hit":
      return {
        ...turn,
        hits: [...turn.hits, event.hit],
        marks: mark(turn.marks, "search", "start", now),
      };
    case "reasoning":
      return { ...turn, reasoning: turn.reasoning + event.text };
    case "step-started":
      return { ...turn, activeSteps: [...turn.activeSteps, event.step] };
    case "step-completed":
      return {
        ...turn,
        steps: [...turn.steps, event.step],
        activeSteps: turn.activeSteps.filter((step) => step.id !== event.step.id),
        toolCalls: turn.toolCalls + (event.step.kind === "tool_call" ? 1 : 0),
      };
    case "answer": {
      // The first words of the answer end the search.
      let marks = mark(turn.marks, "search", "start", now);
      marks = mark(marks, "search", "end", now);
      marks = mark(marks, "generation", "start", now);
      return { ...turn, answer: turn.answer + event.text, marks };
    }
    case "confidence": {
      const marks = mark(mark(turn.marks, "confidence", "start", now), "confidence", "end", now);
      return { ...turn, confidence: event.data, marks };
    }
    case "follow-up":
      return {
        ...turn,
        followUps: [...turn.followUps, event.question],
        marks: mark(turn.marks, "followup", "start", now),
      };
    case "done": {
      const { result } = event;
      const confidence =
        result.generation_confidence !== undefined && result.context_relevance !== undefined
          ? {
              generation_confidence: result.generation_confidence,
              context_relevance: result.context_relevance,
            }
          : turn.confidence;
      const followUps = result.followup_questions ?? turn.followUps;
      // The last part closes every step that produced something.
      let marks = mark(turn.marks, "search", "start", now);
      marks = mark(marks, "search", "end", now);
      marks = mark(marks, "generation", "start", now);
      marks = mark(marks, "generation", "end", now);
      if (result.classification ?? turn.classification) {
        marks = mark(mark(marks, "classification", "start", now), "classification", "end", now);
      }
      if (confidence)
        marks = mark(mark(marks, "confidence", "start", now), "confidence", "end", now);
      if (followUps.length > 0) {
        marks = mark(mark(marks, "followup", "start", now), "followup", "end", now);
      }
      return {
        ...turn,
        // A last part may leave out what already arrived in pieces.
        answer: result.generation ?? turn.answer,
        hits: result.hits ?? turn.hits,
        followUps,
        classification: result.classification ?? turn.classification,
        clarification:
          result.questions === undefined ? turn.clarification : (result.questions[0] ?? null),
        steps: result.steps ?? turn.steps,
        toolCalls: result.tool_calls_made ?? turn.toolCalls,
        activeSteps: [],
        confidence,
        status: "done",
        marks,
        endedAt: now,
      };
    }
    case "stopped":
      return { ...turn, status: "stopped", activeSteps: [], endedAt: now };
    case "failed":
      return { ...turn, status: "failed", activeSteps: [], endedAt: now };
  }
}

/** True while a turn has nothing of its answer to show. */
export function turnHasNothing(turn: AskTurn): boolean {
  return (
    !turn.answer &&
    turn.hits.length === 0 &&
    turn.steps.length === 0 &&
    turn.activeSteps.length === 0 &&
    !turn.reasoning &&
    !turn.classification &&
    !turn.clarification
  );
}

/** How long a turn took, once it has ended. */
export function turnDuration(turn: AskTurn): string | null {
  return turn.endedAt === null ? null : formatDuration(turn.endedAt - turn.startedAt);
}

/** The request and the response of a turn, as the Raw view shows them. */
export function turnRaw(turn: AskTurn): { request: string | null; response: string | null } {
  return {
    request: turn.request ? JSON.stringify(turn.request, null, 2) : null,
    response: turn.received.length > 0 ? JSON.stringify(turn.received, null, 2) : null,
  };
}

/** A conversation as text: each question, then its answer. */
export function conversationText(turns: AskTurn[]): string {
  return turns
    .map((turn) => `Question: ${turn.question}\n\nAnswer:\n${turn.answer.trim()}`)
    .join("\n\n");
}

/** A source of an answer: its title, and the address of the document it came from, if it is a web address. */
export function answerSource(hit: QueryHit): { title: string | null; href: string | null } {
  const source = (hit._source ?? {}) as Record<string, unknown>;
  const title =
    typeof source.title === "string" && source.title.trim()
      ? source.title
      : typeof source.name === "string" && source.name.trim()
        ? source.name
        : null;
  const address =
    typeof source.url === "string"
      ? source.url
      : typeof source.link === "string"
        ? source.link
        : "";
  return { title, href: /^https?:\/\//i.test(address) ? address : null };
}

/** True when a turn that ended holds no answer and asks nothing back. */
export function turnIsEmpty(turn: AskTurn): boolean {
  return turn.status === "done" && !turn.answer.trim() && !turn.clarification;
}

/**
 * Asks one question and reports each part of the answer as it arrives. The
 * promise settles when the answer is whole, and rejects when the request is
 * refused, fails on the way, or is aborted.
 */
export function streamAnswer(
  api: TablesApi,
  request: RetrievalAgentRequest,
  onEvent: (event: AskEvent) => void,
  signal: AbortSignal
): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const aborted = () => reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
    if (signal.aborted) {
      aborted();
      return;
    }
    signal.addEventListener("abort", aborted, { once: true });
    const live = (event: AskEvent) => {
      if (!signal.aborted) onEvent(event);
    };
    api.client
      .streamRetrievalAgent(
        request,
        {
          onClassification: (data) => live({ type: "classification", data }),
          onHit: (hit) => live({ type: "hit", hit }),
          onReasoning: (text) => live({ type: "reasoning", text }),
          onStepStarted: (step) => live({ type: "step-started", step }),
          onStepCompleted: (step) => live({ type: "step-completed", step }),
          onGeneration: (text) => live({ type: "answer", text }),
          onConfidence: (data) => live({ type: "confidence", data }),
          onFollowup: (question) => live({ type: "follow-up", question }),
          onDone: (result) => {
            live({ type: "done", result });
            resolve();
          },
          onErrorDetail: (error) => reject(error),
        },
        { signal }
      )
      .catch(reject);
  });
}

// The steps that answer a question.

export type PipelineStepId = "classification" | "search" | "generation" | "confidence" | "followup";
export type PipelineStepStatus = "pending" | "running" | "complete" | "error" | "skipped";

export interface PipelineStep {
  id: PipelineStepId;
  label: string;
  status: PipelineStepStatus;
  /** How long the step took, in milliseconds, once it has ended. */
  duration: number | null;
  /** One line about what the step produced. */
  outcome: string;
}

const STEP_LABELS: Record<PipelineStepId, string> = {
  classification: "Classification",
  search: "Search",
  generation: "Generation",
  confidence: "Confidence",
  followup: "Follow-up questions",
};

export const STEP_STATUS_WORDS: Record<PipelineStepStatus, string> = {
  pending: "Waiting",
  running: "Running",
  complete: "Done",
  error: "Failed",
  skipped: "Not run",
};

export function formatPercent(value: number): string {
  return `${Math.round(value * 100)}%`;
}

export function formatDuration(milliseconds: number): string {
  return milliseconds < 1000
    ? `${Math.round(milliseconds)} ms`
    : `${(milliseconds / 1000).toFixed(1)} s`;
}

function countOf(count: number, one: string, many: string): string {
  return `${count} ${count === 1 ? one : many}`;
}

function stepOutcome(id: PipelineStepId, turn: AskTurn): string {
  switch (id) {
    case "classification":
      return turn.classification
        ? [turn.classification.strategy, turn.classification.semantic_mode]
            .filter(Boolean)
            .join(", ")
        : "";
    case "search":
      return turn.hits.length > 0 ? countOf(turn.hits.length, "document", "documents") : "";
    case "generation":
      return turn.answer ? (turn.generator ?? "") : "";
    case "confidence":
      return turn.confidence
        ? `Answer ${formatPercent(turn.confidence.generation_confidence)}, context ${formatPercent(turn.confidence.context_relevance)}`
        : "";
    case "followup":
      return turn.followUps.length > 0
        ? countOf(turn.followUps.length, "question", "questions")
        : "";
  }
}

/** The steps the options turn on, in the order they run, with how far each has come. */
export function pipelineSteps(turn: AskTurn, options: AskOptions): PipelineStep[] {
  const ids: PipelineStepId[] = [
    ...(options.classification ? (["classification"] as const) : []),
    "search",
    "generation",
    ...(options.confidence ? (["confidence"] as const) : []),
    ...(options.followUps ? (["followup"] as const) : []),
  ];
  const ended = turn.status !== "running";
  return ids.map((id) => {
    const held = turn.marks[id] ?? {};
    let status: PipelineStepStatus;
    if (held.end !== undefined) status = "complete";
    else if (held.start !== undefined) {
      status = turn.status === "failed" ? "error" : ended ? "skipped" : "running";
    } else status = ended ? "skipped" : "pending";
    return {
      id,
      label: STEP_LABELS[id],
      status,
      duration: held.start !== undefined && held.end !== undefined ? held.end - held.start : null,
      outcome: stepOutcome(id, turn),
    };
  });
}

// Addresses.

export function askPath(table: string): string {
  return tablePagePath(table, "ask");
}

export function answerPipelinePath(table: string): string {
  return tablePagePath(table, "answerPipeline");
}

export const PIPELINE_VIEWS = [
  { value: "answer", label: "Answer" },
  { value: "steps", label: "Steps" },
  { value: "diagram", label: "Diagram" },
];

/** The views of a trace, with the Raw view the template adds. */
export type PipelineView = "answer" | "steps" | "diagram" | "raw";

/** The view the address names. The first view, Answer, is named by none. */
export function readPipelineView(params: URLSearchParams): PipelineView {
  const named = params.get("view");
  return named === "steps" || named === "diagram" || named === "raw" ? named : "answer";
}

/** How sure the model is of its answer, as a status: high above 70%, low at 40% and under. */
export function confidenceStatus(value: number): {
  kind: "ok" | "warn" | "error";
  label: string;
} {
  const percent = formatPercent(value);
  if (value > 0.7) return { kind: "ok", label: `High, ${percent}` };
  if (value > 0.4) return { kind: "warn", label: `Medium, ${percent}` };
  return { kind: "error", label: `Low, ${percent}` };
}

/** How far a trace has come, as a status. */
export function traceStatus(turn: AskTurn): {
  kind: "info" | "ok" | "neutral" | "error";
  label: string;
} {
  switch (turn.status) {
    case "running":
      return { kind: "info", label: "Running" };
    case "done":
      return { kind: "ok", label: "Done" };
    case "stopped":
      return { kind: "neutral", label: "Stopped" };
    case "failed":
      return { kind: "error", label: "Failed" };
  }
}

/**
 * The index the address names: `index` for a vector index of the table, and
 * `retrieval=planned` for none. An address that names neither, or an index
 * the table does not have, gets the table's first vector index.
 */
export function readAskIndex(params: URLSearchParams, indexes: SearchIndex[]): string {
  if (params.get("retrieval") === "planned") return "";
  const named = params.get("index");
  if (named && indexes.some((index) => index.name === named)) return named;
  return indexes[0]?.name ?? "";
}

/** The generator the address names with `provider` and `model`, or null. */
export function readAskGenerator(
  params: URLSearchParams,
  base: GeneratorConfig
): GeneratorConfig | null {
  const provider = params.get("provider");
  const model = params.get("model");
  if (!provider || !model) return null;
  return { ...base, provider, model } as GeneratorConfig;
}

/**
 * The parts of the request the address keeps: the index, and the generator
 * when one is chosen on the page. A key or an address a generator carries is
 * never written to the address.
 */
export function askAddressParams(
  current: URLSearchParams,
  options: Pick<AskOptions, "index" | "generator">,
  indexes: SearchIndex[]
): URLSearchParams {
  const next = new URLSearchParams(current);
  for (const name of ["index", "retrieval", "provider", "model"]) next.delete(name);
  if (options.index === "") {
    if (indexes.length > 0) next.set("retrieval", "planned");
  } else if (options.index !== indexes[0]?.name) next.set("index", options.index);
  const model =
    options.generator && "model" in options.generator ? options.generator.model : undefined;
  if (options.generator && model) {
    next.set("provider", options.generator.provider);
    next.set("model", model);
  }
  return next;
}

// Sentences.

export const ASK_DESCRIPTION =
  "Ask questions about the documents in this table, and read answers with the sources they came from.";

export const ASK_BEFORE = "Ask a question to see the answer and the documents it came from.";

export const ASK_EMPTY = "The model returned no answer to this question.";

export const PIPELINE_DESCRIPTION =
  "Ask one question and inspect each step that answered it: classification, search, generation and what follows.";

export const PIPELINE_BEFORE = "Run the pipeline to see the steps that answer the question.";

export const PIPELINE_EMPTY = "The pipeline returned no answer to this question.";

export const ASK_STOPPED = "Stopped. What arrived before is shown.";

export type AskAction = "ask" | "load";

const FALLBACK: Record<AskAction, string> = {
  ask: "The question could not be answered. Retry in a moment.",
  load: "The table's indexes could not be loaded. Retry in a moment.",
};

/**
 * What to say when a request of Ask or Answer pipeline fails. `personalPlan`
 * gives the sentence for a failure of a ChatGPT plan connection. The sentence
 * never holds text from the server.
 */
export function askErrorMessage(
  action: AskAction,
  error: unknown,
  personalPlan?: (error: unknown) => string
): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  if (action === "ask") {
    if (personalPlan && error instanceof Error && error.message.includes("ChatGPT")) {
      return personalPlan(error);
    }
    const status = statusOfError(error);
    if (status === 400 || status === 422) {
      return "The server did not accept this question. Check the generator and the options, then retry.";
    }
    if (status === 404) return "This table or the index the question names no longer exists.";
    if (status === 408 || status === 504) {
      return "The answer took too long. Lower the result limit or ask a narrower question, then retry.";
    }
    if (status === 503) return "The model is busy. Try again in a moment.";
    if (status === null) {
      return "The generator stopped before the answer was complete. Check that the generator can be reached, then retry.";
    }
  }
  return FALLBACK[action];
}

/**
 * What the server said about a question it refused or could not finish, as
 * text to show as data, or null when it said nothing of its own.
 */
export function askFailureData(error: unknown): string | null {
  if (sharedRequestError(error)) return null;
  const status = statusOfError(error);
  if (status !== null) {
    if (status === 401 || status === 403) return null;
    const body = (error as { body?: unknown }).body;
    if (body === undefined || body === null || body === "") return null;
    return typeof body === "string" ? body : JSON.stringify(body, null, 2);
  }
  if (error instanceof Error && error.name !== "AbortError" && error.message.trim()) {
    return error.message;
  }
  return null;
}

/**
 * The address of Ask or Answer pipeline that asks with the same index and
 * generator as the page it is opened from.
 */
export function askPageHref(path: string, params: URLSearchParams): string {
  const kept = new URLSearchParams();
  for (const name of ["index", "retrieval", "provider", "model"]) {
    const value = params.get(name);
    if (value) kept.set(name, value);
  }
  const query = kept.toString();
  return query ? `${path}?${query}` : path;
}
