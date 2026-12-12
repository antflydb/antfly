import { beforeEach, describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  addEvalItem,
  createEvalSet,
  DEFAULT_JUDGE,
  deleteEvalSet,
  EVAL_SETS_STORAGE_KEY,
  type EvalItem,
  EvalSetError,
  evalSetErrorMessage,
  evalSetFileJson,
  evalSetFileName,
  evalSetNameError,
  evalSetPath,
  evaluatePath,
  evaluationCannotGoOn,
  evaluationErrorMessage,
  evaluationJson,
  evaluationRequest,
  evaluationRow,
  evaluationSummary,
  failedEvaluationRow,
  formatScore,
  parseEvalFile,
  readEvalSets,
  readEvaluationView,
  removeEvalItem,
  SAMPLE_EVAL_SET,
} from "./eval-sets";

beforeEach(() => {
  localStorage.clear();
});

const ITEM: EvalItem = { id: "i1", question: "Q?", referenceAnswer: "A.", addedAt: "" };

describe("the eval sets this browser keeps", () => {
  it("creates a set with a trimmed name and lists sets by name", () => {
    createEvalSet("  Zebra ");
    createEvalSet("Alpha");
    expect(readEvalSets().map((set) => set.name)).toEqual(["Alpha", "Zebra"]);
    expect(readEvalSets()[0]?.items).toEqual([]);
    expect(readEvalSets()[0]?.createdAt).toMatch(/^\d{4}-/);
  });

  it("refuses a name that is in use", () => {
    createEvalSet("Alpha");
    expect(() => createEvalSet("Alpha")).toThrow(EvalSetError);
    expect(readEvalSets()).toHaveLength(1);
  });

  it("adds an item with trimmed text, and removes it by its ID", () => {
    createEvalSet("Alpha");
    const item = addEvalItem("Alpha", "  What?  ", "  That. ");
    expect(item).toMatchObject({ question: "What?", referenceAnswer: "That." });
    addEvalItem("Alpha", "Second?", "Yes.");
    removeEvalItem("Alpha", item.id);
    expect(readEvalSets()[0]?.items.map((held) => held.question)).toEqual(["Second?"]);
  });

  it("refuses to add to, or delete, a set it does not have", () => {
    expect(() => addEvalItem("Missing", "Q", "A")).toThrow(EvalSetError);
    expect(() => deleteEvalSet("Missing")).toThrow(EvalSetError);
  });

  it("deletes a set and leaves the others", () => {
    createEvalSet("Alpha");
    createEvalSet("Beta");
    deleteEvalSet("Alpha");
    expect(readEvalSets().map((set) => set.name)).toEqual(["Beta"]);
  });

  it("keeps the sets in storage, in the shape earlier versions wrote", () => {
    createEvalSet("Alpha", [{ question: "Q?", referenceAnswer: "A." }]);
    const stored = JSON.parse(localStorage.getItem(EVAL_SETS_STORAGE_KEY) ?? "{}");
    expect(stored.Alpha).toMatchObject({
      name: "Alpha",
      items: [{ question: "Q?", referenceAnswer: "A." }],
    });
    localStorage.setItem(
      EVAL_SETS_STORAGE_KEY,
      JSON.stringify({
        Old: { name: "Old", createdAt: "2026-01-09T16:00:00Z", items: [ITEM] },
      })
    );
    expect(readEvalSets()).toEqual([
      { name: "Old", createdAt: "2026-01-09T16:00:00Z", items: [ITEM] },
    ]);
  });

  it("reads storage that holds something else as no sets", () => {
    localStorage.setItem(EVAL_SETS_STORAGE_KEY, "not json");
    expect(readEvalSets()).toEqual([]);
    localStorage.setItem(EVAL_SETS_STORAGE_KEY, "[1, 2]");
    expect(readEvalSets()).toEqual([]);
  });
});

describe("the name of a new eval set", () => {
  it("must be given, free, and not the name of an address", () => {
    expect(evalSetNameError("  ", [])).toBe("Enter a name.");
    expect(evalSetNameError("Alpha", ["Alpha"])).toContain("already has");
    expect(evalSetNameError("new", [])).toContain("cannot be named");
    expect(evalSetNameError("Import", [])).toContain("cannot be named");
    expect(evalSetNameError("Alpha", ["Beta"])).toBeNull();
  });

  it("is encoded in its addresses", () => {
    expect(evalSetPath("docs", "My set/1")).toBe("/tables/docs/evals/My%20set%2F1");
    expect(evaluatePath("docs", "a")).toBe("/tables/docs/evals/a/run");
  });
});

describe("the file of an eval set", () => {
  it("is read back as the same set", () => {
    const set = createEvalSet("Alpha", SAMPLE_EVAL_SET.items);
    const file = parseEvalFile(evalSetFileJson(set), "other-name.json");
    expect(file).toMatchObject({ format: "antfarm", name: "Alpha", skipped: 0 });
    expect("items" in file && file.items).toEqual(SAMPLE_EVAL_SET.items);
    expect(evalSetFileName({ ...set, name: "My set/1" })).toBe("My-set-1.json");
  });

  it("reads a promptfoo test file, named for the file, and leaves out what is not an item", () => {
    const file = parseEvalFile(
      JSON.stringify([
        { vars: { question: " Q1? ", reference_answer: "A1" } },
        { vars: { question: "No answer" } },
        { description: "no vars" },
        { vars: { question: "Q2?", reference_answer: "A2" }, metadata: { topic: "x" } },
      ]),
      "tests.JSON"
    );
    expect(file).toEqual({
      format: "promptfoo",
      name: "tests",
      items: [
        { question: "Q1?", referenceAnswer: "A1" },
        { question: "Q2?", referenceAnswer: "A2" },
      ],
      skipped: 2,
    });
  });

  it("says what is wrong with a file it cannot read", () => {
    expect(parseEvalFile("{", "a.json")).toEqual({ problem: "This file is not JSON." });
    expect(parseEvalFile('{"name":"x"}', "a.json")).toHaveProperty("problem");
    expect(parseEvalFile("[]", "a.json")).toEqual({
      problem: "This file holds no question with an expected answer.",
    });
    expect(parseEvalFile('{"name":"x","items":[{"question":"only"}]}', "a.json")).toHaveProperty(
      "problem"
    );
  });
});

describe("an evaluation", () => {
  it("asks the question, generates an answer and has the judge score it", () => {
    const request = evaluationRequest("docs", ITEM, {
      index: "by_meaning",
      generator: { provider: "openai", model: "gpt-4o-mini" },
      judge: DEFAULT_JUDGE,
    });
    expect(request).toMatchObject({
      query: "Q?",
      stream: false,
      generator: { provider: "openai", model: "gpt-4o-mini" },
      steps: {
        generation: {},
        eval: {
          evaluators: ["correctness"],
          judge: DEFAULT_JUDGE,
          ground_truth: { expectations: "A." },
        },
      },
    });
    expect(JSON.stringify(request.queries)).toContain("by_meaning");
  });

  it("leaves the generator out for the server's default, and plans searches with no index", () => {
    const request = evaluationRequest("docs", ITEM, {
      index: "",
      generator: null,
      judge: DEFAULT_JUDGE,
    });
    expect(request).not.toHaveProperty("generator");
    expect(JSON.stringify(request.queries)).not.toContain("semantic");
  });

  it("reads a judged answer as passed or failed", () => {
    const judged = (pass: boolean) =>
      evaluationRow(
        ITEM,
        {
          generation: "An answer",
          eval_result: {
            scores: { generation: { correctness: { score: 0.75, pass, reason: "Close." } } },
          },
        } as never,
        1200
      );
    expect(judged(true)).toMatchObject({
      outcome: "passed",
      score: 0.75,
      answer: "An answer",
      reasoning: "Close.",
      error: null,
    });
    expect(judged(false).outcome).toBe("failed");
  });

  it("reads a judge that could not score, and an answer with no score, as an error", () => {
    const unjudged = evaluationRow(
      ITEM,
      {
        generation: "An answer",
        eval_result: {
          scores: {
            generation: {
              correctness: { score: 0, pass: false, reason: "Evaluation error: no key" },
            },
          },
        },
      } as never,
      10
    );
    expect(unjudged.outcome).toBe("error");
    expect(unjudged.error).toBe("The judge could not score this answer.");
    expect(evaluationRow(ITEM, { generation: "An answer" } as never, 10).outcome).toBe("error");
  });

  it("gives a failed request a sentence, with the server's text apart as data", () => {
    const row = failedEvaluationRow(
      ITEM,
      new ApiRequestError("HTTP 400", 400, { error: "steps.generation requires a generator" }),
      5
    );
    expect(row.outcome).toBe("error");
    expect(row.error).toContain("did not accept this request");
    expect(row.error).not.toContain("steps.generation");
    expect(row.serverMessage).toContain("steps.generation requires a generator");
  });

  it("stops at a failure every item would meet", () => {
    expect(evaluationCannotGoOn(new ApiRequestError("x", 401))).toBe(true);
    expect(evaluationCannotGoOn(new ApiRequestError("x", 403))).toBe(true);
    expect(evaluationCannotGoOn(new ApiRequestError("x", null))).toBe(true);
    expect(evaluationCannotGoOn(new ApiRequestError("x", 429))).toBe(false);
    expect(evaluationCannotGoOn(new ApiRequestError("x", 400))).toBe(false);
  });

  it("adds up its rows", () => {
    const row = (outcome: "passed" | "failed" | "error", score: number) => ({
      ...failedEvaluationRow(ITEM, null, 100),
      outcome,
      score,
    });
    const rows = [row("passed", 1), row("failed", 0.5), row("error", 0)];
    expect(evaluationSummary(rows)).toEqual({
      total: 3,
      passed: 1,
      failed: 1,
      errors: 1,
      averageScore: 0.5,
      durationMs: 300,
    });
    expect(evaluationSummary([]).averageScore).toBe(0);
    expect(formatScore(0.755)).toBe("76%");
    const json = JSON.parse(evaluationJson({ set: "Alpha", table: "docs" }, rows));
    expect(json.summary.total).toBe(3);
    expect(json.results[0]).toMatchObject({ question: "Q?", expected_answer: "A." });
  });

  it("reads its view from the address", () => {
    expect(readEvaluationView(new URLSearchParams(""))).toBe("results");
    expect(readEvaluationView(new URLSearchParams("view=table"))).toBe("table");
    expect(readEvaluationView(new URLSearchParams("view=raw"))).toBe("raw");
    expect(readEvaluationView(new URLSearchParams("view=nope"))).toBe("results");
  });
});

describe("what the pages say when something fails", () => {
  it("names a set that exists, one that is gone, and storage that refused", () => {
    expect(evalSetErrorMessage(new EvalSetError("exists"))).toContain("already has");
    expect(evalSetErrorMessage(new EvalSetError("missing"))).toContain("no longer");
    expect(evalSetErrorMessage(new EvalSetError("storage"))).toContain("could not be saved");
  });

  it("chooses the sentence of a failed question by its status", () => {
    expect(evaluationErrorMessage(new ApiRequestError("x", 401))).toContain("Sign in again");
    expect(evaluationErrorMessage(new ApiRequestError("x", 404))).toContain("no longer exists");
    expect(evaluationErrorMessage(new ApiRequestError("x", 500))).toContain(
      "could not be answered"
    );
  });
});
