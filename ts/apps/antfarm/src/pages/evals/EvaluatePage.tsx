import {
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  toast,
} from "@antfly/design-system";
import {
  CodeValue,
  FormField,
  RecordsTable,
  StatusLabel,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GeneratorConfig } from "@antfly/sdk";
import { ChevronRight } from "lucide-react";
import { type ReactNode, useId, useMemo, useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { getChatRequestGenerator } from "@/components/playground/chat-generator";
import {
  formatGeneratorSummary,
  GENERATOR_DEFAULT_CONFIG,
  GeneratorSelector,
} from "@/components/playground/GeneratorSelector";
import { useCreateEvalSet, useEvalSets, useEvaluation } from "@/hooks/use-eval-sets";
import { useGeneratorPreference } from "@/hooks/use-generator-preference";
import { useIndexes } from "@/hooks/use-indexes";
import {
  askAddressParams,
  askErrorMessage,
  askFailureData,
  askIndexes,
  generatorName,
  PLANNED_RETRIEVAL_LABEL,
  readAskGenerator,
  readAskIndex,
} from "@/lib/ask";
import {
  DEFAULT_JUDGE,
  EVALUATE_BEFORE,
  EVALUATE_DESCRIPTION,
  EVALUATION_KEPT,
  EVALUATION_STOPPED,
  EVALUATION_VIEWS,
  type EvalItem,
  type EvalSet,
  type EvaluationRow,
  evalItemsPath,
  evalSetErrorMessage,
  evaluatePath,
  evaluationErrorMessage,
  evaluationJson,
  evaluationRequests,
  evaluationResponses,
  evaluationStatus,
  evaluationSummary,
  formatEvaluationTime,
  formatScore,
  readEvaluationView,
  SAMPLE_EVAL_SET,
} from "@/lib/eval-sets";
import type { SearchIndex } from "@/lib/search";
import { evalSetPageCrumbs, useEvalSetPage } from "./use-eval-page";

const RUN = "Run evaluation";

/** The value of the choice that names no vector index. */
const PLANNED = "__planned__";

function Group({ title, help, children }: { title: string; help: string; children: ReactNode }) {
  return (
    <fieldset className="flex min-w-0 flex-col">
      <legend className="text-sm font-medium text-foreground">{title}</legend>
      <div className="flex flex-col gap-3 pt-2">
        <p className="text-xs text-muted-foreground">{help}</p>
        {children}
      </div>
    </fieldset>
  );
}

/** The judge the address names with `judge-provider` and `judge-model`, or null. */
function readJudge(params: URLSearchParams): GeneratorConfig | null {
  const provider = params.get("judge-provider");
  const model = params.get("judge-model");
  if (!provider || !model) return null;
  return { ...DEFAULT_JUDGE, provider, model } as GeneratorConfig;
}

function Wrapped({ text }: { text: string }) {
  return <span className="line-clamp-2 max-w-md min-w-40 whitespace-normal">{text}</span>;
}

/** The value of one label of an item that was evaluated. */
function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-0.5">
      <dt className="text-xs text-muted-foreground">{label}</dt>
      <dd className="min-w-0 whitespace-pre-wrap break-words">{children}</dd>
    </div>
  );
}

/**
 * One item that was evaluated: its status, question, score and time on a
 * line that opens to the question, the expected answer, the answer and what
 * the judge said, or the error and what the server said.
 */
function ResultRow({ row }: { row: EvaluationRow }) {
  return (
    <Collapsible className="flex min-w-0 flex-col" data-slot="evaluation-result">
      <CollapsibleTrigger asChild>
        <Button
          type="button"
          variant="ghost"
          className="group h-auto min-h-10 w-full min-w-0 justify-start gap-3 whitespace-normal px-2 py-2 text-left font-normal"
        >
          <ChevronRight
            aria-hidden="true"
            className="shrink-0 transition-transform group-data-[state=open]:rotate-90"
          />
          <span className="flex min-w-0 flex-1 flex-wrap items-center gap-x-3 gap-y-1">
            <StatusLabel {...evaluationStatus(row.outcome)} />
            <span className="min-w-0 flex-1 break-words text-sm text-foreground">
              {row.question}
            </span>
            {row.outcome === "error" ? null : (
              <span className="text-sm tabular-nums text-muted-foreground">
                {formatScore(row.score)}
              </span>
            )}
            <span className="text-xs tabular-nums text-muted-foreground">
              {formatEvaluationTime(row.durationMs)}
            </span>
          </span>
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="min-w-0 pt-1 pb-3 pl-9">
        <dl className="flex flex-col gap-2 text-sm">
          <Field label="Question">{row.question}</Field>
          <Field label="Expected answer">{row.expectedAnswer}</Field>
          {row.answer ? <Field label="Answer">{row.answer}</Field> : null}
          {row.error ? <Field label="Error">{row.error}</Field> : null}
          {row.reasoning ? <Field label="Judge's reasoning">{row.reasoning}</Field> : null}
        </dl>
        {row.serverMessage ? (
          <div className="pt-2">
            <CodeValue value={row.serverMessage} label="Server message" />
          </div>
        ) : null}
      </CollapsibleContent>
    </Collapsible>
  );
}

/** The items of the set, as the request shows them beside its fields. */
const ITEMS_SHOWN = 10;

function SetItems({ items }: { items: EvalItem[] }) {
  if (items.length === 0) {
    return <p className="text-sm text-muted-foreground">This eval set has no items yet.</p>;
  }
  const shown = items.slice(0, ITEMS_SHOWN);
  const more = items.length - shown.length;
  return (
    <div className="flex flex-col gap-2">
      <ol className="flex flex-col divide-y divide-border">
        {shown.map((item) => (
          <li key={item.id} className="flex min-w-0 flex-col gap-0.5 py-2 text-sm">
            <span className="break-words text-foreground">{item.question}</span>
            <span className="line-clamp-2 break-words text-xs text-muted-foreground">
              {item.referenceAnswer}
            </span>
          </li>
        ))}
      </ol>
      {more > 0 ? (
        <p className="text-xs text-muted-foreground">
          {more === 1 ? "1 more item." : `${more} more items.`}
        </p>
      ) : null}
    </div>
  );
}

function generatorLabel(generator: GeneratorConfig | null): string {
  if (!generator) return "Server default";
  return generatorName(generator) ?? generator.provider;
}

function Evaluate({
  table,
  set,
  indexes,
}: {
  table: string;
  set: EvalSet;
  indexes: SearchIndex[];
}) {
  const [params] = useSearchParams();
  const { pathname, search } = useLocation();
  const navigate = useNavigate();
  const setId = useId();
  const indexId = useId();
  const indexHelpId = useId();
  const view = readEvaluationView(params);
  const { sets } = useEvalSets();
  const createEvalSet = useCreateEvalSet();

  // The index and the models chosen on the page are kept in the address.
  const [index, setIndex] = useState(() => readAskIndex(params, indexes));
  const [answerModel, setAnswerModel] = useState<GeneratorConfig | null>(() =>
    readAskGenerator(params, GENERATOR_DEFAULT_CONFIG)
  );
  const [judgeModel, setJudgeModel] = useState<GeneratorConfig | null>(() => readJudge(params));
  const evaluation = useEvaluation(table);

  const write = (next: {
    index: string;
    answerModel: GeneratorConfig | null;
    judgeModel: GeneratorConfig | null;
  }) => {
    const address = askAddressParams(
      params,
      { index: next.index, generator: next.answerModel },
      indexes
    );
    address.delete("judge-provider");
    address.delete("judge-model");
    const judge = next.judgeModel;
    if (judge && "model" in judge && judge.model) {
      address.set("judge-provider", judge.provider);
      address.set("judge-model", judge.model);
    }
    const query = address.toString();
    navigate(query ? `${pathname}?${query}` : pathname, {
      replace: true,
      preventScrollReset: true,
    });
  };
  // The result stays when an option changes. The next run uses the options on the page.
  const change = (patch: {
    index?: string;
    answerModel?: GeneratorConfig | null;
    judgeModel?: GeneratorConfig | null;
  }) => {
    const next = { index, answerModel, judgeModel, ...patch };
    setIndex(next.index);
    setAnswerModel(next.answerModel);
    setJudgeModel(next.judgeModel);
    write(next);
  };

  // A personal plan answers in Ask alone, so an evaluation does not take it from Preferences.
  const { dashboardGenerator } = useGeneratorPreference();
  const preferred = dashboardGenerator?.provider === "chatgpt" ? null : dashboardGenerator;
  const generator = getChatRequestGenerator(answerModel ?? preferred ?? null);
  const judge = getChatRequestGenerator(judgeModel ?? DEFAULT_JUDGE) ?? DEFAULT_JUDGE;
  const options = { index, generator, judge };

  // What the result on the page was run with: its requests and its answer model.
  const [ran, setRan] = useState<{ requests: string; model: string } | null>(null);
  const run = () => {
    setRan({
      requests: evaluationRequests(table, set.items, options),
      model: generatorLabel(generator),
    });
    void evaluation.run(set.items, options);
  };

  const { rows, isRunning } = evaluation;
  const summary = useMemo(() => evaluationSummary(rows), [rows]);
  const needs = set.items.length === 0 ? "Add an item to this eval set." : null;
  const viewHref = (chosen: string) => {
    const next = new URLSearchParams(params);
    if (chosen === "results") next.delete("view");
    else next.set("view", chosen);
    const query = next.toString();
    return query ? `${pathname}?${query}` : pathname;
  };

  // Another set is opened at its own address, with the same index and models.
  const openSet = (name: string) => navigate(`${evaluatePath(table, name)}${search}`);
  const loadSample = async () => {
    if (!sets.some((entry) => entry.name === SAMPLE_EVAL_SET.name)) {
      try {
        await createEvalSet.mutateAsync(SAMPLE_EVAL_SET);
      } catch (cause) {
        toast.error(evalSetErrorMessage(cause));
        return;
      }
    }
    openSet(SAMPLE_EVAL_SET.name);
  };

  const reset = () => {
    evaluation.clear();
    setRan(null);
    change({ index: indexes[0]?.name ?? "", answerModel: null, judgeModel: null });
  };

  // The Raw view shows the requests the form holds, and with the result they
  // were sent for, what came back.
  const formRequests = set.items.length > 0 ? evaluationRequests(table, set.items, options) : null;
  const shownRan = ran && (rows.length > 0 || isRunning || evaluation.stopped) ? ran : null;
  const raw =
    shownRan && (isRunning || shownRan.requests === formRequests)
      ? { request: shownRan.requests, response: evaluationResponses(rows) }
      : { request: formRequests, response: null };

  const failure = evaluation.error && !isRunning ? evaluation.error : null;
  const serverMessage = failure ? askFailureData(failure) : null;
  const hasResult = rows.length > 0 || isRunning || evaluation.stopped;

  return (
    <WorkbenchPage
      title="Evaluate"
      description={EVALUATE_DESCRIPTION}
      parents={evalSetPageCrumbs(table, set.name)}
      samples={[{ name: SAMPLE_EVAL_SET.name, onSelect: () => void loadSample() }]}
      reset={{ label: "Reset request", onSelect: reset }}
      run={{ label: RUN, running: isRunning, needs }}
      onRun={run}
      onCancel={evaluation.cancel}
    >
      <WorkbenchRequest
        against={{
          title: "Items",
          edit: { label: "Edit items", href: evalItemsPath(table, set.name) },
          children: <SetItems items={set.items} />,
        }}
      >
        <FormField label="Eval set" htmlFor={setId}>
          <Select value={set.name} onValueChange={openSet}>
            <SelectTrigger id={setId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {sets.map((entry) => (
                <SelectItem key={entry.name} value={entry.name}>
                  {`${entry.name} (${entry.items.length === 1 ? "1 item" : `${entry.items.length} items`})`}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </FormField>
        <FormField label="Index" htmlFor={indexId}>
          <Select
            value={index || PLANNED}
            onValueChange={(value) => change({ index: value === PLANNED ? "" : value })}
          >
            <SelectTrigger id={indexId} className="w-full" aria-describedby={indexHelpId}>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {indexes.map((entry) => (
                <SelectItem key={entry.name} value={entry.name}>
                  {entry.label}
                </SelectItem>
              ))}
              <SelectItem value={PLANNED}>{PLANNED_RETRIEVAL_LABEL}</SelectItem>
            </SelectContent>
          </Select>
          <p id={indexHelpId} className="text-xs text-muted-foreground">
            {indexes.length > 0
              ? "With a vector index, each question is searched by meaning in that index."
              : "This table has no vector index, so the model plans full-text searches."}
          </p>
        </FormField>
        <Group
          title="Answer model"
          help="The model that answers each question from the documents it finds."
        >
          <GeneratorSelector
            value={answerModel}
            onChange={(next) => change({ answerModel: next })}
            defaultConfig={GENERATOR_DEFAULT_CONFIG}
            defaultLabel="The default generator"
            defaultDescription={
              preferred
                ? `Use the generator set in Preferences (${formatGeneratorSummary(preferred)}).`
                : "Preferences holds no default generator, so the server's own default answers."
            }
            customLabel="A model chosen here"
            customDescription="Pick the provider and the model that answer on this page."
          />
        </Group>
        <Group
          title="Judge model"
          help="The model that scores each answer against the answer you expect."
        >
          <GeneratorSelector
            value={judgeModel}
            onChange={(next) => change({ judgeModel: next })}
            defaultConfig={DEFAULT_JUDGE}
            defaultLabel="The default judge"
            defaultDescription={`Use ${formatGeneratorSummary(DEFAULT_JUDGE)}.`}
            customLabel="A model chosen here"
            customDescription="Pick the provider and the model that judge on this page."
            showTemperature
            temperatureDisabled
            temperatureHelpText="A judge always runs at temperature 0."
          />
        </Group>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Evaluation"
        before={EVALUATE_BEFORE}
        summary={`${summary.passed} of ${summary.total} passed. ${EVALUATION_KEPT}`}
        ran={{
          count: {
            label: "Questions",
            value: `${rows.length} of ${evaluation.total}`,
          },
          model: shownRan?.model,
          time: formatEvaluationTime(summary.durationMs),
          more: [
            { label: "Passed", status: { kind: "ok", label: String(summary.passed) } },
            { label: "Failed", status: { kind: "error", label: String(summary.failed) } },
            { label: "Errors", status: { kind: "warn", label: String(summary.errors) } },
          ],
        }}
        error={
          failure
            ? {
                title: "Unable to run this evaluation",
                message: evaluationErrorMessage(failure),
                data: serverMessage ? { label: "Server message", value: serverMessage } : undefined,
              }
            : null
        }
        partial
        views={{ value: view, options: [...EVALUATION_VIEWS], hrefFor: viewHref }}
        raw={raw}
        copy={
          rows.length > 0
            ? { label: "Copy results", value: evaluationJson({ set: set.name, table }, rows) }
            : undefined
        }
      >
        {hasResult ? (
          <div className="flex flex-col gap-4">
            <p className="text-sm text-muted-foreground" role={isRunning ? undefined : "status"}>
              {isRunning
                ? `Asking question ${Math.min(rows.length + 1, evaluation.total)} of ${evaluation.total}.`
                : evaluation.stopped
                  ? EVALUATION_STOPPED
                  : `Average score ${formatScore(summary.averageScore)}.`}
            </p>
            {rows.length === 0 ? null : view === "table" ? (
              <>
                <RecordsTable
                  label="Summary"
                  rows={[summary]}
                  rowKey={() => "summary"}
                  columns={[
                    { header: "Total", cell: (row) => row.total },
                    { header: "Passed", cell: (row) => row.passed },
                    { header: "Failed", cell: (row) => row.failed },
                    { header: "Errors", cell: (row) => row.errors },
                    { header: "Average score", cell: (row) => formatScore(row.averageScore) },
                    { header: "Duration", cell: (row) => formatEvaluationTime(row.durationMs) },
                  ]}
                />
                <RecordsTable<EvaluationRow>
                  label="Evaluated questions"
                  rows={rows}
                  rowKey={(row) => row.itemId}
                  columns={[
                    { header: "Question", cell: (row) => <Wrapped text={row.question} /> },
                    {
                      header: "Score",
                      align: "end",
                      cell: (row) => (row.outcome === "error" ? null : formatScore(row.score)),
                    },
                    {
                      header: "Result",
                      cell: (row) => (
                        <div className="flex flex-col gap-0.5">
                          <StatusLabel {...evaluationStatus(row.outcome)} />
                          {row.error ? (
                            <span className="max-w-xs whitespace-normal text-xs text-muted-foreground">
                              {row.error}
                            </span>
                          ) : null}
                        </div>
                      ),
                    },
                    {
                      header: "Duration",
                      align: "end",
                      cell: (row) => formatEvaluationTime(row.durationMs),
                    },
                  ]}
                />
              </>
            ) : (
              <ol aria-label="Evaluated questions" className="flex flex-col divide-y divide-border">
                {rows.map((row) => (
                  <li key={row.itemId} className="py-1">
                    <ResultRow row={row} />
                  </li>
                ))}
              </ol>
            )}
          </div>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

function EvaluateOf({ table, set }: { table: string; set: EvalSet }) {
  const loaded = useIndexes(table);
  const indexes = useMemo(() => askIndexes(loaded.indexes), [loaded.indexes]);
  if (loaded.isLoading) return <WorkbenchPageSkeleton />;
  if (loaded.isError || loaded.denied) {
    return (
      <WorkbenchPage
        title="Evaluate"
        description={EVALUATE_DESCRIPTION}
        parents={evalSetPageCrumbs(table, set.name)}
        loadError={{
          title: "Unable to load this table's indexes",
          message: askErrorMessage("load", loaded.error),
          onRetry: loaded.refetch,
          retrying: loaded.isFetching,
        }}
        run={{ label: RUN }}
        onRun={() => {}}
        onCancel={() => {}}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  return <Evaluate table={table} set={set} indexes={indexes} />;
}

/** Evaluate: every question of one eval set, asked of a table and scored by a judge. */
export function EvaluatePage() {
  const page = useEvalSetPage("workbench");
  if (page.state === "notice") {
    return (
      <WorkbenchPage
        title="Evaluate"
        parents={evalSetPageCrumbs(page.table, page.set)}
        notice={page.notice}
        run={{ label: RUN }}
        onRun={() => {}}
        onCancel={() => {}}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return (
    <EvaluateOf
      key={`${page.table.name}/${page.set.name}`}
      table={page.table.name}
      set={page.set}
    />
  );
}
