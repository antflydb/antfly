import {
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import {
  CodeValue,
  RecordsTable,
  StatusLabel,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GeneratorConfig } from "@antfly/sdk";
import { type ReactNode, useId, useMemo, useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { getChatRequestGenerator } from "@/components/playground/chat-generator";
import {
  formatGeneratorSummary,
  GENERATOR_DEFAULT_CONFIG,
  GeneratorSelector,
} from "@/components/playground/GeneratorSelector";
import { useEvaluation } from "@/hooks/use-eval-sets";
import { useGeneratorPreference } from "@/hooks/use-generator-preference";
import { useIndexes } from "@/hooks/use-indexes";
import {
  askAddressParams,
  askErrorMessage,
  askIndexes,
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
  type EvalSet,
  type EvaluationRow,
  evaluationErrorMessage,
  evaluationJson,
  evaluationStatus,
  evaluationSummary,
  formatEvaluationTime,
  formatScore,
  readEvaluationView,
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

/** What each item was asked, what was expected, what the model answered and what the judge said. */
function Answers({ rows }: { rows: EvaluationRow[] }) {
  return (
    <ol className="flex flex-col">
      {rows.map((row) => (
        <li
          key={row.itemId}
          className="flex flex-col gap-2 border-b border-border py-4 last:border-0"
        >
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            <h3 className="min-w-0 text-sm font-medium text-foreground">{row.question}</h3>
            <StatusLabel {...evaluationStatus(row.outcome)} />
            {row.outcome === "error" ? null : (
              <span className="text-sm text-muted-foreground">{formatScore(row.score)}</span>
            )}
          </div>
          <dl className="flex flex-col gap-2 text-sm">
            <div>
              <dt className="text-xs text-muted-foreground">Expected answer</dt>
              <dd className="whitespace-pre-wrap break-words">{row.expectedAnswer}</dd>
            </div>
            {row.answer ? (
              <div>
                <dt className="text-xs text-muted-foreground">Answer</dt>
                <dd className="whitespace-pre-wrap break-words">{row.answer}</dd>
              </div>
            ) : null}
            {row.error ? (
              <div>
                <dt className="text-xs text-muted-foreground">Error</dt>
                <dd>{row.error}</dd>
              </div>
            ) : row.reasoning ? (
              <div>
                <dt className="text-xs text-muted-foreground">Judge's reasoning</dt>
                <dd className="whitespace-pre-wrap break-words">{row.reasoning}</dd>
              </div>
            ) : null}
          </dl>
        </li>
      ))}
    </ol>
  );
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
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const indexId = useId();
  const indexHelpId = useId();
  const view = readEvaluationView(params);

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
  // A result is always of the options on the page: changing one takes it away.
  const change = (patch: {
    index?: string;
    answerModel?: GeneratorConfig | null;
    judgeModel?: GeneratorConfig | null;
  }) => {
    const next = { index, answerModel, judgeModel, ...patch };
    setIndex(next.index);
    setAnswerModel(next.answerModel);
    setJudgeModel(next.judgeModel);
    evaluation.clear();
    write(next);
  };

  // A personal plan answers in Ask alone, so an evaluation does not take it from Preferences.
  const { dashboardGenerator } = useGeneratorPreference();
  const preferred = dashboardGenerator?.provider === "chatgpt" ? null : dashboardGenerator;
  const generator = getChatRequestGenerator(answerModel ?? preferred ?? null);
  const judge = getChatRequestGenerator(judgeModel ?? DEFAULT_JUDGE) ?? DEFAULT_JUDGE;

  const { rows, isRunning } = evaluation;
  const summary = useMemo(() => evaluationSummary(rows), [rows]);
  const needs = set.items.length === 0 ? "Add an item to this eval set." : null;
  const viewHref = (chosen: string) => {
    const next = new URLSearchParams(params);
    if (chosen === "table") next.delete("view");
    else next.set("view", chosen);
    const query = next.toString();
    return query ? `${pathname}?${query}` : pathname;
  };

  return (
    <WorkbenchPage
      title="Evaluate"
      description={EVALUATE_DESCRIPTION}
      parents={evalSetPageCrumbs(table, set.name)}
      run={{ label: RUN, running: isRunning, needs }}
      onRun={() => void evaluation.run(set.items, { index, generator, judge })}
      onCancel={evaluation.cancel}
    >
      <WorkbenchRequest>
        <p className="text-sm text-muted-foreground">
          {set.items.length === 1
            ? `The 1 question of ${set.name} is asked.`
            : `The ${set.items.length} questions of ${set.name} are asked, one after another.`}
        </p>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={indexId}>Index</Label>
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
        </div>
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
        before={EVALUATE_BEFORE}
        summary={`${summary.passed} of ${summary.total} passed. ${EVALUATION_KEPT}`}
        error={
          evaluation.error && !isRunning
            ? {
                title: "Unable to run this evaluation",
                message: evaluationErrorMessage(evaluation.error),
              }
            : null
        }
        partial
        views={{ value: view, options: [...EVALUATION_VIEWS], hrefFor: viewHref }}
      >
        {rows.length > 0 || isRunning || evaluation.stopped ? (
          <div className="flex flex-col gap-4">
            <p className="text-sm text-muted-foreground" role={isRunning ? undefined : "status"}>
              {isRunning
                ? `Asking question ${Math.min(rows.length + 1, evaluation.total)} of ${evaluation.total}.`
                : evaluation.stopped
                  ? EVALUATION_STOPPED
                  : `${rows.length} of ${evaluation.total} questions asked.`}
            </p>
            {rows.length === 0 ? null : view === "json" ? (
              <CodeValue
                value={evaluationJson({ set: set.name, table }, rows)}
                label="Evaluation as JSON"
                copyName="JSON"
              />
            ) : (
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
                {view === "answers" ? (
                  <Answers rows={rows} />
                ) : (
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
                )}
              </>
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
