import { Button, Collapsible, CollapsibleContent, CollapsibleTrigger } from "@antfly/design-system";
import {
  CodeValue,
  RecordsTable,
  type StatusKind,
  StatusLabel,
} from "@antfly/design-system/console";
import { ChevronRight } from "lucide-react";
import { type ReactNode, useId, useState, useSyncExternalStore } from "react";
import { PipelineGraph } from "@/components/rag/PipelineGraph";
import {
  ASK_STOPPED,
  type AskTurn,
  formatDuration,
  type PipelineStep,
  type PipelineStepId,
  type PipelineStepStatus,
  type PipelineView,
  STEP_STATUS_WORDS,
} from "@/lib/ask";
import {
  AnswerConfidence,
  AnswerSource,
  AnswerSources,
  AnswerSteps,
  AnswerText,
  QuestionButtons,
} from "./ask-turns";

const STATUS_KINDS: Record<PipelineStepStatus, StatusKind> = {
  pending: "neutral",
  running: "info",
  complete: "ok",
  error: "error",
  skipped: "neutral",
};

/** How the question was classified: its strategy, its mode, the query it searched with and why. */
function ClassificationDetail({ turn }: { turn: AskTurn }) {
  const found = turn.classification;
  if (!found) return null;
  return (
    <dl className="flex flex-col gap-1 text-sm">
      {(
        [
          ["Strategy", found.strategy],
          ["Mode", found.semantic_mode],
          ["Semantic query", found.semantic_query],
          ["Reasoning", found.reasoning],
        ] as const
      )
        .filter(([, value]) => Boolean(value))
        .map(([label, value]) => (
          <div key={label} className="flex flex-wrap gap-x-2">
            <dt className="text-muted-foreground">{label}</dt>
            <dd className="min-w-0 break-words">{String(value)}</dd>
          </div>
        ))}
    </dl>
  );
}

/** The retrieved documents as JSON, in a block that opens. */
function DocumentsJson({ turn }: { turn: AskTurn }) {
  return (
    <Collapsible className="flex flex-col items-start">
      <CollapsibleTrigger asChild>
        <Button type="button" variant="outline" size="sm" className="group">
          <ChevronRight
            aria-hidden="true"
            className="transition-transform group-data-[state=open]:rotate-90"
          />
          Retrieved documents as JSON
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent forceMount className="w-full min-w-0 pt-2 data-[state=closed]:hidden">
        <CodeValue
          value={JSON.stringify(turn.hits, null, 2)}
          label="Retrieved documents"
          copyName="documents"
        />
      </CollapsibleContent>
    </Collapsible>
  );
}

/** What one step produced, or null when it has produced nothing to show. */
function stepDetail(
  id: PipelineStepId,
  turn: AskTurn,
  onChooseQuestion: (question: string) => void
): ReactNode {
  switch (id) {
    case "classification":
      return turn.classification ? <ClassificationDetail turn={turn} /> : null;
    case "search":
      if (turn.hits.length === 0) return null;
      return (
        <div className="flex flex-col gap-3">
          <AnswerSources hits={turn.hits} />
          <DocumentsJson turn={turn} />
        </div>
      );
    case "generation":
      if (!turn.answer && turn.status !== "running") return null;
      return (
        <div className="flex flex-col gap-2">
          <AnswerText turn={turn} />
          {turn.status === "stopped" ? (
            <p className="text-xs text-muted-foreground">{ASK_STOPPED}</p>
          ) : null}
        </div>
      );
    case "confidence":
      return turn.confidence ? <AnswerConfidence confidence={turn.confidence} /> : null;
    case "followup":
      if (turn.followUps.length === 0) return null;
      return (
        <QuestionButtons
          title="Put a question in the request"
          questions={turn.followUps}
          onChoose={onChooseQuestion}
        />
      );
  }
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  const titleId = useId();
  return (
    <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
      <h3 id={titleId} className="text-sm font-medium text-foreground">
        {title}
      </h3>
      {children}
    </section>
  );
}

/** Phone width: below the breakpoint at which the console's sidebar folds away. */
const NARROW = "(max-width: 767px)";

function subscribeNarrow(onChange: () => void): () => void {
  if (typeof window.matchMedia !== "function") return () => {};
  const query = window.matchMedia(NARROW);
  query.addEventListener("change", onChange);
  return () => query.removeEventListener("change", onChange);
}

/** True at phone width. A browser that cannot tell is taken to be wide. */
function useNarrow(): boolean {
  return useSyncExternalStore(
    subscribeNarrow,
    () => typeof window.matchMedia === "function" && window.matchMedia(NARROW).matches,
    () => false
  );
}

/** A step's time and what it produced, for the step's own section at phone width. */
function StepSummary({ step }: { step: PipelineStep }) {
  const rows: Array<[string, string]> = [];
  if (step.duration !== null) rows.push(["Time", formatDuration(step.duration)]);
  if (step.outcome) rows.push(["Result", step.outcome]);
  if (rows.length === 0) return null;
  return (
    <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm">
      {rows.map(([label, value]) => (
        <div key={label} className="contents">
          <dt className="text-muted-foreground">{label}</dt>
          <dd className="min-w-0 break-words">{value}</dd>
        </div>
      ))}
    </dl>
  );
}

/** True when the model took steps of its own: tool calls, or reasoning. */
function tookSteps(turn: AskTurn): boolean {
  return turn.steps.length > 0 || turn.activeSteps.length > 0 || turn.reasoning.trim() !== "";
}

/**
 * The trace read from top to bottom: how the question was classified, the
 * answer, how sure the model is, the steps it took, the questions that
 * follow, and the documents it read.
 */
function AnswerView({
  turn,
  onChooseQuestion,
}: {
  turn: AskTurn;
  onChooseQuestion: (question: string) => void;
}) {
  const ended = turn.status !== "running";
  return (
    <div className="flex min-w-0 flex-col gap-6" data-slot="pipeline-answer">
      {turn.classification ? (
        <Section title="Classification">
          <ClassificationDetail turn={turn} />
        </Section>
      ) : null}
      <Section title="Answer">
        <AnswerText turn={turn} />
        {turn.status === "stopped" ? (
          <p className="text-xs text-muted-foreground">{ASK_STOPPED}</p>
        ) : null}
        {turn.status === "failed" ? (
          <p className="text-xs text-muted-foreground">This answer is incomplete.</p>
        ) : null}
        {ended && !turn.answer ? (
          <p className="text-sm text-muted-foreground">No answer arrived.</p>
        ) : null}
      </Section>
      {turn.confidence && ended ? (
        <Section title="Confidence">
          <AnswerConfidence confidence={turn.confidence} />
        </Section>
      ) : null}
      {tookSteps(turn) ? (
        <Section title="Agent steps">
          <AnswerSteps turn={turn} />
        </Section>
      ) : null}
      {ended && turn.followUps.length > 0 ? (
        <QuestionButtons
          title="Put a question in the request"
          questions={turn.followUps}
          onChoose={onChooseQuestion}
        />
      ) : null}
      {turn.hits.length > 0 ? (
        <Section title="Retrieved documents">
          <ol className="flex flex-col divide-y divide-border">
            {turn.hits.map((hit, at) => (
              // biome-ignore lint/suspicious/noArrayIndexKey: a document can be read twice
              <li key={`${hit._id}-${at}`} className="py-2">
                <AnswerSource hit={hit} />
              </li>
            ))}
          </ol>
          <DocumentsJson turn={turn} />
        </Section>
      ) : null}
    </div>
  );
}

/**
 * The trace of one question: as the answer read from top to bottom, as a
 * table of its steps with what each produced under it, or as a diagram whose
 * steps open what they produced.
 */
export function PipelineResult({
  turn,
  steps,
  view,
  onChooseQuestion,
}: {
  turn: AskTurn;
  steps: PipelineStep[];
  view: Exclude<PipelineView, "raw">;
  /** Puts a follow-up question in the request. */
  onChooseQuestion: (question: string) => void;
}) {
  const [chosen, setChosen] = useState<PipelineStepId | null>(null);
  // At phone width the table of steps keeps the step and its status, and each
  // step's own section says its time and what it produced.
  const narrow = useNarrow();
  const selected = steps.find((step) => step.id === chosen) ?? null;
  const selectedDetail = selected ? stepDetail(selected.id, turn, onChooseQuestion) : null;

  if (view === "answer") return <AnswerView turn={turn} onChooseQuestion={onChooseQuestion} />;

  if (view === "diagram") {
    return (
      <div className="flex flex-col gap-4" data-slot="pipeline-diagram">
        <figure className="flex flex-col gap-2">
          <div
            // The diagram keeps its size, and scrolls inside its frame at phone width.
            className="overflow-x-auto rounded-md border p-4"
            // biome-ignore lint/a11y/noNoninteractiveTabindex: a diagram that scrolls must be reachable by keyboard
            tabIndex={0}
            role="group"
            aria-label="Pipeline diagram"
          >
            <PipelineGraph
              steps={steps}
              selectedStepId={chosen}
              onSelectStep={(id) =>
                setChosen((current) => (current === id ? null : (id as PipelineStepId)))
              }
            />
          </div>
          <figcaption className="text-xs text-muted-foreground">
            The steps in the order they ran, each with its time. Select a step to see what it
            produced. The Steps view lists the same steps as a table.
          </figcaption>
        </figure>
        {selected ? (
          <Section title={selected.label}>
            {selectedDetail ?? (
              <p className="text-sm text-muted-foreground">This step produced nothing to show.</p>
            )}
          </Section>
        ) : null}
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-6" data-slot="pipeline-steps">
      <RecordsTable
        label="Pipeline steps"
        rows={steps}
        rowKey={(step) => step.id}
        columns={[
          { header: "Step", cell: (step) => step.label },
          {
            header: "Status",
            cell: (step) => (
              <StatusLabel
                kind={STATUS_KINDS[step.status]}
                label={STEP_STATUS_WORDS[step.status]}
              />
            ),
          },
          ...(narrow
            ? []
            : [
                {
                  header: "Time",
                  align: "end" as const,
                  cell: (step: PipelineStep) =>
                    step.duration === null ? "" : formatDuration(step.duration),
                },
                { header: "Result", cell: (step: PipelineStep) => step.outcome },
              ]),
        ]}
      />
      {steps.map((step) => {
        const detail = stepDetail(step.id, turn, onChooseQuestion);
        const summary = narrow && (step.duration !== null || step.outcome !== "");
        return detail || summary ? (
          <Section key={step.id} title={step.label}>
            {summary ? <StepSummary step={step} /> : null}
            {detail}
          </Section>
        ) : null;
      })}
      {tookSteps(turn) ? (
        <Section title="Agent steps">
          <AnswerSteps turn={turn} />
        </Section>
      ) : null}
    </div>
  );
}
