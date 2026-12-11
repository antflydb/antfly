import { Button, Collapsible, CollapsibleContent, CollapsibleTrigger } from "@antfly/design-system";
import {
  CodeValue,
  RecordsTable,
  type StatusKind,
  StatusLabel,
} from "@antfly/design-system/console";
import { ChevronRight } from "lucide-react";
import { type ReactNode, useId, useState } from "react";
import { PipelineGraph } from "@/components/rag/PipelineGraph";
import {
  ASK_STOPPED,
  type AskTurn,
  formatDuration,
  formatPercent,
  type PipelineStep,
  type PipelineStepId,
  type PipelineStepStatus,
  type PipelineView,
  STEP_STATUS_WORDS,
} from "@/lib/ask";
import { AnswerSources, AnswerText, QuestionButtons } from "./ask-turns";

const STATUS_KINDS: Record<PipelineStepStatus, StatusKind> = {
  pending: "neutral",
  running: "info",
  complete: "ok",
  error: "error",
  skipped: "neutral",
};

/** What one step produced, or null when it has produced nothing to show. */
function stepDetail(
  id: PipelineStepId,
  turn: AskTurn,
  onChooseQuestion: (question: string) => void
): ReactNode {
  switch (id) {
    case "classification": {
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
    case "search":
      if (turn.hits.length === 0) return null;
      return (
        <div className="flex flex-col gap-3">
          <AnswerSources hits={turn.hits} />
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
            <CollapsibleContent
              forceMount
              className="w-full min-w-0 pt-2 data-[state=closed]:hidden"
            >
              <CodeValue
                value={JSON.stringify(turn.hits, null, 2)}
                label="Retrieved documents"
                copyName="documents"
              />
            </CollapsibleContent>
          </Collapsible>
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
    case "confidence": {
      const rated = turn.confidence;
      if (!rated) return null;
      return (
        <p className="text-sm">
          {`Confidence in the answer ${formatPercent(rated.generation_confidence)}. Relevance of the context ${formatPercent(rated.context_relevance)}.`}
        </p>
      );
    }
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

function StepSection({ step, children }: { step: PipelineStep; children: ReactNode }) {
  const titleId = useId();
  return (
    <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
      <h3 id={titleId} className="text-sm font-medium text-foreground">
        {step.label}
      </h3>
      {children}
    </section>
  );
}

/**
 * The trace of one question: as a table of its steps with what each produced
 * under it, or as a diagram whose steps open what they produced.
 */
export function PipelineResult({
  turn,
  steps,
  view,
  onChooseQuestion,
}: {
  turn: AskTurn;
  steps: PipelineStep[];
  view: PipelineView;
  /** Puts a follow-up question in the request. */
  onChooseQuestion: (question: string) => void;
}) {
  const [chosen, setChosen] = useState<PipelineStepId | null>(null);
  const selected = steps.find((step) => step.id === chosen) ?? null;
  const selectedDetail = selected ? stepDetail(selected.id, turn, onChooseQuestion) : null;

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
          <StepSection step={selected}>
            {selectedDetail ?? (
              <p className="text-sm text-muted-foreground">This step produced nothing to show.</p>
            )}
          </StepSection>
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
          {
            header: "Time",
            align: "end",
            cell: (step) => (step.duration === null ? "" : formatDuration(step.duration)),
          },
          { header: "Result", cell: (step) => step.outcome },
        ]}
      />
      {steps.map((step) => {
        const detail = stepDetail(step.id, turn, onChooseQuestion);
        return detail ? (
          <StepSection key={step.id} step={step}>
            {detail}
          </StepSection>
        ) : null;
      })}
    </div>
  );
}
