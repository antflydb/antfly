import { Label, Textarea } from "@antfly/design-system";
import { WorkbenchPage, WorkbenchRequest, WorkbenchResult } from "@antfly/design-system/console";
import { useEffect, useId, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { useAsk } from "@/hooks/use-ask";
import {
  type AskOptions,
  type AskTurn,
  answerPipelinePath,
  askOptionsKey,
  formatDuration,
  PIPELINE_BEFORE,
  PIPELINE_DESCRIPTION,
  PIPELINE_EMPTY,
  PIPELINE_VIEWS,
  pipelineSteps,
  readPipelineView,
  turnIsEmpty,
} from "@/lib/ask";
import type { SearchIndex } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { AskOptionsFields } from "./ask-options";
import { PipelineResult } from "./pipeline-result";
import { AskFrame, useAskRequest } from "./use-ask-request";

const RUN = "Run pipeline";

/** One line about a trace that has ended: how long it took, with what, from how many documents. */
function traceSummary(turn: AskTurn): string | undefined {
  if (turn.endedAt === null) return undefined;
  const parts = [
    turn.status === "stopped" ? "Stopped after" : "Answered in",
    formatDuration(turn.endedAt - turn.startedAt),
    turn.generator ? `with ${turn.generator}` : "",
    turn.hits.length > 0
      ? `from ${turn.hits.length} ${turn.hits.length === 1 ? "document" : "documents"}`
      : "",
  ];
  return `${parts.filter(Boolean).join(" ")}.`;
}

function AnswerPipeline({ table, indexes }: { table: string; indexes: SearchIndex[] }) {
  const request = useAskRequest(indexes);
  const { question, setQuestion, options, generator } = request;
  const pipeline = useAsk(table, { exchange: false });
  const { isRunning, clear } = pipeline;
  const [params] = useSearchParams();
  const view = readPipelineView(params);
  const questionId = useId();
  // The options the trace on the page was run with.
  const [ran, setRan] = useState<AskOptions>(options);

  // A trace belongs to the options it was run with. Changing an option stops
  // the question that is running and takes its trace away.
  const all = askOptionsKey(options, "all");
  const traced = useRef(all);
  useEffect(() => {
    if (traced.current === all) return;
    traced.current = all;
    clear();
  }, [all, clear]);

  const run = () => {
    const asking = question.trim();
    if (!asking || !generator || isRunning) return;
    setRan(options);
    void pipeline.ask({ question: asking, options, generator });
  };

  const turn = pipeline.turns[0];
  // A trace with documents and no answer is still shown: the search has something to read.
  const nothing = !isRunning && turn !== undefined && turnIsEmpty(turn) && turn.hits.length === 0;

  const viewHref = (value: string) => {
    const next = new URLSearchParams(params);
    if (value === "steps") next.delete("view");
    else next.set("view", value);
    const query = next.toString();
    return query ? `${answerPipelinePath(table)}?${query}` : answerPipelinePath(table);
  };

  return (
    <WorkbenchPage
      title="Answer pipeline"
      description={PIPELINE_DESCRIPTION}
      parents={[tableCrumb(table)]}
      actions={[
        {
          label: "Reset request",
          // Resetting stops a question that is running and takes its trace away.
          onSelect: () => {
            clear();
            request.reset();
          },
        },
      ]}
      run={{
        label: RUN,
        running: isRunning,
        needs: request.needs,
        unavailableReason: request.unavailableReason,
      }}
      onRun={run}
      onCancel={pipeline.cancel}
    >
      <WorkbenchRequest
        options={
          <AskOptionsFields
            options={options}
            onChange={request.setOptions}
            indexes={indexes}
            defaultGenerator={request.defaultGenerator}
          />
        }
      >
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={questionId}>Question</Label>
          <Textarea
            id={questionId}
            rows={3}
            value={question}
            onChange={(event) => setQuestion(event.target.value)}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Trace"
        before={PIPELINE_BEFORE}
        summary={turn ? traceSummary(turn) : undefined}
        empty={nothing ? PIPELINE_EMPTY : null}
        error={
          pipeline.error && !isRunning
            ? {
                title: "Unable to run this pipeline",
                message: request.errorMessage(pipeline.error),
              }
            : null
        }
        partial
        views={{ value: view, options: PIPELINE_VIEWS, hrefFor: viewHref }}
      >
        {turn ? (
          <PipelineResult
            turn={turn}
            steps={pipelineSteps(turn, ran)}
            view={view}
            onChooseQuestion={setQuestion}
          />
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Answer pipeline: one question, and every step that answered it. */
export function AnswerPipelinePage() {
  return (
    <AskFrame title="Answer pipeline" description={PIPELINE_DESCRIPTION} run={RUN}>
      {({ table, indexes }) => (
        <AnswerPipeline key={table.name} table={table.name} indexes={indexes} />
      )}
    </AskFrame>
  );
}
