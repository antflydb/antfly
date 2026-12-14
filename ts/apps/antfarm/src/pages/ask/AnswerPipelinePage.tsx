import { Textarea } from "@antfly/design-system";
import {
  FormField,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { useAsk } from "@/hooks/use-ask";
import {
  type AskOptions,
  type AskTurn,
  answerPipelinePath,
  askFailureData,
  askPageHref,
  askPath,
  askRequest,
  confidenceStatus,
  formatDuration,
  NO_GENERATOR,
  PIPELINE_BEFORE,
  PIPELINE_DESCRIPTION,
  PIPELINE_EMPTY,
  PIPELINE_VIEWS,
  pipelineSteps,
  readPipelineView,
  traceStatus,
  turnDuration,
  turnIsEmpty,
  turnRaw,
} from "@/lib/ask";
import { PREFERENCES_PATH } from "@/lib/routes";
import type { SearchIndex } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { AskInstructionsFields, AskSettingsFields } from "./ask-options";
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
  // The options the trace on the page was run with. The trace stays when an
  // option changes, so a run can be read beside the request of the next.
  const [ran, setRan] = useState<AskOptions>(options);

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
    if (value === "answer") next.delete("view");
    else next.set("view", value);
    const query = next.toString();
    return query ? `${answerPipelinePath(table)}?${query}` : answerPipelinePath(table);
  };

  // The Raw view shows the request the form holds, and with the trace it was
  // sent for, what came back.
  const formRequest =
    question.trim() && generator
      ? JSON.stringify(askRequest(table, question.trim(), options, generator), null, 2)
      : null;
  const sent = turn ? turnRaw(turn) : null;
  const raw =
    sent && (isRunning || formRequest === null || formRequest === sent.request)
      ? sent
      : { request: formRequest, response: null };

  const failure = pipeline.error && !isRunning ? pipeline.error : null;
  const serverMessage = failure ? askFailureData(failure) : null;
  const confidence = turn?.confidence?.generation_confidence;

  return (
    <WorkbenchPage
      title="Answer pipeline"
      description={PIPELINE_DESCRIPTION}
      parents={[tableCrumb(table)]}
      reset={{
        label: "Reset request",
        // Resetting stops a question that is running and takes its trace away.
        onSelect: () => {
          clear();
          request.reset();
        },
      }}
      actions={[{ label: "Open Ask", href: askPageHref(askPath(table), params) }]}
      run={{
        label: RUN,
        running: isRunning,
        needs: request.needs,
        unavailableReason: request.unavailableReason,
      }}
      onRun={run}
      onCancel={pipeline.cancel}
      missing={
        request.noGenerator
          ? {
              sentence: NO_GENERATOR,
              action: { label: "Open Preferences", href: PREFERENCES_PATH },
              keepsRequest: true,
            }
          : null
      }
    >
      <WorkbenchRequest
        options={<AskInstructionsFields options={options} onChange={request.setOptions} />}
      >
        <FormField label="Question" htmlFor={questionId}>
          <Textarea
            id={questionId}
            rows={3}
            value={question}
            onChange={(event) => setQuestion(event.target.value)}
          />
        </FormField>
        <AskSettingsFields
          options={options}
          onChange={request.setOptions}
          indexes={indexes}
          defaultGenerator={request.defaultGenerator}
        />
      </WorkbenchRequest>
      <WorkbenchResult
        title="Trace"
        before={PIPELINE_BEFORE}
        summary={turn ? traceSummary(turn) : undefined}
        ran={
          turn
            ? {
                count: { label: "Documents", value: String(turn.hits.length) },
                model: turn.generator ?? undefined,
                time: turnDuration(turn) ?? undefined,
                more: [
                  { label: "Status", status: traceStatus(turn) },
                  ...(confidence !== undefined && turn.status !== "running"
                    ? [{ label: "Confidence", status: confidenceStatus(confidence) }]
                    : []),
                ],
              }
            : undefined
        }
        empty={nothing ? PIPELINE_EMPTY : null}
        error={
          failure
            ? {
                title: "Unable to run this pipeline",
                message: request.errorMessage(failure),
                data: serverMessage ? { label: "Server message", value: serverMessage } : undefined,
              }
            : null
        }
        partial
        views={{ value: view, options: PIPELINE_VIEWS, hrefFor: viewHref }}
        raw={raw}
        copy={turn?.answer.trim() ? { label: "Copy answer", value: turn.answer } : undefined}
      >
        {turn ? (
          <PipelineResult
            turn={turn}
            steps={pipelineSteps(turn, ran)}
            // The template draws the Raw view in place of the result.
            view={view === "raw" ? "answer" : view}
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
