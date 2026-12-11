import { Textarea } from "@antfly/design-system";
import {
  FormField,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useId, useRef } from "react";
import { useSearchParams } from "react-router-dom";
import { useAsk } from "@/hooks/use-ask";
import {
  ASK_BEFORE,
  ASK_DESCRIPTION,
  ASK_EMPTY,
  answerPipelinePath,
  askFailureData,
  askOptionsKey,
  askPageHref,
  askRequest,
  conversationText,
  NO_GENERATOR,
  turnDuration,
  turnHasNothing,
  turnIsEmpty,
  turnRaw,
} from "@/lib/ask";
import { PREFERENCES_PATH } from "@/lib/routes";
import type { SearchIndex } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { AskInstructionsFields, AskSettingsFields } from "./ask-options";
import { AskAnswer } from "./ask-turns";
import { AskFrame, useAskRequest } from "./use-ask-request";

const RUN = "Ask question";

function Ask({ table, indexes }: { table: string; indexes: SearchIndex[] }) {
  const request = useAskRequest(indexes);
  const { question, setQuestion, options, generator } = request;
  const conversation = useAsk(table, { exchange: true });
  const { turns, isRunning, clear } = conversation;
  const questionId = useId();
  const [params] = useSearchParams();

  // A conversation belongs to one index and one generator. Choosing another
  // of either stops the question that is running and empties the conversation.
  const source = askOptionsKey(options, "source");
  const asked = useRef(source);
  useEffect(() => {
    if (asked.current === source) return;
    asked.current = source;
    clear();
  }, [source, clear]);

  const canAsk = !isRunning && generator !== null && !request.unavailableReason;
  const ask = async (text: string) => {
    const asking = text.trim();
    if (!asking || !generator || isRunning) return;
    const outcome = await conversation.ask({ question: asking, options, generator });
    // The field is emptied for the next question once this one is answered.
    // After a failure or a cancellation the question stays as it was typed.
    if (outcome === "answered")
      setQuestion((current) => (current.trim() === asking ? "" : current));
  };

  const latest = turns.at(-1);
  const nothing = !isRunning && latest !== undefined && turnIsEmpty(latest);
  const answered = turns.filter((turn) => turn.status !== "running").length;
  const latestTime = latest ? turnDuration(latest) : null;

  // The Raw view shows the request the form holds before it is sent, and
  // after a question the request that was sent with what came back.
  const ended = turns.filter((turn) => turn.status !== "running");
  const raw =
    question.trim() && generator && !isRunning
      ? {
          request: JSON.stringify(
            askRequest(table, question.trim(), options, generator, ended),
            null,
            2
          ),
          response: null,
        }
      : latest
        ? turnRaw(latest)
        : { request: null, response: null };

  const failure = conversation.error && !isRunning ? conversation.error : null;
  const serverMessage = failure ? askFailureData(failure) : null;

  return (
    <WorkbenchPage
      title="Ask"
      description={ASK_DESCRIPTION}
      parents={[tableCrumb(table)]}
      layout="conversation"
      reset={{
        label: "Reset request",
        // Resetting stops a question that is running. The conversation stays.
        onSelect: () => {
          conversation.cancel();
          request.reset();
        },
      }}
      actions={[
        {
          label: "Open answer pipeline",
          href: askPageHref(answerPipelinePath(table), params),
        },
      ]}
      run={{
        label: RUN,
        running: isRunning,
        needs: request.needs,
        unavailableReason: request.unavailableReason,
      }}
      onRun={() => void ask(question)}
      onCancel={conversation.cancel}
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
        title="Conversation"
        before={ASK_BEFORE}
        summary={answered === 1 ? "1 question asked." : `${answered} questions asked.`}
        ran={{
          count: { label: "Questions", value: String(answered) },
          model: latest?.generator ?? undefined,
          time: latestTime ?? undefined,
        }}
        empty={nothing ? ASK_EMPTY : null}
        error={
          failure
            ? {
                title: "Unable to answer this question",
                message: request.errorMessage(failure),
                data: serverMessage ? { label: "Server message", value: serverMessage } : undefined,
              }
            : null
        }
        raw={raw}
        copy={
          ended.some((turn) => turn.answer.trim())
            ? { label: "Copy conversation", value: conversationText(ended) }
            : undefined
        }
        partial
        conversation={{
          onClear: clear,
          turns: turns.map((turn, at) => ({
            id: turn.id,
            asked: turn.question,
            answer:
              turn.status === "running" && turnHasNothing(turn) ? undefined : (
                <AskAnswer
                  turn={turn}
                  last={at === turns.length - 1}
                  onAsk={(text) => void ask(text)}
                  canAsk={canAsk}
                />
              ),
          })),
        }}
      />
    </WorkbenchPage>
  );
}

/** Ask: a conversation with a model about the documents of one table. */
export function AskPage() {
  return (
    <AskFrame title="Ask" description={ASK_DESCRIPTION} run={RUN}>
      {({ table, indexes }) => <Ask key={table.name} table={table.name} indexes={indexes} />}
    </AskFrame>
  );
}
