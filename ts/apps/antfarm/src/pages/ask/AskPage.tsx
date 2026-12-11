import { Label, Textarea } from "@antfly/design-system";
import { WorkbenchPage, WorkbenchRequest, WorkbenchResult } from "@antfly/design-system/console";
import { useEffect, useId, useRef } from "react";
import { useAsk } from "@/hooks/use-ask";
import { ASK_BEFORE, ASK_DESCRIPTION, ASK_EMPTY, askOptionsKey, turnIsEmpty } from "@/lib/ask";
import type { SearchIndex } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { AskOptionsFields } from "./ask-options";
import { AskTurns } from "./ask-turns";
import { AskFrame, useAskRequest } from "./use-ask-request";

const RUN = "Ask question";

function Ask({ table, indexes }: { table: string; indexes: SearchIndex[] }) {
  const request = useAskRequest(indexes);
  const { question, setQuestion, options, generator } = request;
  const conversation = useAsk(table, { exchange: true });
  const { turns, isRunning, clear } = conversation;
  const questionId = useId();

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

  return (
    <WorkbenchPage
      title="Ask"
      description={ASK_DESCRIPTION}
      parents={[tableCrumb(table)]}
      actions={[
        {
          label: "Reset request",
          // Resetting stops a question that is running. The conversation stays.
          onSelect: () => {
            conversation.cancel();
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
      onRun={() => void ask(question)}
      onCancel={conversation.cancel}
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
        title="Conversation"
        before={ASK_BEFORE}
        summary={answered === 1 ? "1 question asked." : `${answered} questions asked.`}
        empty={nothing ? ASK_EMPTY : null}
        error={
          conversation.error && !isRunning
            ? {
                title: "Unable to answer this question",
                message: request.errorMessage(conversation.error),
              }
            : null
        }
        partial
        conversation={{ onClear: clear }}
      >
        {turns.length > 0 ? (
          <AskTurns turns={turns} onAsk={(text) => void ask(text)} canAsk={canAsk} />
        ) : undefined}
      </WorkbenchResult>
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
