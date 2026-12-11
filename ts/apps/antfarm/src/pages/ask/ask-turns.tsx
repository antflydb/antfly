import {
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  Skeleton,
} from "@antfly/design-system";
import { ChevronRight } from "lucide-react";
import { useId } from "react";
import { MessageResponse } from "@/components/ai-elements/message";
import { ReasoningChainCollapsible } from "@/components/playground/ReasoningChainCollapsible";
import { ASK_STOPPED, type AskTurn, formatPercent } from "@/lib/ask";
import { formatScore, hitPreview, type SearchHit } from "@/lib/search";

/** The documents an answer came from: each by its key, with its score and a line of what it holds. */
export function AnswerSources({ hits }: { hits: SearchHit[] }) {
  if (hits.length === 0) return null;
  return (
    <Collapsible className="flex flex-col items-start" data-slot="answer-sources">
      <CollapsibleTrigger asChild>
        <Button type="button" variant="outline" size="sm" className="group">
          <ChevronRight
            aria-hidden="true"
            className="transition-transform group-data-[state=open]:rotate-90"
          />
          {hits.length === 1 ? "1 source" : `${hits.length} sources`}
        </Button>
      </CollapsibleTrigger>
      {/* A closed list stays in the page, as a closed disclosure's content does. */}
      <CollapsibleContent asChild forceMount>
        <ol className="flex w-full flex-col divide-y divide-border pt-2 data-[state=closed]:hidden">
          {hits.map((hit, at) => {
            const preview = hitPreview(hit);
            const score = formatScore(hit._score);
            return (
              // biome-ignore lint/suspicious/noArrayIndexKey: a document can be cited twice
              <li key={`${hit._id}-${at}`} className="flex min-w-0 flex-col gap-0.5 py-2 text-sm">
                <span className="flex flex-wrap items-baseline gap-x-3">
                  <span className="break-all font-mono text-xs">{hit._id}</span>
                  {score ? (
                    <span className="text-xs text-muted-foreground">Score {score}</span>
                  ) : null}
                </span>
                {preview ? <span className="text-muted-foreground">{preview}</span> : null}
              </li>
            );
          })}
        </ol>
      </CollapsibleContent>
    </Collapsible>
  );
}

/** Questions to ask next, each a plain button. */
export function QuestionButtons({
  title,
  questions,
  onChoose,
  disabled,
}: {
  title: string;
  questions: string[];
  onChoose: (question: string) => void;
  disabled?: boolean;
}) {
  const titleId = useId();
  if (questions.length === 0) return null;
  return (
    <div className="flex flex-col gap-2">
      <h4 id={titleId} className="text-sm font-medium text-foreground">
        {title}
      </h4>
      <ul aria-labelledby={titleId} className="flex flex-col items-start gap-1.5">
        {questions.map((question) => (
          <li key={question}>
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="h-auto min-h-8 whitespace-normal py-1.5 text-left"
              disabled={disabled}
              onClick={() => onChoose(question)}
            >
              {question}
            </Button>
          </li>
        ))}
      </ul>
    </div>
  );
}

/** The answer of a turn as text, shown as it arrives. */
export function AnswerText({ turn }: { turn: AskTurn }) {
  if (!turn.answer) {
    return turn.status === "running" ? (
      <div className="flex flex-col gap-2" aria-hidden="true">
        <Skeleton className="h-4 w-11/12" />
        <Skeleton className="h-4 w-9/12" />
      </div>
    ) : null;
  }
  return (
    <div className="min-w-0 text-sm text-foreground" data-slot="answer-text">
      <MessageResponse parseIncompleteMarkdown={turn.status === "running"}>
        {turn.answer}
      </MessageResponse>
    </div>
  );
}

function Turn({
  turn,
  last,
  onAsk,
  canAsk,
}: {
  turn: AskTurn;
  last: boolean;
  onAsk: (question: string) => void;
  canAsk: boolean;
}) {
  const questionId = useId();
  const { confidence, classification, clarification } = turn;
  return (
    <li>
      <article aria-labelledby={questionId} className="flex min-w-0 flex-col gap-3 py-4">
        <h3 id={questionId} className="text-sm font-medium text-foreground">
          <span className="sr-only">Question: </span>
          {turn.question}
        </h3>
        <AnswerText turn={turn} />
        {turn.status === "stopped" ? (
          <p className="text-xs text-muted-foreground">{ASK_STOPPED}</p>
        ) : null}
        {turn.status === "failed" ? (
          <p className="text-xs text-muted-foreground">This answer is incomplete.</p>
        ) : null}
        {classification ? (
          <p className="text-xs text-muted-foreground">
            {`Classified as ${[classification.strategy, classification.semantic_mode].filter(Boolean).join(", ")}.`}
            {classification.reasoning ? ` ${classification.reasoning}` : ""}
          </p>
        ) : null}
        {confidence && turn.status !== "running" ? (
          <p className="text-xs text-muted-foreground">
            {`Confidence in the answer ${formatPercent(confidence.generation_confidence)}. Relevance of the context ${formatPercent(confidence.context_relevance)}.`}
          </p>
        ) : null}
        <ReasoningChainCollapsible
          chain={turn.steps}
          activeSteps={turn.activeSteps}
          toolCallsMade={turn.toolCalls}
          reasoningText={turn.reasoning}
          isStreaming={turn.status === "running"}
        />
        <AnswerSources hits={turn.hits} />
        {clarification && turn.status !== "running" ? (
          <div className="flex flex-col gap-2">
            <p className="text-sm text-foreground">{clarification.question}</p>
            <QuestionButtons
              title="Answers to choose from"
              questions={clarification.options ?? []}
              onChoose={onAsk}
              disabled={!canAsk}
            />
          </div>
        ) : null}
        {last && turn.status !== "running" ? (
          <QuestionButtons
            title="Follow-up questions"
            questions={turn.followUps}
            onChoose={onAsk}
            disabled={!canAsk}
          />
        ) : null}
      </article>
    </li>
  );
}

/**
 * The turns of a conversation, oldest first: each question, then its answer
 * with the documents it came from and the questions that follow it.
 */
export function AskTurns({
  turns,
  onAsk,
  canAsk,
}: {
  turns: AskTurn[];
  /** Asks a question the answer offers: a follow-up, or an answer to a question it asked back. */
  onAsk: (question: string) => void;
  /** False while a question runs or the page cannot ask. */
  canAsk: boolean;
}) {
  return (
    <ol aria-label="Conversation" className="flex flex-col divide-y divide-border">
      {turns.map((turn, at) => (
        <Turn
          key={turn.id}
          turn={turn}
          last={at === turns.length - 1}
          onAsk={onAsk}
          canAsk={canAsk}
        />
      ))}
    </ol>
  );
}
