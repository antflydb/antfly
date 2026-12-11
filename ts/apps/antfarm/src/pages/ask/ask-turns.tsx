import {
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
  Progress,
  Skeleton,
} from "@antfly/design-system";
import type { GenerationConfidence } from "@antfly/sdk";
import { ChevronRight } from "lucide-react";
import { useId } from "react";
import { MessageResponse } from "@/components/ai-elements/message";
import { ReasoningChainCollapsible } from "@/components/playground/ReasoningChainCollapsible";
import { ASK_STOPPED, type AskTurn, answerSource, formatPercent, turnDuration } from "@/lib/ask";
import { formatScore, hitPreview, type SearchHit } from "@/lib/search";

/** A link to a document's own address, opened in a new tab. */
export function SourceLink({ href, children }: { href: string; children: string }) {
  return (
    <a
      className="text-primary underline-offset-4 hover:underline"
      href={href}
      target="_blank"
      rel="noopener noreferrer"
    >
      {children}
    </a>
  );
}

/**
 * One document an answer came from: its title, a link to its own address
 * when it has one, its key and its score, and a line of what it holds.
 */
export function AnswerSource({ hit }: { hit: SearchHit }) {
  const { title, href } = answerSource(hit);
  const preview = hitPreview(hit);
  const score = formatScore(hit._score);
  const name = title ?? hit._id;
  return (
    <div className="flex min-w-0 flex-col gap-0.5 text-sm">
      <span className="flex min-w-0 flex-wrap items-baseline gap-x-3">
        <span className="min-w-0 break-words text-foreground">
          {href ? <SourceLink href={href}>{name}</SourceLink> : name}
        </span>
        {title ? <span className="break-all font-mono text-xs">{hit._id}</span> : null}
        {score ? <span className="text-xs text-muted-foreground">Score {score}</span> : null}
      </span>
      {preview && preview !== title ? (
        <span className="text-muted-foreground">{preview}</span>
      ) : null}
    </div>
  );
}

/** The documents an answer came from, in a list that opens. */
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
          {hits.map((hit, at) => (
            // biome-ignore lint/suspicious/noArrayIndexKey: a document can be cited twice
            <li key={`${hit._id}-${at}`} className="py-2">
              <AnswerSource hit={hit} />
            </li>
          ))}
        </ol>
      </CollapsibleContent>
    </Collapsible>
  );
}

/** How sure the model is of its answer and of the documents it read, each as a bar and a number. */
export function AnswerConfidence({ confidence }: { confidence: GenerationConfidence }) {
  const rows = [
    { label: "Confidence in the answer", value: confidence.generation_confidence },
    { label: "Relevance of the context", value: confidence.context_relevance },
  ];
  return (
    <dl className="flex flex-col gap-1.5 text-xs" data-slot="answer-confidence">
      {rows.map((row) => (
        <div key={row.label} className="flex flex-wrap items-center gap-x-3 gap-y-1">
          <dt className="w-44 text-muted-foreground">{row.label}</dt>
          <dd className="flex items-center gap-2">
            <Progress
              value={Math.round(row.value * 100)}
              aria-label={row.label}
              className="h-1.5 w-28"
            />
            <span className="tabular-nums text-foreground">{formatPercent(row.value)}</span>
          </dd>
        </div>
      ))}
    </dl>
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

/** How the question was classified, and why. */
export function ClassificationLine({ turn }: { turn: AskTurn }) {
  const { classification } = turn;
  if (!classification) return null;
  return (
    <p className="text-xs text-muted-foreground">
      {`Classified as ${[classification.strategy, classification.semantic_mode].filter(Boolean).join(", ")}.`}
      {classification.reasoning ? ` ${classification.reasoning}` : ""}
    </p>
  );
}

/** Which generator answered, and how long it took. */
export function AnsweredBy({ turn }: { turn: AskTurn }) {
  if (turn.status === "running" || !turn.generator) return null;
  const took = turnDuration(turn);
  return (
    <p className="text-xs text-muted-foreground">
      {`Answered by ${turn.generator}${took ? ` in ${took}` : ""}.`}
    </p>
  );
}

/** The steps the model took, its tool calls and its reasoning. */
export function AnswerSteps({ turn }: { turn: AskTurn }) {
  return (
    <ReasoningChainCollapsible
      chain={turn.steps}
      activeSteps={turn.activeSteps}
      toolCallsMade={turn.toolCalls}
      reasoningText={turn.reasoning}
      isStreaming={turn.status === "running"}
    />
  );
}

/**
 * The answer of one turn of Ask, under the question the template draws: the
 * text, which model answered it, how the question was classified, how sure
 * the model is, the steps it took, the documents it came from, a question it
 * asks back, and on the last turn the questions that follow it.
 */
export function AskAnswer({
  turn,
  last,
  onAsk,
  canAsk,
}: {
  turn: AskTurn;
  last: boolean;
  /** Asks a question the answer offers: a follow-up, or an answer to a question it asked back. */
  onAsk: (question: string) => void;
  /** False while a question runs or the page cannot ask. */
  canAsk: boolean;
}) {
  const { confidence, clarification } = turn;
  const ended = turn.status !== "running";
  return (
    <div className="flex min-w-0 flex-col gap-3" data-slot="ask-answer">
      <AnswerText turn={turn} />
      {turn.status === "stopped" ? (
        <p className="text-xs text-muted-foreground">{ASK_STOPPED}</p>
      ) : null}
      {turn.status === "failed" ? (
        <p className="text-xs text-muted-foreground">This answer is incomplete.</p>
      ) : null}
      <AnsweredBy turn={turn} />
      <ClassificationLine turn={turn} />
      {confidence && ended ? <AnswerConfidence confidence={confidence} /> : null}
      <AnswerSteps turn={turn} />
      <AnswerSources hits={turn.hits} />
      {clarification && ended ? (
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
      {last && ended ? (
        <QuestionButtons
          title="Follow-up questions"
          questions={turn.followUps}
          onChoose={onAsk}
          disabled={!canAsk}
        />
      ) : null}
    </div>
  );
}
