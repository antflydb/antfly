"use client";

import { ChevronRight } from "lucide-react";
import {
  createContext,
  type FormEvent,
  type KeyboardEvent,
  type MouseEvent,
  type ReactNode,
  useContext,
  useEffect,
  useId,
  useRef,
  useState,
} from "react";
import {
  DashboardPageActions,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
} from "@/components/compound/dashboard-page";
import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Message, MessageContent, MessageGroup } from "@/components/ui/message";
import {
  MessageScroller,
  MessageScrollerContent,
  MessageScrollerItem,
  MessageScrollerProvider,
  MessageScrollerViewport,
} from "@/components/ui/message-scroller";
import { Spinner } from "@/components/ui/spinner";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { cn } from "@/lib/utils";
import { type PageCrumb, usePublishPageBreadcrumb } from "./breadcrumb";
import { CodeValue, useCopy } from "./copy-value";
import { PageError } from "./page-error";
import {
  ActionButton,
  type MenuAction,
  MoreMenu,
  type PageAction,
  PageColumn,
  PageNotice,
  readSections,
  type SectionName,
} from "./page-parts";
import { ConsoleLink as Link, useConsole } from "./provider";
import { TableSkeleton } from "./skeletons";
import { StatusLabel, type StatusValue } from "./status-label";

/**
 * How the two regions of a workbench are laid out. "beside" puts the request
 * beside the result where the content area is wide enough, and stacks them
 * below that width. "stacked" is for a request that needs the full width, such
 * as a statement editor. "conversation" puts the turns first and the request
 * under them.
 */
export type WorkbenchLayout = "beside" | "stacked" | "conversation";

/** A named input a person can load into the request. */
export interface WorkbenchSample {
  /** The name of the sample: "Legal contract". */
  name: string;
  /** One line saying what it holds. Needed when there are several samples. */
  description?: string;
  /** Fills the request in. It does not run it. */
  onSelect: () => void;
}

/** What the sections need from the page around them. */
interface Workbench {
  running: boolean;
  /** Runs the request again after a failure, and moves the focus to the run button. */
  onRetry: () => void;
  layout: WorkbenchLayout;
  samples: WorkbenchSample[];
  /** Counts the resets of the page. A reset lets the previous result go at once. */
  resets: number;
  /**
   * True for a workbench that runs as the person types. Its runs follow one
   * another, so only a run that has settled is announced.
   */
  quiet: boolean;
}

const WorkbenchContext = createContext<Workbench | null>(null);

/** The view the template adds after a page's own: the request and the response as data. */
const RAW_VIEW = "raw";
/** The view of a result that names no views of its own, beside "Raw". */
const RESULT_VIEW = "result";

/** A label that names the action and the noun has at least two words. */
function namesActionAndNoun(label: string): boolean {
  return label.trim().split(/\s+/).length >= 2;
}

export interface WorkbenchRequestProps {
  /**
   * What is set once and then left alone. It sits in a closed "Options" group
   * after the fields, and keeps its values while the group is closed. Anything
   * a person changes while experimenting is a field, and always visible.
   */
  options?: ReactNode;
  /**
   * The thing the workbench runs against, shown after the fields: the items
   * of an eval set. `edit` opens that noun's own page, where it is changed.
   */
  against?: { title: string; edit: { label: string; href: string }; children: ReactNode };
  /** The fields of the request. */
  children: ReactNode;
}

/** The request of a workbench: one form. The template draws the run control after it. */
export function WorkbenchRequest({
  options,
  against,
  children,
}: WorkbenchRequestProps): React.JSX.Element {
  const layout = useContext(WorkbenchContext)?.layout ?? "stacked";
  const againstId = useId();
  const [optionsOpen, setOptionsOpen] = useState(false);
  return (
    <div
      className={cn(
        "flex w-full min-w-0 flex-col gap-4",
        // Beside the result the region sets the width. Stacked under the
        // breakpoint, the fields keep the width a form reads well at.
        layout === "beside" && "max-w-2xl @min-[60rem]:max-w-none",
        // A conversation is read at one width: its turns and its request
        // keep to it, from the left edge every page shares.
        layout === "conversation" && "max-w-3xl"
      )}
      data-slot="workbench-request"
    >
      {children}
      {against ? (
        <section
          aria-labelledby={againstId}
          className="flex min-w-0 flex-col gap-2"
          data-slot="workbench-against"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h2 id={againstId} className="font-sans text-sm font-medium text-foreground">
              {against.title}
            </h2>
            <Button asChild variant="outline" size="sm">
              <Link href={against.edit.href}>{against.edit.label}</Link>
            </Button>
          </div>
          {against.children}
        </section>
      ) : null}
      {options ? (
        <Collapsible
          open={optionsOpen}
          onOpenChange={setOptionsOpen}
          className="flex w-full min-w-0 flex-col items-start gap-4"
          data-slot="workbench-options"
        >
          <CollapsibleTrigger asChild>
            <Button type="button" variant="outline" size="sm">
              <ChevronRight
                aria-hidden="true"
                className={cn("transition-transform", optionsOpen && "rotate-90")}
              />
              Options
            </Button>
          </CollapsibleTrigger>
          {/* A closed group keeps its fields, so their values stay part of the request. */}
          <CollapsibleContent
            forceMount
            className="flex w-full min-w-0 flex-col gap-4 data-[state=closed]:hidden"
          >
            {options}
          </CollapsibleContent>
        </Collapsible>
      ) : null}
    </div>
  );
}
WorkbenchRequest.consoleSection = "workbench-request" as SectionName;

/** The ways one result can be drawn, with the one that is chosen. */
export interface WorkbenchViews {
  /** The chosen view, as the address names it. */
  value: string;
  /**
   * The views, in order. The first is a table or text, or a drawing made for
   * the purpose. A table or text view is among them either way.
   */
  options: Array<{ value: string; label: string }>;
  /** The address of this workbench with a view chosen. */
  hrefFor: (value: string) => string;
}

/** The parts of a result that comes in several, with the one that is shown. */
export interface WorkbenchParts extends WorkbenchViews {
  /** Names what a part is, for the control: "Image". */
  label: string;
}

/** A short fact about what ran: a label and a value, or a label and a status. */
export type WorkbenchFact = { label: string } & (
  | { value: string; status?: never }
  | { status: StatusValue; value?: never }
);

/** The facts of what ran, in the order the result bar shows them. */
export interface WorkbenchRan {
  /** How many came back: `{ label: "Documents", value: "12" }`. */
  count?: WorkbenchFact;
  /** Which model ran. */
  model?: string;
  /** The time taken, as it is read: "31 ms". */
  time?: string;
  /** At most three facts of the page's own, shown after those. */
  more?: WorkbenchFact[];
}

/** One turn of an exchange: what the person asked, and the answer to it. */
export interface WorkbenchTurn {
  /** Tells the turn from the others. */
  id: string;
  /** What the person asked, as they wrote it. */
  asked: ReactNode;
  /**
   * The answer, with whatever the page shows under it (its sources, its
   * steps). Left out until some of it has arrived.
   */
  answer?: ReactNode;
}

/** One earlier run held beside the next. */
export interface WorkbenchKeep {
  /** One line that sums up the request of the result that is shown. */
  request: string;
  /** The run that is kept, or null when none is. */
  kept: { request: string; summary?: string; children: ReactNode } | null;
  /** Keeps the result that is shown. */
  onKeep: () => void;
  /** Lets the kept run go. */
  onStop: () => void;
}

export interface WorkbenchResultProps {
  /** Names the section. Defaults to "Result". */
  title?: string;
  /**
   * One line about the result that is shown: "12 documents in 3 ms". It is
   * also what is announced when the result arrives. With `ran`, the line is
   * announced and the facts are what is shown.
   */
  summary?: string;
  /** The facts of what ran, at the start of the result bar. */
  ran?: WorkbenchRan;
  /** One sentence saying what running shows. It is shown until the first run. */
  before: string;
  /**
   * Set when the request returned nothing: one sentence, shown in place of the
   * result. An empty string is no sentence. In an exchange the earlier turns
   * stay above it.
   */
  empty?: string | null;
  /**
   * Set when the request failed. The alert and a retry, which runs the request
   * again, are shown, and the previous result stays under them.
   */
  error?: {
    title: string;
    message?: string;
    /**
     * The server's own message for a refused or failed request, shown as data
     * in a code block under the alert.
     */
    data?: { label: string; value: string };
    /**
     * True when it is not known whether the failed request was applied, as
     * for a statement whose answer did not arrive. The alert then has no
     * retry, since asking again could apply the request twice.
     */
    unconfirmed?: boolean;
    /**
     * Runs again the step that failed, when that is not the run: "Rerank
     * results" after "Search documents". Without it the retry runs the request.
     */
    onRetry?: () => void;
  } | null;
  /**
   * The shape of the result, shown while the request runs and there is no
   * previous result. Defaults to table rows.
   */
  skeleton?: ReactNode;
  /**
   * True when the result arrives in parts and `children` holds the parts that
   * have arrived. They are then shown while the request runs.
   */
  partial?: boolean;
  /**
   * The view control. It changes only how the same result is drawn, and the
   * chosen view is kept in the address.
   */
  views?: WorkbenchViews;
  /**
   * The request as it is sent and, after a run, the response as it arrived.
   * The template adds "Raw" as the last view and draws both as code. Give the
   * request whenever the form holds one, so it can be read before it is sent.
   * With `views`, the page keeps "raw" in the address as it keeps its own.
   * `equivalents` are the same request written another way (the statement a
   * query is equal to), shown after the request, each under its label and
   * with an optional line saying how it differs. The label is written as its
   * copy button reads it after "Copy": "SQL" reads "Copy SQL".
   */
  raw?: {
    request?: string | null;
    response?: string | null;
    equivalents?: Array<{ label: string; value: string; note?: string }>;
  };
  /** Which part of a result in several parts is shown. A second control, under the bar. */
  parts?: WorkbenchParts;
  /**
   * Controls that filter the result that is shown without a run, such as a
   * lowest score. They sit under the result bar.
   */
  refine?: ReactNode;
  /** "Copy {noun}", the first action on the result. */
  copy?: { label: string; value: string };
  /** At most three actions of the page's own on the result, after the copy. */
  actions?: PageAction[];
  /**
   * "Keep for comparison": one earlier run held beside the next, each under
   * one line that sums up its request, until "Stop comparing".
   */
  keep?: WorkbenchKeep;
  /**
   * Set while an action adds to the result in place: one sentence, such as
   * "Adding the neighbors of ada." The result stays as it is drawn.
   */
  extending?: string | null;
  /**
   * Set when the result is an exchange, such as a conversation with a model.
   * The earlier turns stay while the request runs, and "Clear conversation"
   * empties it. With `turns` the template draws the list of turns and the page
   * gives what each one holds, and `children` are left out. Without `turns`
   * the page draws the turns itself, as `children`.
   */
  conversation?: { onClear: () => void; turns?: WorkbenchTurn[] };
  /** The result. Left out until there is one, and when `conversation.turns` is given. */
  children?: ReactNode;
}

/** The fewest and most views a page gives a view control. */
const VIEW_LIMITS = { min: 2, max: 4 };
/** The most facts and actions of its own a page adds to a result bar. */
const BAR_LIMIT = 3;

/** How long a result the page took away is still shown, in case a run is about to start. */
const RELEASE_MS = 150;

/** What is shown of a run: the result with the line and the facts that belong to it. */
interface Shown {
  children: ReactNode;
  summary?: string;
  ran?: WorkbenchRan;
  /** The copy of that result, so it can still be copied while it stands in. */
  copy?: { label: string; value: string };
}

function Fact({ fact }: { fact: WorkbenchFact }): React.JSX.Element {
  return (
    // A value with no space in it, such as a model's name with its revision, breaks anywhere.
    <div className="flex min-w-0 items-baseline gap-1.5">
      <dt className="shrink-0 text-muted-foreground">{fact.label}</dt>
      <dd className="min-w-0 font-medium text-foreground tabular-nums [overflow-wrap:anywhere]">
        {fact.status ? <StatusLabel {...fact.status} /> : fact.value}
      </dd>
    </div>
  );
}

/** One turn: what was asked at the end of the line, and the answer under it. */
function Turn({ turn }: { turn: WorkbenchTurn }): React.JSX.Element {
  const answered = turn.answer !== null && turn.answer !== undefined && turn.answer !== false;
  return (
    <MessageGroup className="gap-3" data-slot="workbench-turn">
      <Message align="end">
        <MessageContent>
          <div
            className="max-w-[85%] rounded-lg bg-muted px-3 py-2 whitespace-pre-wrap text-foreground"
            data-slot="workbench-turn-asked"
          >
            <span className="sr-only">Asked: </span>
            {turn.asked}
          </div>
        </MessageContent>
      </Message>
      {answered ? (
        <Message>
          <MessageContent>
            <div className="min-w-0" data-slot="workbench-turn-answer">
              <span className="sr-only">Answer: </span>
              {turn.answer}
            </div>
          </MessageContent>
        </Message>
      ) : null}
    </MessageGroup>
  );
}

/**
 * The turns of a conversation layout. They scroll in a region of their own
 * that follows the newest turn, unless the person has scrolled away from the
 * end to read an earlier one. The request stays in view under it.
 */
function TurnScroller({
  list,
  children,
}: {
  /** True when the children are the turns themselves, one item each. */
  list: boolean;
  children: ReactNode;
}): React.JSX.Element {
  return (
    <MessageScrollerProvider autoScroll>
      <MessageScroller className="h-auto">
        <MessageScrollerViewport
          aria-label="Turns"
          className="h-auto max-h-[max(16rem,calc(100svh-30rem))]"
        >
          {/* The result announces what changes, so the turns are not a second live region. */}
          <MessageScrollerContent role={list ? "list" : "none"} className="gap-6">
            {children}
          </MessageScrollerContent>
        </MessageScrollerViewport>
      </MessageScroller>
    </MessageScrollerProvider>
  );
}

/** The list of turns the template draws from `conversation.turns`. */
function Turns({
  turns,
  follows,
}: {
  turns: WorkbenchTurn[];
  follows: boolean;
}): React.JSX.Element {
  if (follows) {
    return (
      <TurnScroller list>
        {turns.map((turn) => (
          <MessageScrollerItem key={turn.id} messageId={turn.id} role="listitem">
            <Turn turn={turn} />
          </MessageScrollerItem>
        ))}
      </TurnScroller>
    );
  }
  return (
    <ol className="flex min-w-0 flex-col gap-6" data-slot="workbench-turns">
      {turns.map((turn) => (
        <li key={turn.id} className="min-w-0">
          <Turn turn={turn} />
        </li>
      ))}
    </ol>
  );
}

function factsOf(ran: WorkbenchRan | undefined): WorkbenchFact[] {
  if (!ran) return [];
  return [
    ...(ran.count ? [ran.count] : []),
    ...(ran.model ? [{ label: "Model", value: ran.model }] : []),
    ...(ran.time ? [{ label: "Time", value: ran.time }] : []),
    ...(ran.more ?? []),
  ];
}

function ViewControl({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: string;
  options: Array<{ value: string; label: string }>;
  onChange: (value: string) => void;
}): React.JSX.Element {
  return (
    <ToggleGroup
      type="single"
      variant="outline"
      size="sm"
      aria-label={label}
      value={value}
      // The view changes in place and the control keeps the focus.
      onValueChange={(next) => {
        if (next && next !== value) onChange(next);
      }}
    >
      {options.map((option) => (
        <ToggleGroupItem key={option.value} value={option.value}>
          {option.label}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}

/**
 * The result of a workbench. Its bar has one order: the facts of what ran,
 * the view control, then the actions on the result. Under it stands what
 * running will show, a skeleton, the failure, the sentence for nothing
 * returned, or the result. The previous result stays, marked, while the next
 * run loads and under a failure. What changes is announced through a region
 * that is always there.
 */
export function WorkbenchResult({
  title = "Result",
  summary,
  ran,
  before,
  empty,
  error,
  skeleton,
  partial = false,
  views,
  raw,
  parts,
  refine,
  copy,
  actions = [],
  keep,
  extending,
  conversation,
  children: drawn,
}: WorkbenchResultProps): React.JSX.Element {
  const workbench = useContext(WorkbenchContext);
  if (!workbench) {
    throw new Error("WorkbenchResult is a section of WorkbenchPage. See DESIGN.md.");
  }
  const ownViews = views?.options ?? [];
  const fewest = raw ? 1 : VIEW_LIMITS.min;
  if (views && (ownViews.length < fewest || ownViews.length > VIEW_LIMITS.max)) {
    throw new Error(
      `A result's view control offers ${VIEW_LIMITS.min} to ${VIEW_LIMITS.max} views. See DESIGN.md.`
    );
  }
  if (raw && ownViews.some((option) => option.value === RAW_VIEW || option.label === "Raw")) {
    throw new Error('The "Raw" view is the template\'s own, and it is the last. See DESIGN.md.');
  }
  if (
    views &&
    !ownViews.some((option) => option.value === views.value) &&
    !(raw && views.value === RAW_VIEW)
  ) {
    throw new Error("A result's chosen view is one of its views. See DESIGN.md.");
  }
  if (parts && parts.options.length < 2) {
    throw new Error("A selector for the part shown offers at least two parts. See DESIGN.md.");
  }
  if (parts && !parts.options.some((option) => option.value === parts.value)) {
    throw new Error("A result's chosen part is one of its parts. See DESIGN.md.");
  }
  if (copy && !/^Copy \S/.test(copy.label)) {
    throw new Error('The copy of a result is named "Copy {noun}". See DESIGN.md.');
  }
  if (actions.length > BAR_LIMIT || actions.some((action) => /^copy\b/i.test(action.label))) {
    throw new Error(
      `A result bar holds "Copy {noun}" first, then at most ${BAR_LIMIT} actions of the page's own. See DESIGN.md.`
    );
  }
  if ((ran?.more?.length ?? 0) > BAR_LIMIT) {
    throw new Error(
      `A result bar holds at most ${BAR_LIMIT} facts of the page's own. See DESIGN.md.`
    );
  }
  if (keep && conversation) {
    throw new Error("An exchange is not kept for comparison. See DESIGN.md.");
  }
  if (keep?.kept && (!keep.kept.request.trim() || !keep.request.trim())) {
    throw new Error(
      "A comparison shows each run under one line that sums up its request. See DESIGN.md."
    );
  }
  const { running, onRetry, layout, samples, resets } = workbench;
  // A conversation layout follows new turns, through the message scroller.
  const follows = layout === "conversation";
  const turns = conversation?.turns;
  let children: ReactNode = drawn;
  if (turns) {
    children = turns.length > 0 ? <Turns turns={turns} follows={follows} /> : undefined;
  } else if (follows && drawn !== null && drawn !== undefined && drawn !== false) {
    children = (
      <TurnScroller list={false}>
        <MessageScrollerItem>{drawn}</MessageScrollerItem>
      </TurnScroller>
    );
  }
  const { navigate } = useConsole();
  const headingId = useId();
  const staleId = useId();
  const requestId = useId();
  const responseId = useId();
  // A result with no views of its own keeps the choice between it and "Raw" on the page.
  const [ownView, setOwnView] = useState(RESULT_VIEW);
  const failed = !!error;
  const hasResult = children !== null && children !== undefined && children !== false;
  // The parts that have arrived, and the turns of an exchange, belong to the run on the page.
  const ofThisRun = hasResult && (partial || !!conversation);
  const nothing = !running && !failed && !!empty;

  // The result of the last run that ended well. It stands in while the next
  // run loads and under a failure. A page that takes its result away while
  // nothing runs lets it go, after a moment: a page often clears its result
  // one render before it says that the next request is running.
  const last = useRef<Shown | null>(null);
  const [, setReleased] = useState(0);
  // A reset and "Clear conversation" are the person taking the result away.
  // Until the next run, the result is what the page gives and nothing else.
  const seenResets = useRef(resets);
  const takenAway = useRef(false);
  if (seenResets.current !== resets) {
    seenResets.current = resets;
    takenAway.current = true;
    last.current = null;
  }
  const given: Shown | null = hasResult ? { children, summary, ran, copy } : null;
  const idle = !running && !failed;
  const previous = takenAway.current && idle ? null : last.current;
  const shown: Shown | null = nothing ? (conversation ? given : null) : (given ?? previous);
  const letsGo = idle && !nothing && !hasResult && previous !== null;
  useEffect(() => {
    if (!idle) {
      takenAway.current = false;
      return;
    }
    if (nothing || (takenAway.current && !given)) last.current = null;
    else if (given) last.current = given;
  });
  useEffect(() => {
    if (!letsGo) return;
    const timer = setTimeout(() => {
      last.current = null;
      setReleased((count) => count + 1);
    }, RELEASE_MS);
    return () => clearTimeout(timer);
  }, [letsGo]);
  const stale = shown !== null && (running || failed) && !ofThisRun;
  // The result on screen is what is copied, the previous one while it stands in.
  const shownCopy = hasResult ? copy : shown?.copy;
  const { copied, copy: copyResult } = useCopy(shownCopy?.value ?? "");

  const rawRequest = raw?.request || null;
  const rawResponse = raw?.response || null;
  const viewOptions = raw
    ? [
        ...(views ? ownViews : [{ value: RESULT_VIEW, label: "Result" }]),
        { value: RAW_VIEW, label: "Raw" },
      ]
    : ownViews;
  const view = views ? views.value : ownView;
  const showsRaw = !!raw && view === RAW_VIEW;
  // The view can be chosen with a result on the page, and before the first
  // run when the form holds a request, so the request can be read first.
  const showsViews = viewOptions.length > 0 && (shown !== null || rawRequest !== null);
  const showsBody = shown !== null && !showsRaw;

  // A request that returned nothing still shows what ran: a count of zero and the time.
  const facts = factsOf(shown?.ran ?? (nothing ? ran : undefined));
  const line = shown?.summary;

  const controls =
    showsViews ||
    (showsBody && (shownCopy || keep || actions.length > 0)) ||
    (conversation && hasResult) ? (
      <div className="flex flex-wrap items-center gap-2" data-slot="workbench-result-controls">
        {showsViews ? (
          <ViewControl
            label={`${title} view`}
            value={view}
            options={viewOptions}
            onChange={(next) => {
              // The address is replaced, so a view is not a step back in the history.
              if (views) navigate(views.hrefFor(next), { replace: true });
              else setOwnView(next);
            }}
          />
        ) : null}
        {showsBody && shownCopy ? (
          <Button type="button" variant="outline" size="sm" onClick={copyResult}>
            {copied ? "Copied" : shownCopy.label}
          </Button>
        ) : null}
        {showsBody && keep ? (
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={keep.kept ? keep.onStop : keep.onKeep}
            // A result that is out of date is not kept as the run it is not.
            disabled={!keep.kept && stale}
          >
            {keep.kept ? "Stop comparing" : "Keep for comparison"}
          </Button>
        ) : null}
        {showsBody
          ? actions.map((action) => (
              <ActionButton key={action.label} action={action} variant="outline" size="sm" />
            ))
          : null}
        {conversation && hasResult ? (
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => {
              takenAway.current = true;
              conversation.onClear();
            }}
            disabled={running}
          >
            Clear conversation
          </Button>
        ) : null}
      </div>
    ) : null;

  const alert = error ? (
    <PageError
      title={error.title}
      message={error.message}
      data={error.data}
      onRetry={error.onRetry ?? onRetry}
      noRetry={error.unconfirmed}
    />
  ) : null;

  let after: ReactNode = null;
  if (running) {
    // A skeleton stands only where no result does. An exchange shows it under the turns.
    if (!partial && (shown === null || !!conversation)) {
      after = skeleton ?? <TableSkeleton rows={3} />;
    }
  } else if (!failed && !nothing && shown === null && !showsRaw) {
    after = (
      <div className="flex flex-col gap-4" data-slot="workbench-before">
        <p className="text-sm text-muted-foreground">{before}</p>
        {samples.length > 0 ? (
          <ul aria-label="Samples" className="flex flex-col divide-y divide-border border-y">
            {samples.map((sample) => (
              <li key={sample.name} className="flex flex-wrap items-center gap-x-3 gap-y-1 py-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={sample.onSelect}
                  aria-label={`Load sample: ${sample.name}`}
                >
                  {sample.name}
                </Button>
                {sample.description ? (
                  <span className="text-sm text-muted-foreground">{sample.description}</span>
                ) : null}
              </li>
            ))}
          </ul>
        ) : null}
      </div>
    );
  }

  const rawPanel = showsRaw ? (
    <div className="flex min-w-0 flex-col gap-4" data-slot="workbench-raw">
      {rawRequest ? (
        <div className="flex min-w-0 flex-col gap-1.5">
          <p id={requestId} className="text-sm font-medium text-foreground">
            Request
          </p>
          <CodeValue
            value={rawRequest}
            label="Request"
            labelledBy={requestId}
            tall={layout === "stacked"}
          />
        </div>
      ) : (
        <p className="text-sm text-muted-foreground">
          The request is shown here once the form holds one.
        </p>
      )}
      {rawRequest
        ? (raw?.equivalents ?? []).map((equivalent, at) => (
            <div key={equivalent.label} className="flex min-w-0 flex-col gap-1.5">
              <p id={`${requestId}-${at}`} className="text-sm font-medium text-foreground">
                {equivalent.label}
              </p>
              {equivalent.note ? (
                <p className="text-xs text-muted-foreground">{equivalent.note}</p>
              ) : null}
              <CodeValue
                value={equivalent.value}
                label={equivalent.label}
                labelledBy={`${requestId}-${at}`}
                copyName={equivalent.label}
              />
            </div>
          ))
        : null}
      {rawResponse ? (
        <div className="flex min-w-0 flex-col gap-1.5">
          <p id={responseId} className="text-sm font-medium text-foreground">
            Response
          </p>
          <CodeValue
            value={rawResponse}
            label="Response"
            labelledBy={responseId}
            tall={layout === "stacked"}
          />
        </div>
      ) : null}
    </div>
  ) : null;

  // What is announced. An alert announces itself.
  let announcement: ReactNode = null;
  if (running) {
    announcement =
      stale && !workbench.quiet ? (
        <span className="sr-only">Running. The result shown is from the previous run.</span>
      ) : null;
  } else if (failed) announcement = null;
  else if (nothing) announcement = <p className="text-sm text-muted-foreground">{empty}</p>;
  else if (extending) announcement = <span className="sr-only">{extending}</span>;
  else if (hasResult) {
    announcement = (
      <span className="sr-only">
        {summary || "The result is shown."}
        {keep?.kept ? " The kept run is shown beside it." : ""}
      </span>
    );
  }

  return (
    <section
      aria-labelledby={headingId}
      aria-busy={running || !!extending || undefined}
      className={cn(
        "@container flex min-w-0 flex-col gap-4",
        // The bar lines up with the other layouts. What is read keeps to the reading width.
        follows && "[&>:not([data-slot=workbench-result-bar])]:max-w-3xl",
        // Beside a request that is longer than the window, a short result
        // stays in view while the request scrolls.
        layout === "beside" &&
          "@min-[60rem]:sticky @min-[60rem]:top-[var(--console-sticky-top,1rem)]"
      )}
      data-slot="workbench-result"
    >
      <div
        className="flex flex-wrap items-end justify-between gap-x-4 gap-y-2"
        data-slot="workbench-result-bar"
      >
        <div className="flex min-w-0 flex-col gap-1">
          <h2 id={headingId} className="font-sans text-base font-medium text-foreground">
            {title}
          </h2>
          {facts.length > 0 ? (
            <dl className="flex flex-wrap gap-x-5 gap-y-1 text-sm" data-slot="workbench-facts">
              {facts.map((fact) => (
                <Fact key={fact.label} fact={fact} />
              ))}
            </dl>
          ) : line && !ran ? (
            <p className="max-w-2xl text-sm text-muted-foreground">{line}</p>
          ) : null}
        </div>
        {controls}
      </div>
      {/* Every part below keeps its place, so the result stays mounted as the states change. */}
      {conversation ? null : alert}
      {stale ? (
        <p id={staleId} className="text-xs text-muted-foreground" data-slot="workbench-stale">
          {failed
            ? "The result below is from the previous run."
            : "This result is from the previous run. The next one is loading."}
        </p>
      ) : null}
      {showsBody && parts ? (
        <ViewControl
          label={parts.label}
          value={parts.value}
          options={parts.options}
          onChange={(next) => navigate(parts.hrefFor(next), { replace: true })}
        />
      ) : null}
      {showsBody && refine ? (
        <div className="flex flex-wrap items-end gap-4" data-slot="workbench-refine">
          {refine}
        </div>
      ) : null}
      {extending ? (
        <p
          className="flex items-center gap-2 text-sm text-muted-foreground"
          data-slot="workbench-extending"
        >
          <Spinner aria-hidden="true" />
          {extending}
        </p>
      ) : null}
      <div
        className={cn(
          "grid min-w-0 grid-cols-1 gap-6",
          !showsBody && "hidden",
          keep?.kept && showsBody && "@min-[34rem]:grid-cols-2"
        )}
        data-slot="workbench-comparison"
      >
        {keep?.kept && showsBody ? (
          <section aria-label="Kept run" className="flex min-w-0 flex-col gap-3">
            <p className="text-sm text-foreground">
              <span className="font-medium">Kept run.</span> {keep.kept.request}
            </p>
            {keep.kept.summary ? (
              <p className="text-sm text-muted-foreground">{keep.kept.summary}</p>
            ) : null}
            {keep.kept.children}
          </section>
        ) : null}
        <div
          {...(keep?.kept && showsBody ? { role: "group", "aria-label": "Latest run" } : {})}
          className={cn(
            "flex min-w-0 flex-col gap-3",
            keep?.kept &&
              showsBody &&
              "border-t border-border pt-6 @min-[34rem]:border-t-0 @min-[34rem]:border-l @min-[34rem]:pt-0 @min-[34rem]:pl-6"
          )}
        >
          {keep?.kept && showsBody ? (
            <p className="text-sm text-foreground">
              <span className="font-medium">Latest run.</span> {keep.request}
            </p>
          ) : null}
          <div
            className={cn("min-w-0", stale && "opacity-60")}
            aria-describedby={stale ? staleId : undefined}
            data-stale={stale || undefined}
            data-slot="workbench-result-body"
          >
            {showsBody ? shown?.children : null}
          </div>
        </div>
      </div>
      {rawPanel}
      {conversation ? alert : null}
      {after}
      {/*
        The live region is here before its words change, so the change is
        announced. It takes no room unless it shows the sentence.
      */}
      <div
        role="status"
        aria-live="polite"
        className={nothing ? undefined : "sr-only"}
        data-slot="workbench-announcement"
      >
        {announcement}
      </div>
    </section>
  );
}
WorkbenchResult.consoleSection = "workbench-result" as SectionName;

/** A step or another way to run, beside the run button. */
export interface WorkbenchStep {
  /** Names the action and the noun: "Rerank results", "Explain statement". */
  label: string;
  onRun: () => void;
  /** True while it runs. The run button then reads "Cancel request". */
  running?: boolean;
  /** What is still needed before it can run, as one sentence. */
  needs?: string | null;
  /**
   * True for a way to run that changes nothing, as a plan does. It stays
   * available while the run button is unavailable, as when a write is not
   * yet resolved. Only for `run.also`.
   */
  changesNothing?: boolean;
}

export interface WorkbenchRun {
  /**
   * Names the action and the noun: "Run search", "Run statement". Left out
   * by a workbench that runs without the button.
   */
  label?: string;
  /**
   * How the workbench runs. "button" is the run button. "change" runs when a
   * field changes, and "typing" as the person types, after a short pause.
   * Both need `request`, and neither has a run button: a status line stands
   * in its place.
   */
  on?: "button" | "change" | "typing";
  /**
   * For a workbench that runs without the button: the one sentence its
   * status line says about how it runs, when the page runs in another way as
   * well ("This page runs as you type, and again every 10 seconds."). Left
   * out, the line says how `on` runs.
   */
  how?: string;
  /**
   * The request the form holds now, as text. A workbench that runs without
   * the button runs when this changes and nothing is needed, once the person
   * has changed something on the page. The request it opens with is not run,
   * unless `onlyReadsServer` is set.
   */
  request?: string;
  /**
   * True when the request only reads the server's own tables and indexes: it
   * sends nothing a person entered to a model, a generator or an inference
   * connection, names no model or connection of its own, and changes
   * nothing. A workbench that runs without the button then also runs the
   * request it opens with, from a link, a reload or the history. Left out,
   * it waits until the person has changed something on the page.
   */
  onlyReadsServer?: boolean;
  /** True while the request runs. The button then reads "Cancel request". */
  running?: boolean;
  /**
   * Shows the button disabled with this one line beside it. A request that
   * is already running can still be canceled.
   */
  unavailableReason?: string;
  /**
   * What is still needed before the request can run, as one sentence:
   * "Enter a statement." While it is set the button is disabled and the
   * sentence is shown beside it. An empty string is nothing needed.
   */
  needs?: string | null;
  /**
   * One line beside the run button that says what running does with the
   * request as it is filled in now: "This runs a semantic search." What is
   * still needed, or why the person may not run, takes its place.
   */
  status?: string | null;
  /**
   * A second named step that needs the result of the first: "Rerank
   * results" after "Search documents". It is held until there is a result.
   */
  next?: WorkbenchStep;
  /**
   * At most two plain buttons that run the same request another way:
   * "Explain statement", "Profile statement". Not given together with `next`.
   */
  also?: WorkbenchStep[];
}

export interface WorkbenchPageProps {
  /** The name of what the page does: "Search", "SQL". */
  title: string;
  /** One line. */
  description?: string;
  /**
   * For a workbench that sits under an object's route: the object and its
   * page. A workbench that is a sidebar item is named by the sidebar.
   */
  parents?: PageCrumb[];
  /**
   * "beside" by default: the request beside the result where the content
   * area is at least 960 pixels wide, and stacked below that, request first.
   */
  layout?: WorkbenchLayout;
  /**
   * The samples "Load sample" offers, in the header. One sample is a plain
   * button. Several are a menu, each with one line saying what it holds.
   * Before the first run the result offers them too.
   */
  samples?: WorkbenchSample[];
  /** "Reset request", in the header. The label names what it resets. */
  reset?: { label: string; onSelect: () => void };
  /** Other actions, as plain buttons. The header holds no solid button. */
  actions?: PageAction[];
  /** The actions that have no button of their own, behind the three-dot button. */
  menu?: MenuAction[];
  run: WorkbenchRun;
  /**
   * Runs the request. Also called by the retry of a failed request, and by
   * Cmd+Enter or Ctrl+Enter anywhere on the page.
   */
  onRun: () => void;
  /** Stops the request that is running. The request stays as it was filled in. */
  onCancel: () => void;
  /**
   * Set when something the workbench needs is missing or turned off. The one
   * sentence and the action that fixes it are shown in place of the request
   * and the result. With `keepsRequest`, for a request that can still be
   * filled in and partly used, they stand above a working request. `details`
   * is what the person needs to act on the sentence, such as the commands
   * that download a model, shown between the sentence and the action.
   */
  missing?: {
    sentence: string;
    action: PageAction;
    keepsRequest?: boolean;
    details?: ReactNode;
  } | null;
  /**
   * Set when what the request is filled in from could not be loaded. The error
   * and a retry are shown in place of the request.
   */
  loadError?: { title: string; message?: string; onRetry: () => void; retrying?: boolean } | null;
  /**
   * Set when the person may not use this workbench. The one sentence is shown
   * in place of everything below the title.
   */
  notice?: string;
  /** Exactly one WorkbenchRequest and one WorkbenchResult. The template orders them. */
  children: ReactNode;
}

/** How long a workbench that runs as the person types waits after the last change. */
const TYPING_PAUSE_MS = 400;

/** Keys that move the focus or hold a modifier, and change nothing in a request. */
const QUIET_KEYS = new Set(["Tab", "Shift", "Control", "Alt", "Meta", "Escape", "CapsLock"]);

/**
 * True when the element with the focus keeps Cmd+Enter or Ctrl+Enter for
 * itself: a link, a button (a select's trigger in the request excepted), and
 * anything inside an open dialog, menu or list of options, or inside a form
 * that is not the request.
 */
function keepsTheShortcut(target: Element, request: HTMLFormElement | null): boolean {
  if (target.closest('[role="dialog"],[role="alertdialog"],[role="menu"],[role="listbox"]')) {
    return true;
  }
  const form = target.closest("form");
  if (form && form !== request) return true;
  if (target.closest("a[href]")) return true;
  const button = target.closest('button,[role="button"],input[type="button"],input[type="submit"]');
  if (button && !(button.getAttribute("role") === "combobox" && request?.contains(button))) {
    return true;
  }
  return false;
}

/**
 * Asking something and reading the answer. Every workbench has the same
 * frame: the header with "Load sample" and "Reset request", the request with
 * the run control at its end, and the result under its bar. The run button is
 * the page's one solid button, and Cmd+Enter or Ctrl+Enter runs the request
 * from anywhere on the page.
 */
export function WorkbenchPage({
  title,
  description,
  parents,
  layout = "beside",
  samples = [],
  reset,
  actions = [],
  menu,
  run,
  onRun,
  onCancel,
  missing,
  loadError,
  notice,
  children,
}: WorkbenchPageProps): React.JSX.Element {
  usePublishPageBreadcrumb(parents ? title : "", parents);
  const sections = readSections(children, "WorkbenchPage", [
    "workbench-request",
    "workbench-result",
  ]);
  const requests = sections.filter((section) => section.name === "workbench-request");
  const results = sections.filter((section) => section.name === "workbench-result");
  if (requests.length !== 1 || results.length !== 1) {
    throw new Error("WorkbenchPage has exactly one request and one result. See DESIGN.md.");
  }
  const on = run.on ?? "button";
  const also = run.also ?? [];
  if (on === "button") {
    if (!run.label || !namesActionAndNoun(run.label)) {
      throw new Error(
        'The run button names the action and the noun, as in "Run search". See DESIGN.md.'
      );
    }
  } else {
    if (run.label || run.next || also.length > 0) {
      throw new Error(
        "A workbench that runs without the button has no run button and no other step. See DESIGN.md."
      );
    }
    if (run.request === undefined) {
      throw new Error(
        "A workbench that runs without the button gives the request it runs on. See DESIGN.md."
      );
    }
  }
  if (run.next && also.length > 0) {
    throw new Error(
      "A workbench has a second step or other ways to run the request, and never both. See DESIGN.md."
    );
  }
  if (also.length > 2) {
    throw new Error(
      "At most two buttons beside the run button run the request another way. See DESIGN.md."
    );
  }
  if ([run.next, ...also].some((step) => step && !namesActionAndNoun(step.label))) {
    throw new Error(
      'A button beside the run button names the action and the noun, as in "Explain statement". See DESIGN.md.'
    );
  }
  if (samples.length > 1 && samples.some((sample) => !sample.description)) {
    throw new Error("Each of several samples has one line saying what it holds. See DESIGN.md.");
  }
  if (reset && !/^Reset \S/.test(reset.label)) {
    throw new Error('The reset names what it resets, as in "Reset request". See DESIGN.md.');
  }
  if ([...actions, ...(menu ?? [])].some((action) => /^load sample/i.test(action.label))) {
    throw new Error(
      '"Load sample" is given as samples, and the template places it. See DESIGN.md.'
    );
  }
  const result = results[0]?.element.props ?? {};
  if (layout === "conversation" && !result.conversation) {
    throw new Error("The result of a conversation layout is an exchange. See DESIGN.md.");
  }
  const resultTurns = (result.conversation as WorkbenchResultProps["conversation"])?.turns;
  const hasResult = resultTurns
    ? resultTurns.length > 0
    : result.children !== null && result.children !== undefined && result.children !== false;

  const stepRunning = run.next?.running === true || also.some((step) => step.running === true);
  const running = run.running === true || stepRunning;
  // An empty string is no reason.
  const needs = run.needs || null;
  // A reason the person may not run does not stop them canceling a run.
  const unavailableReason = running ? null : run.unavailableReason || null;
  const canRun = !running && !needs && !unavailableReason;
  const reasonId = useId();
  const thenId = useId();
  // The page stands in for itself when there is nothing to run.
  const replaced = !!notice || !!loadError || (!!missing && !missing.keepsRequest);

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    // Enter in a field while the request runs does not start a second one.
    if (canRun) onRun();
  };

  // In a conversation Enter sends and Shift+Enter starts a new line. A text
  // area under Options, such as a system prompt, keeps Enter for new lines.
  const handleKeyDown = (event: KeyboardEvent<HTMLFormElement>) => {
    if (layout !== "conversation" || event.key !== "Enter") return;
    if (event.shiftKey || event.metaKey || event.ctrlKey || event.altKey) return;
    if (event.nativeEvent.isComposing || !(event.target instanceof HTMLTextAreaElement)) return;
    if (event.target.closest('[data-slot="workbench-options"]')) return;
    event.preventDefault();
    if (canRun) onRun();
  };

  // Cmd+Enter or Ctrl+Enter runs the request from anywhere on the page, when
  // the run button could be pressed. The key is left alone on a page with no
  // run button, and where the focus has a meaning of its own for it.
  const requestRef = useRef<HTMLFormElement>(null);
  const shortcut = useRef({ canRun, onRun, replaced, on });
  useEffect(() => {
    shortcut.current = { canRun, onRun, replaced, on };
  });
  useEffect(() => {
    const handle = (event: globalThis.KeyboardEvent) => {
      if (event.key !== "Enter" || !(event.metaKey || event.ctrlKey)) return;
      if (event.isComposing || event.defaultPrevented) return;
      const { canRun, replaced, on } = shortcut.current;
      if (replaced || on !== "button" || !canRun) return;
      if (event.target instanceof Element && keepsTheShortcut(event.target, requestRef.current)) {
        return;
      }
      // The key runs the request once, and never submits the form or opens
      // the select that has the focus as well.
      event.preventDefault();
      shortcut.current.onRun();
    };
    // Heard before the control with the focus, which would otherwise take
    // the key for itself: a select opens on Enter.
    document.addEventListener("keydown", handle, { capture: true });
    return () => document.removeEventListener("keydown", handle, { capture: true });
  }, []);

  // A workbench that runs without the button runs when its request changes
  // and nothing is needed: at once for a field, after a pause for typing. It
  // runs only once the person has changed something on the page in this
  // visit, so the request it opens with, from a link, a reload or the
  // history, is not sent by opening the page. A request that only reads the
  // server's own tables and indexes runs as soon as the page opens.
  const automatic = on !== "button" && !replaced && !needs && !run.unavailableReason;
  const request = run.request;
  const onlyReads = run.onlyReadsServer === true;
  const ran = useRef<string | undefined>(onlyReads ? undefined : request);
  const changed = useRef(false);
  const [changes, setChanges] = useState(0);
  const personChanged = () => {
    if (changed.current) return;
    changed.current = true;
    setChanges((count) => count + 1);
  };
  // A page that turns the button back on, and later runs without it again,
  // runs what the form holds at that moment.
  const wasButton = useRef(on === "button");
  useEffect(() => {
    if (on === "button") wasButton.current = true;
    else if (wasButton.current) {
      wasButton.current = false;
      ran.current = undefined;
    }
  }, [on]);
  // biome-ignore lint/correctness/useExhaustiveDependencies: a first change by the person is a reason to look again
  useEffect(() => {
    if (!automatic || request === undefined || ran.current === request) return;
    if (!changed.current && !onlyReads) return;
    const start = () => {
      ran.current = request;
      shortcut.current.onRun();
    };
    if (on === "change") {
      start();
      return;
    }
    const timer = setTimeout(start, TYPING_PAUSE_MS);
    return () => clearTimeout(timer);
  }, [automatic, on, request, changes, onlyReads]);

  // A double click on the run button starts one run and does not stop it:
  // the second click of a double click (its `detail` counts the clicks) is
  // ignored, whether the button reads "Cancel request" by then or not yet.
  const handleRunClick = (event: MouseEvent<HTMLButtonElement>) => {
    if (event.detail > 1) {
      event.preventDefault();
      return;
    }
    if (running) onCancel();
  };

  // The retry of a failed request is taken away when the run starts, so the
  // focus goes to the run button, which stops the run.
  const runRef = useRef<HTMLButtonElement>(null);
  const retried = useRef(false);
  const handleRetry = () => {
    retried.current = true;
    runRef.current?.focus();
    onRun();
  };
  // A run button that was held cannot take the focus until the run has begun.
  // The mark lasts for one render, so a later run does not move the focus.
  useEffect(() => {
    if (!retried.current) return;
    retried.current = false;
    if (running) runRef.current?.focus();
  });

  const reason = unavailableReason ?? (running ? null : needs);
  // What running does now, when nothing holds the button.
  const status = reason || running ? null : run.status || null;
  const statusId = useId();
  // A second step waits for the result of the first.
  const thenReason = run.next
    ? hasResult
      ? run.next.needs || null
      : `"${run.next.label}" needs the result of "${run.label}".`
    : null;

  const stepButton = (step: WorkbenchStep, held: boolean, describedBy?: string) => (
    <Button
      key={step.label}
      type="button"
      variant="outline"
      onClick={step.onRun}
      disabled={held || step.running === true}
      aria-busy={step.running === true || undefined}
      aria-describedby={describedBy}
    >
      {step.running ? <Spinner aria-hidden="true" /> : null}
      {step.label}
    </Button>
  );

  // One button: it runs the request, and stops it while it runs. It is the
  // same element in both states, so it keeps the focus through the change.
  const runControl =
    on === "button" ? (
      <div className="flex flex-col items-start gap-1" data-slot="workbench-run">
        <div className="flex flex-wrap items-center gap-2">
          <Button
            ref={runRef}
            type={running ? "button" : "submit"}
            onClick={handleRunClick}
            disabled={!running && reason !== null}
            aria-describedby={reason ? reasonId : status ? statusId : undefined}
          >
            {running ? "Cancel request" : run.label}
          </Button>
          {run.next
            ? stepButton(
                run.next,
                running || !!unavailableReason || thenReason !== null,
                thenReason && !running ? thenId : undefined
              )
            : null}
          {also.map((step) =>
            stepButton(step, (step.changesNothing ? running || !!needs : !canRun) || !!step.needs)
          )}
        </div>
        {reason ? (
          <p id={reasonId} className="max-w-md text-xs text-muted-foreground">
            {reason}
          </p>
        ) : null}
        {status ? (
          <p
            id={statusId}
            className="max-w-md text-xs text-muted-foreground"
            data-slot="workbench-run-status"
          >
            {status}
          </p>
        ) : null}
        {thenReason && !running ? (
          <p id={thenId} className="max-w-md text-xs text-muted-foreground">
            {thenReason}
          </p>
        ) : null}
      </div>
    ) : (
      // The status line stands where the run button would, and says what the
      // page is doing. As the person types it changes with each pause, so it is
      // not announced: the result announces each run once it has settled.
      <p
        role={on === "typing" ? undefined : "status"}
        className="text-sm text-muted-foreground"
        data-slot="workbench-run"
      >
        {reason ??
          (running
            ? "Running."
            : run.how ||
              (on === "typing"
                ? "This page runs as you type."
                : "This page runs when a field changes."))}
      </p>
    );

  // A reset takes the result away, so the previous result is not kept through it.
  const [resets, setResets] = useState(0);
  const resetting = <Action extends PageAction>(action: Action): Action =>
    action.onSelect && /^Reset\b/.test(action.label)
      ? {
          ...action,
          onSelect: () => {
            personChanged();
            setResets((count) => count + 1);
            action.onSelect?.();
          },
        }
      : action;

  const [onlySample] = samples;
  const loadSample =
    samples.length === 0 ? null : samples.length === 1 && onlySample ? (
      <Button
        type="button"
        variant="outline"
        onClick={() => {
          personChanged();
          onlySample.onSelect();
        }}
      >
        Load sample
      </Button>
    ) : (
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button type="button" variant="outline">
            Load sample
          </Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end" className="max-w-xs">
          {samples.map((sample) => (
            <DropdownMenuItem
              key={sample.name}
              onSelect={() => {
                personChanged();
                sample.onSelect();
              }}
              className="flex-col items-start gap-0.5"
            >
              <span>{sample.name}</span>
              <span className="text-xs text-muted-foreground">{sample.description}</span>
            </DropdownMenuItem>
          ))}
        </DropdownMenuContent>
      </DropdownMenu>
    );

  const header = (
    <DashboardPageHeader className="md:items-start">
      <div className="flex min-w-0 flex-col gap-1.5">
        <DashboardPageTitle>{title}</DashboardPageTitle>
        {description && !notice ? (
          <DashboardPageDescription>{description}</DashboardPageDescription>
        ) : null}
      </div>
      {notice ? null : (
        <DashboardPageActions className="items-start">
          {replaced ? null : loadSample}
          {reset && !replaced ? <ActionButton action={resetting(reset)} variant="outline" /> : null}
          {actions.map((action) => (
            <ActionButton key={action.label} action={resetting(action)} variant="outline" />
          ))}
          <MoreMenu items={menu} />
        </DashboardPageActions>
      )}
    </DashboardPageHeader>
  );

  if (notice) {
    return (
      <PageColumn full>
        {header}
        <PageNotice>{notice}</PageNotice>
      </PageColumn>
    );
  }

  if (loadError) {
    return (
      <PageColumn full>
        {header}
        <PageError
          title={loadError.title}
          message={loadError.message}
          onRetry={loadError.onRetry}
          retrying={loadError.retrying}
        />
      </PageColumn>
    );
  }

  const missingNotice = missing ? (
    <div className="flex flex-col items-start gap-3" data-slot="workbench-missing">
      <p className="max-w-2xl text-sm text-foreground">{missing.sentence}</p>
      {missing.details ? (
        <div
          className="flex w-full max-w-2xl min-w-0 flex-col gap-2"
          data-slot="workbench-missing-details"
        >
          {missing.details}
        </div>
      ) : null}
      <ActionButton action={missing.action} variant="outline" align="start" />
    </div>
  ) : null;

  if (missing && !missing.keepsRequest) {
    return (
      <PageColumn full>
        {header}
        {missingNotice}
      </PageColumn>
    );
  }

  const form = (
    <form
      ref={requestRef}
      aria-label="Request"
      onSubmit={handleSubmit}
      onKeyDown={handleKeyDown}
      // What the person does in the request, including in a menu or list of
      // options it opens, is a change of theirs. Assistive technology may
      // press a control with a click alone.
      onPointerDownCapture={personChanged}
      onClickCapture={personChanged}
      onKeyDownCapture={(event) => {
        if (!QUIET_KEYS.has(event.key)) personChanged();
      }}
      onInputCapture={personChanged}
      onChangeCapture={personChanged}
      // The page says what is wrong with a field in its own words, at the field.
      noValidate
      className="flex min-w-0 flex-col items-start gap-6"
      data-slot="workbench-request-region"
    >
      {requests[0]?.element}
      {runControl}
    </form>
  );

  return (
    <PageColumn full>
      {header}
      {missingNotice}
      <WorkbenchContext.Provider
        value={{
          running,
          onRetry: handleRetry,
          layout,
          samples,
          resets,
          quiet: on === "typing",
        }}
      >
        <div
          className={cn(
            "flex min-w-0 flex-col gap-8",
            layout === "beside" &&
              "@min-[60rem]:grid @min-[60rem]:grid-cols-[minmax(0,2fr)_minmax(0,3fr)] @min-[60rem]:items-start @min-[60rem]:gap-10"
          )}
          data-slot="workbench-regions"
          data-layout={layout}
        >
          {layout === "conversation" ? (
            <>
              {results[0]?.element}
              {form}
            </>
          ) : (
            <>
              {form}
              {results[0]?.element}
            </>
          )}
        </div>
      </WorkbenchContext.Provider>
    </PageColumn>
  );
}
