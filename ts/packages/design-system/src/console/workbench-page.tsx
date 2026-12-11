"use client";

import {
  createContext,
  type FormEvent,
  type KeyboardEvent,
  type ReactNode,
  useContext,
  useEffect,
  useId,
  useRef,
} from "react";
import {
  DashboardPageActions,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
} from "@/components/compound/dashboard-page";
import { Button } from "@/components/ui/button";
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group";
import { type PageCrumb, usePublishPageBreadcrumb } from "./breadcrumb";
import { PageError } from "./page-error";
import {
  ActionButton,
  type MenuAction,
  MoreMenu,
  type PageAction,
  PageColumn,
  PageNotice,
  readSections,
  SectionHeading,
  type SectionName,
} from "./page-parts";
import { useConsole } from "./provider";
import { TableSkeleton } from "./skeletons";
import { Unavailable } from "./unavailable";

/** What the result section needs from the page around it. */
interface Workbench {
  running: boolean;
  /** Runs the request again after a failure, and moves the focus to the run button. */
  onRetry: () => void;
}

const WorkbenchContext = createContext<Workbench | null>(null);

export interface WorkbenchRequestProps {
  /**
   * Options that are rarely changed. They sit in a closed "Options" group
   * after the fields, and keep their values while it is closed.
   */
  options?: ReactNode;
  /** The fields of the request. */
  children: ReactNode;
}

/** The request of a workbench: one form. The template draws the run button after it. */
export function WorkbenchRequest({ options, children }: WorkbenchRequestProps): React.JSX.Element {
  return (
    <div className="flex w-full min-w-0 max-w-2xl flex-col gap-4" data-slot="workbench-request">
      {children}
      {options ? (
        <details className="group/options flex flex-col">
          <summary className="w-fit cursor-pointer text-sm font-medium text-foreground">
            Options
          </summary>
          <div className="flex flex-col gap-4 pt-4">{options}</div>
        </details>
      ) : null}
    </div>
  );
}
WorkbenchRequest.consoleSection = "workbench-request" as SectionName;

/** The ways one result can be drawn, with the one that is chosen. */
export interface WorkbenchViews {
  /** The chosen view, as the address names it. */
  value: string;
  /** The views, in order. The first is a table or text. */
  options: Array<{ value: string; label: string }>;
  /** The address of this workbench with a view chosen. */
  hrefFor: (value: string) => string;
}

export interface WorkbenchResultProps {
  /** Names the section. Defaults to "Result". */
  title?: string;
  /**
   * One line about the result that is shown: "12 documents in 3 ms". It is
   * also what is announced when the result arrives.
   */
  summary?: string;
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
   * again, are shown in place of the result.
   */
  error?: {
    title: string;
    message?: string;
    /**
     * The server's own message for a refused request, shown as data in a code
     * block under the alert. Given only when the request was written as JSON
     * or as a statement.
     */
    data?: { label: string; value: string };
    /**
     * True when it is not known whether the failed request was applied, as
     * for a statement whose answer did not arrive. The alert then has no
     * retry, since asking again could apply the request twice.
     */
    unconfirmed?: boolean;
  } | null;
  /** The shape of the result, shown while the request runs. Defaults to table rows. */
  skeleton?: ReactNode;
  /**
   * True when the result arrives in parts and `children` holds the parts that
   * have arrived. They are then shown while the request runs.
   */
  partial?: boolean;
  /**
   * The one view control. It changes only how the same result is drawn, and
   * the chosen view is kept in the address.
   */
  views?: WorkbenchViews;
  /**
   * Set when the result is an exchange, such as a conversation with a model.
   * Each turn is then added to `children` and the earlier turns stay while the
   * request runs. "Clear conversation" empties it.
   */
  conversation?: { onClear: () => void };
  /** The result. Left out until there is one. */
  children?: ReactNode;
}

/** The fewest and most views a view control offers. */
const VIEW_LIMITS = { min: 2, max: 4 };

/**
 * The result of a workbench. It shows one thing at a time: what running will
 * show, a skeleton while the request runs, the failure, the sentence for
 * nothing returned, or the result. A result that arrives, and the sentence
 * for nothing returned, are announced through a region that is always there.
 */
export function WorkbenchResult({
  title = "Result",
  summary,
  before,
  empty,
  error,
  skeleton,
  partial = false,
  views,
  conversation,
  children,
}: WorkbenchResultProps): React.JSX.Element {
  const workbench = useContext(WorkbenchContext);
  if (!workbench) {
    throw new Error("WorkbenchResult is a section of WorkbenchPage. See DESIGN.md.");
  }
  if (views && (views.options.length < VIEW_LIMITS.min || views.options.length > VIEW_LIMITS.max)) {
    throw new Error(
      `A result's view control offers ${VIEW_LIMITS.min} to ${VIEW_LIMITS.max} views. See DESIGN.md.`
    );
  }
  if (views && !views.options.some((option) => option.value === views.value)) {
    throw new Error("A result's chosen view is one of its views. See DESIGN.md.");
  }
  const { running, onRetry } = workbench;
  const { navigate } = useConsole();
  const headingId = useId();
  const hasResult = children !== null && children !== undefined && children !== false;
  // The parts that have arrived, and the earlier turns of an exchange, stay while the request runs.
  const keepsWhileRunning = hasResult && (partial || !!conversation);
  const showsResult = hasResult && !error && !empty && (!running || keepsWhileRunning);

  // What is kept of the result: the parts that have arrived and the earlier
  // turns of an exchange stay while the request runs, and the earlier turns
  // stay above a turn that failed or returned nothing.
  const kept = running
    ? keepsWhileRunning
    : error || empty
      ? !!conversation && hasResult
      : hasResult;
  let after: ReactNode = null;
  if (running) after = partial ? null : (skeleton ?? <TableSkeleton rows={3} />);
  else if (error) {
    after = (
      <PageError
        title={error.title}
        message={error.message}
        data={error.data}
        onRetry={onRetry}
        noRetry={error.unconfirmed}
      />
    );
  } else if (!empty && !hasResult) {
    after = <p className="text-sm text-muted-foreground">{before}</p>;
  }
  // The result stands in the same place in every state, so what a person
  // opened inside it stays open when a run that arrived in parts ends.
  const body = (
    <>
      {kept ? children : null}
      {after}
    </>
  );

  const aside =
    (views && showsResult) || (conversation && hasResult) ? (
      <div className="flex flex-wrap items-center gap-2">
        {views && showsResult ? (
          <ToggleGroup
            type="single"
            variant="outline"
            size="sm"
            aria-label={`${title} view`}
            value={views.value}
            // The view changes in place: the address is replaced and the control keeps the focus.
            onValueChange={(value) => {
              if (value && value !== views.value) navigate(views.hrefFor(value), { replace: true });
            }}
          >
            {views.options.map((option) => (
              <ToggleGroupItem key={option.value} value={option.value}>
                {option.label}
              </ToggleGroupItem>
            ))}
          </ToggleGroup>
        ) : null}
        {conversation && hasResult ? (
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={conversation.onClear}
            disabled={running}
          >
            Clear conversation
          </Button>
        ) : null}
      </div>
    ) : undefined;

  return (
    <section
      aria-labelledby={headingId}
      aria-busy={running || undefined}
      className="flex flex-col gap-4"
      data-slot="workbench-result"
    >
      <SectionHeading
        id={headingId}
        title={title}
        description={showsResult && !running ? summary : undefined}
        aside={aside}
      />
      {body}
      {/*
        The live region is here before its words change, so the change is
        announced. It takes no room unless it shows the sentence.
      */}
      <div
        role="status"
        aria-live="polite"
        className={!running && !error && empty ? undefined : "sr-only"}
        data-slot="workbench-announcement"
      >
        {running || error ? null : empty ? (
          <p className="text-sm text-muted-foreground">{empty}</p>
        ) : hasResult ? (
          <span className="sr-only">{summary || "The result is shown."}</span>
        ) : null}
      </div>
    </section>
  );
}
WorkbenchResult.consoleSection = "workbench-result" as SectionName;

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
  /** Other actions, as plain buttons. The header holds no solid button. */
  actions?: PageAction[];
  /** The actions that have no button of their own, behind the three-dot button. */
  menu?: MenuAction[];
  run: {
    /** Names the action and the noun: "Run search", "Run statement". */
    label: string;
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
  };
  /**
   * Runs the request. Also called by the retry of a failed request, and by
   * Cmd+Enter or Ctrl+Enter inside the request.
   */
  onRun: () => void;
  /** Stops the request that is running. The request stays as it was filled in. */
  onCancel: () => void;
  /**
   * Set when something the workbench needs is missing or turned off. The one
   * sentence and the action that fixes it are shown in place of the request,
   * and nothing can be run.
   */
  missing?: { sentence: string; action: PageAction } | null;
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

/**
 * Asking something and reading the answer: the request, the run button, then
 * the result, in one column. The run button is the page's one solid button.
 * Cmd+Enter or Ctrl+Enter anywhere inside the request runs it too.
 */
export function WorkbenchPage({
  title,
  description,
  parents,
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
  if (run.label.trim().split(/\s+/).length < 2) {
    throw new Error(
      'The run button names the action and the noun, as in "Run search". See DESIGN.md.'
    );
  }
  const running = run.running === true;
  // An empty string is no reason.
  const needs = run.needs || null;
  // A reason the person may not run does not stop them canceling a run.
  const unavailableReason = running ? null : run.unavailableReason || null;
  const canRun = !running && !needs && !unavailableReason;
  const needsId = useId();

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    // Enter in a field while the request runs does not start a second one.
    if (canRun) onRun();
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLFormElement>) => {
    if (event.key !== "Enter" || !(event.metaKey || event.ctrlKey)) return;
    if (event.nativeEvent.isComposing) return;
    // The key runs the request once, and never submits the form as well.
    event.preventDefault();
    if (canRun) onRun();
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

  // One button: it runs the request, and stops it while it runs. It is the
  // same element in both states, so it keeps the focus through the change.
  const runButton = (
    <Button
      ref={runRef}
      type={running ? "button" : "submit"}
      onClick={running ? onCancel : undefined}
      disabled={!running && needs !== null}
      aria-describedby={!running && needs && !unavailableReason ? needsId : undefined}
    >
      {running ? "Cancel request" : run.label}
    </Button>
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
          {actions.map((action) => (
            <ActionButton key={action.label} action={action} variant="outline" />
          ))}
          <MoreMenu items={menu} />
        </DashboardPageActions>
      )}
    </DashboardPageHeader>
  );

  if (notice) {
    return (
      <PageColumn>
        {header}
        <PageNotice>{notice}</PageNotice>
      </PageColumn>
    );
  }

  if (loadError) {
    return (
      <PageColumn>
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

  if (missing) {
    return (
      <PageColumn>
        {header}
        <div className="flex flex-col items-start gap-3" data-slot="workbench-missing">
          <p className="max-w-2xl text-sm text-foreground">{missing.sentence}</p>
          <ActionButton action={missing.action} variant="outline" align="start" />
        </div>
      </PageColumn>
    );
  }

  return (
    <PageColumn>
      {header}
      <form
        onSubmit={handleSubmit}
        onKeyDown={handleKeyDown}
        // The page says what is wrong with a field in its own words, at the field.
        noValidate
        className="flex flex-col items-start gap-6"
      >
        {requests[0]?.element}
        {unavailableReason ? (
          <Unavailable reason={unavailableReason}>{runButton}</Unavailable>
        ) : (
          <div className="flex flex-col items-start gap-1">
            {runButton}
            {needs && !running ? (
              <p id={needsId} className="max-w-md text-xs text-muted-foreground">
                {needs}
              </p>
            ) : null}
          </div>
        )}
      </form>
      <WorkbenchContext.Provider value={{ running, onRetry: handleRetry }}>
        {results[0]?.element}
      </WorkbenchContext.Provider>
    </PageColumn>
  );
}
