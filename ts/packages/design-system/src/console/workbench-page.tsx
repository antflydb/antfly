"use client";

import { createContext, type FormEvent, type ReactNode, useContext, useId } from "react";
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
  onRun: () => void;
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
  /** One line about the result that is shown: "12 documents in 3 ms". */
  summary?: string;
  /** One sentence saying what running shows. It is shown until the first run. */
  before: string;
  /**
   * Set when the request returned nothing: one sentence, shown in place of the
   * result.
   */
  empty?: string | null;
  /**
   * Set when the request failed. The alert and a retry, which runs the request
   * again, are shown in place of the result.
   */
  error?: { title: string; message?: string } | null;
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
 * nothing returned, or the result.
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
  const { running, onRun } = workbench;
  const { navigate } = useConsole();
  const headingId = useId();
  const hasResult = children !== null && children !== undefined && children !== false;
  // The parts that have arrived, and the earlier turns of an exchange, stay while the request runs.
  const keepsWhileRunning = hasResult && (partial || !!conversation);
  const showsResult = hasResult && !error && !empty && (!running || keepsWhileRunning);

  let body: ReactNode;
  if (running) {
    body = (
      <>
        {keepsWhileRunning ? children : null}
        {partial ? null : (skeleton ?? <TableSkeleton rows={3} />)}
      </>
    );
  } else if (error) {
    body = (
      <>
        {/* The earlier turns of an exchange stay above the turn that failed. */}
        {conversation && hasResult ? children : null}
        <PageError title={error.title} message={error.message} onRetry={onRun} />
      </>
    );
  } else if (empty) {
    body = (
      <p role="status" className="text-sm text-muted-foreground">
        {empty}
      </p>
    );
  } else if (hasResult) {
    body = children;
  } else {
    body = <p className="text-sm text-muted-foreground">{before}</p>;
  }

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
    /** Shows the button disabled with this one line beside it. */
    unavailableReason?: string;
    /**
     * What is still needed before the request can run, as one sentence:
     * "Enter a statement." While it is set the button is disabled and the
     * sentence is shown beside it.
     */
    needs?: string | null;
  };
  /** Runs the request. Also called by the retry of a failed request. */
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
  const needs = run.needs ?? null;
  const needsId = useId();

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    // Enter in a field while the request runs does not start a second one.
    if (running || needs || run.unavailableReason) return;
    onRun();
  };

  // One button: it runs the request, and stops it while it runs. It is the
  // same element in both states, so it keeps the focus through the change.
  const runButton = (
    <Button
      type={running ? "button" : "submit"}
      onClick={running ? onCancel : undefined}
      disabled={!running && needs !== null}
      aria-describedby={!running && needs && !run.unavailableReason ? needsId : undefined}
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
        // The page says what is wrong with a field in its own words, at the field.
        noValidate
        className="flex flex-col items-start gap-6"
      >
        {requests[0]?.element}
        {run.unavailableReason ? (
          <Unavailable reason={run.unavailableReason}>{runButton}</Unavailable>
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
      <WorkbenchContext.Provider value={{ running, onRun }}>
        {results[0]?.element}
      </WorkbenchContext.Provider>
    </PageColumn>
  );
}
