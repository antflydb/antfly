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
  useState,
} from "react";
import {
  DashboardPageActions,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
} from "@/components/compound/dashboard-page";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Field, FieldLabel } from "@/components/ui/field";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Progress } from "@/components/ui/progress";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { cn } from "@/lib/utils";
import { type PageCrumb, usePublishPageBreadcrumb } from "./breadcrumb";
import { CodeValue } from "./copy-value";
import {
  ActionButton,
  BackLabel,
  type PageAction,
  PageColumn,
  PageNotice,
  readSections,
  type SectionName,
} from "./page-parts";
import { ConsoleLink as Link } from "./provider";
import { StatusLabel, type StatusValue } from "./status-label";
import { Unavailable } from "./unavailable";

const StepNumberContext = createContext(0);

export interface StepProps {
  title: string;
  description?: string;
  /** True until the earlier steps are done. The step stays visible and cannot be used. */
  inactive?: boolean;
  /** The step's form fields. */
  children: ReactNode;
}

export interface StepErrorProps {
  /** What could not be loaded or worked out, as one sentence. */
  message: string;
  onRetry: () => void;
  retrying?: boolean;
}

/** Something a step shows could not be loaded: the sentence, and a retry in place. */
export function StepError({
  message,
  onRetry,
  retrying = false,
}: StepErrorProps): React.JSX.Element {
  return (
    <div className="flex flex-col items-start gap-3">
      <Alert variant="destructive">
        <AlertDescription>{message}</AlertDescription>
      </Alert>
      <Button type="button" variant="outline" onClick={onRetry} disabled={retrying}>
        Retry
      </Button>
    </div>
  );
}

/** One numbered section of a create page. The template assigns the number. */
export function Step({
  title,
  description,
  inactive = false,
  children,
}: StepProps): React.JSX.Element {
  const number = useContext(StepNumberContext);
  const headingId = useId();
  const noteId = useId();
  return (
    <section aria-labelledby={headingId} className="flex gap-4" data-inactive={inactive}>
      <span
        aria-hidden="true"
        className={cn(
          "flex size-7 shrink-0 items-center justify-center rounded-full border text-sm font-medium tabular-nums",
          inactive && "text-muted-foreground"
        )}
      >
        {number}
      </span>
      <div className="flex min-w-0 flex-1 flex-col gap-4">
        <div className="flex flex-col gap-1 pt-0.5">
          <h2
            id={headingId}
            className={cn(
              "font-sans text-base font-medium",
              inactive ? "text-muted-foreground" : "text-foreground"
            )}
          >
            <span className="sr-only">Step {number}: </span>
            {title}
          </h2>
          {description ? (
            <p className="max-w-2xl text-sm text-muted-foreground">{description}</p>
          ) : null}
          {inactive ? (
            <p id={noteId} className="sr-only">
              Complete the earlier steps to use this step.
            </p>
          ) : null}
        </div>
        <fieldset
          disabled={inactive}
          aria-labelledby={headingId}
          aria-describedby={inactive ? noteId : undefined}
          className={cn("flex min-w-0 flex-col gap-4", inactive && "opacity-60")}
        >
          {children}
        </fieldset>
      </div>
    </section>
  );
}
Step.consoleSection = "step" as SectionName;

/** A value of a finished operation that is shown whole, with a copy button. */
export interface OperationValue {
  /** Names the value: "Checksum". The button reads "Copy checksum". */
  label: string;
  /** One sentence saying what the value is for. */
  description?: string;
  value: string;
}

/** The most buttons an operation shows at once. */
const OPERATION_ACTION_LIMIT = 3;

/** Where an operation is, and what can be done about it. */
interface OperationState {
  /** True while the operation named in the URL is being loaded. */
  loading?: boolean;
  /** Set when the operation named in the URL does not exist: one sentence saying so. */
  notFound?: string;
  /**
   * Why the operation could not be loaded, with a retry, or why it failed,
   * without one.
   */
  error?: { message: string; onRetry?: () => void; retrying?: boolean } | null;
  /** Where the operation is: a colored dot and one word. */
  status?: StatusValue | null;
  /** One or two sentences saying what that means for the person. */
  sentence?: string;
  /**
   * How far a part of the operation that is measured has come, such as an
   * upload: what is being done, and the share that is done, from 0 to 100.
   */
  progress?: { label: string; percent: number } | null;
  /** Values of the result, each shown whole with a copy button. */
  values?: OperationValue[];
  /** What can be done now: download, cancel, start another. At most three. */
  actions?: PageAction[];
}

export interface OperationProps extends OperationState {
  /** Names what the person collects: "Download". */
  title: string;
  /** False until the page's button has started the operation. */
  started: boolean;
  /** One sentence shown until it starts, saying what will appear here. */
  waiting: string;
}

function OperationValueBlock({ entry }: { entry: OperationValue }): React.JSX.Element {
  const labelId = useId();
  return (
    <div className="flex min-w-0 flex-col gap-2">
      <p id={labelId} className="text-sm font-medium">
        {entry.label}
      </p>
      {entry.description ? (
        <p className="max-w-2xl text-sm text-muted-foreground">{entry.description}</p>
      ) : null}
      <CodeValue value={entry.value} label={entry.label} labelledBy={labelId} />
    </div>
  );
}

function OperationProgress({
  progress,
}: {
  progress: { label: string; percent: number };
}): React.JSX.Element {
  const percent = Math.min(100, Math.max(0, Math.floor(progress.percent)));
  return (
    <div className="flex w-full max-w-md flex-col gap-1.5">
      <p className="text-sm text-foreground">
        {progress.label}: {percent}%
      </p>
      <Progress value={percent} aria-label={progress.label} />
    </div>
  );
}

/**
 * The state of an operation, as both the operation section and an operation
 * inside a step show it: status, what it means, progress, the error, the
 * values of the result, and the buttons.
 */
function OperationBody({
  started,
  waiting,
  loading = false,
  notFound,
  error,
  status,
  sentence,
  progress,
  values = [],
  actions = [],
}: OperationState & { started: boolean; waiting?: string }): React.JSX.Element {
  if (actions.length > OPERATION_ACTION_LIMIT) {
    throw new Error(`An operation shows at most ${OPERATION_ACTION_LIMIT} actions. See DESIGN.md.`);
  }

  let state: ReactNode = null;
  if (!started) {
    state = waiting ? <p className="max-w-2xl text-sm text-muted-foreground">{waiting}</p> : null;
  } else if (notFound) {
    state = <p className="max-w-2xl text-sm text-foreground">{notFound}</p>;
  } else if (loading) {
    state = (
      <div className="flex flex-col gap-2">
        <span className="sr-only">Loading</span>
        <Skeleton className="h-4 w-32" />
        <Skeleton className="h-4 w-full max-w-md" />
      </div>
    );
  } else if (status || sentence) {
    state = (
      <>
        {status ? <StatusLabel {...status} /> : null}
        {sentence ? <p className="max-w-2xl text-sm text-muted-foreground">{sentence}</p> : null}
      </>
    );
  }

  const showResult = started && !notFound && !loading;
  return (
    <>
      {/* The one live region: what it holds is read out when it changes. */}
      <div role="status" aria-live="polite" className="flex flex-col gap-2">
        {state}
      </div>
      {/* Progress changes many times a second, so it is not read out as it does. */}
      {showResult && progress ? <OperationProgress progress={progress} /> : null}
      {started && error ? (
        <div className="flex flex-col items-start gap-3">
          <Alert variant="destructive">
            <AlertDescription className="break-words">{error.message}</AlertDescription>
          </Alert>
          {error.onRetry ? (
            <Button
              type="button"
              variant="outline"
              onClick={error.onRetry}
              disabled={error.retrying}
            >
              Retry
            </Button>
          ) : null}
        </div>
      ) : null}
      {showResult
        ? values.map((entry) => <OperationValueBlock key={entry.label} entry={entry} />)
        : null}
      {started && actions.length > 0 ? (
        <div className="flex flex-wrap items-start gap-2">
          {actions.map((action) => (
            <ActionButton key={action.label} action={action} variant="outline" align="start" />
          ))}
        </div>
      ) : null}
    </>
  );
}

/**
 * The progress and result of an operation that takes minutes (an export),
 * which the page's button starts and whose ID the URL keeps. A create page has
 * at most one, and the template places it after the button, as the last
 * section of the page. Focus moves to it when the operation starts, and a
 * change of its status is announced.
 */
export function Operation({
  title,
  started,
  waiting,
  ...state
}: OperationProps): React.JSX.Element {
  const number = useContext(StepNumberContext);
  const headingId = useId();

  // Starting the operation changes the page below the button the person just
  // pressed, so focus moves to where the change is.
  const sectionRef = useRef<HTMLElement>(null);
  const wasStarted = useRef(started);
  useEffect(() => {
    if (started && !wasStarted.current) {
      sectionRef.current?.focus();
      sectionRef.current?.scrollIntoView?.({ block: "nearest" });
    }
    wasStarted.current = started;
  }, [started]);

  return (
    <section
      ref={sectionRef}
      tabIndex={-1}
      aria-labelledby={headingId}
      className="flex gap-4 focus-visible:outline-none"
      data-slot="create-operation"
      data-inactive={!started}
    >
      <span
        aria-hidden="true"
        className={cn(
          "flex size-7 shrink-0 items-center justify-center rounded-full border text-sm font-medium tabular-nums",
          !started && "text-muted-foreground"
        )}
      >
        {number}
      </span>
      <div className={cn("flex min-w-0 flex-1 flex-col gap-4", !started && "opacity-60")}>
        <h2
          id={headingId}
          className={cn(
            "pt-0.5 font-sans text-base font-medium",
            started ? "text-foreground" : "text-muted-foreground"
          )}
        >
          <span className="sr-only">Step {number}: </span>
          {title}
        </h2>
        <OperationBody started={started} waiting={waiting} {...state} />
      </div>
    </section>
  );
}
Operation.consoleSection = "operation" as SectionName;

export interface StepOperationProps extends OperationState {
  /** Names the operation for assistive technology: "Transfer". */
  label: string;
}

/**
 * An operation that takes minutes and has to finish before the page's button
 * can be used, such as an upload that is checked before the object it becomes
 * can be created. It is part of the step whose field starts it, and it follows
 * that field. Its ID is kept in the URL, as every operation's is. An operation
 * the page's button starts is an `Operation` section, after the button.
 */
export function StepOperation({ label, ...state }: StepOperationProps): React.JSX.Element {
  return (
    <div
      role="group"
      aria-label={label}
      className="flex min-w-0 flex-col gap-4"
      data-slot="step-operation"
    >
      <OperationBody started {...state} />
    </div>
  );
}

export interface StepChecklistOption {
  value: string;
  /** What the option is called: a key's name. */
  label: string;
  /** One short line beneath the label, such as an ID. */
  detail?: string;
  /** An option of a list without groups names none. */
  group?: never;
}

/**
 * An option of a long list that falls into kinds. Every option of such a list
 * names its group, so no option is left under a heading that says nothing.
 */
export interface StepChecklistGroupedOption extends Omit<StepChecklistOption, "group"> {
  /**
   * The heading the option sits under: "Backups and restores". Options of one
   * group are shown together, in the order the groups first appear.
   */
  group: string;
}

type AnyChecklistOption = StepChecklistOption | StepChecklistGroupedOption;

/** The options of one group under its heading, or all of them when there are no groups. */
function StepChecklistGroup({
  title,
  children,
}: {
  title: string | undefined;
  children: ReactNode;
}): React.JSX.Element {
  const headingId = useId();
  if (!title) return <ul className="flex flex-col">{children}</ul>;
  return (
    <div
      role="group"
      aria-labelledby={headingId}
      className="flex flex-col border-b last:border-0"
      data-slot="step-checklist-group"
    >
      <p id={headingId} className="bg-muted/30 px-3 py-2 text-sm font-medium text-foreground">
        {title}
      </p>
      <ul className="flex flex-col border-t">{children}</ul>
    </div>
  );
}

export interface StepChecklistProps {
  /** Names what is chosen from, for assistive technology: "Keys to add". */
  label: string;
  /** What one option is, singular and plural, for the search field and the count. */
  noun: { one: string; many: string };
  /** Either every option names a group or none does: a list is never part grouped. */
  options: StepChecklistOption[] | StepChecklistGroupedOption[];
  /** The values that are checked. */
  selected: string[];
  onChange: (selected: string[]) => void;
  /** One sentence shown when there is nothing to choose from. */
  empty: string;
  /**
   * True when each option's detail is data a developer copies into code, such
   * as the name a permission has in the API. It is then set in the mono face.
   */
  detailIsData?: boolean;
  disabled?: boolean;
}

/**
 * The checklist of a step that adds existing things to a parent, such as
 * members to a group, so several can be added at once: a search field that
 * narrows the options, one checkbox for each, and a count of how many are
 * shown and how many are checked. An option stays checked while a search
 * hides it.
 */
export function StepChecklist({
  label,
  noun,
  options,
  selected,
  onChange,
  empty,
  detailIsData = false,
  disabled = false,
}: StepChecklistProps): React.JSX.Element {
  const searchId = useId();
  const baseId = useId();
  const [search, setSearch] = useState("");
  if (options.length === 0) {
    return (
      <p className="max-w-2xl text-sm text-muted-foreground" data-slot="step-checklist-empty">
        {empty}
      </p>
    );
  }
  const query = search.trim().toLowerCase();
  const shown = query
    ? options.filter(
        (option) =>
          option.label.toLowerCase().includes(query) ||
          (option.detail ?? "").toLowerCase().includes(query)
      )
    : options;
  const chosen = new Set(selected);
  const toggle = (value: string, checked: boolean) => {
    // The order of the options is kept, whatever order they were checked in.
    onChange(
      options
        .map((option) => option.value)
        .filter((candidate) => (candidate === value ? checked : chosen.has(candidate)))
    );
  };
  const selectedCount = options.filter((option) => chosen.has(option.value)).length;
  // Options that name a group are shown under it. The groups keep the order
  // they first appear in, and an option keeps its place among all that are shown.
  const groups: Array<{
    title: string | undefined;
    options: Array<{ option: AnyChecklistOption; index: number }>;
  }> = [];
  shown.forEach((option, index) => {
    const group = groups.find((candidate) => candidate.title === option.group);
    if (group) group.options.push({ option, index });
    else groups.push({ title: option.group, options: [{ option, index }] });
  });

  return (
    <div className="flex max-w-2xl flex-col gap-3" data-slot="step-checklist">
      <Field className="max-w-md gap-2">
        <FieldLabel htmlFor={searchId}>Search {noun.many}</FieldLabel>
        <Input
          id={searchId}
          type="search"
          value={search}
          onChange={(event) => setSearch(event.target.value)}
          autoComplete="off"
          disabled={disabled}
        />
      </Field>
      <fieldset className="min-w-0">
        <legend className="sr-only">{label}</legend>
        {shown.length === 0 ? (
          <p className="text-sm text-muted-foreground">No {noun.many} match this search.</p>
        ) : (
          <div className="flex max-h-96 flex-col overflow-y-auto rounded-md border">
            {groups.map((group) => (
              <StepChecklistGroup key={group.title ?? ""} title={group.title}>
                {group.options.map(({ option, index }) => {
                  const id = `${baseId}-${index}`;
                  return (
                    <li
                      key={option.value}
                      className="flex items-start gap-3 border-b p-3 last:border-0"
                    >
                      <Checkbox
                        id={id}
                        className="mt-0.5"
                        checked={chosen.has(option.value)}
                        onCheckedChange={(checked) => toggle(option.value, checked === true)}
                        disabled={disabled}
                        aria-describedby={option.detail ? `${id}-detail` : undefined}
                      />
                      <div className="grid min-w-0 gap-0.5">
                        <Label htmlFor={id}>{option.label}</Label>
                        {option.detail ? (
                          <p
                            id={`${id}-detail`}
                            className={cn(
                              "break-words text-muted-foreground",
                              detailIsData ? "font-mono text-xs" : "text-sm"
                            )}
                          >
                            {option.detail}
                          </p>
                        ) : null}
                      </div>
                    </li>
                  );
                })}
              </StepChecklistGroup>
            ))}
          </div>
        )}
      </fieldset>
      {/* One status for both counts, so a search is announced with what it left. */}
      <p role="status" className="text-sm text-muted-foreground">
        {query
          ? `${shown.length} of ${options.length} ${
              options.length === 1 ? noun.one : noun.many
            } shown. `
          : null}
        {selectedCount} of {options.length} {options.length === 1 ? noun.one : noun.many} selected
      </p>
    </div>
  );
}

export interface CreatePageProps {
  /** Names the action and the noun: "Create key". */
  title: string;
  description?: string;
  /**
   * For a page that adds to a parent object (members to a group): the parent
   * and its page. It comes before this page in the breadcrumb.
   */
  parents?: PageCrumb[];
  /** Cancel returns to the list. Every create page has it, or `exit` in its place. */
  cancelHref?: string;
  /**
   * For the one page a person can reach with nowhere to cancel to (the first
   * object a new console needs): the way out, shown in place of Cancel. A page has this or
   * `cancelHref`, never both.
   */
  exit?: PageAction;
  /**
   * What the link back to the list reads, for a page where "Cancel" would be
   * taken for an action of its own, as on a page that also cancels an
   * operation: "Back to backups". Defaults to "Cancel".
   */
  cancelLabel?: string;
  /** Called when Cancel is chosen, before the page is left: to discard a kept draft. */
  onCancel?: () => void;
  submit: {
    /** Names the action and the noun: "Create key". */
    label: string;
    /** The cost, or what happens next, stated before the button. */
    note?: string;
    pending?: boolean;
    unavailableReason?: string;
    /**
     * What is still needed before the object can be created, as one sentence:
     * "Enter a key name." While it is set the sentence is shown beside the
     * button. The button stays pressable: pressing it calls `onIncomplete`,
     * moves focus to the first field marked invalid and announces how many
     * fields need a change. Without it, a page with an inactive step shows a
     * general sentence.
     */
    needs?: string | null;
  };
  onSubmit: () => void;
  /**
   * Called when the form is submitted while something is still needed, by the
   * button or by the Enter key on a page with one step. The page uses it to
   * show what is wrong in its fields, through `FormField`'s `error`.
   */
  onIncomplete?: () => void;
  /** Why the last attempt failed. Focus moves to it when it appears. */
  error?: string | null;
  /**
   * Set when the last attempt was refused for something the person fixes
   * elsewhere, such as a setting of their account: what is wrong, and at most two
   * actions that lead to the fix. It is shown where the error is, and focus
   * moves to it when it appears.
   */
  blocked?: { message: string; actions: PageAction[] } | null;
  /**
   * Set when something the button depends on could not be loaded. The
   * sentence is shown above the button with a retry, and the button is held
   * until it loads.
   */
  loadError?: { message: string; onRetry: () => void; retrying?: boolean } | null;
  /**
   * Set when the person may not open this page. The one sentence is shown in
   * place of the steps and the submit button.
   */
  notice?: string;
  /**
   * Step sections, in the order they are filled in, and at most one Operation,
   * which the template places after the button.
   */
  children: ReactNode;
}

/** The most actions shown with a refusal the person fixes elsewhere. */
const BLOCKED_ACTION_LIMIT = 2;

/** The inputs Enter acts on by itself: it presses a button and has its own meaning on a choice. */
const ENTER_ACTS_ON = new Set(["button", "submit", "reset", "checkbox", "radio", "file"]);

/** The controls focus can move to inside a field marked invalid. */
const FOCUSABLE =
  'input:not([type="hidden"]):not([disabled]), textarea:not([disabled]), select:not([disabled]), button:not([disabled]), [tabindex]:not([tabindex="-1"])';

/** Making a new object: one column of numbered steps and one submit button. */
export function CreatePage({
  title,
  description,
  parents,
  cancelHref,
  cancelLabel = "Cancel",
  onCancel,
  exit,
  submit,
  onSubmit,
  onIncomplete,
  error,
  blocked,
  loadError,
  notice,
  children,
}: CreatePageProps): React.JSX.Element {
  if ((cancelHref === undefined) === (exit === undefined)) {
    throw new Error("A create page has a way to cancel or a way out, and not both. See DESIGN.md.");
  }
  if (blocked && blocked.actions.length > BLOCKED_ACTION_LIMIT) {
    throw new Error(
      `A create page offers at most ${BLOCKED_ACTION_LIMIT} ways to fix a refusal. See DESIGN.md.`
    );
  }
  // The breadcrumb ends with the page's own title, not the "new" of its URL.
  usePublishPageBreadcrumb(title, parents);
  const sections = readSections(children, "CreatePage", ["step", "operation"]);
  const steps = sections.filter((section) => section.name === "step");
  const operations = sections.filter((section) => section.name === "operation");
  if (operations.length > 1) {
    throw new Error("CreatePage follows at most one operation. See DESIGN.md.");
  }
  const operation = operations[0];
  const needs =
    (loadError ? "This page could not finish loading. Retry, then try again." : null) ||
    submit.needs ||
    (steps.some((step) => step.element.props.inactive === true)
      ? "Complete the steps above first."
      : null);
  const incomplete = needs !== null;
  const pending = submit.pending === true;
  const needsId = useId();
  const formRef = useRef<HTMLFormElement>(null);
  // Each refused submit is counted, so the fields it marks are found after they are drawn.
  const [refused, setRefused] = useState(0);
  const [announcement, setAnnouncement] = useState("");
  const needsRef = useRef(needs);
  needsRef.current = needs;
  useEffect(() => {
    if (refused === 0) return;
    const form = formRef.current;
    if (!form) return;
    const fields = Array.from(form.querySelectorAll<HTMLElement>('[data-invalid="true"]'));
    const loose = Array.from(form.querySelectorAll<HTMLElement>('[aria-invalid="true"]')).filter(
      (control) => !fields.some((field) => field.contains(control))
    );
    const first =
      form.querySelector<HTMLElement>('[aria-invalid="true"]') ??
      fields[0]?.querySelector<HTMLElement>(FOCUSABLE) ??
      null;
    first?.focus();
    const count = fields.length + loose.length;
    const needs = needsRef.current;
    const sentence =
      count === 0
        ? (needs ?? "")
        : `${needs ? `${needs} ` : ""}${count === 1 ? "1 field needs" : `${count} fields need`} a change.`;
    // The same sentence twice is still announced the second time.
    setAnnouncement(refused % 2 === 0 ? `${sentence}\u00a0` : sentence);
  }, [refused]);

  // A failure appears below the fields the person was looking at, so focus
  // moves to it and it is brought into view.
  const errorRef = useRef<HTMLDivElement>(null);
  const blockedMessage = blocked?.message ?? null;
  useEffect(() => {
    if (!error && !blockedMessage) return;
    errorRef.current?.focus();
    errorRef.current?.scrollIntoView?.({ block: "nearest" });
  }, [error, blockedMessage]);

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (pending || submit.unavailableReason) return;
    if (incomplete) {
      onIncomplete?.();
      setRefused((count) => count + 1);
      return;
    }
    onSubmit();
  };

  // On a page with one step, Enter in a field submits, as a short form does.
  // With several steps the person is still on their way down the page, so
  // Enter in a field does nothing and the button at the end creates the object.
  const handleKeyDown = (event: KeyboardEvent<HTMLFormElement>) => {
    if (event.key !== "Enter" || steps.length <= 1) return;
    const target = event.target;
    if (!(target instanceof HTMLInputElement)) return;
    if (ENTER_ACTS_ON.has(target.type)) return;
    event.preventDefault();
  };

  const submitButton = (
    <Button
      type="submit"
      // Held only while the request is out, or while what it depends on could not load.
      disabled={pending || !!loadError}
      aria-busy={pending || undefined}
      aria-describedby={incomplete && !submit.unavailableReason ? needsId : undefined}
    >
      {pending ? <Spinner aria-hidden="true" /> : null}
      {submit.label}
    </Button>
  );

  // The way off the page: back to the list, or out when there is no list to go back to.
  const leave =
    cancelHref !== undefined ? (
      <Button asChild variant="outline">
        <Link href={cancelHref} onClick={onCancel}>
          <BackLabel>{cancelLabel}</BackLabel>
        </Link>
      </Button>
    ) : exit ? (
      <ActionButton action={exit} variant="outline" />
    ) : null;

  if (notice) {
    return (
      <PageColumn>
        <DashboardPageHeader className="md:items-start">
          <DashboardPageTitle>{title}</DashboardPageTitle>
          <DashboardPageActions>{leave}</DashboardPageActions>
        </DashboardPageHeader>
        <PageNotice>{notice}</PageNotice>
      </PageColumn>
    );
  }

  return (
    <PageColumn>
      <DashboardPageHeader className="md:items-start">
        <div className="flex min-w-0 flex-col gap-1.5">
          <DashboardPageTitle>{title}</DashboardPageTitle>
          {description ? <DashboardPageDescription>{description}</DashboardPageDescription> : null}
        </div>
        <DashboardPageActions>{leave}</DashboardPageActions>
      </DashboardPageHeader>
      <form
        ref={formRef}
        onSubmit={handleSubmit}
        onKeyDown={handleKeyDown}
        // The page says what is wrong with a field in its own words, at the field.
        noValidate
        className="flex flex-col gap-10"
      >
        {steps.map((step, index) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: a step is its place in the page
          <StepNumberContext.Provider key={index} value={index + 1}>
            {step.element}
          </StepNumberContext.Provider>
        ))}
        <div
          className={cn(
            "flex flex-col items-start gap-3 border-t pt-6",
            operation && "border-b pb-6"
          )}
        >
          {loadError ? (
            <div className="flex flex-col items-start gap-3">
              <Alert variant="destructive">
                <AlertDescription>{loadError.message}</AlertDescription>
              </Alert>
              <Button
                type="button"
                variant="outline"
                onClick={loadError.onRetry}
                disabled={loadError.retrying}
              >
                Retry
              </Button>
            </div>
          ) : null}
          {blocked ? (
            <div className="flex flex-col items-start gap-3" data-slot="create-blocked">
              {/* A refusal is announced as an error is, though it is drawn as a notice. */}
              <Alert ref={errorRef} tabIndex={-1} role="alert">
                <AlertDescription>{blocked.message}</AlertDescription>
              </Alert>
              {blocked.actions.length > 0 ? (
                <div className="flex flex-wrap items-start gap-2">
                  {blocked.actions.map((action) => (
                    <ActionButton
                      key={action.label}
                      action={action}
                      variant="outline"
                      align="start"
                    />
                  ))}
                </div>
              ) : null}
            </div>
          ) : error ? (
            <Alert ref={errorRef} variant="destructive" tabIndex={-1}>
              <AlertDescription>{error}</AlertDescription>
            </Alert>
          ) : null}
          {submit.note ? <p className="text-sm text-muted-foreground">{submit.note}</p> : null}
          {submit.unavailableReason ? (
            <Unavailable reason={submit.unavailableReason}>{submitButton}</Unavailable>
          ) : (
            <div className="flex flex-col items-start gap-1">
              {submitButton}
              {incomplete ? (
                <p id={needsId} className="max-w-md text-xs text-muted-foreground">
                  {needs}
                </p>
              ) : null}
              <p role="status" className="sr-only">
                {announcement}
              </p>
            </div>
          )}
        </div>
        {operation ? (
          <StepNumberContext.Provider value={steps.length + 1}>
            {operation.element}
          </StepNumberContext.Provider>
        ) : null}
      </form>
    </PageColumn>
  );
}
