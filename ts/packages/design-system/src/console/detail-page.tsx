"use client";

import { cloneElement, Fragment, type ReactNode, useId, useState } from "react";
import {
  DashboardPageActions,
  DashboardPageHeader,
  DashboardPageTitle,
} from "@/components/compound/dashboard-page";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Skeleton } from "@/components/ui/skeleton";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { type PageCrumb, usePublishPageBreadcrumb } from "./breadcrumb";
import { chartsAnnouncement } from "./charts";
import { CodeValue, CopyControl, CopyValue } from "./copy-value";
import { type DateInput, formatDateTimeSeconds, midSentence } from "./format";
import { PageError, type PageErrorProps } from "./page-error";
import {
  ActionButton,
  type AllLink,
  BackLabel,
  type MenuAction,
  MoreMenu,
  orderSections,
  type PageAction,
  PageColumn,
  PageNotice,
  readSections,
  SectionHeading,
  type SectionName,
} from "./page-parts";
import { ConsoleLink as Link, useConsole } from "./provider";
import { TableSkeleton } from "./skeletons";
import { StatusLabel, type StatusValue } from "./status-label";

/** The most rows a detail page shows of anything it lists. */
export const DETAIL_ROW_LIMIT = 10;

function hasContent(value: unknown): boolean {
  return value !== null && value !== undefined && value !== "" && value !== false;
}

/**
 * The link to the full list. It is shown only when the section knows there are
 * more than it shows: it was given more than ten rows, or the page says the
 * list goes on. A section that shows everything has no such link.
 */
function AllNounsLink({
  all,
  given,
}: {
  all: AllLink | undefined;
  /** How many rows the section was given, before it cut them to ten. */
  given: number;
}): React.JSX.Element | null {
  if (!all || given === 0) return null;
  if (given <= DETAIL_ROW_LIMIT && all.more !== true) return null;
  return (
    <Link href={all.href} className="text-sm font-medium underline underline-offset-4">
      {all.label}
    </Link>
  );
}

/** One part of the identity line under the name: a slug, an ID, a region, a kind. */
export interface IdentityPart {
  /** Names the value for assistive technology. */
  label: string;
  value: string;
  /** IDs and slugs are data: mono face with a copy control. */
  copy?: boolean;
}

/**
 * The time range a page of measurements covers. It is the page's one control:
 * every chart on the page follows it. The value is kept in the address, so a
 * range can be linked to and returned to.
 */
export interface PageRange {
  /** The range the address asks for. */
  value: string;
  /**
   * The ranges offered, shortest first, each by how long it is. The template
   * writes the words itself, so the control can only ever be a time range.
   */
  options: Array<{ value: string; minutes: number }>;
  /** The address of this page at a range. */
  hrefFor: (value: string) => string;
}

/**
 * How often a page that reads itself again does so. It sits in the header
 * beside the page's refresh action. The value is kept in the address.
 */
export interface PageRefresh {
  /** The interval the address asks for. */
  value: string;
  /**
   * The intervals offered, shortest first, each by its length in seconds, or
   * null for none. The template writes the words itself.
   */
  options: Array<{ value: string; seconds: number | null }>;
  /** The address of this page at an interval. */
  hrefFor: (value: string) => string;
}

/** An interval of a page that reads itself again, in words: "Every 10 seconds", "Every minute", "Off". */
export function refreshIntervalLabel(seconds: number | null): string {
  if (seconds === null) return "Off";
  if (seconds % 60 === 0) return `Every ${countOf(seconds / 60, "minute", "minutes")}`;
  return `Every ${countOf(seconds, "second", "seconds")}`;
}

function countOf(count: number, one: string, many: string): string {
  return count === 1 ? one : `${count} ${many}`;
}

/**
 * A time range ending now, in words: "Last 15 minutes", "Last hour", "Last 6
 * hours", "Last 24 hours", "Last 7 days". Up to a day it is told in hours.
 */
export function timeRangeLabel(minutes: number): string {
  if (minutes < 60) return `Last ${countOf(minutes, "minute", "minutes")}`;
  if (minutes <= 24 * 60 || minutes % (24 * 60) !== 0) {
    return `Last ${countOf(Math.round(minutes / 60), "hour", "hours")}`;
  }
  return `Last ${countOf(minutes / (24 * 60), "day", "days")}`;
}

/** A labelled select in the page header, with its label beside it. Choosing a value opens its address. */
function HeaderSelect({
  label,
  value,
  options,
  hrefFor,
}: {
  label: string;
  value: string;
  options: Array<{ value: string; label: string }>;
  hrefFor: (value: string) => string;
}): React.JSX.Element {
  const { navigate } = useConsole();
  const id = useId();
  return (
    // design-system: allow field-wrapper because a header select sits in the page header with its label beside it, and FormField puts the label over its control
    <div className="flex items-center gap-2">
      <Label htmlFor={id} className="whitespace-nowrap">
        {label}
      </Label>
      <Select
        value={value}
        // The value is a place in the history, so Back returns to the one before.
        // The page stays where it is scrolled to.
        onValueChange={(next) => navigate(hrefFor(next))}
      >
        <SelectTrigger id={id} className="w-44">
          <SelectValue />
        </SelectTrigger>
        <SelectContent align="end">
          {options.map((option) => (
            <SelectItem key={option.value} value={option.value}>
              {option.label}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    </div>
  );
}

function RangeSelect({ range }: { range: PageRange }): React.JSX.Element {
  return (
    <HeaderSelect
      label="Time range"
      value={range.value}
      options={range.options.map((option) => ({
        value: option.value,
        label: timeRangeLabel(option.minutes),
      }))}
      hrefFor={range.hrefFor}
    />
  );
}

function RefreshSelect({ refresh }: { refresh: PageRefresh }): React.JSX.Element {
  return (
    <HeaderSelect
      label="Auto refresh"
      value={refresh.value}
      options={refresh.options.map((option) => ({
        value: option.value,
        label: refreshIntervalLabel(option.seconds),
      }))}
      hrefFor={refresh.hrefFor}
    />
  );
}

export interface DetailPageProps {
  /** The object's name, or the concept for a page that exists once. */
  title: string;
  /**
   * Set when the name is the identifier (a secret's key, a username): the copy
   * control sits beside the name, and the identity line does not repeat it.
   * `label` names the value for assistive technology: "Copy {label}".
   */
  titleCopy?: { label: string };
  /**
   * For a child noun: the parent object, then the child's list under it, each
   * with its page. They come before this object in the breadcrumb.
   */
  parents?: PageCrumb[];
  /**
   * The logo of the outside product this object belongs to, shown before the
   * name. It is decoration: the identity line names the product in words.
   */
  logo?: ReactNode;
  status?: StatusValue | null;
  /**
   * One sentence under the identity line that is read with the status: the
   * reason for it, or what follows from it.
   */
  statusDetail?: string | null;
  /** One line of identity. */
  identity?: IdentityPart[];
  /** The one solid button, for a single action on the object. */
  primaryAction?: PageAction;
  /** Plain buttons, such as "Settings". */
  actions?: PageAction[];
  /**
   * Everything else, behind the three-dot button, which comes last. A single
   * such action is shown as a plain button with its own label, so the label
   * must name the action and the noun.
   */
  menu?: MenuAction[];
  /**
   * For a page of measurements: the time range its charts cover, as a labelled
   * select in the header. A page has no other control of this kind.
   */
  range?: PageRange;
  /**
   * For a page that reads itself again on a timer: how often, as a labelled
   * select in the header beside the page's refresh action.
   */
  refresh?: PageRefresh;
  /**
   * Set when the person may not read this object. The one sentence is shown in
   * place of the page's content, under a title that names the noun and not the
   * object. The page has no status, identity or actions.
   */
  notice?: string;
  /** DetailAlert, Facts, Charts, Related, Log, Activity and Danger only. The template orders them. */
  children?: ReactNode;
}

/** The fixed anatomy of a detail page, below its header. */
const DETAIL_SECTIONS = [
  "alert",
  "facts",
  "charts",
  "related",
  "log",
  "activity",
  "danger",
] as const;

/**
 * One object. Header, then alerts, facts, charts, related lists, a log,
 * activity and danger, in that order.
 */
export function DetailPage({
  title,
  titleCopy,
  parents,
  logo,
  status,
  statusDetail,
  identity,
  primaryAction,
  actions = [],
  menu,
  range,
  refresh,
  notice,
  children,
}: DetailPageProps): React.JSX.Element {
  // The breadcrumb names the object by its name. The URL has only its ID.
  usePublishPageBreadcrumb(title, parents);
  const sections = readSections(children, "DetailPage", DETAIL_SECTIONS);
  const identityParts = (identity ?? []).filter((part) => hasContent(part.value));
  const chartGroups = sections.filter((section) => section.name === "charts");
  if (notice) {
    return (
      <PageColumn>
        <DashboardPageHeader className="md:items-start">
          <DashboardPageTitle>{title}</DashboardPageTitle>
        </DashboardPageHeader>
        <PageNotice>{notice}</PageNotice>
      </PageColumn>
    );
  }
  return (
    <PageColumn>
      <DashboardPageHeader className="md:items-start">
        <div className="flex min-w-0 flex-col gap-1.5">
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            {logo}
            {titleCopy ? (
              <span className="inline-flex max-w-full min-w-0 items-center gap-1.5">
                <DashboardPageTitle className="min-w-0 break-words">{title}</DashboardPageTitle>
                <CopyControl value={title} label={titleCopy.label} />
              </span>
            ) : (
              <DashboardPageTitle>{title}</DashboardPageTitle>
            )}
            {status ? <StatusLabel {...status} /> : null}
          </div>
          {identityParts.length > 0 ? (
            <p className="flex flex-wrap items-center gap-x-2 gap-y-1 text-sm text-muted-foreground">
              {identityParts.map((part, index) => (
                <Fragment key={part.label}>
                  {index > 0 ? <span aria-hidden="true">&middot;</span> : null}
                  <span className="sr-only">{part.label}:</span>
                  {part.copy ? (
                    <CopyValue value={part.value} label={part.label} />
                  ) : (
                    <span>{part.value}</span>
                  )}
                </Fragment>
              ))}
            </p>
          ) : null}
          {status && statusDetail ? (
            <p className="max-w-2xl text-sm text-muted-foreground">{statusDetail}</p>
          ) : null}
        </div>
        <DashboardPageActions className="items-start">
          {range ? <RangeSelect range={range} /> : null}
          {refresh ? <RefreshSelect refresh={refresh} /> : null}
          {actions.map((action) => (
            <ActionButton key={action.label} action={action} variant="outline" />
          ))}
          {primaryAction ? <ActionButton action={primaryAction} variant="default" /> : null}
          <MoreMenu items={menu} />
        </DashboardPageActions>
      </DashboardPageHeader>
      {chartGroups.length > 0 ? (
        // One announcement for all the charts of the page, however many there are.
        <p role="status" className="sr-only" data-slot="charts-status">
          {chartsAnnouncement(chartGroups)}
        </p>
      ) : null}
      {orderSections(sections, DETAIL_SECTIONS)}
    </PageColumn>
  );
}

/** A detail page whose object failed to load: the error and a retry, in the page column. */
export function DetailPageError(props: PageErrorProps): React.JSX.Element {
  return (
    <PageColumn>
      <PageError {...props} />
    </PageColumn>
  );
}

export interface DetailPageNotFoundProps {
  /** Names the noun: "Key not found". */
  title: string;
  /** One sentence saying why the object may be missing. */
  message: string;
  /** The way back to the list: "Back to keys". */
  back: { label: string; href: string };
}

/** A detail page whose object does not exist: one sentence and the way back to the list. */
export function DetailPageNotFound({
  title,
  message,
  back,
}: DetailPageNotFoundProps): React.JSX.Element {
  return (
    <PageColumn>
      <div className="flex flex-col items-start gap-4">
        <DashboardPageTitle>{title}</DashboardPageTitle>
        <p className="max-w-2xl text-sm text-muted-foreground">{message}</p>
        <Button asChild variant="outline">
          <Link href={back.href}>
            <BackLabel>{back.label}</BackLabel>
          </Link>
        </Button>
      </div>
    </PageColumn>
  );
}

export interface SettingsPageAbsentProps {
  /** The noun, lower case: "secret". The page is titled "No settings for this secret". */
  noun: string;
  /** One sentence saying why this object has no settings. */
  message: string;
  /** The way back to the object: "Back to the secret". */
  back: { label: string; href: string };
}

/**
 * A settings address on an object that has no settings: the object exists,
 * and nothing about it can be changed here. One sentence says why, with the
 * way back to the object.
 */
export function SettingsPageAbsent({
  noun,
  message,
  back,
}: SettingsPageAbsentProps): React.JSX.Element {
  return (
    <DetailPageNotFound title={`No settings for this ${noun}`} message={message} back={back} />
  );
}

export interface DetailAlertProps {
  /** "error" for something that failed, "info" for a state the person should know about. */
  kind?: "error" | "info";
  /** What the alert is about, in a few words. */
  title: string;
  /** One or two plain sentences. */
  children: string;
  /**
   * Set when the alert stands in for a part of the page that failed to load.
   * It then has a Retry button, and no other control.
   */
  retry?: { onRetry: () => void; retrying?: boolean };
}

/**
 * Something about this object the person has to know before reading its facts:
 * why it failed, that it is read-only, or that a part of the page could not be
 * loaded. Alerts sit between the header and the facts.
 */
export function DetailAlert({
  kind = "info",
  title,
  children,
  retry,
}: DetailAlertProps): React.JSX.Element {
  return (
    <div className="flex flex-col items-start gap-3" data-slot="detail-alert">
      <Alert variant={kind === "error" ? "destructive" : "default"}>
        <AlertTitle>{title}</AlertTitle>
        <AlertDescription className="break-words">{children}</AlertDescription>
      </Alert>
      {retry ? (
        <Button type="button" variant="outline" onClick={retry.onRetry} disabled={retry.retrying}>
          Retry
        </Button>
      ) : null}
    </div>
  );
}
DetailAlert.consoleSection = "alert" as SectionName;

export interface LogProps {
  /** Names the log: "Error log". */
  title: string;
  /** One line saying what the log holds. */
  description?: string;
  /** The whole log, as text. Renders nothing when it is empty. */
  value: string | null | undefined;
  /**
   * True for a block the person opens when they want it, such as a
   * configuration snapshot. It is closed until they do.
   */
  closed?: boolean;
  /**
   * What the text is called on its copy button, when the title in lower case
   * would not say it: "JSON". The button then reads "Copy JSON".
   */
  copyName?: string;
}

/**
 * A long, read-only text that belongs to this object, such as an error log or
 * a configuration snapshot: one block in the mono face with a copy control. It
 * follows the related lists.
 */
export function Log({
  title,
  description,
  value,
  closed = false,
  copyName,
}: LogProps): React.JSX.Element | null {
  const headingId = useId();
  const [open, setOpen] = useState(!closed);
  if (!value) return null;
  const block = (
    <CodeValue value={value} label={title} labelledBy={headingId} copyName={copyName} />
  );
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3" data-slot="detail-log">
      <SectionHeading id={headingId} title={title} description={description} />
      {closed ? (
        <Collapsible open={open} onOpenChange={setOpen} className="flex flex-col items-start gap-3">
          <CollapsibleTrigger asChild>
            <Button type="button" variant="outline" size="sm">
              {open ? `Hide ${midSentence(title)}` : `Show ${midSentence(title)}`}
            </Button>
          </CollapsibleTrigger>
          <CollapsibleContent className="w-full min-w-0">{block}</CollapsibleContent>
        </Collapsible>
      ) : (
        block
      )}
    </section>
  );
}
Log.consoleSection = "log" as SectionName;

export type FactProps = {
  label: string;
} & (
  | {
      /** Text that must be readable in full, such as a JSON filter: a wrapped mono block with a copy button. */
      value: string | null | undefined;
      code: true;
      copy?: never;
    }
  | {
      /** IDs, URLs, table names and versions: mono face with a copy control. */
      value: string | null | undefined;
      copy: true;
      code?: never;
    }
  | { value: ReactNode; copy?: false; code?: never }
);

/** A label and a value. Read-only. Renders nothing when there is no value. */
export function Fact({ label, value, copy, code }: FactProps): React.JSX.Element | null {
  if (!hasContent(value)) return null;
  if (code && typeof value === "string") {
    return (
      <div className="flex flex-col gap-1 border-b py-3 last:border-0 sm:flex-row sm:gap-6">
        <dt className="w-48 shrink-0 text-sm text-muted-foreground">{label}</dt>
        <dd className="min-w-0 flex-1 text-sm text-foreground">
          <CodeValue value={value} label={label} />
        </dd>
      </div>
    );
  }
  return (
    <div className="flex flex-col gap-1 border-b py-3 last:border-0 sm:flex-row sm:gap-6">
      <dt className="w-48 shrink-0 text-sm text-muted-foreground">{label}</dt>
      <dd className="min-w-0 text-sm text-foreground">
        {copy && typeof value === "string" ? <CopyValue value={value} label={label} /> : value}
      </dd>
    </div>
  );
}
Fact.consoleSection = "fact" as SectionName;

/**
 * What a section shows in place of its content while that content is not there
 * to show. Each section of a page loads on its own, so one that is slow, has
 * failed or may not be read says so in its own place and holds nothing else up.
 */
export interface SectionState {
  /** One line for a section the person may not read, saying who can read it. */
  notice?: string;
  /** Set when the section could not be loaded: the reason and a retry. */
  error?: { message: string; onRetry: () => void; retrying?: boolean } | null;
  /** True while the section is loading for the first time. */
  loading?: boolean;
}

/** What stands in for a section's content, or null when the content is shown. */
function sectionStandIn(
  state: SectionState | undefined,
  name: string,
  shape: "facts" | "table"
): ReactNode {
  if (state?.notice) {
    return (
      <p className="text-sm text-muted-foreground" data-slot="section-notice">
        {state.notice}
      </p>
    );
  }
  if (state?.error) {
    return (
      <PageError
        title={`Unable to load ${name}`}
        message={state.error.message}
        onRetry={state.error.onRetry}
        retrying={state.error.retrying}
      />
    );
  }
  if (state?.loading) {
    return shape === "table" ? (
      <TableSkeleton rows={3} />
    ) : (
      <div className="flex flex-col" role="status" aria-label="Loading">
        {["a", "b", "c"].map((key) => (
          <div key={key} className="flex gap-6 border-b py-3 last:border-0">
            <Skeleton className="h-4 w-32" />
            <Skeleton className="h-4 w-56" />
          </div>
        ))}
      </div>
    );
  }
  return null;
}

/**
 * One sentence under the facts that says where something this page does not
 * hold is found, with the link to it.
 */
export interface FactsNote {
  sentence: string;
  link: {
    label: string;
    href: string;
    /** True for a link that leaves the console. It opens in a new tab. */
    external?: boolean;
  };
}

export interface FactsProps {
  /** Shown above the rows. Without one the section is named "Details" for assistive technology. */
  title?: string;
  /** One line under the title, such as the period the values cover. */
  description?: string;
  /** One line under the rows, pointing to what is kept elsewhere. */
  note?: FactsNote | null;
  /** Set while the facts are loading, could not be loaded, or may not be read. */
  state?: SectionState;
  /** Fact rows only. */
  children: ReactNode;
}

/** Label and value rows. Renders nothing when no fact has a value. */
export function Facts({
  title,
  description,
  note,
  state,
  children,
}: FactsProps): React.JSX.Element | null {
  const headingId = useId();
  const facts = readSections(children, "Facts", ["fact"]).filter((fact) =>
    hasContent(fact.element.props.value)
  );
  const standIn = sectionStandIn(state, title ? midSentence(title) : "these details", "facts");
  if (standIn) {
    return (
      <section
        aria-labelledby={title ? headingId : undefined}
        aria-label={title ? undefined : "Details"}
        className="flex flex-col gap-3"
      >
        {title ? <SectionHeading id={headingId} title={title} description={description} /> : null}
        {standIn}
      </section>
    );
  }
  if (facts.length === 0) return null;
  return (
    <section
      aria-labelledby={title ? headingId : undefined}
      aria-label={title ? undefined : "Details"}
      className="flex flex-col gap-3"
    >
      {title ? <SectionHeading id={headingId} title={title} description={description} /> : null}
      <dl className="flex flex-col">{orderSections(facts, ["fact"])}</dl>
      {note ? (
        <p className="max-w-2xl text-sm text-muted-foreground" data-slot="facts-note">
          {note.sentence}{" "}
          {note.link.external ? (
            <a
              href={note.link.href}
              target="_blank"
              rel="noreferrer"
              className="font-medium text-foreground underline underline-offset-4"
            >
              {note.link.label}
              <span className="sr-only"> (opens in a new tab)</span>
            </a>
          ) : (
            <Link
              href={note.link.href}
              className="font-medium text-foreground underline underline-offset-4"
            >
              {note.link.label}
            </Link>
          )}
        </p>
      ) : null}
    </section>
  );
}
Facts.consoleSection = "facts" as SectionName;

export interface RelatedProps {
  /** The plural noun. */
  title: string;
  /** One line under the title, such as a note that the rows are a sample. */
  description?: string;
  /**
   * Opens the full list: "All jobs". Shown only when there are more rows than
   * the ten shown. Give every row, or set `more` when the rows are one page.
   */
  all?: AllLink;
  /** Adds one, on its create page: "Add key". */
  add?: PageAction;
  /**
   * Only for a list this page exists to fill, such as the members of a group:
   * one sentence shown when there are no rows, saying what the rows are for.
   * Every other section with no rows is omitted, as DESIGN.md has it.
   */
  empty?: string;
  /** Set while the list is loading, could not be loaded, or may not be read. */
  state?: SectionState;
  /** Exactly one LinkTable or RecordsTable. The first ten rows are shown. */
  children: ReactNode;
}

/**
 * A short table of things this object owns or uses. Renders nothing when there
 * are no rows, nothing to add and no sentence to say so.
 */
export function Related({
  title,
  description,
  all,
  add,
  empty,
  state,
  children,
}: RelatedProps): React.JSX.Element | null {
  const headingId = useId();
  const tables = readSections(children, "Related", ["table"]);
  const table = tables[0];
  if (!table || tables.length !== 1) {
    throw new Error("Related shows exactly one table. See DESIGN.md.");
  }
  const rows = Array.isArray(table.element.props.rows) ? table.element.props.rows : [];
  const standIn = sectionStandIn(state, midSentence(title), "table");
  if (standIn) {
    return (
      <section aria-labelledby={headingId} className="flex flex-col gap-3">
        <SectionHeading id={headingId} title={title} />
        {standIn}
      </section>
    );
  }
  if (rows.length === 0 && !add && !empty) return null;
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3">
      <SectionHeading
        id={headingId}
        title={title}
        description={description}
        aside={add ? <ActionButton action={add} variant="outline" /> : null}
      />
      {rows.length > 0 ? (
        cloneElement(table.element, { rows: rows.slice(0, DETAIL_ROW_LIMIT) })
      ) : empty ? (
        <p className="max-w-2xl text-sm text-muted-foreground">{empty}</p>
      ) : null}
      <AllNounsLink all={all} given={rows.length} />
    </section>
  );
}
Related.consoleSection = "related" as SectionName;

export interface ActivityEvent {
  id: string;
  time: DateInput;
  /** What happened, humanized. */
  event: string;
  message?: string | null;
}

export type ActivityProps =
  | {
      /** Newest first. The first ten are shown. */
      events: ActivityEvent[];
      /** Opens the full list: "All activity". Shown only when there are more than the ten shown. */
      all?: AllLink;
      title?: never;
      state?: never;
      empty?: never;
      children?: never;
    }
  | {
      /**
       * What the activity is made of, when it is a child noun with its own
       * pages: "Runs". The rows then open each one.
       */
      title: string;
      /** Opens the full list: "All runs". Shown only when there are more than the ten shown. */
      all?: AllLink;
      /** One sentence shown when nothing has happened yet. Without it the section is omitted. */
      empty?: string;
      /** Set while the rows are loading, could not be loaded, or may not be read. */
      state?: SectionState;
      /** Exactly one LinkTable or RecordsTable, newest first. The first ten rows are shown. */
      children: ReactNode;
      events?: never;
    };

/**
 * What happened to this object, newest first: either plain events, or the rows
 * of a child noun (the runs of a job). Renders nothing when nothing has
 * happened and there is no sentence to say so.
 */
export function Activity(props: ActivityProps): React.JSX.Element | null {
  const headingId = useId();
  if (props.title !== undefined) {
    const tables = readSections(props.children, "Activity", ["table"]);
    const table = tables[0];
    if (!table || tables.length !== 1) {
      throw new Error("Activity shows exactly one table. See DESIGN.md.");
    }
    const rows = Array.isArray(table.element.props.rows) ? table.element.props.rows : [];
    const standIn = sectionStandIn(props.state, midSentence(props.title), "table");
    if (standIn) {
      return (
        <section aria-labelledby={headingId} className="flex flex-col gap-3">
          <SectionHeading id={headingId} title={props.title} />
          {standIn}
        </section>
      );
    }
    if (rows.length === 0 && !props.empty) return null;
    return (
      <section aria-labelledby={headingId} className="flex flex-col gap-3">
        <SectionHeading id={headingId} title={props.title} />
        {rows.length > 0 ? (
          cloneElement(table.element, { rows: rows.slice(0, DETAIL_ROW_LIMIT) })
        ) : (
          <p className="text-sm text-muted-foreground">{props.empty}</p>
        )}
        <AllNounsLink all={props.all} given={rows.length} />
      </section>
    );
  }
  const { events, all } = props;
  if (events.length === 0) return null;
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3">
      <SectionHeading id={headingId} title="Activity" />
      <Table aria-labelledby={headingId}>
        <TableHeader>
          <TableRow>
            <TableHead scope="col">Time</TableHead>
            <TableHead scope="col">Event</TableHead>
            <TableHead scope="col">Message</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {events.slice(0, DETAIL_ROW_LIMIT).map((event) => (
            <TableRow key={event.id} className="hover:bg-transparent">
              <TableCell className="whitespace-nowrap text-muted-foreground">
                {formatDateTimeSeconds(event.time)}
              </TableCell>
              <TableCell>{event.event}</TableCell>
              <TableCell className="text-muted-foreground">{event.message}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      <AllNounsLink all={all} given={events.length} />
    </section>
  );
}
Activity.consoleSection = "activity" as SectionName;
