"use client";

import { type FormEvent, type ReactNode, useEffect, useId, useRef } from "react";
import { DashboardPageTitle } from "@/components/compound/dashboard-page";
import { Alert, AlertDescription, AlertTitle } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import { PageError } from "./page-error";
import { ActionButton, type PageAction, PageColumn } from "./page-parts";
import { ConsoleLink as Link } from "./provider";
import { Unavailable } from "./unavailable";

/** One thing the page lists, with the one link that opens it. */
export interface EntryRow {
  id: string;
  /** What the row is: the name of a cluster. */
  name: string;
  /** Facts about it, in the order they are read: a role, who sent it, when it expires. */
  details: string[];
  /** The link that opens it. `label` names the action and the noun: "Open cluster". */
  action: { label: string; href: string };
}

/** The most rows an entry page shows. An entry page is not a list page. */
const ENTRY_ROW_LIMIT = 20;

/** One of several things the same action is offered for. */
export type EntryChoice = PageAction & {
  /** Tells the choices apart when two carry the same words: a provider's ID. */
  id: string;
};

/**
 * The one short form an entry page may hold, when the way on needs something
 * from the person: a username and a password to sign in.
 */
export interface EntryForm {
  /** The fields: a few labelled inputs, and nothing else. */
  fields: ReactNode;
  /** The way on, and the page's one solid button. */
  submit: {
    /** Names the action: "Sign in". */
    label: string;
    /** Shows a spinner and holds the fields while the submit is under way. */
    pending?: boolean;
    /** Shows the button disabled with this one line beside it. */
    unavailableReason?: string;
  };
  onSubmit: () => void;
  /**
   * Why the last submit was refused, as one sentence. It is shown above the
   * fields and takes the focus. The form stays as it was filled in.
   */
  error?: string | null;
  /** One line under the button, such as where to find the credentials. */
  hint?: string;
}

export interface EntryPageProps {
  /** What the page is, or the state it is in: "Join Acme as a developer". */
  title: string;
  /** One sentence saying what the state means for the person. It is announced when it changes. */
  sentence?: string;
  /** True while the page is finding out which state it is in. Nothing else is shown. */
  loading?: boolean;
  /**
   * Set when the page could not find out which state it is in. The error and a
   * retry are shown in place of everything below the title.
   */
  loadError?: {
    title: string;
    message: string;
    onRetry: () => void;
    retrying?: boolean;
    /** A way on that does not depend on what failed to load. */
    otherwise?: { label: string; href: string };
  } | null;
  /** Something the person has to know or fix before the action: one or two sentences. */
  alert?: { kind: "error" | "info"; title?: string; message: string } | null;
  /**
   * The things the page lists, each with its link. Omitted when there are
   * none. The first twenty are shown, and `more` says in one sentence how many
   * are not, given their number.
   */
  rows?: { label: string; items: EntryRow[]; more: (hidden: number) => string };
  /**
   * The one short form, for a way on that needs something from the person.
   * Its submit is the solid button, so a page with a form has no primary
   * action and no choices.
   */
  form?: EntryForm;
  /** The one solid button. */
  primaryAction?: PageAction;
  /** At most one other way on, as an outline button. */
  secondaryAction?: PageAction;
  /**
   * The same action offered once for each of several things, such as one
   * button for each provider. They take the place of the primary
   * action: a page has one or the other. A single choice is the solid button.
   */
  choices?: EntryChoice[];
}

/**
 * A page a person passes through on the way in, before they are inside a
 * scope or when they must do something first. It says one
 * thing and offers one action, and it has no object and no list of its own.
 * Each state of such a page is this template with other words. It holds a
 * form only when the way on needs something from the person.
 */
export function EntryPage({
  title,
  sentence,
  loading = false,
  loadError,
  alert,
  rows,
  form,
  primaryAction,
  secondaryAction,
  choices,
}: EntryPageProps): React.JSX.Element {
  if (form && (primaryAction || choices)) {
    throw new Error(
      "EntryPage has one solid button: the submit of its form, a primary action or choices. See DESIGN.md."
    );
  }
  const titleId = useId();
  if (choices && primaryAction) {
    throw new Error("EntryPage offers choices or one primary action, not both. See DESIGN.md.");
  }
  // How many rows there are is data, so more than the page shows is never an error.
  const shownRows = rows ? rows.items.slice(0, ENTRY_ROW_LIMIT) : [];
  const hiddenRows = rows ? rows.items.length - shownRows.length : 0;

  // An alert appears after the person pressed a button further down, so focus
  // moves to it. It is not moved for an alert the page opened with.
  const alertRef = useRef<HTMLDivElement>(null);
  const alertMessage = alert?.message ?? null;
  const seenAlert = useRef(alertMessage);
  useEffect(() => {
    if (alertMessage && alertMessage !== seenAlert.current) alertRef.current?.focus();
    seenAlert.current = alertMessage;
  }, [alertMessage]);

  // A refusal appears after the person pressed the submit, so focus moves to it.
  const formErrorRef = useRef<HTMLDivElement>(null);
  const formError = form?.error || null;
  const seenFormError = useRef(formError);
  useEffect(() => {
    if (formError && formError !== seenFormError.current) formErrorRef.current?.focus();
    seenFormError.current = formError;
  }, [formError]);

  const offered = choices ?? [];
  const hasActions = !!primaryAction || !!secondaryAction || offered.length > 0;

  const submitting = form?.submit.pending === true;
  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (!form || submitting || form.submit.unavailableReason) return;
    form.onSubmit();
  };
  const submitButton = form ? (
    <Button type="submit" disabled={submitting} aria-busy={submitting || undefined}>
      {submitting ? <Spinner aria-hidden="true" /> : null}
      {form.submit.label}
    </Button>
  ) : null;

  return (
    <PageColumn>
      <div className="flex max-w-2xl flex-col gap-6" data-slot="entry-page">
        <div className="flex flex-col gap-1.5">
          <DashboardPageTitle id={titleId}>{title}</DashboardPageTitle>
          {/* The one live region: a page that changes state on its own says so. */}
          <div role="status" aria-live="polite">
            {loading ? (
              <div className="flex flex-col gap-2 pt-1">
                <span className="sr-only">{sentence ?? "Loading"}</span>
                <Skeleton className="h-4 w-full max-w-md" />
                <Skeleton className="h-4 w-56" />
              </div>
            ) : sentence && !loadError ? (
              <p className="text-sm text-muted-foreground">{sentence}</p>
            ) : null}
          </div>
        </div>
        {loading ? null : loadError ? (
          <PageError
            title={loadError.title}
            message={loadError.message}
            onRetry={loadError.onRetry}
            retrying={loadError.retrying}
            back={loadError.otherwise}
          />
        ) : (
          <>
            {alert ? (
              <Alert
                ref={alertRef}
                tabIndex={-1}
                variant={alert.kind === "error" ? "destructive" : "default"}
              >
                {alert.title ? <AlertTitle>{alert.title}</AlertTitle> : null}
                <AlertDescription className="break-words">{alert.message}</AlertDescription>
              </Alert>
            ) : null}
            {rows && shownRows.length > 0 ? (
              <ul aria-label={rows.label} className="flex flex-col">
                {shownRows.map((row) => (
                  <li
                    key={row.id}
                    className="flex flex-col items-start gap-3 border-b py-4 last:border-0 sm:flex-row sm:items-center sm:justify-between"
                  >
                    <div className="flex min-w-0 flex-col gap-0.5">
                      <p className="break-words text-sm font-medium text-foreground">{row.name}</p>
                      {row.details.length > 0 ? (
                        <p className="text-sm text-muted-foreground">{row.details.join(" · ")}</p>
                      ) : null}
                    </div>
                    <Button asChild variant="outline" className="shrink-0">
                      {/* Several rows carry the same words, so each link is named for its row. */}
                      <Link href={row.action.href} aria-label={`${row.action.label}: ${row.name}`}>
                        {row.action.label}
                      </Link>
                    </Button>
                  </li>
                ))}
              </ul>
            ) : null}
            {rows && hiddenRows > 0 ? (
              <p className="text-sm text-muted-foreground" data-slot="entry-rows-more">
                {rows.more(hiddenRows)}
              </p>
            ) : null}
            {form && submitButton ? (
              <form
                onSubmit={handleSubmit}
                // The page says what is wrong in its own words, above the fields.
                noValidate
                aria-labelledby={titleId}
                className="flex flex-col items-start gap-4"
                data-slot="entry-form"
              >
                {formError ? (
                  <Alert ref={formErrorRef} tabIndex={-1} variant="destructive">
                    <AlertDescription className="break-words">{formError}</AlertDescription>
                  </Alert>
                ) : null}
                <fieldset disabled={submitting} className="flex w-full min-w-0 flex-col gap-4">
                  {form.fields}
                </fieldset>
                <div className="flex flex-wrap items-start gap-2">
                  {form.submit.unavailableReason ? (
                    <Unavailable reason={form.submit.unavailableReason}>{submitButton}</Unavailable>
                  ) : (
                    submitButton
                  )}
                  {secondaryAction ? (
                    <ActionButton action={secondaryAction} variant="outline" align="start" />
                  ) : null}
                </div>
                {form.hint ? <p className="text-xs text-muted-foreground">{form.hint}</p> : null}
              </form>
            ) : hasActions ? (
              <div className="flex flex-wrap items-start gap-2">
                {primaryAction ? (
                  <ActionButton action={primaryAction} variant="default" align="start" />
                ) : null}
                {offered.map((choice) => (
                  <ActionButton
                    key={choice.id}
                    action={choice}
                    variant={offered.length === 1 ? "default" : "outline"}
                    align="start"
                  />
                ))}
                {secondaryAction ? (
                  <ActionButton action={secondaryAction} variant="outline" align="start" />
                ) : null}
              </div>
            ) : null}
          </>
        )}
      </div>
    </PageColumn>
  );
}
