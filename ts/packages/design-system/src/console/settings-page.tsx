"use client";

import { type FormEvent, type ReactNode, useEffect, useId, useRef } from "react";
import { DashboardPageHeader, DashboardPageTitle } from "@/components/compound/dashboard-page";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import { Spinner } from "@/components/ui/spinner";
import { type PageCrumb, usePublishPageBreadcrumb } from "./breadcrumb";
import {
  ActionButton,
  BackLabel,
  orderSections,
  PageColumn,
  PageNotice,
  readSections,
  SectionHeading,
  type SectionName,
} from "./page-parts";
import { ConsoleLink as Link } from "./provider";
import { TableSkeleton } from "./skeletons";

export interface SettingsSectionProps {
  title: string;
  description?: string;
  /**
   * The section's place in the address: `{page}#{anchor}`. Another page links
   * to it, and arriving at that address brings the section into view.
   */
  anchor?: string;
  /**
   * What the section's object is now, for values the form does not hold: the
   * version that is running, where a rollout is. Read-only rows above the form.
   */
  facts?: Array<{ label: string; value: ReactNode }>;
  /** True when the form differs from what is saved. Save is enabled only then. */
  dirty: boolean;
  saving?: boolean;
  onSave: () => void;
  /** "Save" by default, or "Save" and what the section holds: "Save schema". */
  saveLabel?: string;
  /**
   * What saving costs or interrupts, stated before the button: one or two
   * sentences that change as the form does.
   */
  note?: string | null;
  /**
   * Why a form that has changed cannot be saved yet: a check that is still
   * running, or a change the API will not allow. The button is held
   * and the sentence is shown beside it.
   */
  saveUnavailableReason?: string | null;
  /**
   * Why this person may not save the section: one line saying who can. The
   * form stays, with its values and its controls disabled, and the line is
   * shown beside Save whether or not anything changed. Use `unavailable` where
   * nobody can change the section right now.
   */
  saveDeniedReason?: string | null;
  /**
   * Set when something Save depends on, such as a check of the change, could
   * not be worked out. The sentence is shown above the button with a retry,
   * and the button is held until the retry succeeds.
   */
  checkError?: { message: string; onRetry: () => void; retrying?: boolean } | null;
  /**
   * The one action that takes back what this section's form sets, such as
   * clearing a target. It is a plain button after Save, and it acts on this
   * page: it never leads to another.
   */
  secondaryAction?: SettingsSecondaryAction;
  /** Why the last save failed. */
  error?: string | null;
  /**
   * Set when the section's values could not be loaded. The sentence and a
   * retry are shown in place of the controls.
   */
  loadError?: { message: string; onRetry: () => void; retrying?: boolean } | null;
  /**
   * Set when the section cannot be changed right now. The reason and the
   * current values are shown in place of the controls.
   */
  unavailable?: {
    reason: string;
    currentValues: Array<{ label: string; value: ReactNode }>;
    /**
     * The step the person can take toward making the section available, when
     * that step is taken somewhere else: finishing a step at a provider. One action
     * for each place the step can be taken, as plain buttons in a row under
     * the current values. Each leaves the console.
     */
    leave?: SettingsLeavingAction[];
  } | null;
  /**
   * What saving would do to a few existing objects, shown after the fields and
   * before Save. A section has one. The preview changes nothing.
   */
  preview?: SettingsPreview | null;
  /** The section's form fields. */
  children: ReactNode;
}

/** What saving a section would do, shown on a few existing objects. */
export interface SettingsPreview {
  /** Names what is shown: "Preview on three documents". */
  title: string;
  /** One sentence saying what the preview shows. */
  sentence?: string;
  /**
   * What the preview is worked out on, when the person chooses it: a field for
   * a few document keys. Shown under the sentence, before the button.
   */
  fields?: ReactNode;
  /**
   * For a preview that is worked out only when asked, because it costs time
   * or money: the plain button that works it out. It names the action and the
   * noun ("Scan sample"). Without it the page works the preview out itself.
   */
  run?: {
    label: string;
    onSelect: () => void;
    /** Shows a spinner and blocks a second press while the preview is worked out. */
    pending?: boolean;
    /** Shows the button disabled with this one line beside it. */
    unavailableReason?: string;
  };
  /** True while the preview is being worked out. */
  loading?: boolean;
  /** Set when the preview could not be worked out. Saving does not depend on it. */
  error?: { message: string; onRetry: () => void; retrying?: boolean } | null;
  /** The preview: usually a RecordsTable of the objects, before and after. */
  content?: ReactNode;
}

/** An action taken in place, after a confirmation. It has no address to lead to. */
export interface SettingsSecondaryAction {
  /** Names the action and the noun: "Clear target". */
  label: string;
  onSelect: () => void;
  /** Shows the button disabled with this one line beside it. */
  unavailableReason?: string;
  /** Shows a spinner and blocks a second press while the action runs. */
  pending?: boolean;
}

/**
 * An action that leaves the console for another site, such as a provider's
 * own page, and returns to this section. It has no address of its own here: the
 * page asks for one when the button is pressed.
 */
export interface SettingsLeavingAction {
  /** Names the action and where it leads: "Open provider". */
  label: string;
  onSelect: () => void;
  /** Shows the button disabled with this one line beside it. */
  unavailableReason?: string;
  /** Shows a spinner and blocks a second press while the browser is being sent. */
  pending?: boolean;
  /** Why the last press did not leave, as one sentence under the button. */
  error?: string | null;
}

function ValueRows({
  rows,
}: {
  rows: Array<{ label: string; value: ReactNode }>;
}): React.JSX.Element | null {
  if (rows.length === 0) return null;
  return (
    <dl className="flex flex-col">
      {rows.map((row) => (
        <div
          key={row.label}
          className="flex flex-col gap-1 border-b py-3 last:border-0 sm:flex-row sm:gap-6"
        >
          <dt className="w-48 shrink-0 text-sm text-muted-foreground">{row.label}</dt>
          <dd className="min-w-0 text-sm text-foreground">{row.value}</dd>
        </div>
      ))}
    </dl>
  );
}

/** One form with its own Save button. */
export function SettingsSection({
  title,
  description,
  anchor,
  facts = [],
  dirty,
  saving = false,
  onSave,
  saveLabel = "Save",
  note,
  saveUnavailableReason,
  saveDeniedReason,
  checkError,
  secondaryAction,
  error,
  loadError,
  unavailable,
  preview,
  children,
}: SettingsSectionProps): React.JSX.Element {
  const headingId = useId();
  const previewId = useId();
  const reasonId = useId();
  // A section can show several buttons named "Retry". Each is described by
  // the message it retries.
  const loadErrorId = useId();
  const previewErrorId = useId();
  const checkErrorId = useId();

  // A link from another page names a section by its anchor. The sections
  // appear after the browser has looked for the anchor, so the section that
  // is named brings itself into view when it appears.
  const sectionRef = useRef<HTMLElement>(null);
  useEffect(() => {
    if (!anchor || window.location.hash !== `#${anchor}`) return;
    sectionRef.current?.focus({ preventScroll: true });
    sectionRef.current?.scrollIntoView?.({ block: "start" });
  }, [anchor]);

  const sectionProps = {
    ref: sectionRef,
    id: anchor,
    tabIndex: anchor ? -1 : undefined,
    "aria-labelledby": headingId,
    className: "flex scroll-mt-24 flex-col gap-4 focus-visible:outline-none",
  };

  if (loadError) {
    return (
      <section {...sectionProps}>
        <SectionHeading id={headingId} title={title} description={description} />
        <div className="flex flex-col items-start gap-3">
          <Alert variant="destructive">
            <AlertDescription id={loadErrorId}>{loadError.message}</AlertDescription>
          </Alert>
          <Button
            type="button"
            variant="outline"
            onClick={loadError.onRetry}
            disabled={loadError.retrying}
            aria-describedby={loadErrorId}
          >
            Retry
          </Button>
        </div>
      </section>
    );
  }

  if (unavailable) {
    return (
      <section {...sectionProps}>
        <SectionHeading id={headingId} title={title} description={description} />
        <p className="max-w-2xl text-sm text-foreground">{unavailable.reason}</p>
        <ValueRows rows={unavailable.currentValues} />
        {unavailable.leave && unavailable.leave.length > 0 ? (
          <div className="flex flex-col items-start gap-2">
            <div className="flex flex-wrap items-start gap-2">
              {unavailable.leave.map((action) => (
                <ActionButton
                  key={action.label}
                  // Only what an action that leaves has is passed on, so it is always a button.
                  action={{
                    label: action.label,
                    onSelect: action.onSelect,
                    unavailableReason: action.unavailableReason,
                    pending: action.pending,
                  }}
                  variant="outline"
                  align="start"
                />
              ))}
            </div>
            {unavailable.leave
              .filter((action) => action.error)
              .map((action) => (
                <p key={action.label} role="alert" className="max-w-2xl text-sm text-destructive">
                  {action.error}
                </p>
              ))}
          </div>
        ) : null}
      </section>
    );
  }

  // A check that failed is shown with its own retry, so it is not repeated beside the button.
  // An empty string is no reason.
  const denied = saveDeniedReason || null;
  const failedCheck = dirty && !denied ? (checkError ?? null) : null;
  const held = denied ? true : dirty && !saving && (!!failedCheck || !!saveUnavailableReason);
  const heldReason = denied ?? (failedCheck ? null : saveUnavailableReason);
  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (!dirty || saving || held) return;
    onSave();
  };

  return (
    <section {...sectionProps}>
      <SectionHeading id={headingId} title={title} description={description} />
      <ValueRows rows={facts} />
      <form
        onSubmit={handleSubmit}
        // The section says what is wrong with a field in its own words, at the field.
        noValidate
        aria-labelledby={headingId}
        className="flex flex-col items-start gap-4"
      >
        <fieldset
          disabled={saving || !!denied}
          className="flex w-full min-w-0 max-w-2xl flex-col gap-4"
        >
          {children}
        </fieldset>
        {preview ? (
          <section
            aria-labelledby={previewId}
            aria-busy={preview.loading || undefined}
            className="flex w-full min-w-0 flex-col gap-2"
            data-slot="settings-preview"
          >
            <h3 id={previewId} className="font-sans text-sm font-medium text-foreground">
              {preview.title}
            </h3>
            {preview.sentence ? (
              <p className="max-w-2xl text-sm text-muted-foreground">{preview.sentence}</p>
            ) : null}
            {preview.fields ? (
              <div className="flex w-full min-w-0 max-w-2xl flex-col gap-4">{preview.fields}</div>
            ) : null}
            {preview.run ? (
              <ActionButton
                // Only what an action in place has is passed on, so it is always a button.
                action={{
                  label: preview.run.label,
                  onSelect: preview.run.onSelect,
                  pending: preview.run.pending,
                  unavailableReason: preview.run.unavailableReason,
                }}
                variant="outline"
                align="start"
              />
            ) : null}
            {preview.error ? (
              <div className="flex flex-col items-start gap-3">
                <Alert variant="destructive">
                  <AlertDescription id={previewErrorId}>{preview.error.message}</AlertDescription>
                </Alert>
                <Button
                  type="button"
                  variant="outline"
                  onClick={preview.error.onRetry}
                  disabled={preview.error.retrying}
                  aria-describedby={previewErrorId}
                >
                  Retry
                </Button>
              </div>
            ) : preview.loading ? (
              <TableSkeleton rows={3} />
            ) : (
              preview.content
            )}
          </section>
        ) : null}
        {error ? (
          <Alert variant="destructive">
            <AlertDescription>{error}</AlertDescription>
          </Alert>
        ) : null}
        {failedCheck ? (
          <div className="flex flex-col items-start gap-3">
            <Alert variant="destructive">
              <AlertDescription id={checkErrorId}>{failedCheck.message}</AlertDescription>
            </Alert>
            <Button
              type="button"
              variant="outline"
              onClick={failedCheck.onRetry}
              disabled={failedCheck.retrying}
              aria-describedby={checkErrorId}
            >
              Retry
            </Button>
          </div>
        ) : null}
        {note ? <p className="max-w-2xl text-sm text-muted-foreground">{note}</p> : null}
        <div className="flex flex-wrap items-start gap-2">
          <div className="flex flex-col items-start gap-1">
            <Button
              type="submit"
              variant="outline"
              disabled={!dirty || saving || held}
              aria-busy={saving || undefined}
              aria-describedby={held && heldReason ? reasonId : undefined}
            >
              {saving ? <Spinner aria-hidden="true" /> : null}
              {saveLabel}
            </Button>
            {held && heldReason ? (
              <p id={reasonId} className="max-w-xs text-xs text-muted-foreground">
                {heldReason}
              </p>
            ) : null}
          </div>
          {secondaryAction && denied ? (
            // The line beside Save says who can use both buttons, so it is not repeated.
            <Button type="button" variant="outline" disabled aria-describedby={reasonId}>
              {secondaryAction.label}
            </Button>
          ) : secondaryAction ? (
            <ActionButton
              // Only what an action in place has is passed on, so it is always a button.
              action={{
                label: secondaryAction.label,
                onSelect: secondaryAction.onSelect,
                unavailableReason: secondaryAction.unavailableReason,
                pending: secondaryAction.pending,
              }}
              variant="outline"
              align="start"
            />
          ) : null}
        </div>
      </form>
    </section>
  );
}
SettingsSection.consoleSection = "settings-section" as SectionName;

export interface SettingsPageProps {
  /** "{Noun} settings", or "Settings" for the object named in the back link. */
  title: string;
  /**
   * The link back to the object: its name and its detail page. Left out only
   * for the settings of the scope the sidebar is in (the cluster), which
   * is a sidebar item and has no detail page to go back to.
   */
  back?: { label: string; href: string };
  /**
   * What the object in the back link sits under, outermost first, when the
   * sidebar does not name it: the table a table's privacy belongs to. It comes
   * before the object in the breadcrumb.
   */
  parents?: PageCrumb[];
  /**
   * Set when the person may not read this object. The one sentence is shown in
   * place of the sections.
   */
  notice?: string;
  /** SettingsSection only, and one Danger section. The template puts Danger last. */
  children?: ReactNode;
}

/** Changing how an existing object behaves: one column of sections, each its own form. */
export function SettingsPage({
  title,
  back,
  parents,
  notice,
  children,
}: SettingsPageProps): React.JSX.Element {
  // The breadcrumb names the object by its name, then this page. A settings
  // page that is a sidebar item is named by the sidebar.
  usePublishPageBreadcrumb(back ? title : "", back ? [...(parents ?? []), back] : undefined);
  const sections = readSections(children, "SettingsPage", ["settings-section", "danger"]);
  return (
    <PageColumn>
      <DashboardPageHeader className="md:items-start">
        <div className="flex min-w-0 flex-col gap-1.5">
          {back ? (
            <Link
              href={back.href}
              className="inline-flex items-center gap-1 self-start text-sm text-muted-foreground underline underline-offset-4"
            >
              <BackLabel>{`Back to ${back.label}`}</BackLabel>
            </Link>
          ) : null}
          <DashboardPageTitle>{title}</DashboardPageTitle>
        </div>
      </DashboardPageHeader>
      {notice ? (
        <PageNotice>{notice}</PageNotice>
      ) : (
        <div className="flex flex-col gap-12">
          {orderSections(sections, ["settings-section", "danger"])}
        </div>
      )}
    </PageColumn>
  );
}
