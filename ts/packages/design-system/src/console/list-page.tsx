"use client";

import { type ReactNode, useId, useState } from "react";
import {
  DashboardPageActions,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
} from "@/components/compound/dashboard-page";
import { type PageCrumb, usePublishPageBreadcrumb } from "./breadcrumb";
import { ConfirmDialog } from "./confirm-dialog";
import { midSentence } from "./format";
import { PageError } from "./page-error";
import {
  ActionButton,
  type CreateAction,
  type MenuAction,
  MoreMenu,
  type PageAction,
  PageColumn,
  PageNotice,
  readSections,
  SectionHeading,
} from "./page-parts";
import { TableSkeleton } from "./skeletons";
import { ListEmpty, ListPagination, type ListPaginationProps } from "./tables";

/**
 * A list either has one button that creates the noun, or a catalog of the
 * kinds that can be added, where each tile creates. It never has both.
 */
type ListPageCreation =
  | {
      /**
       * The page's one button. It creates the noun: a link to the create page,
       * or, for a noun with nothing to fill in, a confirmation this template
       * renders.
       */
      create?: CreateAction;
      /** The empty state: one sentence that says what the noun is for. */
      empty: string;
      catalog?: never;
    }
  | {
      /**
       * Exactly one Catalog, shown under the list. The header then has no
       * create button, the rows sit under "Your {nouns}", and that section is
       * left out when there are no rows. There is no empty state.
       */
      catalog: ReactNode;
      create?: never;
      empty?: never;
    };

interface ListPageBaseProps {
  /** The plural noun, or its collective name. */
  title: string;
  /** One line. */
  description?: string;
  /**
   * For the list of a child noun, which sits under its parent's route: the
   * parent object and its page. It comes before this list in the breadcrumb.
   * Pass an empty array when the list sits directly under its parent's list
   * (restores under Backups), so the breadcrumb still names this page.
   */
  parents?: PageCrumb[];
  /** Other list-level actions, such as export and import. */
  more?: MenuAction[];
  /** Filter controls, shown above the table. Pass them only when the list needs them. */
  filters?: ReactNode;
  /** True when a filter is narrowing the list, so an empty result is not the empty state. */
  filtered?: boolean;
  /**
   * The sentence shown when the list has objects and shows none of them,
   * whatever hid them: a filter the person turned on, or every one being
   * archived. It names the reason, in place of "Nothing matches these
   * filters." Set it only while that is the case.
   */
  noneShown?: string;
  /**
   * Set when the person may not read this list. The one sentence is shown in
   * place of the table, and the page has no button.
   */
  notice?: string;
  loading?: boolean;
  error?: { message?: string; onRetry: () => void; retrying?: boolean } | null;
  /**
   * Set when part of the list could not be loaded and the rest could. The rows
   * that loaded are shown, under one alert that names what is missing, with a
   * retry. Use `error` when nothing loaded.
   */
  incomplete?: { message: string; onRetry: () => void; retrying?: boolean } | null;
  pagination?: ListPaginationProps;
  /** Exactly one LinkTable or RecordsTable. */
  children: ReactNode;
}

export type ListPageProps = ListPageBaseProps & ListPageCreation;

/** One noun, as a table. */
export function ListPage({
  title,
  description,
  parents,
  create,
  more,
  filters,
  filtered = false,
  noneShown,
  empty,
  catalog,
  notice,
  loading = false,
  error,
  incomplete,
  pagination,
  children,
}: ListPageProps): React.JSX.Element {
  // A sidebar item's own list is named by the sidebar. A child noun's list is
  // below one, so it names itself and its parent.
  usePublishPageBreadcrumb(parents ? title : "", parents);
  const tables = readSections(children, "ListPage", ["table"]);
  const table = tables[0];
  if (!table || tables.length !== 1) {
    throw new Error("ListPage shows exactly one table. See DESIGN.md.");
  }
  const rows = table.element.props.rows;
  const rowCount = Array.isArray(rows) ? rows.length : 0;
  const settled = !loading && !error && !notice;
  const catalogs = catalog === undefined ? [] : readSections(catalog, "ListPage", ["catalog"]);
  const hasCatalog = catalog !== undefined;
  if (hasCatalog && catalogs.length !== 1) {
    throw new Error("ListPage shows exactly one catalog. See DESIGN.md.");
  }
  // A list with a part missing is not known to be empty. A list with a catalog
  // has no empty state: the catalog is what there is to do.
  const isEmpty =
    settled && rowCount === 0 && !filtered && !noneShown && !incomplete && !hasCatalog;
  const rowsHeadingId = useId();

  // The button either goes to the create page or opens the confirmation.
  const [confirmingCreate, setConfirmingCreate] = useState(false);
  const confirmation = create?.confirm;
  const createButton: PageAction | undefined = !create
    ? undefined
    : create.href !== undefined
      ? { label: create.label, href: create.href, unavailableReason: create.unavailableReason }
      : {
          label: create.label,
          onSelect: () => setConfirmingCreate(true),
          unavailableReason: create.unavailableReason,
        };

  let body: ReactNode;
  if (notice) {
    body = <PageNotice>{notice}</PageNotice>;
  } else if (error) {
    body = (
      <PageError
        title={`Unable to load ${midSentence(title)}`}
        message={error.message}
        onRetry={error.onRetry}
        retrying={error.retrying}
      />
    );
  } else if (loading) {
    body = <TableSkeleton />;
  } else if (isEmpty) {
    body = <ListEmpty sentence={empty ?? ""} create={createButton} />;
  } else if (hasCatalog) {
    const showRows = rowCount > 0 || filtered;
    body = (
      <>
        {incomplete ? (
          <PageError
            title="Part of this page could not be loaded"
            message={incomplete.message}
            onRetry={incomplete.onRetry}
            retrying={incomplete.retrying}
          />
        ) : null}
        {showRows ? (
          <section aria-labelledby={rowsHeadingId} className="flex flex-col gap-3">
            <SectionHeading id={rowsHeadingId} title={`Your ${midSentence(title)}`} />
            {filters ? <div className="flex flex-wrap items-end gap-3">{filters}</div> : null}
            {rowCount === 0 ? (
              <p className="py-8 text-sm text-muted-foreground">Nothing matches these filters.</p>
            ) : (
              table.element
            )}
            {pagination ? <ListPagination {...pagination} /> : null}
          </section>
        ) : null}
        {catalogs[0]?.element}
      </>
    );
  } else {
    body = (
      <>
        {incomplete ? (
          <PageError
            title="Part of this page could not be loaded"
            message={incomplete.message}
            onRetry={incomplete.onRetry}
            retrying={incomplete.retrying}
          />
        ) : null}
        {filters ? <div className="flex flex-wrap items-end gap-3">{filters}</div> : null}
        {rowCount === 0 ? (
          incomplete ? null : (
            <p className="py-8 text-sm text-muted-foreground">
              {noneShown ?? "Nothing matches these filters."}
            </p>
          )
        ) : (
          table.element
        )}
        {pagination ? <ListPagination {...pagination} /> : null}
      </>
    );
  }

  return (
    <PageColumn>
      <DashboardPageHeader className="md:items-start">
        <div className="flex min-w-0 flex-col gap-1.5">
          <DashboardPageTitle>{title}</DashboardPageTitle>
          {description ? <DashboardPageDescription>{description}</DashboardPageDescription> : null}
        </div>
        <DashboardPageActions className="items-start">
          {/* When the list is empty the create button moves into the empty state. */}
          {createButton && !isEmpty && !notice ? (
            <ActionButton action={createButton} variant="default" />
          ) : null}
          {notice ? null : <MoreMenu items={more} />}
        </DashboardPageActions>
      </DashboardPageHeader>
      <div className={hasCatalog ? "flex flex-col gap-10" : "flex flex-col gap-4"}>{body}</div>
      {create && confirmation ? (
        <ConfirmDialog
          open={confirmingCreate && !notice && !create.unavailableReason}
          onOpenChange={setConfirmingCreate}
          title={confirmation.title}
          consequence={confirmation.consequence}
          confirmLabel={confirmation.confirmLabel ?? create.label}
          onConfirm={async () => {
            if (await confirmation.onConfirm()) setConfirmingCreate(false);
          }}
          pending={confirmation.pending}
          destructive={false}
        />
      ) : null}
    </PageColumn>
  );
}
