"use client";

import { ArrowDown, ArrowUp, ArrowUpDown } from "lucide-react";
import { type ReactNode, useId } from "react";
import { Button } from "@/components/ui/button";
import { Empty, EmptyContent, EmptyDescription, EmptyHeader } from "@/components/ui/empty";
import { Pagination, PaginationContent, PaginationItem } from "@/components/ui/pagination";
import {
  Table,
  TableBody,
  TableCell,
  TableFooter,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { cn } from "@/lib/utils";
import {
  ActionButton,
  type MenuAction,
  MoreMenu,
  type PageAction,
  type SectionName,
} from "./page-parts";
import { ConsoleLink as Link, useConsole } from "./provider";
import { nextSort, type TableSort } from "./sorting";
import { StatusLabel, type StatusValue } from "./status-label";

/** A column after the name and status. Headers are sentence case. */
export interface Column<Row> {
  header: string;
  cell: (row: Row) => ReactNode;
  align?: "start" | "end";
  /**
   * The column's name in the address, when the list sorts by it. The header is
   * a sort button when the table's `sort` has an order for this key.
   */
  sortKey?: string;
  /**
   * For a table of records that ends with a total row: what this column adds
   * up to, over every record and not only the rows shown. A column without
   * one is blank in that row, and the first column reads "Total".
   */
  total?: string;
}

export interface LinkTableProps<Row> {
  /** Names the table for assistive technology, usually the plural noun. */
  label: string;
  rows: Row[];
  rowKey: (row: Row) => string;
  /** The object's detail page. The whole row opens it. */
  href: (row: Row) => string;
  /** The first column. It is always the object's name. */
  name: (row: Row) => string;
  /** One short line beneath the name, such as a key prefix. */
  nameDetail?: (row: Row) => ReactNode;
  nameHeader?: string;
  /**
   * A small logo or icon before the name, for an object that belongs to an
   * outside product. It is decoration: the name says what the object is.
   */
  nameIcon?: (row: Row) => ReactNode;
  /** The second column, when the noun has a status. */
  status?: (row: Row) => StatusValue | null | undefined;
  /** The reason for the status, when there is one, as a second line under the word. */
  statusDetail?: (row: Row) => string | null | undefined;
  columns?: Column<Row>[];
  /** Overflow actions. Only actions that also exist on the detail page. */
  rowActions?: (row: Row) => MenuAction[];
  /**
   * For a list that loads whole: the result of `sortList`. The name sorts by
   * the key `name`, the status by `status`, and a column by its `sortKey`.
   */
  sort?: TableSort;
}

/**
 * A column header. When the list sorts by the column, its text is a button
 * that goes ascending, descending, then back to the list's own order, and the
 * header says the order to assistive technology with `aria-sort`.
 */
function ColumnHead({
  header,
  sortKey,
  sort,
  align,
}: {
  header: string;
  sortKey?: string;
  sort?: TableSort;
  align?: "start" | "end";
}): React.JSX.Element {
  const className = cn(align === "end" && "text-right");
  if (!sort || !sortKey || !sort.keys.has(sortKey)) {
    return (
      <TableHead scope="col" className={className}>
        {header}
      </TableHead>
    );
  }
  return (
    <SortableHead
      header={header}
      sortKey={sortKey}
      sort={sort}
      align={align}
      className={className}
    />
  );
}

function SortableHead({
  header,
  sortKey,
  sort,
  align,
  className,
}: {
  header: string;
  sortKey: string;
  sort: TableSort;
  align?: "start" | "end";
  className: string;
}): React.JSX.Element {
  const { navigate } = useConsole();
  const direction = sort.current?.id === sortKey ? (sort.current.desc ? "desc" : "asc") : null;
  const Arrow = direction === "asc" ? ArrowUp : direction === "desc" ? ArrowDown : ArrowUpDown;
  // What the next click does. The order itself is said by the header's `aria-sort`.
  const next =
    direction === "asc"
      ? "Sort descending"
      : direction === "desc"
        ? "Clear sort"
        : "Sort ascending";
  return (
    <TableHead
      scope="col"
      className={className}
      aria-sort={direction === "asc" ? "ascending" : direction === "desc" ? "descending" : "none"}
    >
      <Button
        type="button"
        variant="ghost"
        size="sm"
        // The button is named by the column alone, so the header that is read
        // out with each cell stays the column's name. The action is its description.
        title={next}
        className={cn(
          "group/sort h-8 px-2 text-xs",
          align === "end" ? "-mr-2 flex-row-reverse" : "-ml-2",
          direction && "text-foreground"
        )}
        // The address changes in place, so the header keeps the focus.
        onClick={() => navigate(sort.hrefFor(nextSort(sort.current, sortKey)), { replace: true })}
      >
        {header}
        <Arrow
          aria-hidden="true"
          className={cn(
            "size-3.5",
            // Only the sorted column shows an arrow. The others show theirs when pointed at or focused.
            !direction &&
              "opacity-0 group-hover/sort:opacity-60 group-focus-visible/sort:opacity-60"
          )}
        />
      </Button>
    </TableHead>
  );
}

/**
 * A table of objects. Each row is one link to the object's detail page: the
 * name is the link, and it stretches over the row, so the row is one tab stop
 * and opens with Enter.
 */
export function LinkTable<Row>({
  label,
  rows,
  rowKey,
  href,
  name,
  nameDetail,
  nameHeader = "Name",
  nameIcon,
  status,
  statusDetail,
  columns = [],
  rowActions,
  sort,
}: LinkTableProps<Row>): React.JSX.Element {
  return (
    <Table aria-label={label}>
      <TableHeader>
        <TableRow>
          <ColumnHead header={nameHeader} sortKey="name" sort={sort} />
          {status ? <ColumnHead header="Status" sortKey="status" sort={sort} /> : null}
          {columns.map((column) => (
            <ColumnHead
              key={column.header}
              header={column.header}
              sortKey={column.sortKey}
              sort={sort}
              align={column.align}
            />
          ))}
          {rowActions ? (
            <TableHead scope="col">
              <span className="sr-only">Actions</span>
            </TableHead>
          ) : null}
        </TableRow>
      </TableHeader>
      <TableBody>
        {rows.map((row) => {
          const rowName = name(row);
          const rowStatus = status?.(row);
          const detail = nameDetail?.(row);
          const icon = nameIcon?.(row);
          const reason = statusDetail?.(row);
          return (
            <TableRow key={rowKey(row)} className="relative">
              <TableCell>
                {icon ? (
                  <span aria-hidden="true" className="mr-2 inline-flex align-middle">
                    {icon}
                  </span>
                ) : null}
                <Link
                  href={href(row)}
                  className="font-medium after:absolute after:inset-0 after:content-[''] focus-visible:outline-none focus-visible:after:outline-2 focus-visible:after:-outline-offset-2 focus-visible:after:outline-ring"
                >
                  {rowName}
                </Link>
                {detail ? <div className="text-xs text-muted-foreground">{detail}</div> : null}
              </TableCell>
              {status ? (
                <TableCell>
                  {rowStatus ? <StatusLabel {...rowStatus} /> : null}
                  {rowStatus && reason ? (
                    <div className="max-w-xs text-xs whitespace-normal text-muted-foreground">
                      {reason}
                    </div>
                  ) : null}
                </TableCell>
              ) : null}
              {columns.map((column) => (
                <TableCell
                  key={column.header}
                  className={cn(column.align === "end" && "text-right")}
                >
                  {column.cell(row)}
                </TableCell>
              ))}
              {rowActions ? (
                <TableCell className="relative z-10 w-px text-right">
                  <MoreMenu
                    items={rowActions(row)}
                    accessibleLabel={`More actions for ${rowName}`}
                    size="sm"
                  />
                </TableCell>
              ) : null}
            </TableRow>
          );
        })}
      </TableBody>
    </Table>
  );
}
LinkTable.consoleSection = "table" as SectionName;

/** The one action a record's row may carry. */
export interface RecordAction {
  /** Names the action and the noun: "Remove permission". Every row carries the same words. */
  label: string;
  /** What tells this row from the others when the button is read out: "read on orders". */
  rowName: string;
  onSelect: () => void;
  /** Shows the button disabled with this one line under it. */
  unavailableReason?: string;
}

export interface RecordsTableProps<Row> {
  /** Names the table for assistive technology. */
  label: string;
  rows: Row[];
  rowKey: (row: Row) => string;
  columns: Column<Row>[];
  /**
   * Only for a list of things added to a parent, whose rows have no page of
   * their own (the permissions of a user): the action that undoes the adding,
   * as a plain button at the end of each row. Return null for a row that has
   * none.
   */
  rowAction?: (row: Row) => RecordAction | null;
}

/**
 * The column of the row action stays at the right edge of the table while the
 * other columns scroll under it, so the action is in reach at any width.
 */
const RECORD_ACTION_COLUMN = "sticky right-0 bg-background pl-2";

function RecordActionButton({ action }: { action: RecordAction }): React.JSX.Element {
  const reasonId = useId();
  const unavailable = Boolean(action.unavailableReason);
  return (
    <div className="flex flex-col items-end gap-1">
      <Button
        type="button"
        variant="ghost"
        size="sm"
        // Every row carries the same words, so each button is named for its row.
        aria-label={`${action.label}: ${action.rowName}`}
        aria-describedby={unavailable ? reasonId : undefined}
        disabled={unavailable}
        onClick={action.onSelect}
      >
        {action.label}
      </Button>
      {unavailable ? (
        <p
          id={reasonId}
          className="max-w-40 text-xs whitespace-normal text-muted-foreground sm:max-w-xs"
        >
          {action.unavailableReason}
        </p>
      ) : null}
    </div>
  );
}

/**
 * A table of records: requests, events, log lines. A record has nothing more to
 * show, so its row is not a link.
 */
export function RecordsTable<Row>({
  label,
  rows,
  rowKey,
  columns,
  rowAction,
}: RecordsTableProps<Row>): React.JSX.Element {
  // The total row is there when a column has something to add up.
  const hasTotal = columns.some((column) => column.total !== undefined);
  return (
    <Table aria-label={label}>
      <TableHeader>
        <TableRow>
          {columns.map((column) => (
            <TableHead
              key={column.header}
              scope="col"
              className={cn(column.align === "end" && "text-right")}
            >
              {column.header}
            </TableHead>
          ))}
          {rowAction ? (
            <TableHead scope="col" className={RECORD_ACTION_COLUMN}>
              <span className="sr-only">Actions</span>
            </TableHead>
          ) : null}
        </TableRow>
      </TableHeader>
      <TableBody>
        {rows.map((row) => {
          const action = rowAction?.(row);
          return (
            <TableRow key={rowKey(row)} className="hover:bg-transparent">
              {columns.map((column) => (
                <TableCell
                  key={column.header}
                  className={cn(column.align === "end" && "text-right")}
                >
                  {column.cell(row)}
                </TableCell>
              ))}
              {rowAction ? (
                <TableCell className={cn("w-px text-right", RECORD_ACTION_COLUMN)}>
                  {action ? <RecordActionButton action={action} /> : null}
                </TableCell>
              ) : null}
            </TableRow>
          );
        })}
      </TableBody>
      {hasTotal ? (
        <TableFooter className="bg-transparent">
          <TableRow className="hover:bg-transparent">
            {columns.map((column, index) =>
              index === 0 ? (
                <TableHead key={column.header} scope="row" className="font-medium text-foreground">
                  Total
                </TableHead>
              ) : (
                <TableCell
                  key={column.header}
                  className={cn("font-medium", column.align === "end" && "text-right")}
                >
                  {column.total}
                </TableCell>
              )
            )}
            {rowAction ? <TableCell className={RECORD_ACTION_COLUMN} /> : null}
          </TableRow>
        </TableFooter>
      ) : null}
    </Table>
  );
}
RecordsTable.consoleSection = "table" as SectionName;

export interface ListEmptyProps {
  /** One sentence that says what the noun is for. */
  sentence: string;
  /** The create button. Omitted for nouns that are not created by hand. */
  create?: PageAction;
}

/** The empty state of a list: one sentence and the create button. */
export function ListEmpty({ sentence, create }: ListEmptyProps): React.JSX.Element {
  return (
    <Empty>
      <EmptyHeader>
        <EmptyDescription>{sentence}</EmptyDescription>
      </EmptyHeader>
      {create ? (
        <EmptyContent>
          <ActionButton action={create} variant="default" align="start" />
        </EmptyContent>
      ) : null}
    </Empty>
  );
}

export interface ListPaginationProps {
  /** The current page, starting at 1. */
  page: number;
  /** How many pages there are, or null when the API does not say how long the list is. */
  pageCount: number | null;
  /** Whether a page follows this one. Needed only when `pageCount` is null. */
  hasNext?: boolean;
  /** The page lives in the URL, so a list can be linked to and returned to. */
  hrefForPage: (page: number) => string;
}

/** Previous and next links. Renders nothing when everything fits on one page. */
export function ListPagination({
  page,
  pageCount,
  hasNext: moreFollow = false,
  hrefForPage,
}: ListPaginationProps): React.JSX.Element | null {
  const hasPrevious = page > 1;
  const hasNext = pageCount === null ? moreFollow : page < pageCount;
  if (pageCount === null ? !hasPrevious && !hasNext : pageCount <= 1) return null;
  return (
    <Pagination aria-label="Pages" className="items-center justify-between">
      <p className="text-sm text-muted-foreground">
        {pageCount === null ? `Page ${page}` : `Page ${page} of ${pageCount}`}
      </p>
      <PaginationContent>
        <PaginationItem>
          {hasPrevious ? (
            <Button asChild variant="outline" size="sm">
              <Link href={hrefForPage(page - 1)} rel="prev">
                Previous page
              </Link>
            </Button>
          ) : (
            <Button type="button" variant="outline" size="sm" disabled>
              Previous page
            </Button>
          )}
        </PaginationItem>
        <PaginationItem>
          {hasNext ? (
            <Button asChild variant="outline" size="sm">
              <Link href={hrefForPage(page + 1)} rel="next">
                Next page
              </Link>
            </Button>
          ) : (
            <Button type="button" variant="outline" size="sm" disabled>
              Next page
            </Button>
          )}
        </PaginationItem>
      </PaginationContent>
    </Pagination>
  );
}
