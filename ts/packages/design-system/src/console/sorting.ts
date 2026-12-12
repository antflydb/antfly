/**
 * Sorting for a list that loads whole. The order is worked out in the browser,
 * over every row and before the list is cut into pages, and it is kept in the
 * address as `?sort=<column>&dir=asc|desc`.
 *
 * The model is TanStack Table's, which the design system's DataTable uses: one
 * sorted column as `{ id, desc }`, a header that goes ascending, descending,
 * then back to the list's own order, missing values last in both directions,
 * and rows that compare equal left in the list's own order.
 */

import { compareSortValues, isMissingSortValue } from "@/lib/sort-order";
import type { DateInput } from "./format";

/** The sorted column. The shape is TanStack Table's `ColumnSort`. */
export interface ListSort {
  id: string;
  desc: boolean;
}

/** What a row is ordered by. Null, undefined and NaN are missing, and sort last. */
export type SortValue = string | number | null | undefined;

/**
 * What each sortable column is ordered by, keyed by the column's name in the
 * address. `name` is the first column and `status` the second; any other
 * column names its key with `sortKey`. Text is compared without regard to
 * case; a date is given as a timestamp, with `sortDate`.
 */
export type Sorters<Row> = Record<string, (row: Row) => SortValue>;

/** What a table needs to show its sortable headers. */
export interface TableSort {
  current: ListSort | null;
  /** The keys of the columns that sort. */
  keys: ReadonlySet<string>;
  /** The address of page 1 in the given order, or in the list's own order for null. */
  hrefFor: (sort: ListSort | null) => string;
}

export interface SortedList<Row> {
  /** Every row, in the order the address asks for. */
  rows: Row[];
  /** Pass to the table as `sort`. */
  sort: TableSort;
  /** The address of a page of the list, in the same order and with the same filters. */
  hrefForPage: (page: number) => string;
  /** The address of page 1 in the same order with other filters: what a filter field writes. */
  hrefForFilters: (filters: URLSearchParams) => string;
}

/** A date as the timestamp it sorts by, or null when there is none. */
export function sortDate(value: DateInput): number | null {
  if (value === null || value === undefined || value === "") return null;
  const time = value instanceof Date ? value.getTime() : new Date(value).getTime();
  return Number.isNaN(time) ? null : time;
}

/** The order the address asks for. A column or direction the list does not have is ignored. */
export function readSort(
  searchParams: { get: (name: string) => string | null },
  sorters: Sorters<never>
): ListSort | null {
  const id = searchParams.get("sort");
  if (!id || !Object.hasOwn(sorters, id)) return null;
  const direction = searchParams.get("dir") ?? "asc";
  if (direction !== "asc" && direction !== "desc") return null;
  return { id, desc: direction === "desc" };
}

/** What clicking a column's header gives: ascending, then descending, then the list's own order. */
export function nextSort(current: ListSort | null, id: string): ListSort | null {
  if (current?.id !== id) return { id, desc: false };
  return current.desc ? null : { id, desc: true };
}

/** The rows in the given order. With no order, they are returned as they came. */
export function sortRows<Row>(rows: Row[], sorters: Sorters<Row>, sort: ListSort | null): Row[] {
  const value = sort && Object.hasOwn(sorters, sort.id) ? sorters[sort.id] : undefined;
  if (!sort || !value) return rows;
  // Array.prototype.sort is stable, so rows that compare equal keep the list's own order.
  return rows
    .map((row) => ({ row, by: value(row) }))
    .sort((a, b) => {
      const aMissing = isMissingSortValue(a.by);
      const bMissing = isMissingSortValue(b.by);
      if (aMissing || bMissing) return aMissing === bMissing ? 0 : aMissing ? 1 : -1;
      const order = compareSortValues(a.by, b.by);
      return sort.desc ? -order : order;
    })
    .map((entry) => entry.row);
}

/**
 * The address of a list: its filters, then its order, then its page. Page 1
 * and the list's own order are not written, so the plain list keeps its plain
 * address.
 */
export function listHref(
  path: string,
  options: { sort?: ListSort | null; page?: number; filters?: URLSearchParams }
): string {
  const query = new URLSearchParams(options.filters);
  if (options.sort) {
    query.set("sort", options.sort.id);
    query.set("dir", options.sort.desc ? "desc" : "asc");
  }
  if (options.page !== undefined && options.page > 1) query.set("page", String(options.page));
  const suffix = query.toString();
  return suffix ? `${path}?${suffix}` : path;
}

/**
 * A whole list in the order its address asks for. Call it with every row left
 * after the filters, and cut the pages from what it returns.
 *
 * `filters` are the list's other values in the address, which a change of
 * order or page keeps.
 */
export function sortList<Row>(
  rows: Row[],
  sorters: Sorters<Row>,
  searchParams: { get: (name: string) => string | null },
  path: string,
  filters?: URLSearchParams
): SortedList<Row> {
  const current = readSort(searchParams, sorters);
  return {
    rows: sortRows(rows, sorters, current),
    sort: {
      current,
      keys: new Set(Object.keys(sorters)),
      // A new order starts again at page 1.
      hrefFor: (sort) => listHref(path, { sort, filters }),
    },
    hrefForPage: (page) => listHref(path, { sort: current, page, filters }),
    // Other filters leave a list of another length, so they start again at page 1.
    hrefForFilters: (next) => listHref(path, { sort: current, filters: next }),
  };
}
