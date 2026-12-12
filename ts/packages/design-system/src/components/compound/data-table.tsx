"use client";

import {
  type ColumnDef,
  type ColumnFiltersState,
  flexRender,
  getCoreRowModel,
  getFilteredRowModel,
  getPaginationRowModel,
  getSortedRowModel,
  type OnChangeFn,
  type PaginationState,
  type Row,
  type SortingState,
  useReactTable,
} from "@tanstack/react-table";
import { ArrowDown, ArrowUp, ArrowUpDown, ChevronLeft, ChevronRight } from "lucide-react";
import * as React from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { ConsoleLink } from "@/console/provider";
import { compareSortValues, isMissingSortValue } from "@/lib/sort-order";
import { cn } from "@/lib/utils";

export type {
  ColumnDef,
  OnChangeFn,
  PaginationState,
  SortingState,
} from "@tanstack/react-table";

interface DataTableProps<TData, TValue> {
  /**
   * Names the table for assistive technology, usually the plural noun. Every
   * table is expected to have one.
   */
  label?: string;
  columns: ColumnDef<TData, TValue>[];
  data: TData[];
  filterColumn?: string;
  filterPlaceholder?: string;
  emptyMessage?: React.ReactNode;
  className?: string;
  /** Rows on a page, when the table keeps its own page. */
  pageSize?: number;
  /**
   * The sorted column, when the caller keeps the order, for example in the
   * address. Give `onSortingChange` with it. Left out, the table keeps its own.
   */
  sorting?: SortingState;
  onSortingChange?: OnChangeFn<SortingState>;
  /**
   * The page, when the caller keeps it. Give `onPaginationChange` with it. The
   * table then cuts the rows and draws no pager: the caller draws its own.
   * With `filterColumn`, a change of filter asks for the first page, and a page
   * past the end of the rows that are left is drawn as the last one that has
   * rows.
   */
  pagination?: PaginationState;
  onPaginationChange?: OnChangeFn<PaginationState>;
  /**
   * Called with the number of rows the filter leaves, when the table is first
   * drawn and whenever that number changes. A caller that keeps the page
   * counts its pages from it.
   */
  onFilteredRowCountChange?: (count: number) => void;
  /** False for a table that is given one page of rows and shows them all. */
  paginate?: boolean;
  /** Draws a border around the table. False for a flat table. Defaults to true. */
  bordered?: boolean;
  /**
   * The page a row opens. The cell of `rowLinkColumn` becomes one link that
   * covers the row. A link, button or field in another cell stays above the
   * link and takes its own clicks.
   */
  rowHref?: (row: TData) => string;
  /** The column that holds the row's link. Defaults to the first column. */
  rowLinkColumn?: string;
}

/**
 * A row link covers its row. In the other cells, links, buttons and fields
 * are raised above it, so each takes its own clicks.
 */
const RAISED_CONTROLS =
  "[&_:is(a,button,input,select,textarea,label,summary,[role=button],[role=checkbox],[role=switch],[tabindex])]:relative [&_:is(a,button,input,select,textarea,label,summary,[role=button],[role=checkbox],[role=switch],[tabindex])]:z-10";

type SortDirection = false | "asc" | "desc";

/** The words for what the next click on a sort header does. */
function nextSortAction(direction: SortDirection, canClear: boolean): string {
  if (direction === "asc") return "Sort descending";
  if (direction === "desc" && canClear) return "Clear sort";
  return "Sort ascending";
}

function ariaSortOf(direction: SortDirection): "ascending" | "descending" | "none" {
  if (direction === "asc") return "ascending";
  if (direction === "desc") return "descending";
  return "none";
}

/**
 * The slice of a sortable column `DataTableSortButton` needs. A TanStack
 * column fits it. Without `clearSorting`, a descending column goes back to
 * ascending on the next click.
 */
export interface DataTableSortableColumn {
  getIsSorted: () => false | "asc" | "desc";
  toggleSorting: (desc?: boolean) => void;
  clearSorting?: () => void;
}

/**
 * A table of rows held in the browser, with sorting, paging and one text
 * filter. A column sorts when its definition sets `enableSorting: true` and
 * its `header` is text, or when its header renders `DataTableSortButton`.
 *
 * Sorting follows one rule unless a column names its own `sortingFn`: text
 * without regard to case and with numbers in order, missing values last in
 * both directions, and equal rows in the order they came.
 */
export function DataTable<TData, TValue>({
  label,
  columns,
  data,
  filterColumn,
  filterPlaceholder = "Filter…",
  emptyMessage = "No results.",
  className,
  pageSize = 10,
  sorting: controlledSorting,
  onSortingChange,
  pagination: controlledPagination,
  onPaginationChange,
  onFilteredRowCountChange,
  paginate = true,
  bordered = true,
  rowHref,
  rowLinkColumn,
}: DataTableProps<TData, TValue>) {
  const [ownSorting, setOwnSorting] = React.useState<SortingState>([]);
  const [ownPageIndex, setOwnPageIndex] = React.useState(0);
  const [columnFilters, setColumnFilters] = React.useState<ColumnFiltersState>([]);

  const sorting = controlledSorting ?? ownSorting;
  const pagination = React.useMemo(
    () => controlledPagination ?? { pageIndex: ownPageIndex, pageSize },
    [controlledPagination, ownPageIndex, pageSize]
  );
  // The table's own page: only the index is kept, and the size is the prop.
  const setOwnPagination = React.useCallback<OnChangeFn<PaginationState>>(
    (update) =>
      setOwnPageIndex((pageIndex) =>
        typeof update === "function" ? update({ pageIndex, pageSize }).pageIndex : update.pageIndex
      ),
    [pageSize]
  );
  const pagingControlled = controlledPagination !== undefined;

  // The table reverses a comparison for a descending order. Missing values
  // sort last in both directions, so the comparison reads the direction.
  const sortingRef = React.useRef(sorting);
  sortingRef.current = sorting;
  const defaultSort = React.useCallback(
    (rowA: Row<TData>, rowB: Row<TData>, columnId: string): number => {
      const a = rowA.getValue(columnId);
      const b = rowB.getValue(columnId);
      const aMissing = isMissingSortValue(a);
      const bMissing = isMissingSortValue(b);
      if (aMissing || bMissing) {
        if (aMissing === bMissing) return 0;
        const descending = sortingRef.current.find((sort) => sort.id === columnId)?.desc === true;
        const last = aMissing ? 1 : -1;
        return descending ? -last : last;
      }
      return compareSortValues(a, b);
    },
    []
  );

  const table = useReactTable({
    data,
    columns,
    defaultColumn: { sortingFn: defaultSort, sortUndefined: false },
    state: { sorting, columnFilters, pagination },
    onSortingChange: onSortingChange ?? setOwnSorting,
    onPaginationChange: onPaginationChange ?? setOwnPagination,
    onColumnFiltersChange: setColumnFilters,
    // One column sorts at a time.
    enableMultiSort: false,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
    getFilteredRowModel: getFilteredRowModel(),
    getPaginationRowModel: paginate ? getPaginationRowModel() : undefined,
    // A caller that keeps the page decides when it goes back to the first.
    autoResetPageIndex: !pagingControlled,
  });

  // The rows the filter leaves, in order, before the page is cut.
  const filteredRows = table.getPrePaginationRowModel().rows;
  const filteredRowCount = filteredRows.length;
  const reportCount = React.useRef(onFilteredRowCountChange);
  reportCount.current = onFilteredRowCountChange;
  React.useEffect(() => {
    reportCount.current?.(filteredRowCount);
  }, [filteredRowCount]);

  // A page the caller keeps can be past the end of the rows the filter
  // leaves. The table then draws the last page that has rows.
  let rows = table.getRowModel().rows;
  if (pagingControlled && paginate) {
    const size = Math.max(1, pagination.pageSize);
    const lastPageIndex = Math.max(0, Math.ceil(filteredRowCount / size) - 1);
    const pageIndex = Math.min(Math.max(0, pagination.pageIndex), lastPageIndex);
    rows = filteredRows.slice(pageIndex * size, (pageIndex + 1) * size);
  }
  const linkColumnId = rowHref
    ? (rowLinkColumn ?? table.getVisibleLeafColumns()[0]?.id)
    : undefined;
  const pageCount = table.getPageCount() || 1;
  const showPager = paginate && !pagingControlled && pageCount > 1;

  return (
    <div className={cn("space-y-4", className)}>
      {filterColumn ? (
        <Input
          placeholder={filterPlaceholder}
          aria-label={filterPlaceholder}
          value={(table.getColumn(filterColumn)?.getFilterValue() as string) ?? ""}
          onChange={(e) => {
            table.getColumn(filterColumn)?.setFilterValue(e.target.value);
            // A page the caller keeps starts again when the filter changes.
            if (pagingControlled && pagination.pageIndex !== 0) {
              onPaginationChange?.({ ...pagination, pageIndex: 0 });
            }
          }}
          className="max-w-sm"
        />
      ) : null}

      <div className={cn(bordered && "overflow-hidden rounded-lg border border-border")}>
        <Table aria-label={label}>
          <TableHeader>
            {table.getHeaderGroups().map((group) => (
              <TableRow key={group.id}>
                {group.headers.map((header) => {
                  const definition = header.column.columnDef;
                  const direction = header.column.getIsSorted();
                  // A header says its order when it is sorted, and that it has
                  // none when the column is marked as one that sorts.
                  const sorts = definition.enableSorting === true;
                  const ariaSort = direction || sorts ? ariaSortOf(direction) : undefined;
                  return (
                    <TableHead key={header.id} scope="col" aria-sort={ariaSort}>
                      {header.isPlaceholder ? null : sorts &&
                        typeof definition.header === "string" ? (
                        <DataTableSortButton column={header.column}>
                          {definition.header}
                        </DataTableSortButton>
                      ) : (
                        flexRender(definition.header, header.getContext())
                      )}
                    </TableHead>
                  );
                })}
              </TableRow>
            ))}
          </TableHeader>
          <TableBody>
            {rows.length ? (
              rows.map((row) => (
                <TableRow
                  key={row.id}
                  data-state={row.getIsSelected() && "selected"}
                  className={cn(rowHref && "relative")}
                >
                  {row.getVisibleCells().map((cell) => {
                    const content = flexRender(cell.column.columnDef.cell, cell.getContext());
                    const holdsLink = cell.column.id === linkColumnId;
                    return (
                      <TableCell
                        key={cell.id}
                        className={cn(rowHref && !holdsLink && RAISED_CONTROLS)}
                      >
                        {rowHref && holdsLink ? (
                          <ConsoleLink
                            href={rowHref(row.original)}
                            className="font-medium after:absolute after:inset-0 after:content-[''] focus-visible:outline-none focus-visible:after:outline-2 focus-visible:after:-outline-offset-2 focus-visible:after:outline-ring"
                          >
                            {content}
                          </ConsoleLink>
                        ) : (
                          content
                        )}
                      </TableCell>
                    );
                  })}
                </TableRow>
              ))
            ) : (
              <TableRow>
                <TableCell
                  colSpan={columns.length}
                  className="h-24 text-center text-muted-foreground"
                >
                  {emptyMessage}
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
      </div>

      {showPager ? (
        <div className="flex items-center justify-between">
          <p className="text-sm text-muted-foreground">
            Page {pagination.pageIndex + 1} of {pageCount}
          </p>
          <div className="flex items-center gap-2">
            <Button
              variant="outline"
              size="sm"
              onClick={() => table.previousPage()}
              disabled={!table.getCanPreviousPage()}
            >
              <ChevronLeft aria-hidden="true" className="mr-1 size-4" />
              Previous page
            </Button>
            <Button
              variant="outline"
              size="sm"
              onClick={() => table.nextPage()}
              disabled={!table.getCanNextPage()}
            >
              Next page
              <ChevronRight aria-hidden="true" className="ml-1 size-4" />
            </Button>
          </div>
        </div>
      ) : null}
    </div>
  );
}

/**
 * The header button of a column that sorts. It goes ascending, descending,
 * then back to the order the rows came in. A column without `clearSorting`
 * goes from descending back to ascending. Its accessible name is the
 * column's label alone, so a cell read out with its header says the column's
 * name and nothing else. What the next click does is the button's `title`,
 * and the order is said by `aria-sort` on the header cell.
 */
export function DataTableSortButton({
  column,
  children,
}: {
  column: DataTableSortableColumn;
  children: React.ReactNode;
}) {
  const direction = column.getIsSorted();
  const clearSorting = column.clearSorting;
  const Arrow = direction === "asc" ? ArrowUp : direction === "desc" ? ArrowDown : ArrowUpDown;
  return (
    <Button
      type="button"
      variant="ghost"
      size="sm"
      title={nextSortAction(direction, typeof clearSorting === "function")}
      className={cn("-ml-3 h-8 px-2", direction && "text-foreground")}
      onClick={() => {
        if (direction === "desc" && typeof clearSorting === "function") clearSorting.call(column);
        else column.toggleSorting(direction === "asc");
      }}
    >
      {children}
      <Arrow aria-hidden="true" className={cn("ml-2 size-3.5", !direction && "opacity-60")} />
    </Button>
  );
}
