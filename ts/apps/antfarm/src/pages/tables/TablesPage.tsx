import { Alert, AlertDescription, Skeleton } from "@antfly/design-system";
import {
  type Column,
  formatBytes,
  formatCount,
  LinkTable,
  ListFilter,
  ListPage,
  PageInRange,
  readTextFilter,
  type Sorters,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { useAuth } from "@/hooks/use-auth";
import { useDocumentCounts, useTables } from "@/hooks/use-tables";
import { tablePageLabel } from "@/lib/navigation";
import { tablePagePath, tablePageToOpen } from "@/lib/routes";
import {
  CREATE_TABLE_PATH,
  createTableUnavailable,
  TABLES_PATH,
  type Table,
  tableErrorMessage,
  tableIndexSummary,
  tablePath,
  tableRebuildingVersions,
  tableSize,
  tableStatus,
  tableStatusRank,
} from "@/lib/tables";

/** The list is paged only when it is longer than this. */
const PAGE_SIZE = 20;
/** The list can be filtered by name once it holds more tables than this. */
const FILTER_FROM = 5;

/** Tables: the tables of this instance, as a list. It is the first page of the app. */
export function TablesPage() {
  const { hasPermission } = useAuth();
  const [searchParams] = useSearchParams();
  const tables = useTables();
  // An old address that named no table asks for one here, and opens its page for the table chosen.
  const toOpen = tablePageToOpen(searchParams);
  // The list holds no counts, so each table is asked how many documents it holds.
  const counts = useDocumentCounts(tables.tables);

  // The text typed into the filter is kept in the address, beside the order and the page.
  const filter = readTextFilter(searchParams);
  const matching = tables.tables.filter((table) => filter.matches(table.name));

  const sorters: Sorters<Table> = {
    name: (table) => table.name,
    status: (table) => tableStatusRank(tableStatus(table, counts.get(table.name))),
    documents: (table) => counts.get(table.name),
    size: (table) => tableSize(table),
  };
  const sorted = sortList(matching, sorters, searchParams, TABLES_PATH, filter.params);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  const columns: Column<Table>[] = [
    {
      header: "Documents",
      sortKey: "documents",
      align: "end",
      cell: (table) => <DocumentsCell count={counts.get(table.name)} />,
    },
    { header: "Indexes", cell: tableIndexSummary },
    {
      header: "Size",
      sortKey: "size",
      align: "end",
      cell: (table) => {
        const size = tableSize(table);
        return size === null ? null : formatBytes(size);
      },
    },
  ];

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Tables"
        description="A table holds your documents and the indexes that search them."
        create={{
          label: "Create table",
          href: CREATE_TABLE_PATH,
          unavailableReason: createTableUnavailable(hasPermission),
        }}
        empty="No tables yet. A table holds your documents and the indexes that search them."
        loading={tables.isLoading}
        error={
          tables.isError
            ? {
                message: tableErrorMessage("load", tables.error),
                onRetry: tables.refetch,
                retrying: tables.isFetching,
              }
            : null
        }
        notice={
          tables.denied
            ? "Your account may not read this instance's tables. Ask an administrator for the Read permission on tables."
            : undefined
        }
        filters={
          toOpen || tables.tables.length > FILTER_FROM || filter.active ? (
            <>
              {toOpen ? (
                <Alert className="basis-full">
                  <AlertDescription>
                    Choose a table to open its {tablePageLabel(toOpen)} page.
                  </AlertDescription>
                </Alert>
              ) : null}
              {tables.tables.length > FILTER_FROM || filter.active ? (
                <ListFilter
                  label="Name"
                  value={filter.text}
                  hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
                />
              ) : null}
            </>
          ) : undefined
        }
        filtered={filter.active}
        pagination={
          pageCount > 1 ? { page, pageCount, hrefForPage: sorted.hrefForPage } : undefined
        }
      >
        <LinkTable
          label="Tables"
          rows={rows}
          rowKey={(table) => table.name}
          href={(table) => (toOpen ? tablePagePath(table.name, toOpen) : tablePath(table.name))}
          name={(table) => table.name}
          nameDetail={(table) => table.description || null}
          status={(table) => tableStatus(table, counts.get(table.name))}
          statusDetail={tableRebuildingVersions}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}

function DocumentsCell({ count }: { count: number | null | undefined }) {
  if (count === undefined) return <Skeleton className="ml-auto h-4 w-12" />;
  return count === null ? "Unknown" : formatCount(count);
}
