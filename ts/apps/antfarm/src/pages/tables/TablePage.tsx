import { Skeleton } from "@antfly/design-system";
import {
  type Column,
  DetailAlert,
  DetailPage,
  Fact,
  Facts,
  formatBytes,
  formatCount,
  LinkTable,
  type MenuAction,
  Related,
} from "@antfly/design-system/console";
import { useIndexes } from "@/hooks/use-indexes";
import { useDocumentCount } from "@/hooks/use-tables";
import {
  createIndexPath,
  type Index,
  indexErrorMessage,
  indexesPath,
  indexName,
  indexPath,
  indexStatus,
} from "@/lib/indexes";
import { tablePagePath } from "@/lib/routes";
import {
  type Table,
  tableRebuilding,
  tableRetrievalPages,
  tableSchemaSummary,
  tableSettingsPath,
  tableShardCount,
  tableSize,
  tableStatus,
} from "@/lib/tables";
import { INDEX_COLUMNS } from "../indexes/index-columns";
import { useTablePage } from "./use-table-page";

const indexColumns: Column<Index>[] = [
  { ...INDEX_COLUMNS.type, sortKey: undefined },
  { ...INDEX_COLUMNS.indexed, sortKey: undefined },
];

function TableOverview({
  table,
  changeUnavailable,
}: {
  table: Table;
  changeUnavailable: string | undefined;
}) {
  const documents = useDocumentCount(table);
  const indexes = useIndexes(table.name);
  const rebuilding = tableRebuilding(table);
  const size = tableSize(table);

  const menu: MenuAction[] = [
    { label: "Add document", href: tablePagePath(table.name, "addDocument") },
    {
      label: "Create index",
      href: createIndexPath(table.name),
      unavailableReason: changeUnavailable,
    },
    { label: "Reprocess table", href: tablePagePath(table.name, "reprocess") },
  ];

  return (
    <DetailPage
      title={table.name}
      // The name is the table's identifier, so it is copied from the title.
      titleCopy={{ label: "table name" }}
      status={tableStatus(table, documents)}
      primaryAction={{
        label: "Upload documents",
        href: tablePagePath(table.name, "uploadDocuments"),
      }}
      actions={[{ label: "Settings", href: tableSettingsPath(table.name) }]}
      menu={menu}
    >
      {rebuilding ? (
        <DetailAlert kind="info" title="Rebuilding">
          {rebuilding}
        </DetailAlert>
      ) : null}
      <Facts>
        <Fact label="Description" value={table.description} />
        <Fact
          label="Documents"
          value={
            documents === undefined ? (
              <Skeleton className="h-4 w-16" />
            ) : documents === null ? (
              "Unknown"
            ) : (
              formatCount(documents)
            )
          }
        />
        <Fact label="Size" value={size === null ? null : formatBytes(size)} />
        <Fact label="Shards" value={formatCount(tableShardCount(table))} />
        <Fact label="Schema" value={tableSchemaSummary(table)} />
      </Facts>
      <Related
        title="Retrieval"
        description="The pages that search this table, and what each still needs."
      >
        <LinkTable
          label="Retrieval"
          rows={tableRetrievalPages(table, documents)}
          rowKey={(row) => row.page}
          href={(row) => tablePagePath(table.name, row.page)}
          name={(row) => row.label}
          nameDetail={(row) => row.purpose}
          status={(row) => row.status}
          statusDetail={(row) => row.needs}
        />
      </Related>
      <Related
        title="Indexes"
        description="What makes this table searchable."
        all={{ label: "All indexes", href: indexesPath(table.name) }}
        state={{
          loading: indexes.isLoading,
          notice: indexes.denied ? "Your account may not read this table's indexes." : undefined,
          error: indexes.isError
            ? {
                message: indexErrorMessage("load", indexes.error),
                onRetry: indexes.refetch,
                retrying: indexes.isFetching,
              }
            : null,
        }}
      >
        <LinkTable
          label="Indexes"
          rows={indexes.indexes}
          rowKey={indexName}
          href={(index) => indexPath(table.name, indexName(index))}
          name={indexName}
          status={indexStatus}
          columns={indexColumns}
        />
      </Related>
    </DetailPage>
  );
}

/** Overview: one table, what it holds and what searches it. */
export function TablePage() {
  const page = useTablePage("detail");
  if (page.state === "notice") return <DetailPage title="Table" notice={page.notice} />;
  if (page.state === "standing") return page.stand;
  return <TableOverview table={page.table} changeUnavailable={page.changeUnavailable} />;
}
