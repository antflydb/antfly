import {
  type Column,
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
import { useIndexes } from "@/hooks/use-indexes";
import {
  createIndexPath,
  type Index,
  indexErrorMessage,
  indexedCount,
  indexesPath,
  indexName,
  indexPath,
  indexSize,
  indexStatus,
  indexStatusRank,
  indexType,
} from "@/lib/indexes";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";
import { INDEX_COLUMNS } from "./index-columns";

/** The list is paged, and can be filtered, only when it is longer than this. */
const PAGE_SIZE = 20;

const sorters: Sorters<Index> = {
  name: indexName,
  status: (index) => indexStatusRank(indexStatus(index)),
  type: indexType,
  indexed: indexedCount,
  size: indexSize,
};

const columns: Column<Index>[] = [
  INDEX_COLUMNS.type,
  INDEX_COLUMNS.model,
  INDEX_COLUMNS.indexed,
  INDEX_COLUMNS.size,
];

function IndexesList({
  table,
  changeUnavailable,
}: {
  table: Table;
  changeUnavailable: string | undefined;
}) {
  const [searchParams] = useSearchParams();
  const indexes = useIndexes(table.name);
  const path = indexesPath(table.name);

  // The text typed into the filter is kept in the address, beside the order and the page.
  const filter = readTextFilter(searchParams);
  const matching = indexes.indexes.filter((index) => filter.matches(indexName(index)));
  const sorted = sortList(matching, sorters, searchParams, path, filter.params);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Indexes"
        description="An index makes a table searchable: by meaning, by words or by the links between documents."
        parents={[tableCrumb(table.name)]}
        create={{
          label: "Create index",
          href: createIndexPath(table.name),
          unavailableReason: changeUnavailable,
        }}
        empty="No indexes yet. An index makes this table searchable."
        loading={indexes.isLoading}
        notice={indexes.denied ? "Your account may not read this table's indexes." : undefined}
        error={
          indexes.isError
            ? {
                message: indexErrorMessage("load", indexes.error),
                onRetry: indexes.refetch,
                retrying: indexes.isFetching,
              }
            : null
        }
        filters={
          indexes.indexes.length > PAGE_SIZE || filter.active ? (
            <ListFilter
              label="Name"
              value={filter.text}
              hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
            />
          ) : undefined
        }
        filtered={filter.active}
        pagination={
          pageCount > 1 ? { page, pageCount, hrefForPage: sorted.hrefForPage } : undefined
        }
      >
        <LinkTable
          label="Indexes"
          rows={rows}
          rowKey={indexName}
          href={(index) => indexPath(table.name, indexName(index))}
          name={indexName}
          status={indexStatus}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}

/** Indexes: the indexes of one table, as a list. */
export function IndexesPage() {
  const page = useTablePage("list");
  if (page.state === "notice") {
    return (
      <ListPage
        title="Indexes"
        parents={[tableCrumb(page.name)]}
        notice={page.notice}
        empty="No indexes yet. An index makes this table searchable."
      >
        <LinkTable<Index>
          label="Indexes"
          rows={[]}
          rowKey={indexName}
          href={() => ""}
          name={indexName}
        />
      </ListPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <IndexesList table={page.table} changeUnavailable={page.changeUnavailable} />;
}
