import { ListPage, PageInRange, RecordsTable, wholeListPage } from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { SelectFilter } from "@/components/select-filter";
import { useCluster } from "@/hooks/use-cluster";
import {
  CLUSTER_READ_NOTICE,
  clusterErrorMessage,
  clusterRangesPath,
  RANGES_DESCRIPTION,
  RANGES_EMPTY,
} from "@/lib/cluster";
import { allRangeColumns } from "./cluster-parts";

const PAGE_SIZE = 50;

/** Ranges: every copy of every range, with the node that holds it. */
export function ClusterRangesPage() {
  const [searchParams] = useSearchParams();
  const loaded = useCluster();
  const ranges = loaded.cluster?.ranges ?? [];
  const table = searchParams.get("table") ?? "";
  const node = searchParams.get("node") ?? "";
  const matching = ranges.filter(
    (range) => (table === "" || range.table === table) && (node === "" || range.node === node)
  );
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const hrefForPage = (next: number) => {
    const href = clusterRangesPath({ table, node });
    return next > 1 ? `${href}${href.includes("?") ? "&" : "?"}page=${next}` : href;
  };
  const tables = [...new Set(ranges.map((range) => range.table))].map((value) => ({
    value,
    label: value,
  }));
  const nodes = (loaded.cluster?.nodes ?? []).map((entry) => ({
    value: entry.id,
    label: entry.id,
  }));

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={hrefForPage(page)} />
      <ListPage
        title="Ranges"
        description={RANGES_DESCRIPTION}
        // The sidebar names Cluster, and the page names itself after it.
        parents={[]}
        empty={RANGES_EMPTY}
        notice={loaded.denied ? CLUSTER_READ_NOTICE : undefined}
        loading={loaded.isLoading}
        error={
          loaded.isError && !loaded.cluster
            ? {
                message: clusterErrorMessage(loaded.error),
                onRetry: loaded.refresh,
                retrying: loaded.isFetching,
              }
            : null
        }
        filters={
          ranges.length > 0 ? (
            <div className="flex flex-wrap items-end gap-3">
              <SelectFilter
                label="Table"
                every="Every table"
                value={table}
                options={tables}
                hrefFor={(next) => clusterRangesPath({ table: next, node })}
              />
              <SelectFilter
                label="Node"
                every="Every node"
                value={node}
                options={nodes}
                hrefFor={(next) => clusterRangesPath({ table, node: next })}
              />
            </div>
          ) : undefined
        }
        filtered={table !== "" || node !== ""}
        pagination={pageCount > 1 ? { page, pageCount, hrefForPage } : undefined}
      >
        <RecordsTable
          label="Ranges"
          rows={matching.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE)}
          rowKey={(range) => range.key}
          columns={allRangeColumns}
        />
      </ListPage>
    </>
  );
}
