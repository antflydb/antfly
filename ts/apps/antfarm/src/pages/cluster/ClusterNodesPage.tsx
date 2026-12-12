import { ListPage, PageInRange, RecordsTable, wholeListPage } from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { useCluster } from "@/hooks/use-cluster";
import {
  CLUSTER_NODES_PATH,
  CLUSTER_READ_NOTICE,
  clusterErrorMessage,
  NODES_DESCRIPTION,
  NODES_EMPTY,
} from "@/lib/cluster";
import { nodeColumns } from "./cluster-parts";

const PAGE_SIZE = 50;

const hrefForPage = (page: number) =>
  page > 1 ? `${CLUSTER_NODES_PATH}?page=${page}` : CLUSTER_NODES_PATH;

/** Nodes: every node that holds data in the cluster. */
export function ClusterNodesPage() {
  const [searchParams] = useSearchParams();
  const loaded = useCluster();
  const nodes = loaded.cluster?.nodes ?? [];
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, nodes.length, PAGE_SIZE);
  return (
    <>
      <PageInRange outOfRange={outOfRange} href={hrefForPage(page)} />
      <ListPage
        title="Nodes"
        description={NODES_DESCRIPTION}
        // The sidebar names Cluster, and the page names itself after it.
        parents={[]}
        empty={NODES_EMPTY}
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
        pagination={pageCount > 1 ? { page, pageCount, hrefForPage } : undefined}
      >
        <RecordsTable
          label="Nodes"
          rows={nodes.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE)}
          rowKey={(node) => node.id}
          columns={nodeColumns}
        />
      </ListPage>
    </>
  );
}
