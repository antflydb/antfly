import {
  DetailPage,
  DetailPageError,
  DetailPageSkeleton,
  Fact,
  Facts,
  formatBytes,
  formatCount,
  RecordsTable,
  Related,
} from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { useCluster } from "@/hooks/use-cluster";
import {
  CLUSTER_NODES_PATH,
  CLUSTER_RANGES_PATH,
  CLUSTER_READ_NOTICE,
  CLUSTER_REFRESH_OPTIONS,
  clusterErrorMessage,
  clusterRefreshHref,
  clusterRefreshMs,
  readClusterRefresh,
} from "@/lib/cluster";
import { nodeColumns, rangeColumns } from "./cluster-parts";

/** Cluster: the health of this instance's cluster, its nodes and where its ranges are placed. */
export function ClusterPage() {
  const [params] = useSearchParams();
  const interval = readClusterRefresh(params);
  const loaded = useCluster(clusterRefreshMs(interval));
  if (loaded.denied) return <DetailPage title="Cluster" notice={CLUSTER_READ_NOTICE} />;
  if (loaded.isLoading) return <DetailPageSkeleton />;
  const cluster = loaded.cluster;
  // A status that was read stays on the page when a later read fails.
  if (!cluster) {
    return (
      <DetailPageError
        title="Unable to load the cluster"
        message={clusterErrorMessage(loaded.error)}
        onRetry={loaded.refresh}
        retrying={loaded.isFetching}
      />
    );
  }
  return (
    <DetailPage
      title="Cluster"
      status={cluster.status}
      refresh={{
        value: interval,
        options: CLUSTER_REFRESH_OPTIONS,
        hrefFor: clusterRefreshHref,
      }}
      actions={[
        { label: "Refresh cluster", onSelect: loaded.refresh, pending: loaded.isRefreshing },
      ]}
    >
      <Facts>
        <Fact label="Data nodes" value={formatCount(cluster.nodes.length)} />
        <Fact label="Tables" value={formatCount(cluster.tables)} />
        <Fact label="Ranges" value={formatCount(cluster.rangeCount)} />
        {cluster.disk > 0 ? <Fact label="Disk" value={formatBytes(cluster.disk)} /> : null}
        {cluster.metadata ? (
          <Fact label="Metadata leader" value={cluster.metadata.leader ?? "None"} />
        ) : null}
        {cluster.metadata ? (
          <Fact label="Metadata voters" value={formatCount(cluster.metadata.voters)} />
        ) : null}
        {cluster.message ? <Fact label="Message" value={cluster.message} /> : null}
      </Facts>
      <Related
        title="Nodes"
        description="The nodes that hold data."
        all={{ label: "All nodes", href: CLUSTER_NODES_PATH }}
      >
        <RecordsTable
          label="Nodes"
          rows={cluster.nodes}
          rowKey={(node) => node.id}
          columns={nodeColumns}
        />
      </Related>
      <Related
        title="Ranges"
        description="Each copy of a range, with the node that holds it."
        all={{ label: "All ranges", href: CLUSTER_RANGES_PATH }}
      >
        <RecordsTable
          label="Ranges"
          rows={cluster.ranges}
          rowKey={(range) => range.key}
          columns={rangeColumns}
        />
      </Related>
    </DetailPage>
  );
}
