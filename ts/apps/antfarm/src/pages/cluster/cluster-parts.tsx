import {
  type Column,
  ConsoleLink,
  formatBytes,
  formatCount,
  formatRelative,
  StatusLabel,
} from "@antfly/design-system/console";
import {
  type ClusterNode,
  type ClusterRange,
  isNamedTable,
  nodeStatus,
  UNASSIGNED,
} from "@/lib/cluster";
import { tablePath } from "@/lib/routes";

const mono = (text: string) => <span className="font-mono">{text}</span>;

export const nodeColumns: Column<ClusterNode>[] = [
  { header: "ID", cell: (node) => mono(node.id) },
  { header: "Status", cell: (node) => <StatusLabel {...nodeStatus(node)} /> },
  { header: "Address", cell: (node) => mono(node.address) },
  {
    header: "Last seen",
    // A server that gives no time reported the node in the status just read.
    cell: (node) =>
      node.lastSeen ? formatRelative(node.lastSeen) : node.healthy ? "Just now" : "Not reported",
  },
  { header: "Shards", align: "end", cell: (node) => formatCount(node.shards) },
];

const tableColumn: Column<ClusterRange> = {
  header: "Table",
  cell: (range) =>
    isNamedTable(range.table) ? (
      <ConsoleLink href={tablePath(range.table)} className="underline underline-offset-4">
        {range.table}
      </ConsoleLink>
    ) : (
      mono(range.table)
    ),
};
const shardColumn: Column<ClusterRange> = { header: "Shard", cell: (range) => mono(range.shard) };
const nodeColumn: Column<ClusterRange> = {
  header: "Node",
  cell: (range) => (range.node ? mono(range.node) : UNASSIGNED),
};
const roleColumn: Column<ClusterRange> = { header: "Role", cell: (range) => range.role ?? "" };
const stateColumn: Column<ClusterRange> = { header: "State", cell: (range) => range.state };
const sizeColumn: Column<ClusterRange> = {
  header: "Size",
  align: "end",
  cell: (range) => formatBytes(range.size),
};

/** The columns of the ranges on Cluster. */
export const rangeColumns: Column<ClusterRange>[] = [
  tableColumn,
  shardColumn,
  nodeColumn,
  roleColumn,
  stateColumn,
  sizeColumn,
];

/** The columns of Ranges, which also names the keys of each range and how many nodes vote on it. */
export const allRangeColumns: Column<ClusterRange>[] = [
  tableColumn,
  shardColumn,
  nodeColumn,
  roleColumn,
  stateColumn,
  { header: "Range", cell: (range) => <span className="break-all">{range.range}</span> },
  { header: "Voters", align: "end", cell: (range) => formatCount(range.voters) },
  sizeColumn,
];
