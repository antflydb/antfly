/**
 * The cluster as its pages read it: the nodes that hold data, the ranges of
 * each table and the node each copy of a range is on, the addresses and the
 * sentences. The cluster exists once per instance and is read whole.
 *
 * The status is read with `apiRequest`, because the SDK's method throws a
 * refusal without its HTTP status. A refusal carries its HTTP status, which
 * the page's sentence is chosen by.
 */

import type { StatusValue } from "@antfly/design-system/console";
import { type ApiConnection, apiRequest, sharedRequestError } from "@/lib/api-request";
import { CLUSTER_NODES_PATH, CLUSTER_PATH, CLUSTER_RANGES_PATH } from "@/lib/routes";

export { CLUSTER_NODES_PATH, CLUSTER_PATH, CLUSTER_RANGES_PATH };

// What the server answers. It has two shapes: `data` holds nodes, ranges and
// replicas, and an older server holds `stores` and `shards` by ID.

interface DataNode {
  data_id: number | string;
  api_url?: string;
  state?: string;
  health_class?: string;
  live?: boolean;
}

interface DataRange {
  group_id: number | string;
  table_id: number | string;
  table_name?: string;
  start_key?: string;
  end_key?: string | null;
  state?: string;
  leader_data_id?: number | string | null;
  disk_bytes?: number;
}

interface DataReplica {
  group_id: number | string;
  data_id: number | string;
}

interface ShardInfo {
  byte_range?: string[];
  shard_stats?: { storage?: { disk_size?: number } };
  peers?: string[];
  raft_status?: { leader_id?: string; voters?: string[] };
  initializing?: boolean;
  splitting?: boolean;
}

interface StoreStatus {
  id: string;
  api_url?: string;
  state?: string;
  last_seen?: string;
}

interface ShardStatus {
  id: string;
  table: string;
  state?: string;
  info?: ShardInfo;
}

export interface ClusterAnswer {
  health?: string;
  message?: string;
  deployment_mode?: string;
  data?: { nodes?: DataNode[]; ranges?: DataRange[]; replicas?: DataReplica[] };
  stores?: { statuses?: Record<string, StoreStatus> };
  shards?: { statuses?: Record<string, ShardStatus> };
  metadata_info?: ShardInfo;
}

// What the pages show.

export interface ClusterNode {
  id: string;
  healthy: boolean;
  /** The host and port the node answers the API at, or empty. */
  address: string;
  /** When the node last reported, or null when the server does not say. */
  lastSeen: string | null;
  /** How many copies of ranges the node holds. */
  shards: number;
}

export type RangeRole = "Leader" | "Follower" | "Learner";

/** One copy of a range on one node. A range no node holds is one row with no node. */
export interface ClusterRange {
  key: string;
  table: string;
  shard: string;
  /** The node that holds this copy, or empty for a range no node holds. */
  node: string;
  role: RangeRole | null;
  state: string;
  /** The keys the range covers, as text. */
  range: string;
  /** The size of the range on disk in bytes, or null when the server does not say. */
  size: number | null;
  /** How many nodes vote on the range. */
  voters: number;
}

export interface Cluster {
  status: StatusValue;
  message: string | null;
  nodes: ClusterNode[];
  ranges: ClusterRange[];
  /** How many tables have a range. */
  tables: number;
  /** How many ranges there are, whatever number of nodes holds each. */
  rangeCount: number;
  /** The size of every range on disk in bytes. */
  disk: number;
  /** The node that leads the metadata group and how many vote in it, for a cluster that has one. */
  metadata: { leader: string | null; voters: number } | null;
}

/** The status of the cluster: Healthy, Degraded, Unhealthy or Unknown. */
export function clusterStatus(health: string | undefined): StatusValue {
  switch (health) {
    case "healthy":
      return { kind: "ok", label: "Healthy" };
    case "degraded":
      return { kind: "warn", label: "Degraded" };
    case "unhealthy":
    case "error":
      return { kind: "error", label: "Unhealthy" };
    default:
      return { kind: "neutral", label: "Unknown" };
  }
}

/** The status of a node: Healthy or Unhealthy. */
export function nodeStatus(node: ClusterNode): StatusValue {
  return node.healthy ? { kind: "ok", label: "Healthy" } : { kind: "error", label: "Unhealthy" };
}

function hostOf(url: string | undefined): string {
  if (!url) return "";
  try {
    const parsed = new URL(url);
    return `${parsed.hostname}:${parsed.port || (parsed.protocol === "https:" ? "443" : "80")}`;
  } catch {
    return url;
  }
}

function unhealthyWord(state: string | undefined): boolean {
  const word = state?.toLowerCase();
  return word === "unhealthy" || word === "error" || word === "degraded";
}

function words(state: string | undefined): string {
  const text = (state ?? "").replace(/[_-]+/g, " ").trim();
  return text ? `${text.charAt(0).toUpperCase()}${text.slice(1)}` : "Unknown";
}

/** The keys a range covers: "a to m", "From the start", "Every key". */
export function rangeText(start: string | undefined, end: string | null | undefined): string {
  const from = start ?? "";
  const to = end ?? "";
  if (!from && !to) return "Every key";
  if (!from) return `From the start to ${to}`;
  if (!to) return `${from} to the end`;
  return `${from} to ${to}`;
}

function copies(
  shard: { id: string; table: string; state: string; range: string; size: number | null },
  peers: string[],
  leader: string,
  voters: string[]
): ClusterRange[] {
  const base = { ...shard, shard: shard.id, voters: voters.length };
  if (peers.length === 0) {
    return [{ ...base, key: `${shard.id}:`, node: "", role: null }];
  }
  return peers.map((node) => ({
    ...base,
    key: `${shard.id}:${node}`,
    node,
    role:
      node === leader
        ? "Leader"
        : voters.length > 0 && !voters.includes(node)
          ? "Learner"
          : "Follower",
  }));
}

/** The cluster an answer of the server holds, in either of its shapes. */
export function clusterOfAnswer(answer: ClusterAnswer): Cluster {
  let nodes: Omit<ClusterNode, "shards">[];
  let ranges: ClusterRange[];

  const stores = answer.stores?.statuses;
  if (stores) {
    nodes = Object.values(stores).map((store) => ({
      id: String(store.id),
      healthy: store.state === "Healthy",
      address: hostOf(store.api_url),
      lastSeen: store.last_seen ?? null,
    }));
  } else {
    nodes = (answer.data?.nodes ?? []).map((node) => ({
      id: String(node.data_id),
      healthy: node.live !== false && !unhealthyWord(node.state ?? node.health_class),
      address: hostOf(node.api_url),
      lastSeen: null,
    }));
  }

  const shards = answer.shards?.statuses;
  if (shards) {
    ranges = Object.values(shards).flatMap((shard) => {
      const info = shard.info ?? {};
      const [start, end] = info.byte_range ?? [];
      return copies(
        {
          id: String(shard.id),
          table: shard.table,
          state: info.initializing
            ? "Initializing"
            : info.splitting
              ? "Splitting"
              : words(shard.state),
          range: rangeText(start, end),
          size: info.shard_stats?.storage?.disk_size ?? null,
        },
        info.peers ?? [],
        info.raft_status?.leader_id ?? "",
        info.raft_status?.voters ?? []
      );
    });
  } else {
    const replicas = new Map<string, string[]>();
    for (const replica of answer.data?.replicas ?? []) {
      const group = String(replica.group_id);
      replicas.set(group, [...(replicas.get(group) ?? []), String(replica.data_id)]);
    }
    ranges = (answer.data?.ranges ?? []).flatMap((range) => {
      const id = String(range.group_id);
      const peers = replicas.get(id) ?? [];
      const leader =
        range.leader_data_id === null || range.leader_data_id === undefined
          ? ""
          : String(range.leader_data_id);
      return copies(
        {
          id,
          table: range.table_name || String(range.table_id),
          state: words(range.state),
          range: rangeText(range.start_key, range.end_key),
          size: range.disk_bytes ?? null,
        },
        peers,
        leader,
        peers.length > 0 ? peers : leader ? [leader] : []
      );
    });
  }

  nodes.sort((a, b) => a.id.localeCompare(b.id, undefined, { numeric: true }));
  ranges.sort(
    (a, b) =>
      a.table.localeCompare(b.table) ||
      a.shard.localeCompare(b.shard, undefined, { numeric: true }) ||
      a.node.localeCompare(b.node, undefined, { numeric: true })
  );
  const sizes = new Map(ranges.map((range) => [range.shard, range.size ?? 0]));
  const metadata = answer.metadata_info;
  return {
    status: clusterStatus(answer.health),
    message: answer.message?.trim() || null,
    nodes: nodes.map((node) => ({
      ...node,
      shards: ranges.filter((range) => range.node === node.id).length,
    })),
    ranges,
    tables: new Set(ranges.map((range) => range.table)).size,
    rangeCount: sizes.size,
    disk: [...sizes.values()].reduce((sum, size) => sum + size, 0),
    metadata:
      answer.deployment_mode !== "standalone" && metadata
        ? {
            leader: metadata.raft_status?.leader_id || null,
            voters: metadata.raft_status?.voters?.length ?? 0,
          }
        : null,
  };
}

/**
 * True for a table name a person gave. A server that reports a table by an
 * internal identifier writes it as "table:" and the identifier.
 */
export function isNamedTable(table: string): boolean {
  return table !== "" && !table.startsWith("table:") && !/^\d+$/.test(table);
}

// Requests.

export function clusterQueryKey(apiUrl: string) {
  return [apiUrl, "cluster"] as const;
}

/** How often the pages read the cluster again, unless the Cluster page's address chooses another interval. */
export const CLUSTER_REFRESH_MS = 10_000;

/** The address parameter of the interval the Cluster page reads itself again at. */
export const REFRESH_PARAM = "refresh";

/** The intervals the Cluster page offers, shortest first, each in seconds or null for none. */
export const CLUSTER_REFRESH_OPTIONS: Array<{ value: string; seconds: number | null }> = [
  { value: "5", seconds: 5 },
  { value: "10", seconds: 10 },
  { value: "30", seconds: 30 },
  { value: "60", seconds: 60 },
  { value: "off", seconds: null },
];

const DEFAULT_REFRESH = "10";

/** The interval an address chooses, as one of the offered values. An unknown one is the default. */
export function readClusterRefresh(params: URLSearchParams): string {
  const asked = params.get(REFRESH_PARAM);
  return CLUSTER_REFRESH_OPTIONS.some((option) => option.value === asked)
    ? (asked as string)
    : DEFAULT_REFRESH;
}

/** How often to read the cluster again at an interval, in milliseconds, or false for never. */
export function clusterRefreshMs(value: string): number | false {
  const seconds = CLUSTER_REFRESH_OPTIONS.find((option) => option.value === value)?.seconds;
  return seconds ? seconds * 1000 : seconds === null ? false : CLUSTER_REFRESH_MS;
}

/** The Cluster page's address at an interval. The default leaves it out. */
export function clusterRefreshHref(value: string): string {
  return value === DEFAULT_REFRESH ? CLUSTER_PATH : `${CLUSTER_PATH}?${REFRESH_PARAM}=${value}`;
}

/**
 * Reads JSON and keeps a whole number too large for a JavaScript number as
 * the text the server wrote, so the ID of a range is shown digit for digit.
 * A browser that does not give a reviver the source text reads it as a number.
 */
export function parseKeepingLargeIntegers(text: string): unknown {
  const revive = (_key: string, value: unknown, context?: { source?: string }) =>
    typeof value === "number" &&
    !Number.isSafeInteger(value) &&
    context?.source !== undefined &&
    /^-?\d+$/.test(context.source)
      ? context.source
      : value;
  return JSON.parse(text, revive as (key: string, value: unknown) => unknown);
}

export async function getCluster(
  connection: ApiConnection,
  signal?: AbortSignal
): Promise<Cluster> {
  const answer = await apiRequest<ClusterAnswer | undefined>(
    connection,
    "GET",
    "/cluster",
    undefined,
    signal,
    parseKeepingLargeIntegers
  );
  return clusterOfAnswer(answer ?? {});
}

// Addresses.

/** Ranges narrowed to a table, a node or both. */
export function clusterRangesPath(filters: { table?: string; node?: string } = {}): string {
  const params = new URLSearchParams();
  if (filters.table) params.set("table", filters.table);
  if (filters.node) params.set("node", filters.node);
  const search = params.toString();
  return search ? `${CLUSTER_RANGES_PATH}?${search}` : CLUSTER_RANGES_PATH;
}

// Sentences.

export const CLUSTER_DESCRIPTION =
  "The nodes that hold this instance's data, and where the ranges of each table are placed.";
export const CLUSTER_READ_NOTICE =
  "Your account may not read the status of this cluster. Ask an administrator to review your permissions.";
export const NODES_DESCRIPTION = "Every node that holds data in this cluster.";
export const NODES_EMPTY = "No nodes reported. A node holds the ranges of your tables.";
export const RANGES_DESCRIPTION =
  "Every copy of every range, one to a row. A range is a part of a table's documents, and each node that holds it has a copy.";
export const RANGES_EMPTY =
  "No ranges yet. A range is a part of a table's documents, and it appears when a table is created.";
export const UNASSIGNED = "Unassigned";

/** The sentence for a status that could not be read. Text from the server is never shown. */
export function clusterErrorMessage(error: unknown): string {
  return sharedRequestError(error) ?? "The cluster status could not be loaded. Retry in a moment.";
}
