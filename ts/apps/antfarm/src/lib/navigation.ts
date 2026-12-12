/**
 * The sidebar: its groups and items, for the instance and for one table. The
 * sidebar, the breadcrumb and the command palette all read it, so an item has
 * one name and one address everywhere.
 */

import {
  ArrowUpDown,
  Bot,
  Cable,
  ClipboardCheck,
  Component,
  Database,
  FileStack,
  Gauge,
  KeyRound,
  LayoutDashboard,
  Library,
  LineChart,
  type LucideIcon,
  Mic,
  Network,
  Plug,
  ScanLine,
  Scissors,
  Search,
  Server,
  Settings,
  Share2,
  Shield,
  SlidersHorizontal,
  Table as TableIcon,
  Tag,
  Users,
  Waypoints,
  Workflow,
} from "lucide-react";
import { isProductEnabled } from "@/config/products";
import {
  CLUSTER_PATH,
  CONNECTIONS_PATH,
  CREATE_TABLE_PATH,
  GATEWAY_PATH,
  GRAPH_QUERY_PATH,
  GRAPHS_PATH,
  MODELS_PATH,
  PLAYGROUND,
  PREFERENCES_PATH,
  parseTableRoute,
  RUNTIME_PROFILE_PATH,
  SECRETS_PATH,
  SQL_PATH,
  TABLE_PAGES,
  TABLES_PATH,
  type TablePage,
  tablePagePath,
  tablePath,
  USERS_PATH,
} from "@/lib/routes";
import { isExternalAuthMode } from "@/runtime-config";

export interface NavItem {
  id: string;
  /** The item's name, in the sidebar, the breadcrumb and the palette. */
  label: string;
  href: string;
  icon: LucideIcon;
  /**
   * Addresses that are not under `href` and still belong to this item, as
   * path prefixes. The pages below an item keep it highlighted.
   */
  also?: string[];
}

export interface NavGroup {
  label: string;
  items: NavItem[];
}

/** The instance sidebar. Build flags and the sign-in mode decide which items exist. */
export function instanceNav(): NavGroup[] {
  const data = isProductEnabled("antfly");
  const inference = isProductEnabled("inference");
  const localAdmin = !isExternalAuthMode();
  const groups: NavGroup[] = [];

  if (data) {
    groups.push({
      label: "Data",
      items: [
        {
          id: "tables",
          label: "Tables",
          href: TABLES_PATH,
          icon: TableIcon,
          also: [CREATE_TABLE_PATH],
        },
        { id: "graphs", label: "Graphs", href: GRAPHS_PATH, icon: Network },
        { id: "graph-query", label: "Graph query", href: GRAPH_QUERY_PATH, icon: Share2 },
        { id: "sql", label: "SQL", href: SQL_PATH, icon: Database },
      ],
    });
  }

  const models: NavItem[] = [];
  if (inference) {
    models.push(
      { id: "models", label: "Models", href: MODELS_PATH, icon: Library },
      { id: "runtime-profile", label: "Runtime profile", href: RUNTIME_PROFILE_PATH, icon: Gauge }
    );
  }
  if (data) {
    models.push({ id: "connections", label: "Connections", href: CONNECTIONS_PATH, icon: Plug });
  }
  if (inference) {
    models.push({ id: "gateway", label: "Inference gateway", href: GATEWAY_PATH, icon: Cable });
  }
  if (models.length > 0) groups.push({ label: "Models", items: models });

  if (inference) {
    groups.push({
      label: "Model playground",
      items: [
        { id: "tool-chunk", label: "Chunk text", href: PLAYGROUND.chunk, icon: Scissors },
        { id: "tool-extract", label: "Extract", href: PLAYGROUND.extract, icon: Tag },
        { id: "tool-rerank", label: "Rerank", href: PLAYGROUND.rerank, icon: ArrowUpDown },
        {
          id: "tool-knowledge-graph",
          label: "Knowledge graph",
          href: PLAYGROUND.knowledgeGraph,
          icon: Network,
        },
        { id: "tool-embed", label: "Embed", href: PLAYGROUND.embed, icon: Waypoints },
        { id: "tool-read", label: "Read image", href: PLAYGROUND.read, icon: ScanLine },
        { id: "tool-transcribe", label: "Transcribe", href: PLAYGROUND.transcribe, icon: Mic },
      ],
    });
  }

  if (data) {
    const instance: NavItem[] = [
      { id: "cluster", label: "Cluster", href: CLUSTER_PATH, icon: Server },
    ];
    if (localAdmin) {
      instance.push(
        { id: "users", label: "Users", href: USERS_PATH, icon: Users },
        { id: "secrets", label: "Secrets", href: SECRETS_PATH, icon: KeyRound }
      );
    }
    groups.push({ label: "Instance", items: instance });
  }

  return groups;
}

/**
 * The pages of the account menu, in the sidebar footer. They are about the
 * person and this browser, so they are in no sidebar group.
 */
export function accountNav(): NavItem[] {
  return [
    { id: "preferences", label: "Preferences", href: PREFERENCES_PATH, icon: SlidersHorizontal },
  ];
}

function tableItem(
  table: string,
  page: TablePage,
  label: string,
  icon: LucideIcon,
  also?: string[]
): NavItem {
  return {
    id: `table-${page}`,
    label,
    href: tablePagePath(table, page),
    icon,
    also: also?.map((rest) => `${tablePath(table)}/${rest}`),
  };
}

/** The sidebar of one table, shown on every page under it. */
export function tableNav(table: string): NavGroup[] {
  return [
    {
      label: "Table",
      items: [
        tableItem(table, "overview", "Overview", LayoutDashboard),
        tableItem(table, "indexes", "Indexes", Library),
        // Reprocess table returns to Artifacts, and an artifact is reached from it.
        tableItem(table, "artifacts", "Artifacts", FileStack, ["reprocess"]),
        tableItem(table, "privacy", "Privacy", Shield),
        tableItem(table, "settings", "Settings", Settings),
      ],
    },
    {
      label: "Retrieval",
      items: [
        tableItem(table, "search", "Search", Search),
        tableItem(table, "searchComponent", "Search component", Component),
        tableItem(table, "ask", "Ask", Bot),
        tableItem(table, "answerPipeline", "Answer pipeline", Workflow),
        tableItem(table, "timeSeries", "Time series", LineChart),
        tableItem(table, "graphIndex", "Graph index", Network),
        tableItem(table, "evals", "Eval sets", ClipboardCheck),
      ],
    },
    {
      label: "Explore",
      items: [
        tableItem(table, "exploreEmbeddings", "Embeddings", Waypoints),
        tableItem(table, "exploreReranking", "Reranking", ArrowUpDown),
        tableItem(table, "exploreChunking", "Chunking", Scissors),
      ],
    },
  ];
}

/** The pages of a table that are reached from a page's actions, and not from the sidebar. */
const ACTION_PAGE_LABELS: Partial<Record<TablePage, string>> = {
  uploadDocuments: "Upload documents",
  addDocument: "Add document",
  reprocess: "Reprocess table",
  createIndex: "Create index",
};

/** The name of a page of a table, as the sidebar or the page's action names it. */
export function tablePageLabel(page: TablePage): string {
  const item = tableNav("")
    .flatMap((group) => group.items)
    .find((candidate) => candidate.id === `table-${page}`);
  return item?.label ?? ACTION_PAGE_LABELS[page] ?? "Overview";
}

function under(pathname: string, prefix: string): boolean {
  if (prefix === "/") return pathname === "/";
  return pathname === prefix || pathname.startsWith(`${prefix}/`);
}

/** How much of the address an item accounts for, or -1 when the address is not the item's. */
function reach(item: NavItem, pathname: string): number {
  let longest = -1;
  for (const prefix of [item.href, ...(item.also ?? [])]) {
    if (under(pathname, prefix)) longest = Math.max(longest, prefix.length);
  }
  return longest;
}

/** A document's artifact is reached from Artifacts, and its address is under the document. */
const ARTIFACT_ADDRESS = /^documents\/[^/]+\/artifacts(\/|$)/;

/**
 * The sidebar item the address belongs to: the one whose address reaches
 * furthest into it. A page below an item (one object, a create page) keeps
 * that item highlighted.
 */
export function activeNavItem(groups: NavGroup[], pathname: string): NavItem | null {
  const path = pathname.length > 1 ? pathname.replace(/\/+$/, "") : pathname;
  const items = groups.flatMap((group) => group.items);
  const route = parseTableRoute(path);
  if (route && ARTIFACT_ADDRESS.test(route.rest)) {
    return items.find((item) => item.id === "table-artifacts") ?? null;
  }
  let best: NavItem | null = null;
  let bestReach = -1;
  for (const item of items) {
    const itemReach = reach(item, path);
    if (itemReach > bestReach) {
      best = item;
      bestReach = itemReach;
    }
  }
  return best;
}

/** The sidebar an address is in: one table's, or the instance's. */
export function navFor(pathname: string): { table: string | null; groups: NavGroup[] } {
  const route = isProductEnabled("antfly") ? parseTableRoute(pathname) : null;
  return route
    ? { table: route.table, groups: tableNav(route.table) }
    : { table: null, groups: instanceNav() };
}

/**
 * The same page under another table, for the table switcher. A page below a
 * sidebar item (one index) has no counterpart in the other table, so the
 * switcher lands on the item it belongs to.
 */
export function switchTablePath(pathname: string, table: string): string {
  const route = parseTableRoute(pathname);
  if (!route) return tablePath(table);
  const active = activeNavItem(tableNav(route.table), pathname);
  const page = (Object.keys(TABLE_PAGES) as TablePage[]).find(
    (candidate) => `table-${candidate}` === active?.id
  );
  return tablePagePath(table, page ?? "overview");
}

export interface Crumb {
  label: string;
  href?: string;
}

/**
 * The crumbs the sidebar knows for an address: the sidebar item, or "Tables"
 * alone inside a table, where every page publishes the table and itself. The
 * header's breadcrumb adds the crumbs the page published, so objects are
 * named by the page and never by the address.
 */
export function navCrumbs(pathname: string): Crumb[] {
  const { table, groups } = navFor(pathname);
  if (table !== null) return [{ label: "Tables", href: TABLES_PATH }];
  const active = activeNavItem(groups, pathname);
  if (active) return [{ label: active.label, href: active.href }];
  // A page of the account menu is named as the menu names it.
  const account = activeNavItem([{ label: "Account", items: accountNav() }], pathname);
  return account ? [{ label: account.label, href: account.href }] : [];
}
