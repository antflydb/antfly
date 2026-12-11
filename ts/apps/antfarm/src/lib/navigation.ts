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
  PREFERENCES_PATH,
  parseTableRoute,
  RUNTIME_PROFILE_PATH,
  SECRETS_PATH,
  SQL_PATH,
  TABLE_PAGES,
  TABLES_PATH,
  type TablePage,
  TOOLS,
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
      label: "Model tools",
      items: [
        { id: "tool-chunk", label: "Chunk text", href: TOOLS.chunk, icon: Scissors },
        { id: "tool-extract", label: "Extract", href: TOOLS.extract, icon: Tag },
        { id: "tool-rerank", label: "Rerank", href: TOOLS.rerank, icon: ArrowUpDown },
        {
          id: "tool-knowledge-graph",
          label: "Knowledge graph",
          href: TOOLS.knowledgeGraph,
          icon: Network,
        },
        { id: "tool-embed", label: "Embed", href: TOOLS.embed, icon: Waypoints },
        { id: "tool-read", label: "Read image", href: TOOLS.read, icon: ScanLine },
        { id: "tool-transcribe", label: "Transcribe", href: TOOLS.transcribe, icon: Mic },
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

/**
 * The pages of a table that publish their own crumbs through their template:
 * the table, then the page and the object. For the other pages of a table the
 * navigation names the table and the sidebar item.
 */
const SELF_NAMED_TABLE_PAGES: TablePage[] = [
  "overview",
  "settings",
  "indexes",
  "uploadDocuments",
  "addDocument",
  "artifacts",
  "reprocess",
  "privacy",
  "search",
  "ask",
  "timeSeries",
  "graphIndex",
  "exploreEmbeddings",
  "exploreReranking",
  "exploreChunking",
];

/** True for a page of a table that is built from a template and names itself in the breadcrumb. */
export function tablePageNamesItself(pathname: string): boolean {
  const route = parseTableRoute(pathname);
  if (!route) return false;
  if (ARTIFACT_ADDRESS.test(route.rest)) return true;
  return SELF_NAMED_TABLE_PAGES.some((page) => {
    const rest = TABLE_PAGES[page];
    return rest === "" ? route.rest === "" : under(`/${route.rest}`, `/${rest}`);
  });
}

export interface Crumb {
  label: string;
  href?: string;
}

/**
 * The crumbs the sidebar knows for an address: the sidebar item, with the
 * table before it inside a table. The header's breadcrumb adds the crumbs the
 * page published for what is below the item, so objects are named by the page
 * and never by the address.
 */
export function navCrumbs(pathname: string): Crumb[] {
  const { table, groups } = navFor(pathname);
  const active = activeNavItem(groups, pathname);
  const crumbs: Crumb[] = [];
  if (table !== null) {
    crumbs.push({ label: "Tables", href: TABLES_PATH });
    // A page built from a template names the table and itself.
    if (tablePageNamesItself(pathname)) return crumbs;
    crumbs.push({ label: table, href: tablePath(table) });
    // The table's own crumb is its Overview.
    if (active && active.id !== "table-overview") {
      crumbs.push({ label: active.label, href: active.href });
    }
  } else if (active) {
    crumbs.push({ label: active.label, href: active.href });
  } else {
    // A page of the account menu is named as the menu names it.
    const account = activeNavItem([{ label: "Account", items: accountNav() }], pathname);
    if (account) crumbs.push({ label: account.label, href: account.href });
  }
  return crumbs;
}
