import {
  CreatePageSkeleton,
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  ListPageSkeleton,
  type PageCrumb,
  SettingsPageSkeleton,
  WorkbenchPageSkeleton,
} from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { useParams } from "react-router-dom";
import { useAuth } from "@/hooks/use-auth";
import { useTable } from "@/hooks/use-tables";
import {
  changeTableUnavailable,
  TABLE_READ_NOTICE,
  TABLES_PATH,
  type Table,
  tableErrorMessage,
  tablePath,
} from "@/lib/tables";

/** The table named in the address. */
export function useTableName(): string {
  return useParams<{ tableName: string }>().tableName ?? "";
}

/** The table's crumb, for the pages below its Overview. */
export function tableCrumb(table: string): PageCrumb {
  return { label: table, href: tablePath(table) };
}

/** Shown in place of any page under a table the instance does not have. */
export function TableNotFound() {
  return (
    <DetailPageNotFound
      title="Table not found"
      message="This instance has no table with this name. It may have been dropped."
      back={{ label: "Back to tables", href: TABLES_PATH }}
    />
  );
}

export type TablePageState =
  /** The page shows one notice in place of its content. */
  | { state: "notice"; name: string; notice: string }
  /** Something stands in for the page: a skeleton, an error or "not found". */
  | { state: "standing"; stand: ReactNode }
  | {
      state: "ready";
      table: Table;
      /** Why this person may not change the table, or undefined when they may. */
      changeUnavailable: string | undefined;
    };

/**
 * What every page under a table shares: the table named in the address, and
 * what to show while it loads, when it fails to load, when this person may
 * not read it and when there is no such table.
 */
export function useTablePage(
  kind: "detail" | "list" | "create" | "settings" | "workbench"
): TablePageState {
  const name = useTableName();
  const { hasPermission } = useAuth();
  const loaded = useTable(name);

  if (loaded.denied) return { state: "notice", name, notice: TABLE_READ_NOTICE };
  if (loaded.isLoading) {
    return {
      state: "standing",
      stand:
        kind === "settings" ? (
          <SettingsPageSkeleton />
        ) : kind === "create" ? (
          <CreatePageSkeleton />
        ) : kind === "list" ? (
          <ListPageSkeleton />
        ) : kind === "workbench" ? (
          <WorkbenchPageSkeleton />
        ) : (
          <DetailPageSkeleton />
        ),
    };
  }
  if (loaded.isError) {
    return {
      state: "standing",
      stand: (
        <DetailPageError
          title="Unable to load this table"
          message={tableErrorMessage("load", loaded.error)}
          onRetry={loaded.refetch}
          retrying={loaded.isFetching}
          back={{ label: "Back to tables", href: TABLES_PATH }}
        />
      ),
    };
  }
  if (!loaded.table) return { state: "standing", stand: <TableNotFound /> };
  return {
    state: "ready",
    table: loaded.table,
    changeUnavailable: changeTableUnavailable(hasPermission, loaded.table.name),
  };
}
