import {
  DetailPageError,
  DetailPageSkeleton,
  ListPageSkeleton,
  type PageCrumb,
  SettingsPageSkeleton,
} from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { useAuth } from "@/hooks/use-auth";
import { usePrivacy } from "@/hooks/use-privacy";
import {
  PRIVACY_READ_NOTICE,
  type Privacy,
  privacyErrorMessage,
  privacyPath,
  readsPrivacy,
} from "@/lib/privacy";
import { tablePath } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

/** The table's crumb and Privacy's, for the pages below Privacy. */
export function privacyCrumbs(table: string): PageCrumb[] {
  return [tableCrumb(table), { label: "Privacy", href: privacyPath(table) }];
}

export type PrivacyPageState =
  /** The page shows one notice in place of its content. */
  | { state: "notice"; table: string; notice: string }
  /** Something stands in for the page: a skeleton, an error or "not found". */
  | { state: "standing"; stand: ReactNode }
  | { state: "ready"; table: string; privacy: Privacy };

/**
 * What the privacy pages share: the table named in the address, its privacy,
 * and what to show while it loads, when it fails to load and for a person who
 * may not read it. `watch` reads the privacy again as a scan goes on.
 */
export function usePrivacyPage(
  kind: "detail" | "list" | "settings",
  options: { watch?: boolean } = {}
): PrivacyPageState {
  const page = useTablePage(kind);
  const { hasPermission } = useAuth();
  const table = page.state === "ready" ? page.table.name : "";
  const allowed = table !== "" && readsPrivacy(hasPermission, table);
  const loaded = usePrivacy(table, { enabled: allowed, watch: options.watch });

  if (page.state === "notice") return { state: "notice", table: page.name, notice: page.notice };
  if (page.state === "standing") return page;
  if (!allowed || loaded.denied) return { state: "notice", table, notice: PRIVACY_READ_NOTICE };
  if (!loaded.isError && !loaded.privacy) {
    return {
      state: "standing",
      stand:
        kind === "settings" ? (
          <SettingsPageSkeleton />
        ) : kind === "list" ? (
          <ListPageSkeleton />
        ) : (
          <DetailPageSkeleton />
        ),
    };
  }
  if (loaded.isError || !loaded.privacy) {
    return {
      state: "standing",
      stand: (
        <DetailPageError
          title="Unable to load this table's privacy"
          message={privacyErrorMessage("load", loaded.error)}
          onRetry={loaded.refetch}
          retrying={loaded.isFetching}
          back={{ label: "Back to the table", href: tablePath(table) }}
        />
      ),
    };
  }
  return { state: "ready", table, privacy: loaded.privacy };
}
