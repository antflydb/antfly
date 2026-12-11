import { DetailPageNotFound, type PageCrumb } from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { useParams } from "react-router-dom";
import { useEvalSet } from "@/hooks/use-eval-sets";
import { type EvalSet, evalSetPath, evalSetsPath } from "@/lib/eval-sets";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

/** The crumbs above the list of eval sets: the table. */
export function evalSetsCrumbs(table: string): PageCrumb[] {
  return [tableCrumb(table)];
}

/** The crumbs above one eval set: the table and the list. */
export function evalSetCrumbs(table: string): PageCrumb[] {
  return [tableCrumb(table), { label: "Eval sets", href: evalSetsPath(table) }];
}

/** The crumbs above a page of one eval set: the table, the list and the set. */
export function evalSetPageCrumbs(table: string, set: string): PageCrumb[] {
  return [...evalSetCrumbs(table), { label: set, href: evalSetPath(table, set) }];
}

export type EvalSetPageState =
  /** The page shows one notice in place of its content. */
  | { state: "notice"; table: string; set: string; notice: string }
  /** Something stands in for the page: a skeleton, an error or "not found". */
  | { state: "standing"; stand: ReactNode }
  | { state: "ready"; table: Table; set: EvalSet };

/**
 * What every page of one eval set shares: the table and the set named in the
 * address, and what to show while the table loads, when this person may not
 * read it and when this browser has no set with that name.
 */
export function useEvalSetPage(kind: "detail" | "list" | "create" | "workbench"): EvalSetPageState {
  const page = useTablePage(kind);
  const name = useParams<{ setName: string }>().setName ?? "";
  const set = useEvalSet(name);
  if (page.state === "notice") {
    return { state: "notice", table: page.name, set: name, notice: page.notice };
  }
  if (page.state === "standing") return page;
  if (!set) {
    return {
      state: "standing",
      stand: (
        <DetailPageNotFound
          title="Eval set not found"
          message="This browser has no eval set with this name. Eval sets are kept in the browser they were made in."
          back={{ label: "Back to eval sets", href: evalSetsPath(page.table.name) }}
        />
      ),
    };
  }
  return { state: "ready", table: page.table, set };
}
