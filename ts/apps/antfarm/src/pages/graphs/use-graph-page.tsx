import {
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  SettingsPageSkeleton,
} from "@antfly/design-system/console";
import type { ReactNode } from "react";
import { useParams } from "react-router-dom";
import { useGraph } from "@/hooks/use-graphs";
import { GRAPHS_PATH, GRAPHS_READ_NOTICE, type Graph, graphErrorMessage } from "@/lib/graphs";

export type GraphPageState =
  /** The page shows one notice in place of its content. */
  | { state: "notice"; name: string; notice: string }
  /** Something stands in for the page: a skeleton, an error or "not found". */
  | { state: "standing"; stand: ReactNode }
  | { state: "ready"; graph: Graph; refetch: () => void };

/**
 * What the pages of one graph share: the graph named in the address, and
 * what to show while it loads, when it fails to load, when this person may
 * not read it and when there is no such graph.
 */
export function useGraphPage(kind: "detail" | "settings"): GraphPageState {
  const name = useParams<{ graphName: string }>().graphName ?? "";
  const loaded = useGraph(name);
  const back = { label: "Back to graphs", href: GRAPHS_PATH };
  if (loaded.denied) return { state: "notice", name, notice: GRAPHS_READ_NOTICE };
  if (loaded.isLoading) {
    return {
      state: "standing",
      stand: kind === "settings" ? <SettingsPageSkeleton /> : <DetailPageSkeleton />,
    };
  }
  if (loaded.isError) {
    return {
      state: "standing",
      stand: (
        <DetailPageError
          title="Unable to load this graph"
          message={graphErrorMessage("load", loaded.error)}
          onRetry={loaded.refetch}
          retrying={loaded.isFetching}
          back={back}
        />
      ),
    };
  }
  if (!loaded.graph) {
    return {
      state: "standing",
      stand: (
        <DetailPageNotFound
          title="Graph not found"
          message="This instance has no graph with this name. It may have been dropped."
          back={back}
        />
      ),
    };
  }
  return { state: "ready", graph: loaded.graph, refetch: loaded.refetch };
}
