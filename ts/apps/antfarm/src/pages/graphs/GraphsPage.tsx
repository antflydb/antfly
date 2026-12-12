import {
  type Column,
  formatCount,
  LinkTable,
  ListFilter,
  ListPage,
  PageInRange,
  readTextFilter,
  type Sorters,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { useGraphs } from "@/hooks/use-graphs";
import {
  CREATE_GRAPH_PATH,
  GRAPHS_DESCRIPTION,
  GRAPHS_EMPTY,
  GRAPHS_PATH,
  GRAPHS_READ_NOTICE,
  type Graph,
  graphErrorMessage,
  graphPath,
} from "@/lib/graphs";

/** The list is paged, and can be filtered, only when it is longer than this. */
const PAGE_SIZE = 20;

const relationships = (graph: Graph) => graph.definition.relationships?.length ?? 0;

const sorters: Sorters<Graph> = {
  name: (graph) => graph.name,
  labels: (graph) => graph.definition.labels.length,
  relationships,
};

const columns: Column<Graph>[] = [
  {
    header: "Node labels",
    sortKey: "labels",
    align: "end",
    cell: (graph) => formatCount(graph.definition.labels.length),
  },
  {
    header: "Relationship types",
    sortKey: "relationships",
    align: "end",
    cell: (graph) => formatCount(relationships(graph)),
  },
  { header: "Revision", cell: (graph) => <span className="font-mono">{graph.revision}</span> },
];

/** Graphs: the graphs of this instance, as a list. */
export function GraphsPage() {
  const [searchParams] = useSearchParams();
  const graphs = useGraphs();

  const filter = readTextFilter(searchParams);
  const matching = graphs.graphs.filter((graph) => filter.matches(graph.name));
  const sorted = sortList(matching, sorters, searchParams, GRAPHS_PATH, filter.params);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Graphs"
        description={GRAPHS_DESCRIPTION}
        create={{ label: "Create graph", href: CREATE_GRAPH_PATH }}
        empty={GRAPHS_EMPTY}
        notice={graphs.denied ? GRAPHS_READ_NOTICE : undefined}
        loading={graphs.isLoading}
        error={
          graphs.isError
            ? {
                message: graphErrorMessage("load", graphs.error),
                onRetry: graphs.refetch,
                retrying: graphs.isFetching,
              }
            : null
        }
        filters={
          graphs.graphs.length > PAGE_SIZE || filter.active ? (
            <ListFilter
              label="Name"
              value={filter.text}
              hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
            />
          ) : undefined
        }
        filtered={filter.active}
        pagination={
          pageCount > 1 ? { page, pageCount, hrefForPage: sorted.hrefForPage } : undefined
        }
      >
        <LinkTable
          label="Graphs"
          rows={rows}
          rowKey={(graph) => graph.graph_id}
          href={(graph) => graphPath(graph.name)}
          name={(graph) => graph.name}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}
