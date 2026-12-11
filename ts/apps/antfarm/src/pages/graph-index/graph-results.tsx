import { CodeValue, RecordsTable } from "@antfly/design-system/console";
import { ForceGraph, type GraphData, type GraphNode } from "@antfly/graph";
import type { GraphResult } from "@antfly/sdk";
import { useId, useMemo, useState } from "react";
import {
  formatWeight,
  type GraphView,
  nodeLabel,
  type ResultGraph,
  type ResultNode,
  shortKey,
} from "@/lib/graph-index";

/** The most edges the table of edges shows. A result with more says how many it holds. */
const MOST_EDGES_SHOWN = 200;

const NODE_COLORS = {
  start: { label: "Start", color: "var(--chart-1)" },
  document: { label: "Document", color: "var(--chart-6)" },
};

function Titled({
  title,
  note,
  children,
}: {
  title: string;
  note?: string;
  children: React.ReactNode;
}) {
  const titleId = useId();
  return (
    <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
      <h3 id={titleId} className="text-sm font-medium text-foreground">
        {title}
      </h3>
      {note ? <p className="text-xs text-muted-foreground">{note}</p> : null}
      {children}
    </section>
  );
}

/** What is known about one node: its key, how far it is, the path to it and its document. */
function NodeFacts({ node }: { node: ResultNode }) {
  return (
    <Titled title={node.label}>
      <dl className="flex flex-col gap-1 text-sm">
        <div className="flex flex-wrap gap-x-2">
          <dt className="text-muted-foreground">Key</dt>
          <dd className="min-w-0 break-all font-mono text-xs leading-5">{node.key}</dd>
        </div>
        {node.table ? (
          <div className="flex flex-wrap gap-x-2">
            <dt className="text-muted-foreground">Table</dt>
            <dd className="min-w-0 break-all font-mono text-xs leading-5">{node.table}</dd>
          </div>
        ) : null}
        {node.depth !== undefined ? (
          <div className="flex flex-wrap gap-x-2">
            <dt className="text-muted-foreground">Depth</dt>
            <dd>{node.depth}</dd>
          </div>
        ) : null}
        {node.path.length > 0 ? (
          <div className="flex flex-wrap gap-x-2">
            <dt className="text-muted-foreground">Path</dt>
            <dd className="min-w-0 break-words">
              {node.path.map((identity) => nodeLabel(identity)).join(", then ")}
            </dd>
          </div>
        ) : null}
      </dl>
      {node.document ? (
        <CodeValue
          value={JSON.stringify(node.document, null, 2)}
          label={`Document ${node.key}`}
          copyName="document"
        />
      ) : null}
    </Titled>
  );
}

/**
 * The result of a query to a graph index: its nodes and edges as two tables,
 * or drawn as a graph whose nodes open what is known about them.
 */
export function GraphResultViews({
  result,
  graph,
  view,
}: {
  result: GraphResult;
  graph: ResultGraph;
  view: GraphView;
}) {
  const [chosen, setChosen] = useState<string | null>(null);
  const byId = useMemo(() => new Map(graph.nodes.map((node) => [node.id, node])), [graph.nodes]);
  const selected = chosen ? (byId.get(chosen) ?? null) : null;
  const drawn = useMemo<GraphData<ResultNode>>(
    () => ({
      nodes: graph.nodes.map((node) => ({
        id: node.id,
        label: node.label,
        type: node.start ? "start" : "document",
        metric: node.returned ? 1 : node.depth !== undefined ? 1 / (node.depth + 1) : 1,
        metadata: node,
      })),
      edges: graph.edges.map((edge) => ({
        source: edge.source,
        target: edge.target,
        weight: edge.weight,
      })),
    }),
    [graph]
  );

  if (result.kind === "bindings" || result.kind === "aggregates") {
    // A graph query can also answer with rows or aggregates, which have no nodes to draw.
    return <CodeValue value={JSON.stringify(result, null, 2)} label="Result" copyName="JSON" />;
  }

  if (view === "graph") {
    return (
      <div className="flex flex-col gap-4" data-slot="graph-view">
        <figure className="flex flex-col gap-2">
          <div className="h-[560px] overflow-hidden rounded-md border">
            <ForceGraph
              data={drawn}
              colorConfig={NODE_COLORS}
              minHeight={560}
              className="border-0"
              showLegend
              showMinimap
              showSearch
              onNodeClick={(node: GraphNode<ResultNode>) => setChosen(node.id)}
              renderTooltip={(node) => (
                <div className="space-y-1">
                  <div className="font-medium">{node.label}</div>
                  <div className="text-xs text-muted-foreground">{node.metadata?.key}</div>
                  {node.metadata?.depth !== undefined ? (
                    <div className="text-xs">Depth {node.metadata.depth}</div>
                  ) : null}
                </div>
              )}
            />
          </div>
          <figcaption className="text-xs text-muted-foreground">
            Each circle is a document and each line an edge. Select a document to see what is known
            about it. The Table view lists the same documents and edges.
          </figcaption>
        </figure>
        {selected ? <NodeFacts node={selected} /> : null}
      </div>
    );
  }

  const nodes = [...graph.nodes].sort(
    (a, b) => (a.depth ?? Number.MAX_SAFE_INTEGER) - (b.depth ?? Number.MAX_SAFE_INTEGER)
  );
  const edges = graph.edges.slice(0, MOST_EDGES_SHOWN);
  return (
    <div className="flex flex-col gap-6" data-slot="graph-tables">
      <Titled title="Nodes">
        <RecordsTable
          label="Nodes"
          rows={nodes}
          rowKey={(node) => node.id}
          columns={[
            {
              header: "Key",
              cell: (node) => <span className="break-all font-mono text-xs">{node.key}</span>,
            },
            { header: "Name", cell: (node) => (node.start ? `${node.label} (start)` : node.label) },
            { header: "Table", cell: (node) => node.table ?? "" },
            {
              header: "Depth",
              align: "end",
              cell: (node) => (node.depth === undefined ? "" : String(node.depth)),
            },
            {
              header: "Path",
              cell: (node) => node.path.map((identity) => nodeLabel(identity)).join(", then "),
            },
          ]}
        />
      </Titled>
      <Titled
        title="Edges"
        note={
          graph.edges.length > edges.length
            ? `The first ${edges.length} of ${graph.edges.length.toLocaleString("en-US")} edges.`
            : undefined
        }
      >
        {edges.length > 0 ? (
          <RecordsTable
            label="Edges"
            rows={edges}
            rowKey={(edge) => edge.id}
            columns={[
              {
                header: "From",
                cell: (edge) => (
                  <span className="break-all font-mono text-xs">
                    {byId.get(edge.source)?.label ?? shortKey(edge.source)}
                  </span>
                ),
              },
              {
                header: "To",
                cell: (edge) => (
                  <span className="break-all font-mono text-xs">
                    {byId.get(edge.target)?.label ?? shortKey(edge.target)}
                  </span>
                ),
              },
              { header: "Type", cell: (edge) => edge.type ?? "" },
              { header: "Weight", align: "end", cell: (edge) => formatWeight(edge.weight) },
            ]}
          />
        ) : (
          <p className="text-sm text-muted-foreground">
            This result holds no edges. Check "Return the path to every document" under Options to
            see the edges between them.
          </p>
        )}
      </Titled>
    </div>
  );
}
