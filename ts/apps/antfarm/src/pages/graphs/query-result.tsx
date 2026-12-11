import { Button } from "@antfly/design-system";
import { CodeValue, RecordsTable } from "@antfly/design-system/console";
import type { GraphValue } from "@antfly/sdk";
import { useId, useMemo } from "react";
import {
  type DrawingChoice,
  type DrawingEdge,
  type DrawingNode,
  type DrawingTone,
  GraphDrawing,
} from "@/components/graph-drawing";
import {
  cellText,
  collectGraph,
  DRAWING_LIMITS,
  type EdgeValue,
  entityJson,
  type GraphQueryAnswer,
  graphIdentity,
  NOTHING_TO_DRAW,
  type NodeValue,
  opens,
} from "@/lib/graph-query";
import type { GraphDefinition } from "@/lib/graphs";

/** The most rows the table shows. A result with more says so, and the Raw view holds every row. */
const MOST_ROWS_SHOWN = 1000;

const NODE_COLORS: Record<string, DrawingTone> = {
  selected: { label: "Opened", fill: "fill-chart-3", swatch: "bg-chart-3" },
  returned: { label: "Returned by the query", fill: "fill-chart-1", swatch: "bg-chart-1" },
  added: { label: "Added by Expand neighbors", fill: "fill-chart-2", swatch: "bg-chart-2" },
};

/** The rows of a result. A node, a relationship, a path, a map or a list opens when it is chosen. */
export function QueryRows({
  result,
  onOpen,
}: {
  result: GraphQueryAnswer;
  onOpen: (value: GraphValue) => void;
}) {
  const shown = result.rows.slice(0, MOST_ROWS_SHOWN);
  return (
    <div className="flex flex-col gap-2">
      <RecordsTable
        label="Rows"
        rows={shown.map((_, at) => at)}
        rowKey={(at) => `${at}`}
        columns={result.columns.map((name, columnAt) => ({
          header: name,
          cell: (rowAt: number) => {
            const value = shown[rowAt]?.[columnAt];
            if (!value) return null;
            return opens(value) ? (
              <Button
                type="button"
                variant="link"
                size="sm"
                className="h-auto min-h-6 p-0 font-mono text-xs whitespace-pre-wrap"
                onClick={() => onOpen(value)}
              >
                {cellText(value)}
              </Button>
            ) : (
              <span className="font-mono text-xs whitespace-pre-wrap">{cellText(value)}</span>
            );
          },
        }))}
      />
      {result.rows.length > MOST_ROWS_SHOWN ? (
        <p className="text-sm text-muted-foreground">
          The first {MOST_ROWS_SHOWN.toLocaleString("en-US")} rows are shown. The Raw view holds
          every row.
        </p>
      ) : null}
    </div>
  );
}

/**
 * The nodes and relationships of a result, drawn. A node or a relationship
 * opens when it is chosen. The drawing can be zoomed, and moved by its
 * buttons or by dragging.
 */
export function QueryDrawing({
  result,
  added,
  definition,
  opened,
  onOpen,
}: {
  result: GraphQueryAnswer;
  /** Values added by "Expand neighbors". */
  added: GraphValue[];
  definition: GraphDefinition | undefined;
  opened: GraphValue | null;
  onOpen: (value: NodeValue | EdgeValue) => void;
}) {
  const returned = useMemo(() => result.rows.flat(), [result]);
  const visual = useMemo(
    () => collectGraph([...returned, ...added], definition),
    [returned, added, definition]
  );
  const returnedNodes = useMemo(
    () => new Set(collectGraph(returned, definition).nodes.map(([id]) => id)),
    [returned, definition]
  );
  const openedId = opened?.type === "node" ? graphIdentity(opened.value.identity) : null;
  const edgeIds = useMemo(
    () => visual.edges.map((edge) => JSON.stringify([edge.value.identity, edge.value.index])),
    [visual.edges]
  );
  const nodes = useMemo<DrawingNode[]>(
    () =>
      visual.nodes.map(([id, node]) => ({
        id,
        name: node.value.identity.key,
        tone: openedId === id ? "selected" : returnedNodes.has(id) ? "returned" : "added",
        title: node.value.labels.join(", "),
        action: `Open node ${node.value.identity.key}`,
      })),
    [visual.nodes, openedId, returnedNodes]
  );
  const edges = useMemo<DrawingEdge[]>(
    () =>
      visual.edges.map((edge, at) => ({
        id: edgeIds[at] ?? "",
        source: graphIdentity(edge.value.source),
        target: graphIdentity(edge.value.target),
        title: edge.value.type,
        action: `Open relationship ${edge.value.type} ${edge.value.identity.key}`,
      })),
    [visual.edges, edgeIds]
  );
  const chosen: DrawingChoice =
    openedId !== null
      ? { kind: "node", id: openedId }
      : opened?.type === "relationship"
        ? { kind: "edge", id: JSON.stringify([opened.value.identity, opened.value.index]) }
        : null;

  if (visual.nodes.length === 0) {
    return <p className="text-sm text-muted-foreground">{NOTHING_TO_DRAW}</p>;
  }

  return (
    <div className="flex flex-col gap-3">
      <p className="text-sm text-muted-foreground">
        {visual.nodes.length.toLocaleString("en-US")} nodes and{" "}
        {visual.edges.length.toLocaleString("en-US")} relationships are drawn.
        {visual.clipped
          ? ` A drawing holds ${DRAWING_LIMITS.nodes} nodes and ${DRAWING_LIMITS.edges} relationships at most. The rows of the query are unchanged.`
          : ""}
      </p>
      <GraphDrawing
        label="Graph of the result"
        nodes={nodes}
        edges={edges}
        tones={NODE_COLORS}
        chosen={chosen}
        onChoose={(choice) => {
          if (choice.kind === "node") {
            const node = visual.nodes.find(([id]) => id === choice.id)?.[1];
            if (node) onOpen(node);
          } else {
            const edge = visual.edges[edgeIds.indexOf(choice.id)];
            if (edge) onOpen(edge);
          }
        }}
      />
    </div>
  );
}

/** What was opened from the table or the drawing, as JSON, with "Expand neighbors" for a node. */
export function OpenedValue({
  value,
  onExpand,
  expandUnavailable,
  expanding,
}: {
  value: GraphValue;
  /** Reads a node again with its neighbors. Given for a node alone. */
  onExpand?: () => void;
  expandUnavailable?: string;
  expanding: boolean;
}) {
  const titleId = useId();
  const reasonId = useId();
  const title =
    value.type === "node"
      ? `Node ${value.value.identity.key}`
      : value.type === "relationship"
        ? `Relationship ${value.value.type}`
        : value.type === "path"
          ? "Path"
          : "Value";
  return (
    <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
      <h3 id={titleId} className="break-all text-sm font-medium text-foreground">
        {title}
      </h3>
      {onExpand ? (
        <div className="flex flex-wrap items-center gap-3">
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={onExpand}
            disabled={expanding || !!expandUnavailable}
            aria-describedby={expandUnavailable ? reasonId : undefined}
          >
            Expand neighbors
          </Button>
          {expandUnavailable ? (
            <p id={reasonId} className="text-xs text-muted-foreground">
              {expandUnavailable}
            </p>
          ) : null}
        </div>
      ) : null}
      <CodeValue value={entityJson(value)} label={title} copyName="JSON" />
    </section>
  );
}
