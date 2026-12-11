import { Button, Slider } from "@antfly/design-system";
import { CodeValue, FormField, RecordsTable } from "@antfly/design-system/console";
import type { GraphValue } from "@antfly/sdk";
import { useId, useMemo, useRef, useState } from "react";
import { graphEdgeLanes } from "@/components/graph-edge-lanes";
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

const NODE_COLORS = {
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
                className="h-auto p-0 font-mono text-xs whitespace-pre-wrap"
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
  const arrow = useId();
  const zoomId = useId();
  const [zoom, setZoom] = useState(1);
  const [pan, setPan] = useState({ x: 0, y: 0 });
  const drag = useRef<{ x: number; y: number; panX: number; panY: number } | null>(null);
  const returned = useMemo(() => result.rows.flat(), [result]);
  const visual = useMemo(
    () => collectGraph([...returned, ...added], definition),
    [returned, added, definition]
  );
  const lanes = useMemo(() => graphEdgeLanes(visual.edges), [visual.edges]);
  const returnedNodes = useMemo(
    () => new Set(collectGraph(returned, definition).nodes.map(([id]) => id)),
    [returned, definition]
  );
  const positions = useMemo(
    () =>
      new Map(
        visual.nodes.map(([id], index) => {
          const angle = (2 * Math.PI * index) / Math.max(1, visual.nodes.length);
          const alone = visual.nodes.length === 1;
          return [
            id,
            {
              x: alone ? 400 : 400 + 310 * Math.cos(angle),
              y: alone ? 210 : 210 + 155 * Math.sin(angle),
            },
          ];
        })
      ),
    [visual]
  );
  const openedId = opened?.type === "node" ? graphIdentity(opened.value.identity) : null;

  if (visual.nodes.length === 0) {
    return <p className="text-sm text-muted-foreground">{NOTHING_TO_DRAW}</p>;
  }
  const chosen = (action: () => void) => ({
    role: "button",
    tabIndex: 0,
    onClick: action,
    onKeyDown: (event: React.KeyboardEvent) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        action();
      }
    },
  });

  return (
    <div className="flex flex-col gap-3">
      <p className="text-sm text-muted-foreground">
        {visual.nodes.length.toLocaleString("en-US")} nodes and{" "}
        {visual.edges.length.toLocaleString("en-US")} relationships are drawn.
        {visual.clipped
          ? ` A drawing holds ${DRAWING_LIMITS.nodes} nodes and ${DRAWING_LIMITS.edges} relationships at most. The rows of the query are unchanged.`
          : ""}
      </p>
      <div className="flex flex-wrap items-end gap-3">
        <FormField label="Zoom" htmlFor={zoomId} className="w-40">
          <Slider
            id={zoomId}
            aria-label="Zoom"
            min={0.5}
            max={4}
            step={0.1}
            value={[zoom]}
            onValueChange={(value) => setZoom(value[0] ?? 1)}
          />
        </FormField>
        {(
          [
            ["Move left", -80, 0],
            ["Move right", 80, 0],
            ["Move up", 0, -50],
            ["Move down", 0, 50],
          ] as const
        ).map(([label, dx, dy]) => (
          <Button
            key={label}
            type="button"
            variant="outline"
            size="sm"
            onClick={() => setPan((held) => ({ x: held.x + dx / zoom, y: held.y + dy / zoom }))}
          >
            {label}
          </Button>
        ))}
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() => {
            setPan({ x: 0, y: 0 });
            setZoom(1);
          }}
        >
          Reset drawing
        </Button>
      </div>
      <svg
        role="img"
        aria-label="Graph of the result"
        className="w-full rounded-md border border-border text-foreground"
        viewBox={`${400 - 400 / zoom + pan.x} ${210 - 210 / zoom + pan.y} ${800 / zoom} ${420 / zoom}`}
        style={{ touchAction: "none" }}
        onPointerDown={(event) => {
          if (event.button !== 0 || (event.target as Element).closest('[role="button"]')) return;
          drag.current = { x: event.clientX, y: event.clientY, panX: pan.x, panY: pan.y };
          event.currentTarget.setPointerCapture(event.pointerId);
        }}
        onPointerMove={(event) => {
          const start = drag.current;
          if (!start) return;
          const bounds = event.currentTarget.getBoundingClientRect();
          const scale = Math.min(bounds.width / (800 / zoom), bounds.height / (420 / zoom));
          if (scale > 0) {
            setPan({
              x: start.panX - (event.clientX - start.x) / scale,
              y: start.panY - (event.clientY - start.y) / scale,
            });
          }
        }}
        onPointerUp={() => {
          drag.current = null;
        }}
        onPointerCancel={() => {
          drag.current = null;
        }}
      >
        <defs>
          <marker id={arrow} markerWidth="8" markerHeight="8" refX="18" refY="4" orient="auto">
            <path d="M0,0 L8,4 L0,8" fill="currentColor" />
          </marker>
        </defs>
        {visual.edges.map((edge, at) => {
          const lane = lanes[at];
          const a = lane ? positions.get(lane.source) : undefined;
          const b = lane ? positions.get(lane.target) : undefined;
          if (!lane || !a || !b) return null;
          const offset = (lane.lane - (lane.count - 1) / 2) * 28 * lane.direction;
          const loop = 48 + lane.lane * 18;
          const dx = b.x - a.x;
          const dy = b.y - a.y;
          const length = Math.hypot(dx, dy) || 1;
          const path =
            lane.source === lane.target
              ? `M ${a.x + 10} ${a.y - 14} C ${a.x + loop} ${a.y - loop - 20}, ${a.x - loop} ${a.y - loop - 20}, ${a.x - 10} ${a.y - 14}`
              : `M ${a.x} ${a.y} Q ${(a.x + b.x) / 2 - (dy / length) * offset} ${(a.y + b.y) / 2 + (dx / length) * offset} ${b.x} ${b.y}`;
          return (
            <g
              key={JSON.stringify([edge.value.identity, edge.value.index])}
              aria-label={`Open relationship ${edge.value.type} ${edge.value.identity.key}`}
              className="cursor-pointer outline-none focus-visible:[&>path:first-child]:stroke-ring"
              {...chosen(() => onOpen(edge))}
            >
              <path
                d={path}
                fill="none"
                stroke="currentColor"
                strokeOpacity="0.4"
                strokeWidth="3"
                markerEnd={`url(#${arrow})`}
              />
              <path d={path} fill="none" stroke="transparent" strokeWidth="14" />
              <title>{edge.value.type}</title>
            </g>
          );
        })}
        {visual.nodes.map(([id, node]) => {
          const point = positions.get(id);
          if (!point) return null;
          const kind = openedId === id ? "selected" : returnedNodes.has(id) ? "returned" : "added";
          return (
            <g
              key={id}
              aria-label={`Open node ${node.value.identity.key}`}
              className="cursor-pointer outline-none focus-visible:[&>circle]:stroke-ring focus-visible:[&>circle]:stroke-2"
              {...chosen(() => onOpen(node))}
            >
              <circle cx={point.x} cy={point.y} r={16} className={NODE_COLORS[kind].fill} />
              <text
                x={point.x}
                y={point.y + 31}
                textAnchor="middle"
                fill="currentColor"
                fontSize="12"
              >
                {node.value.identity.key.slice(0, 24)}
              </text>
              <title>{node.value.labels.join(", ")}</title>
            </g>
          );
        })}
      </svg>
      <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground">
        {Object.values(NODE_COLORS).map((entry) => (
          <li key={entry.label} className="flex items-center gap-1.5">
            <span
              aria-hidden="true"
              className={`inline-block size-2.5 rounded-full ${entry.swatch}`}
            />
            {entry.label}
          </li>
        ))}
      </ul>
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
