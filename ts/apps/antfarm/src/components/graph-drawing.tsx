import { Button, Slider } from "@antfly/design-system";
import { FormField } from "@antfly/design-system/console";
import type React from "react";
import { useId, useMemo, useRef, useState } from "react";
import { edgeLanes } from "./graph-edge-lanes";

/**
 * A drawn graph: nodes on a circle and the edges between them, each a button
 * that chooses it. Several edges between the same two nodes curve apart, and
 * an edge from a node to itself is a loop. The drawing can be zoomed, and
 * moved by its buttons or by dragging, and keeps its zoom and where it was
 * moved to when nodes are added or one is chosen. Colors are theme tokens.
 */

/** The size of the drawing, in its own units. */
const WIDTH = 800;
const HEIGHT = 420;
const RADIUS = 16;
/** The most characters of a name drawn under a node. Its title holds all of it. */
const NAME_LENGTH = 24;

export interface DrawingNode {
  id: string;
  /** Drawn under the node. */
  name: string;
  /** A second line under the name, such as its type. */
  note?: string;
  /** The key of its tone in `tones`. */
  tone: string;
  /** What the pointer shows when it rests on the node. */
  title: string;
  /** The accessible name of the button that chooses it: "Open node a". */
  action: string;
}

export interface DrawingEdge {
  id: string;
  source: string;
  target: string;
  /** Drawn along the edge when the drawing names its edges. */
  name?: string;
  title: string;
  action: string;
}

/** A color a node is drawn in, with what it means in the legend. */
export interface DrawingTone {
  /** Left out of the legend when empty. */
  label: string;
  /** A `fill-*` class of a theme color. */
  fill: string;
  /** The `bg-*` class of the same color, for the legend. */
  swatch: string;
}

export type DrawingChoice = { kind: "node" | "edge"; id: string } | null;

/** Where each node stands: on a circle, in the order given, or in the middle when alone. */
export function nodePositions(ids: readonly string[]): Map<string, { x: number; y: number }> {
  const alone = ids.length === 1;
  return new Map(
    ids.map((id, index) => {
      const angle = (2 * Math.PI * index) / Math.max(1, ids.length);
      return [
        id,
        {
          x: alone ? WIDTH / 2 : WIDTH / 2 + 310 * Math.cos(angle),
          y: alone ? HEIGHT / 2 : HEIGHT / 2 + 155 * Math.sin(angle),
        },
      ];
    })
  );
}

/** The path of each edge, and the point its name is drawn at. Edges whose ends are not drawn are left out. */
export function edgePaths(
  edges: ReadonlyArray<{ source: string; target: string }>,
  positions: Map<string, { x: number; y: number }>
): Array<{ path: string; middle: { x: number; y: number } } | null> {
  const lanes = edgeLanes(edges);
  return lanes.map((lane) => {
    const a = positions.get(lane.source);
    const b = positions.get(lane.target);
    if (!a || !b) return null;
    if (lane.source === lane.target) {
      const loop = 48 + lane.lane * 18;
      return {
        path: `M ${a.x + 10} ${a.y - 14} C ${a.x + loop} ${a.y - loop - 20}, ${a.x - loop} ${a.y - loop - 20}, ${a.x - 10} ${a.y - 14}`,
        middle: { x: a.x, y: a.y - 0.75 * (loop + 20) - 3.5 },
      };
    }
    const offset = (lane.lane - (lane.count - 1) / 2) * 28 * lane.direction;
    const dx = b.x - a.x;
    const dy = b.y - a.y;
    const length = Math.hypot(dx, dy) || 1;
    const control = {
      x: (a.x + b.x) / 2 - (dy / length) * offset,
      y: (a.y + b.y) / 2 + (dx / length) * offset,
    };
    return {
      path: `M ${a.x} ${a.y} Q ${control.x} ${control.y} ${b.x} ${b.y}`,
      // The point halfway along a quadratic curve.
      middle: { x: (a.x + 2 * control.x + b.x) / 4, y: (a.y + 2 * control.y + b.y) / 4 },
    };
  });
}

function shorten(text: string): string {
  return text.length > NAME_LENGTH ? `${text.slice(0, NAME_LENGTH - 1)}…` : text;
}

const MOVES = [
  ["Move left", -80, 0],
  ["Move right", 80, 0],
  ["Move up", 0, -50],
  ["Move down", 0, 50],
] as const;

export function GraphDrawing({
  label,
  nodes,
  edges,
  tones,
  chosen,
  onChoose,
  nameEdges = false,
}: {
  /** The accessible name of the drawing. */
  label: string;
  nodes: DrawingNode[];
  edges: DrawingEdge[];
  tones: Record<string, DrawingTone>;
  chosen: DrawingChoice;
  onChoose: (choice: { kind: "node" | "edge"; id: string }) => void;
  /** Draws each edge's name along it. */
  nameEdges?: boolean;
}) {
  const arrow = useId();
  const zoomId = useId();
  const [zoom, setZoom] = useState(1);
  const [pan, setPan] = useState({ x: 0, y: 0 });
  const drag = useRef<{ x: number; y: number; panX: number; panY: number } | null>(null);
  const positions = useMemo(() => nodePositions(nodes.map((node) => node.id)), [nodes]);
  const paths = useMemo(() => edgePaths(edges, positions), [edges, positions]);
  const legend = Object.entries(tones).filter(
    ([key, tone]) => tone.label && nodes.some((node) => node.tone === key)
  );

  const choosing = (choice: { kind: "node" | "edge"; id: string }) => ({
    tabIndex: 0,
    onClick: () => onChoose(choice),
    onKeyDown: (event: React.KeyboardEvent) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        onChoose(choice);
      }
    },
  });

  return (
    <div className="flex min-w-0 flex-col gap-3">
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
        {MOVES.map(([move, dx, dy]) => (
          <Button
            key={move}
            type="button"
            variant="outline"
            size="sm"
            onClick={() => setPan((held) => ({ x: held.x + dx / zoom, y: held.y + dy / zoom }))}
          >
            {move}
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
        aria-label={label}
        className="w-full rounded-md border border-border text-foreground"
        viewBox={`${WIDTH / 2 - WIDTH / 2 / zoom + pan.x} ${HEIGHT / 2 - HEIGHT / 2 / zoom + pan.y} ${WIDTH / zoom} ${HEIGHT / zoom}`}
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
          const scale = Math.min(bounds.width / (WIDTH / zoom), bounds.height / (HEIGHT / zoom));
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
        {edges.map((edge, at) => {
          const drawn = paths[at];
          if (!drawn) return null;
          const isChosen = chosen?.kind === "edge" && chosen.id === edge.id;
          return (
            <g
              key={edge.id}
              role="button"
              aria-label={edge.action}
              aria-pressed={isChosen}
              className={`cursor-pointer outline-none focus-visible:[&>path:first-child]:stroke-ring ${isChosen ? "text-primary" : ""}`}
              {...choosing({ kind: "edge", id: edge.id })}
            >
              <path
                d={drawn.path}
                fill="none"
                stroke="currentColor"
                strokeOpacity={isChosen ? 1 : 0.4}
                strokeWidth="3"
                markerEnd={`url(#${arrow})`}
              />
              <path d={drawn.path} fill="none" stroke="transparent" strokeWidth="14" />
              {nameEdges && edge.name ? (
                <text
                  x={drawn.middle.x}
                  y={drawn.middle.y - 6}
                  textAnchor="middle"
                  fontSize="11"
                  className={isChosen ? "fill-primary" : "fill-muted-foreground"}
                >
                  {shorten(edge.name)}
                </text>
              ) : null}
              <title>{edge.title}</title>
            </g>
          );
        })}
        {nodes.map((node) => {
          const point = positions.get(node.id);
          if (!point) return null;
          const isChosen = chosen?.kind === "node" && chosen.id === node.id;
          return (
            <g
              key={node.id}
              role="button"
              aria-label={node.action}
              aria-pressed={isChosen}
              className="cursor-pointer outline-none focus-visible:[&>circle]:stroke-ring focus-visible:[&>circle]:stroke-2"
              {...choosing({ kind: "node", id: node.id })}
            >
              <circle
                cx={point.x}
                cy={point.y}
                r={RADIUS}
                strokeWidth={isChosen ? 3 : 0}
                className={`${tones[node.tone]?.fill ?? "fill-chart-2"} ${isChosen ? "stroke-foreground" : ""}`}
              />
              <text
                x={point.x}
                y={point.y + 31}
                textAnchor="middle"
                fill="currentColor"
                fontSize="12"
              >
                {shorten(node.name)}
              </text>
              {node.note ? (
                <text
                  x={point.x}
                  y={point.y + 45}
                  textAnchor="middle"
                  fontSize="10"
                  className="fill-muted-foreground"
                >
                  {shorten(node.note)}
                </text>
              ) : null}
              <title>{node.title}</title>
            </g>
          );
        })}
      </svg>
      {legend.length > 0 ? (
        <ul
          aria-label="Legend"
          className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground"
        >
          {legend.map(([key, tone]) => (
            <li key={key} className="flex items-center gap-1.5">
              <span
                aria-hidden="true"
                className={`inline-block size-2.5 rounded-full ${tone.swatch}`}
              />
              {tone.label}
            </li>
          ))}
        </ul>
      ) : null}
    </div>
  );
}
