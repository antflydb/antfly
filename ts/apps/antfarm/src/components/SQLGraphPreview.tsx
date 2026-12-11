import { Button, Slider } from "@antfly/design-system";
import { CodeValue, FormField } from "@antfly/design-system/console";
import type { GraphValue } from "@antfly/sdk";
import { useId, useMemo, useState } from "react";
import { collectGraph } from "@/lib/graph-query";
import { graphEdgeLanes, graphIdentity as key } from "./graph-edge-lanes";

/** Displays only values already returned by SQL. No implicit document fetches. */
export default function SQLGraphPreview({ values }: { values: GraphValue[] }) {
  const visual = useMemo(() => collectGraph(values), [values]);
  const edgeLanes = useMemo(() => graphEdgeLanes(visual.edges), [visual.edges]);
  const arrow = useId();
  const zoomId = useId();
  const [selected, setSelected] = useState<GraphValue>();
  const [zoom, setZoom] = useState(1);
  const positions = useMemo(
    () =>
      new Map(
        visual.nodes.map(([id], index) => {
          const angle = (2 * Math.PI * index) / Math.max(1, visual.nodes.length);
          return [id, { x: 400 + 280 * Math.cos(angle), y: 210 + 145 * Math.sin(angle) }];
        })
      ),
    [visual.nodes]
  );
  function select(value: GraphValue) {
    setSelected(value);
  }
  return (
    <div className="space-y-3">
      <p>
        {visual.nodes.length} displayed nodes · {visual.edges.length} displayed relationships
      </p>
      {visual.clipped && (
        <p>
          The visualization shows up to 200 nodes and 400 relationships. SQL rows are unchanged.
        </p>
      )}
      <FormField label="Zoom" htmlFor={zoomId} className="w-40">
        <Slider
          id={zoomId}
          aria-label="SQL graph zoom"
          min={0.5}
          max={4}
          step={0.1}
          value={[zoom]}
          onValueChange={(value) => setZoom(value[0] ?? 1)}
        />
      </FormField>
      <Button variant="outline" onClick={() => setZoom(1)}>
        Reset graph view
      </Button>
      <svg
        role="img"
        aria-label="SQL result graph"
        className="w-full rounded border"
        viewBox={`${400 - 400 / zoom} ${210 - 210 / zoom} ${800 / zoom} ${420 / zoom}`}
      >
        <defs>
          <marker id={arrow} markerWidth="8" markerHeight="8" refX="18" refY="4" orient="auto">
            <path d="M0,0 L8,4 L0,8" fill="currentColor" />
          </marker>
        </defs>
        {visual.edges.map((edge, edgeIndex) => {
          const laneInfo = edgeLanes[edgeIndex];
          const source = positions.get(laneInfo.source),
            target = positions.get(laneInfo.target);
          if (!source || !target) return null;
          const { lane, count, direction } = laneInfo;
          const offset = (lane - (count - 1) / 2) * 28 * direction;
          const radius = 48 + lane * 18,
            dx = target.x - source.x,
            dy = target.y - source.y,
            length = Math.hypot(dx, dy) || 1;
          const path =
            laneInfo.source === laneInfo.target
              ? `M ${source.x + 10} ${source.y - 14} C ${source.x + radius} ${source.y - radius - 20}, ${source.x - radius} ${source.y - radius - 20}, ${source.x - 10} ${source.y - 14}`
              : `M ${source.x} ${source.y} Q ${(source.x + target.x) / 2 - (dy / length) * offset} ${(source.y + target.y) / 2 + (dx / length) * offset} ${target.x} ${target.y}`;
          return (
            <g
              key={JSON.stringify([edge.value.identity, edge.value.index])}
              role="button"
              tabIndex={0}
              aria-label={`Inspect SQL relationship ${edge.value.identity.key}`}
              onClick={() => select(edge)}
              onKeyDown={(event) => {
                if (event.key === "Enter" || event.key === " ") {
                  event.preventDefault();
                  select(edge);
                }
              }}
            >
              <path
                d={path}
                fill="none"
                stroke="currentColor"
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
          return (
            <g
              key={id}
              role="button"
              tabIndex={0}
              aria-label={`Inspect SQL node ${node.value.identity.key}`}
              onClick={() => select(node)}
              onKeyDown={(event) => {
                if (event.key === "Enter" || event.key === " ") {
                  event.preventDefault();
                  select(node);
                }
              }}
            >
              <circle
                cx={point.x}
                cy={point.y}
                r="16"
                className={
                  selected?.type === "node" && key(selected.value.identity) === id
                    ? "fill-chart-3"
                    : "fill-chart-1"
                }
              />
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
      {selected && (
        <CodeValue
          value={JSON.stringify(selected, null, 2)}
          label="SQL graph entity"
          copyName="entity"
        />
      )}
    </div>
  );
}
