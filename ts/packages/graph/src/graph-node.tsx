"use client";

import { cn } from "@antfly/design-system";
import { Handle, type Node, type NodeProps, Position } from "@xyflow/react";
import { type CSSProperties, memo } from "react";
import { NodeTooltipWrapper } from "./graph-tooltip";
import type { InternalNodeData } from "./types";

const handleStyle = {
  opacity: 0,
  pointerEvents: "none" as const,
};

const GraphNodeComponent = memo(({ data }: NodeProps<Node<InternalNodeData>>) => {
  const { graphNode, radius, colorVar, selected, renderNode, renderTooltip } = data;
  const diameter = radius * 2;

  if (renderNode) {
    const rendered = renderNode(graphNode, {
      color: colorVar,
      radius,
      label: graphNode.label,
      selected,
    });
    return (
      <NodeTooltipWrapper node={graphNode} renderTooltip={renderTooltip}>
        <div style={{ position: "relative" }}>
          {rendered}
          <Handle type="source" position={Position.Top} style={{ ...handleStyle, top: radius }} />
          <Handle
            type="target"
            position={Position.Bottom}
            style={{ ...handleStyle, top: radius }}
          />
        </div>
      </NodeTooltipWrapper>
    );
  }

  return (
    <NodeTooltipWrapper node={graphNode} renderTooltip={renderTooltip}>
      <div
        className="relative flex flex-col items-center"
        style={{ width: diameter, height: diameter + 16 }}
      >
        <div
          className={cn(
            "rounded-full bg-(--graph-node-color) transition-shadow",
            selected
              ? "outline-2 outline-offset-1 outline-solid outline-background shadow-[0_0_0_3px_color-mix(in_oklch,var(--graph-node-color)_40%,transparent)]"
              : "shadow-sm outline-none"
          )}
          style={
            {
              width: diameter,
              height: diameter,
              "--graph-node-color": colorVar,
            } as CSSProperties
          }
        />
        <div
          className="mt-0.5 text-[9px] font-medium text-center leading-tight truncate text-(--graph-node-label)"
          style={{ maxWidth: Math.max(diameter + 20, 70) }}
        >
          {graphNode.label}
        </div>
        <Handle type="source" position={Position.Top} style={{ ...handleStyle, top: radius }} />
        <Handle type="target" position={Position.Bottom} style={{ ...handleStyle, top: radius }} />
      </div>
    </NodeTooltipWrapper>
  );
});

GraphNodeComponent.displayName = "GraphNode";

export { GraphNodeComponent };
