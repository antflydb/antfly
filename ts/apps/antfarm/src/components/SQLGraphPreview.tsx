import { CodeValue } from "@antfly/design-system/console";
import type { GraphValue } from "@antfly/sdk";
import { useMemo, useState } from "react";
import { collectGraph } from "@/lib/graph-query";
import { type DrawingChoice, type DrawingTone, GraphDrawing } from "./graph-drawing";
import { graphIdentity } from "./graph-edge-lanes";

const TONES: Record<string, DrawingTone> = {
  chosen: { label: "", fill: "fill-chart-3", swatch: "bg-chart-3" },
  node: { label: "", fill: "fill-chart-1", swatch: "bg-chart-1" },
};

/** Displays only values already returned by SQL. No implicit document fetches. */
export default function SQLGraphPreview({ values }: { values: GraphValue[] }) {
  const visual = useMemo(() => collectGraph(values), [values]);
  const [chosen, setChosen] = useState<DrawingChoice>(null);
  const edgeIds = useMemo(
    () => visual.edges.map((edge) => JSON.stringify([edge.value.identity, edge.value.index])),
    [visual.edges]
  );
  const nodes = useMemo(
    () =>
      visual.nodes.map(([id, node]) => ({
        id,
        name: node.value.identity.key,
        tone: chosen?.kind === "node" && chosen.id === id ? "chosen" : "node",
        title: node.value.labels.join(", "),
        action: `Inspect SQL node ${node.value.identity.key}`,
      })),
    [visual.nodes, chosen]
  );
  const edges = useMemo(
    () =>
      visual.edges.map((edge, at) => ({
        id: edgeIds[at] ?? "",
        source: graphIdentity(edge.value.source),
        target: graphIdentity(edge.value.target),
        title: edge.value.type,
        action: `Inspect SQL relationship ${edge.value.identity.key}`,
      })),
    [visual.edges, edgeIds]
  );
  const selected: GraphValue | undefined =
    chosen?.kind === "node"
      ? visual.nodes.find(([id]) => id === chosen.id)?.[1]
      : chosen?.kind === "edge"
        ? visual.edges[edgeIds.indexOf(chosen.id)]
        : undefined;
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
      <GraphDrawing
        label="SQL result graph"
        nodes={nodes}
        edges={edges}
        tones={TONES}
        chosen={chosen}
        onChoose={setChosen}
      />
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
