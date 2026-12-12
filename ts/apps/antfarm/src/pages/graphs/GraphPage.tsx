import { toast } from "@antfly/design-system";
import {
  type Column,
  DetailPage,
  Fact,
  Facts,
  LinkTable,
  Log,
  RecordsTable,
  Related,
  type StatusValue,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useCheckGraph } from "@/hooks/use-graphs";
import {
  cypherPatterns,
  definitionJson,
  type Graph,
  type GraphLabel,
  type GraphRelationship,
  graphErrorMessage,
  graphQueryPath,
  graphSettingsPath,
  labelTable,
  labelTableLink,
} from "@/lib/graphs";
import { tablePath } from "@/lib/tables";
import { useGraphPage } from "./use-graph-page";

const relationshipColumns: Column<GraphRelationship>[] = [
  { header: "Type", cell: (edge) => edge.name },
  { header: "From", cell: (edge) => edge.source_label },
  { header: "To", cell: (edge) => edge.target_label },
  { header: "Graph index", cell: (edge) => <span className="font-mono">{edge.index}</span> },
  {
    header: "Stored edge type",
    cell: (edge) => <span className="font-mono">{edge.stored_type}</span>,
  },
];

const labelColumns: Column<GraphLabel>[] = [
  { header: "Table", cell: (label) => <span className="font-mono">{labelTable(label)}</span> },
  { header: "Filter", cell: (label) => (label.where ? "Some documents" : "Every document") },
];

/** What a check found, with the revision it found it at. */
type Checked = { revision: string; status: StatusValue; detail: string };

function GraphDetail({ graph }: { graph: Graph }) {
  const check = useCheckGraph(graph.name);
  const [checked, setChecked] = useState<Checked | null>(null);
  // What a check found holds for the revision it read.
  const current = checked?.revision === graph.revision ? checked : null;
  const labels = graph.definition.labels;
  const relationships = graph.definition.relationships ?? [];
  // A label opens its table when the table is one of this instance's own.
  const linked = labels.every((label) => labelTableLink(label) !== null);

  const checkReadiness = async () => {
    try {
      const revision = await check.mutateAsync();
      if (revision === null) {
        setChecked({
          revision: graph.revision,
          status: { kind: "warn", label: "Unknown" },
          detail: "The check did not complete. Check the graph again.",
        });
        toast.error("The check did not complete");
        return;
      }
      setChecked({
        revision: graph.revision,
        status: { kind: "ok", label: "Ready" },
        detail: `Ready at revision ${revision}. Every query checks again.`,
      });
      toast.success("Graph is ready");
    } catch (cause) {
      const detail = graphErrorMessage("check", cause);
      setChecked({
        revision: graph.revision,
        status: { kind: "error", label: "Unavailable" },
        detail,
      });
      toast.error(detail);
    }
  };

  return (
    <DetailPage
      title={graph.name}
      // The name is the graph's identifier, so it is copied from the title.
      titleCopy={{ label: "graph name" }}
      status={current?.status}
      statusDetail={current?.detail}
      identity={[{ label: "Revision", value: graph.revision }]}
      primaryAction={{ label: "Query graph", href: graphQueryPath(graph.name) }}
      actions={[
        { label: "Check graph", onSelect: () => void checkReadiness(), pending: check.isPending },
        { label: "Settings", href: graphSettingsPath(graph.name) },
      ]}
    >
      <Facts>
        <Fact label="Revision" value={graph.revision} copy />
        <Fact label="Cypher pattern" value={cypherPatterns(graph.definition)} code />
      </Facts>
      <Related title="Node labels" description="Each label names the documents of one table.">
        {linked ? (
          <LinkTable
            label="Node labels"
            nameHeader="Label"
            rows={labels}
            rowKey={(label) => label.name}
            href={(label) => tablePath(labelTableLink(label) ?? "")}
            name={(label) => label.name}
            columns={labelColumns}
          />
        ) : (
          <RecordsTable
            label="Node labels"
            rows={labels}
            rowKey={(label) => label.name}
            columns={[{ header: "Label", cell: (label) => label.name }, ...labelColumns]}
          />
        )}
      </Related>
      <Related
        title="Relationship types"
        description="Each type names the edges of one type that a graph index stores."
      >
        <RecordsTable
          label="Relationship types"
          rows={relationships}
          rowKey={(edge) => edge.name}
          columns={relationshipColumns}
        />
      </Related>
      <Log
        title="Definition"
        description="The graph as the API holds it."
        value={definitionJson(graph.definition)}
        copyName="JSON"
      />
    </DetailPage>
  );
}

/** Graph: one graph, the tables its labels read and the indexes its relationship types read. */
export function GraphPage() {
  const page = useGraphPage("detail");
  if (page.state === "notice") return <DetailPage title="Graph" notice={page.notice} />;
  if (page.state === "standing") return page.stand;
  return <GraphDetail key={page.graph.name} graph={page.graph} />;
}
