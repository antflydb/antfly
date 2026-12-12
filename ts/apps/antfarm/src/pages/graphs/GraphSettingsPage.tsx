import { toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  Danger,
  DangerAction,
  SettingsPage,
  SettingsSection,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { useDropGraph, useUpdateGraph } from "@/hooks/use-graphs";
import { statusOfError } from "@/lib/api-request";
import {
  DROP_GRAPH_CONSEQUENCE,
  GRAPHS_PATH,
  type Graph,
  graphErrorMessage,
  graphPath,
} from "@/lib/graphs";
import { GraphDefinitionFields, useGraphEditor } from "./graph-form";
import { useGraphPage } from "./use-graph-page";

const DEFINITION_DESCRIPTION =
  "The node labels and the relationship types of the graph. Saving replaces the definition and moves the graph to a new revision.";

function GraphSettings({ graph, reload }: { graph: Graph; reload: () => void }) {
  const navigate = useNavigate();
  const updateGraph = useUpdateGraph(graph.name);
  const dropGraph = useDropGraph();
  const editor = useGraphEditor(graph.definition);
  // The revision the form was filled in from. A save is refused when the graph has moved on.
  const [revision, setRevision] = useState(graph.revision);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [changedElsewhere, setChangedElsewhere] = useState(false);
  const [confirmingDrop, setConfirmingDrop] = useState(false);

  const save = async () => {
    if (!editor.definition) return;
    setSaveError(null);
    try {
      const saved = await updateGraph.mutateAsync({ revision, definition: editor.definition });
      editor.reset(saved?.definition ?? editor.definition);
      if (saved) setRevision(saved.revision);
      toast.success("Definition saved");
    } catch (cause) {
      if (statusOfError(cause) === 409) setChangedElsewhere(true);
      setSaveError(graphErrorMessage("save", cause));
    }
  };

  /** Takes up the definition as the server holds it now, in place of what was edited. */
  const takeUpSaved = () => {
    editor.reset(graph.definition);
    setRevision(graph.revision);
    setChangedElsewhere(false);
    setSaveError(null);
    reload();
  };

  const drop = async () => {
    try {
      await dropGraph.mutateAsync(graph.name);
      setConfirmingDrop(false);
      toast.success("Graph dropped");
      navigate(GRAPHS_PATH);
    } catch (cause) {
      toast.error(graphErrorMessage("drop", cause));
    }
  };

  return (
    <>
      <SettingsPage title="Settings" back={{ label: graph.name, href: graphPath(graph.name) }}>
        <SettingsSection
          title="Definition"
          description={DEFINITION_DESCRIPTION}
          facts={[{ label: "Revision", value: revision }]}
          dirty={editor.dirty}
          saving={updateGraph.isPending}
          onSave={() => void save()}
          saveLabel="Save definition"
          saveUnavailableReason={
            changedElsewhere ? "Reload the definition before saving." : editor.problem
          }
          error={saveError}
          secondaryAction={
            changedElsewhere || graph.revision !== revision
              ? { label: "Reload definition", onSelect: takeUpSaved }
              : undefined
          }
        >
          <GraphDefinitionFields editor={editor} />
        </SettingsSection>
        <Danger>
          <DangerAction
            title="Drop graph"
            consequence={DROP_GRAPH_CONSEQUENCE}
            action={{ label: "Drop graph", onSelect: () => setConfirmingDrop(true) }}
          />
        </Danger>
      </SettingsPage>

      <ConfirmDialog
        open={confirmingDrop}
        onOpenChange={setConfirmingDrop}
        title={`Drop graph ${graph.name}?`}
        consequence={DROP_GRAPH_CONSEQUENCE}
        confirmLabel="Drop graph"
        onConfirm={drop}
        pending={dropGraph.isPending}
      />
    </>
  );
}

/** Graph settings: the graph's definition, and dropping the graph. */
export function GraphSettingsPage() {
  const page = useGraphPage("settings");
  if (page.state === "notice") {
    return (
      <SettingsPage
        title="Settings"
        back={{ label: page.name, href: graphPath(page.name) }}
        notice={page.notice}
      />
    );
  }
  if (page.state === "standing") return page.stand;
  // A graph of another name is another form.
  return <GraphSettings key={page.graph.name} graph={page.graph} reload={page.refetch} />;
}
