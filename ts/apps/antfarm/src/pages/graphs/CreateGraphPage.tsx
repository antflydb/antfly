import { Input, Label, toast } from "@antfly/design-system";
import { CreatePage, Step } from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useCreateGraph, useGraphs } from "@/hooks/use-graphs";
import {
  GRAPH_NAME_RULE,
  GRAPHS_PATH,
  GRAPHS_READ_NOTICE,
  graphErrorMessage,
  graphNameError,
  graphPath,
} from "@/lib/graphs";
import { GraphDefinitionFields, useGraphEditor } from "./graph-form";

const DESCRIPTION =
  "A graph names how documents in your tables relate, so you can query them with Cypher. It reads the tables and graph indexes you already have, and stores no documents of its own.";

/** Create graph: a new graph over tables and graph indexes this instance has. */
export function CreateGraphPage() {
  const navigate = useNavigate();
  const createGraph = useCreateGraph();
  // A person who may not read graphs sees the notice the other graph pages show.
  const { denied } = useGraphs();
  const editor = useGraphEditor(null);
  const nameId = useId();
  const nameHelpId = useId();
  const [name, setName] = useState("");
  const [showErrors, setShowErrors] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const nameError = graphNameError(name);
  const needs = nameError ?? editor.problem;

  const submit = async () => {
    if (!editor.definition) return;
    setError(null);
    try {
      const created = await createGraph.mutateAsync({
        name: name.trim(),
        definition: editor.definition,
      });
      toast.success("Graph created");
      // The server can commit a graph before it lists it. Its page then loads it when it is there.
      navigate(graphPath(created?.name ?? name.trim()));
    } catch (cause) {
      setError(graphErrorMessage("create", cause));
    }
  };

  return (
    <CreatePage
      title="Create graph"
      description={DESCRIPTION}
      cancelHref={GRAPHS_PATH}
      notice={denied ? GRAPHS_READ_NOTICE : undefined}
      submit={{ label: "Create graph", pending: createGraph.isPending, needs }}
      onSubmit={() => void submit()}
      onIncomplete={() => setShowErrors(true)}
      error={error}
    >
      <Step title="Name" description="What the graph is called in queries.">
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={nameId}>Graph name</Label>
          <Input
            id={nameId}
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={name}
            onChange={(event) => setName(event.target.value)}
            onBlur={() => setShowErrors(true)}
            aria-invalid={showErrors && nameError ? true : undefined}
            aria-describedby={nameHelpId}
          />
          <p
            id={nameHelpId}
            className={
              showErrors && nameError ? "text-sm text-destructive" : "text-sm text-muted-foreground"
            }
          >
            {showErrors && nameError ? nameError : GRAPH_NAME_RULE}
          </p>
        </div>
      </Step>
      <Step
        title="Definition"
        description="The node labels and the relationship types of the graph."
      >
        <GraphDefinitionFields editor={editor} />
      </Step>
    </CreatePage>
  );
}
