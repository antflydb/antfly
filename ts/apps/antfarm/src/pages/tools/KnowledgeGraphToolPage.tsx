import { Button, Input, Label, Switch, Textarea } from "@antfly/design-system";
import {
  FormField,
  RecordsTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { X } from "lucide-react";
import { type ReactNode, useEffect, useId, useMemo, useState } from "react";
import { TextField } from "@/components/fields";
import { type DrawingChoice, GraphDrawing } from "@/components/graph-drawing";
import { useSelectedInferenceModels } from "@/hooks/use-connections";
import { useToolConnection, useToolForm, useToolRun } from "@/hooks/use-model-tools";
import { readView } from "@/lib/explorers";
import {
  formatToolTime,
  startingModel,
  toolErrorMessage,
  toolFailureData,
} from "@/lib/model-tools";
import {
  addLabel,
  buildKnowledgeGraph,
  defaultKnowledgeGraphForm,
  findsUntypedEntities,
  formatConfidence,
  type GraphEdgeRow,
  type GraphNodeRow,
  KNOWLEDGE_GRAPH_BEFORE,
  KNOWLEDGE_GRAPH_DESCRIPTION,
  KNOWLEDGE_GRAPH_EMPTY,
  KNOWLEDGE_GRAPH_FAILURE,
  KNOWLEDGE_GRAPH_PATH,
  KNOWLEDGE_GRAPH_SAMPLE,
  KNOWLEDGE_GRAPH_VIEWS,
  type KnowledgeGraph,
  type KnowledgeGraphForm,
  knowledgeGraphJson,
  knowledgeGraphParams,
  knowledgeGraphRequest,
  knowledgeGraphSummary,
  readKnowledgeGraphForm,
  readPartialKnowledgeGraphForm,
  relationModels,
  runKnowledgeGraphTool,
  textNote,
  typeTones,
  untypedRelationName,
} from "@/lib/tools/knowledge-graph";
import { ConnectionField, ModelField, noModelNotice } from "./tool-parts";

const RUN = "Build graph";
const NO_EDGES = "The model found no relations between these entities.";
const UNLISTED =
  "The connection does not list this model as one that finds relations. Choose one it lists.";

/** A list of labels, each removed by its own button, and a field that adds one. */
function LabelsField({
  label,
  noun,
  labels,
  shown = (text) => text,
  onChange,
  disabled = false,
  note,
}: {
  label: string;
  /** What one label is, lower case: "entity label". */
  noun: string;
  labels: string[];
  /** The text a label is shown as. */
  shown?: (label: string) => string;
  onChange: (labels: string[]) => void;
  disabled?: boolean;
  note?: string;
}) {
  const [draft, setDraft] = useState("");
  const titleId = useId();
  const inputId = useId();
  const add = () => {
    onChange(addLabel(labels, draft));
    setDraft("");
  };
  return (
    <div role="group" aria-labelledby={titleId} className="flex w-full flex-col gap-2">
      <span id={titleId} className="text-sm font-medium">
        {label}
      </span>
      {note ? <p className="text-xs text-muted-foreground">{note}</p> : null}
      {labels.length > 0 ? (
        <ul aria-label={label} className="flex flex-wrap gap-2">
          {labels.map((entry) => (
            <li key={entry}>
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="font-mono"
                disabled={disabled}
                aria-label={`Remove ${noun} ${entry}`}
                onClick={() => onChange(labels.filter((held) => held !== entry))}
              >
                {shown(entry)}
                <X aria-hidden="true" />
              </Button>
            </li>
          ))}
        </ul>
      ) : (
        <p className="text-xs text-muted-foreground">{`No ${noun}s.`}</p>
      )}
      {disabled ? null : (
        <div className="flex flex-wrap items-end gap-2">
          <FormField label={`New ${noun}`} htmlFor={inputId} className="min-w-40 flex-1">
            <Input
              id={inputId}
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter" && !event.metaKey && !event.ctrlKey) {
                  event.preventDefault();
                  if (draft.trim()) add();
                }
              }}
            />
          </FormField>
          <Button type="button" variant="outline" disabled={!draft.trim()} onClick={add}>
            {`Add ${noun}`}
          </Button>
        </div>
      )}
    </div>
  );
}

/** A setting that is on or off, with its label beside it. */
function SwitchField({
  label,
  checked,
  onChange,
}: {
  label: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
}) {
  const id = useId();
  return (
    <div className="flex items-center gap-2">
      <Switch id={id} checked={checked} onCheckedChange={onChange} />
      <Label htmlFor={id} className="font-normal">
        {label}
      </Label>
    </div>
  );
}

function Fact({ term, children }: { term: string; children: ReactNode }) {
  return (
    <div className="flex flex-wrap gap-x-2">
      <dt className="text-muted-foreground">{term}</dt>
      <dd className="min-w-0 break-words">{children}</dd>
    </div>
  );
}

/** What the chosen node or edge holds, or a sentence asking to choose one. */
function Inspector({ graph, chosen }: { graph: KnowledgeGraph; chosen: DrawingChoice }) {
  const titleId = useId();
  const node = chosen?.kind === "node" ? graph.nodes.find((n) => n.id === chosen.id) : undefined;
  const edge = chosen?.kind === "edge" ? graph.edges.find((e) => e.id === chosen.id) : undefined;
  if (!node && !edge) {
    return (
      <p className="text-sm text-muted-foreground">
        Choose a node or an edge in the drawing to see what it holds.
      </p>
    );
  }
  if (node) {
    const touching = graph.edges.filter((e) => e.source === node.id || e.target === node.id);
    return (
      <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
        <h3 id={titleId} className="break-words text-sm font-medium text-foreground">
          {node.name}
        </h3>
        <dl className="flex flex-col gap-1 text-sm">
          <Fact term="Type">{node.type}</Fact>
          <Fact term="Confidence">{formatConfidence(node.confidence)}</Fact>
          <Fact term={node.documents.length === 1 ? "Document" : "Documents"}>
            {node.documents.join(", ")}
          </Fact>
          <Fact term="Relations">
            {touching.length === 0
              ? "None"
              : touching.map((e) => `${e.sourceName} ${e.type} ${e.targetName}`).join("; ")}
          </Fact>
        </dl>
      </section>
    );
  }
  const shown = edge as GraphEdgeRow;
  return (
    <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
      <h3 id={titleId} className="break-words text-sm font-medium text-foreground">
        {`${shown.sourceName} ${shown.type} ${shown.targetName}`}
      </h3>
      <dl className="flex flex-col gap-1 text-sm">
        <Fact term="Relation">{shown.type}</Fact>
        <Fact term="From">{shown.sourceName}</Fact>
        <Fact term="To">{shown.targetName}</Fact>
        <Fact term="Confidence">{formatConfidence(shown.confidence)}</Fact>
        <Fact term="Document">{shown.document}</Fact>
      </dl>
    </section>
  );
}

function GraphView({
  graph,
  chosen,
  onChoose,
}: {
  graph: KnowledgeGraph;
  chosen: DrawingChoice;
  onChoose: (choice: DrawingChoice) => void;
}) {
  const tones = useMemo(() => typeTones(graph.nodes), [graph.nodes]);
  const nodes = useMemo(
    () =>
      graph.nodes.map((node) => ({
        id: node.id,
        name: node.name,
        note: node.type,
        tone: node.type,
        title: `${node.name}, ${node.type}, ${formatConfidence(node.confidence)}`,
        action: `Choose entity ${node.name}, ${node.type}`,
      })),
    [graph.nodes]
  );
  const edges = useMemo(
    () =>
      graph.edges.map((edge) => ({
        id: edge.id,
        source: edge.source,
        target: edge.target,
        name: edge.type,
        title: `${edge.sourceName} ${edge.type} ${edge.targetName}, ${formatConfidence(edge.confidence)}`,
        action: `Choose relation ${edge.sourceName} ${edge.type} ${edge.targetName}`,
      })),
    [graph.edges]
  );
  return (
    <div className="flex min-w-0 flex-col gap-4">
      <p className="text-sm text-muted-foreground">
        {`${graph.nodes.length} nodes and ${graph.edges.length} edges are drawn. Each node is an entity, colored by its type, and each edge a relation from one entity to another, named along it. The Table view lists them with their confidence.`}
      </p>
      <GraphDrawing
        label="Knowledge graph"
        nodes={nodes}
        edges={edges}
        tones={tones}
        chosen={chosen}
        onChoose={onChoose}
        nameEdges
      />
      <Inspector graph={graph} chosen={chosen} />
    </div>
  );
}

function TableView({ graph }: { graph: KnowledgeGraph }) {
  return (
    <div className="flex min-w-0 flex-col gap-4">
      <RecordsTable<GraphNodeRow>
        label="Nodes"
        rows={graph.nodes}
        rowKey={(node) => node.id}
        columns={[
          { header: "Name", cell: (node) => node.name },
          { header: "Type", cell: (node) => node.type },
          {
            header: "Confidence",
            align: "end",
            cell: (node) => (
              <span className="font-mono text-xs tabular-nums">
                {formatConfidence(node.confidence)}
              </span>
            ),
          },
          { header: "Documents", cell: (node) => node.documents.join(", ") },
        ]}
      />
      {graph.edges.length === 0 ? (
        <p className="text-sm text-muted-foreground">{NO_EDGES}</p>
      ) : (
        <RecordsTable<GraphEdgeRow>
          label="Edges"
          rows={graph.edges}
          rowKey={(edge) => edge.id}
          columns={[
            { header: "Source", cell: (edge) => edge.sourceName },
            { header: "Relation", cell: (edge) => edge.type },
            { header: "Target", cell: (edge) => edge.targetName },
            {
              header: "Confidence",
              align: "end",
              cell: (edge) => (
                <span className="font-mono text-xs tabular-nums">
                  {formatConfidence(edge.confidence)}
                </span>
              ),
            },
            { header: "Document", cell: (edge) => edge.document },
          ]}
        />
      )}
    </div>
  );
}

/** Knowledge graph: the entities of a text and the relations between them, found by a model and drawn. */
export function KnowledgeGraphToolPage() {
  const connection = useToolConnection();
  const { models: listed, loading } = useSelectedInferenceModels("extractor");
  const models = useMemo(() => relationModels(listed), [listed]);
  const address = useToolForm<KnowledgeGraphForm>({
    tool: "knowledge-graph",
    path: KNOWLEDGE_GRAPH_PATH,
    read: readKnowledgeGraphForm,
    readPartial: readPartialKnowledgeGraphForm,
    write: knowledgeGraphParams,
    initial: defaultKnowledgeGraphForm,
  });
  const { form, ran, setForm } = address;
  const set = (patch: Partial<KnowledgeGraphForm>) => setForm((held) => ({ ...held, ...patch }));

  // A form that names no model takes the first one listed.
  const offered = startingModel("", models);
  useEffect(() => {
    if (!offered) return;
    setForm((held) => (held.model ? held : { ...held, model: offered }));
  }, [offered, setForm]);

  // The request of the address waits for the list of models, which says how the model reads entities.
  const ranRequest = useMemo(
    () =>
      ran && !loading
        ? knowledgeGraphRequest(ran, findsUntypedEntities(ran.model, listed)).request
        : null,
    [ran, loading, listed]
  );
  const run = useToolRun(
    "knowledge-graph",
    ranRequest,
    address.ranConnection,
    runKnowledgeGraphTool
  );
  const untyped = findsUntypedEntities(form.model, listed);
  const current = knowledgeGraphRequest(form, untyped);
  const unlisted =
    !loading && models.length > 0 && !!form.model.trim() && !models.includes(form.model.trim());
  const view = readView(address.params, KNOWLEDGE_GRAPH_VIEWS);
  const graph = useMemo(
    () => (run.result ? buildKnowledgeGraph(run.result.answer) : null),
    [run.result]
  );
  // A choice belongs to the graph it was made in; a new result starts with none.
  const [choice, setChoice] = useState<{ graph: KnowledgeGraph; chosen: DrawingChoice } | null>(
    null
  );
  const chosen = choice && choice.graph === graph ? choice.chosen : null;
  const failed = run.isError && !run.isFetching;
  const nothing = !failed && graph !== null && graph.nodes.length === 0;
  const model = run.result ? run.result.answer.model || run.result.sent.model : "";

  const runGraph = () => {
    if (!current.request || unlisted) return;
    address.submit(run.refetch);
  };

  return (
    <WorkbenchPage
      title="Knowledge graph"
      description={KNOWLEDGE_GRAPH_DESCRIPTION}
      samples={[
        {
          name: KNOWLEDGE_GRAPH_SAMPLE.name,
          description: KNOWLEDGE_GRAPH_SAMPLE.description,
          onSelect: () => set({ text: KNOWLEDGE_GRAPH_SAMPLE.text }),
        },
      ]}
      reset={{
        label: "Reset request",
        onSelect: () => {
          run.cancel();
          address.reset();
        },
      }}
      run={{
        label: RUN,
        running: run.isFetching,
        needs: current.needs ?? (unlisted ? UNLISTED : null),
      }}
      onRun={runGraph}
      onCancel={run.cancel}
      missing={
        !loading && models.length === 0
          ? noModelNotice({
              kind: "relation extraction",
              type: "extractor",
              capability: "relations",
            })
          : null
      }
    >
      <WorkbenchRequest>
        <ConnectionField connection={connection} onChoose={run.cancel} />
        <ModelField
          label="Model"
          help="An extraction model that finds relations. GLiNER2 finds the entity and relation labels below; REBEL finds entities without types and names relations itself."
          value={form.model}
          models={models}
          loading={loading}
          onChange={(chosenModel) => {
            run.cancel();
            set({ model: chosenModel });
          }}
        />
        <FormField label="Text" className="w-full">
          {(control) => (
            <>
              <Textarea
                {...control}
                className="min-h-48 font-mono text-sm"
                value={form.text}
                onChange={(event) => set({ text: event.target.value })}
              />
              <p className="text-xs text-muted-foreground">
                {form.text ? textNote(form.text) : "Blank lines split the text into documents."}
              </p>
            </>
          )}
        </FormField>
        <LabelsField
          label="Entity labels"
          noun="entity label"
          labels={untyped ? ["ENTITY"] : form.entities}
          disabled={untyped}
          note={
            untyped
              ? "This model finds entities without types, so it is sent the one type ENTITY. The relation labels still limit the relations it finds."
              : "The types of entity the model looks for."
          }
          onChange={(entities) => set({ entities })}
        />
        <LabelsField
          label="Relation labels"
          noun="relation label"
          labels={form.relations}
          shown={untyped ? untypedRelationName : undefined}
          note="The relations the model looks for between two entities."
          onChange={(relations) => set({ relations })}
        />
        <TextField
          label="Similarity threshold"
          help="How alike two names must be, from 0 to 1, for the resolver to merge them into one entity."
          numeric
          value={form.threshold}
          onChange={(threshold) => set({ threshold })}
        />
        <div role="group" aria-label="Merging" className="flex w-full flex-col gap-2">
          <span className="text-sm font-medium">Merging</span>
          <SwitchField
            label="Type must match for merge"
            checked={form.typeMustMatch}
            onChange={(typeMustMatch) => set({ typeMustMatch })}
          />
          <SwitchField
            label="Deduplicate relations"
            checked={form.deduplicateRelations}
            onChange={(deduplicateRelations) => set({ deduplicateRelations })}
          />
          <SwitchField
            label="Track provenance"
            checked={form.trackProvenance}
            onChange={(trackProvenance) => set({ trackProvenance })}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Graph"
        before={KNOWLEDGE_GRAPH_BEFORE}
        summary={graph && !nothing ? knowledgeGraphSummary(graph, model) : undefined}
        ran={
          run.result && graph
            ? {
                count: { label: "Nodes", value: `${graph.nodes.length}` },
                model,
                time: formatToolTime(run.result.took),
                more: [
                  { label: "Edges", value: `${graph.edges.length}` },
                  { label: "Documents", value: `${run.result.sent.inputs.length}` },
                ],
              }
            : undefined
        }
        empty={nothing ? KNOWLEDGE_GRAPH_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to build this graph",
                message: toolErrorMessage(KNOWLEDGE_GRAPH_FAILURE, run.error),
                data: toolFailureData(run.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...KNOWLEDGE_GRAPH_VIEWS],
          hrefFor: (next) => address.viewHref(next, "graph"),
        }}
        raw={{
          request: current.request ? JSON.stringify(current.request, null, 2) : null,
          response: run.result ? JSON.stringify(run.result.answer, null, 2) : null,
        }}
        copy={
          graph && !nothing ? { label: "Copy graph", value: knowledgeGraphJson(graph) } : undefined
        }
      >
        {graph && !nothing ? (
          view === "table" ? (
            <TableView graph={graph} />
          ) : (
            <GraphView
              graph={graph}
              chosen={chosen}
              onChoose={(next) => setChoice({ graph, chosen: next })}
            />
          )
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}
