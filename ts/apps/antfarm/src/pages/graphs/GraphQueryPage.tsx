import {
  Alert,
  AlertDescription,
  Checkbox,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Textarea,
} from "@antfly/design-system";
import {
  CodeValue,
  FormField,
  type MenuAction,
  type PageAction,
  RecordsTable,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GraphValue } from "@antfly/sdk";
import { useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useGraphProperties, useGraphQuery, useGraphs } from "@/hooks/use-graphs";
import {
  collectGraph,
  defaultGraphQueryForm,
  GRAPH_QUERY_BEFORE,
  GRAPH_QUERY_DESCRIPTION,
  GRAPH_QUERY_EMPTY,
  GRAPH_QUERY_VIEWS,
  type GraphQueryForm,
  type GraphQueryMode,
  graphIndexPathForGraph,
  graphQueryFacts,
  graphQueryRawRequest,
  graphQueryRequest,
  graphQuerySamples,
  graphQuerySummary,
  graphQueryTime,
  graphRowsText,
  insertSuggestions,
  NO_GRAPHS,
  type NodeValue,
  PLAIN_PARAMETERS,
  planJson,
  readGraphQueryView,
  sqlPathForGraph,
  TYPED_PARAMETERS,
  writeIsUnresolved,
  writeRecordNotice,
} from "@/lib/graph-query";
import {
  CREATE_GRAPH_PATH,
  GRAPH_QUERY_PATH,
  GRAPHS_READ_NOTICE,
  type Graph,
  graphErrorMessage,
  graphSettingsPath,
  labelTable,
} from "@/lib/graphs";
import { OpenedValue, QueryDrawing, QueryRows } from "./query-result";

const RUN = "Run query";
const UNRESOLVED = "Inspect the last write before running another statement.";
const EXPANDING = "Neighbors are being added to the result.";
const DRAWING_FULL = "The drawing holds as many nodes and relationships as it can.";

/** The graph's labels and relationship types, read beside the statement. */
function Definition({ graph }: { graph: Graph }) {
  const relationships = graph.definition.relationships ?? [];
  return (
    <div className="flex min-w-0 flex-col gap-3">
      <RecordsTable
        label="Node labels"
        rows={graph.definition.labels}
        rowKey={(label) => label.name}
        columns={[
          { header: "Label", cell: (label) => <span className="font-mono">{label.name}</span> },
          {
            header: "Table",
            cell: (label) => <span className="font-mono">{labelTable(label)}</span>,
          },
        ]}
      />
      {relationships.length > 0 ? (
        <RecordsTable
          label="Relationship types"
          rows={relationships}
          rowKey={(edge) => edge.name}
          columns={[
            { header: "Type", cell: (edge) => <span className="font-mono">{edge.name}</span> },
            { header: "From", cell: (edge) => edge.source_label },
            { header: "To", cell: (edge) => edge.target_label },
            {
              header: "Graph index",
              cell: (edge) => <span className="font-mono">{edge.index}</span>,
            },
          ]}
        />
      ) : (
        <p className="text-sm text-muted-foreground">This graph has no relationship types.</p>
      )}
    </div>
  );
}

function GraphQuery({ graphs }: { graphs: Graph[] }) {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const graphId = useId();
  const statementId = useId();
  const statementHelpId = useId();
  const insertId = useId();
  const parametersId = useId();
  const parametersHelpId = useId();
  const typedId = useId();
  const editor = useRef<HTMLTextAreaElement>(null);

  const graph = graphs.find((entry) => entry.name === params.get("graph")) ?? graphs[0] ?? null;
  const view = readGraphQueryView(params);
  // The statement in the address is the one that was run last. It is never run from the address.
  const addressed = params.get("statement") ?? "";
  const [form, setForm] = useState<GraphQueryForm>(() => ({
    ...defaultGraphQueryForm(),
    ...(addressed ? { statement: addressed } : {}),
  }));
  const written = useRef(addressed);
  useEffect(() => {
    if (written.current === addressed) return;
    written.current = addressed;
    if (addressed) setForm((held) => ({ ...held, statement: addressed }));
  }, [addressed]);
  const set = (patch: Partial<GraphQueryForm>) => setForm((held) => ({ ...held, ...patch }));

  const query = useGraphQuery(graph);
  const properties = useGraphProperties(graph);
  const { result, failure, write, isRunning, isExpanding } = query;
  const [opened, setOpened] = useState<GraphValue | null>(null);
  // What was opened belongs to the result it was opened from.
  // biome-ignore lint/correctness/useExhaustiveDependencies: a new result closes what the last one opened
  useEffect(() => setOpened(null), [result]);

  // A diagnostic that points into the statement selects what it points at.
  useEffect(() => {
    if (!failure?.select) return;
    editor.current?.focus();
    editor.current?.setSelectionRange(failure.select.start, failure.select.end);
  }, [failure]);

  // The address this page last asked for. A view chosen before the router has
  // drawn it builds on it, so the statement that was just run stays.
  const wrote = useRef<string | null>(null);
  const drawnQuery = params.toString();
  useEffect(() => {
    if (wrote.current === drawnQuery) wrote.current = null;
  }, [drawnQuery]);
  const address = (next: { graph?: string; statement?: string; view?: string }) => {
    const search = new URLSearchParams(wrote.current ?? drawnQuery);
    for (const [name, value] of Object.entries(next)) {
      if (value && !(name === "view" && value === "table")) search.set(name, value);
      else search.delete(name);
    }
    const text = search.toString();
    wrote.current = text;
    return text ? `${GRAPH_QUERY_PATH}?${text}` : GRAPH_QUERY_PATH;
  };

  // The way the last statement was asked for: its button shows it running.
  const [asked, setAsked] = useState<GraphQueryMode>("run");
  const unresolved = writeIsUnresolved(write);
  const needs = graphQueryRequest(form, "run").needs;
  const run = (mode: GraphQueryMode) => {
    if (!graph || needs || isRunning || isExpanding) return;
    if (mode !== "explain" && unresolved) return;
    written.current = form.statement;
    setAsked(mode);
    // A plan is read in the Plan view. Any other run keeps the view that is chosen.
    navigate(
      address({
        graph: graph.name,
        statement: form.statement,
        view: mode === "explain" ? "plan" : view === "plan" ? "table" : view,
      }),
      { replace: true, preventScrollReset: true }
    );
    query.run(form, mode);
  };

  const insert = (text: string) => {
    const input = editor.current;
    const start = input?.selectionStart ?? form.statement.length;
    const end = input?.selectionEnd ?? form.statement.length;
    set({ statement: form.statement.slice(0, start) + text + form.statement.slice(end) });
    requestAnimationFrame(() => {
      input?.focus();
      input?.setSelectionRange(start + text.length, start + text.length);
    });
  };

  const graphIndexPath = graph ? graphIndexPathForGraph(graph.definition) : null;
  const menu: MenuAction[] = [
    ...(graph ? [{ label: "Query with SQL", href: sqlPathForGraph(graph.name) }] : []),
    ...(graphIndexPath ? [{ label: "Open graph index", href: graphIndexPath }] : []),
  ];
  const actions: PageAction[] = write
    ? [
        {
          label: "Inspect transaction",
          onSelect: query.inspectWrite,
          pending: query.isInspecting,
          blocked: isRunning,
        },
      ]
    : [];
  const samples = graphQuerySamples(graph?.definition).map((sample) => ({
    name: sample.name,
    description: sample.description,
    onSelect: () => set({ statement: sample.statement }),
  }));

  const drawn = useMemo(
    () =>
      result ? collectGraph([...result.rows.flat(), ...query.added], graph?.definition) : null,
    [result, query.added, graph?.definition]
  );
  const openedNode: NodeValue | null = opened?.type === "node" ? opened : null;
  const ranMode = query.mode ?? "run";

  return (
    <WorkbenchPage
      title="Graph query"
      description={GRAPH_QUERY_DESCRIPTION}
      layout="stacked"
      samples={samples}
      actions={actions}
      menu={menu}
      run={{
        label: RUN,
        running: isRunning && asked === "run",
        needs,
        unavailableReason: unresolved ? UNRESOLVED : isExpanding ? EXPANDING : undefined,
        also: [
          {
            label: "Explain statement",
            onRun: () => run("explain"),
            running: isRunning && asked === "explain",
            needs: isExpanding ? EXPANDING : null,
            changesNothing: true,
          },
          {
            label: "Profile statement",
            onRun: () => run("profile"),
            running: isRunning && asked === "profile",
          },
        ],
      }}
      onRun={() => run("run")}
      onCancel={query.cancel}
    >
      <WorkbenchRequest
        against={
          graph
            ? {
                title: `Definition of ${graph.name}`,
                edit: { label: "Change definition", href: graphSettingsPath(graph.name) },
                children: <Definition graph={graph} />,
              }
            : undefined
        }
        options={
          <>
            <FormField label="Parameters" htmlFor={parametersId}>
              <Textarea
                id={parametersId}
                rows={3}
                className="font-mono"
                spellCheck={false}
                aria-describedby={parametersHelpId}
                value={form.parameters}
                onChange={(event) => set({ parameters: event.target.value })}
              />
              <p id={parametersHelpId} className="text-xs text-muted-foreground">
                {form.typed
                  ? "One typed map value. A whole number is written as text, so it keeps every digit."
                  : 'A JSON object of the values the statement names with $, such as {"key": "a"}.'}
              </p>
            </FormField>
            <div className="flex items-center gap-2">
              <Checkbox
                id={typedId}
                checked={form.typed}
                onCheckedChange={(value) =>
                  set({
                    typed: value === true,
                    parameters: value === true ? TYPED_PARAMETERS : PLAIN_PARAMETERS,
                  })
                }
              />
              <Label htmlFor={typedId} className="font-normal">
                Write the parameters as typed values, which lose no digits
              </Label>
            </div>
          </>
        }
      >
        {write ? (
          <Alert variant={unresolved ? "warning" : "default"} role="status">
            <AlertDescription>{writeRecordNotice(write)}</AlertDescription>
          </Alert>
        ) : null}
        <FormField label="Graph" htmlFor={graphId}>
          <Select
            value={graph?.name ?? ""}
            disabled={isRunning || isExpanding}
            onValueChange={(name) =>
              navigate(address({ graph: name, statement: "", view: "table" }), {
                replace: true,
                preventScrollReset: true,
              })
            }
          >
            <SelectTrigger id={graphId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {graphs.map((entry) => (
                <SelectItem key={entry.graph_id} value={entry.name}>
                  {entry.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </FormField>
        <FormField label="Statement" htmlFor={statementId}>
          <Textarea
            ref={editor}
            id={statementId}
            rows={8}
            className="min-h-40 font-mono"
            autoCapitalize="none"
            spellCheck={false}
            aria-describedby={statementHelpId}
            value={form.statement}
            onChange={(event) => set({ statement: event.target.value })}
          />
          <p id={statementHelpId} className="text-xs text-muted-foreground">
            One Cypher statement. A statement that changes the graph is recorded before it is sent,
            so its outcome can be asked for.
          </p>
        </FormField>
        <FormField label="Insert syntax" htmlFor={insertId}>
          <Select value="" onValueChange={insert}>
            <SelectTrigger id={insertId} className="w-full">
              <SelectValue placeholder="Choose what to insert" />
            </SelectTrigger>
            <SelectContent>
              {[...new Set(insertSuggestions(graph, properties))].map((text) => (
                <SelectItem key={text} value={text}>
                  <span className="font-mono text-xs">{text}</span>
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <p className="text-xs text-muted-foreground">
            Cypher's words, and the labels, relationship types and properties of this graph. The
            choice is put where the cursor is in the statement.
          </p>
        </FormField>
      </WorkbenchRequest>
      <WorkbenchResult
        before={GRAPH_QUERY_BEFORE}
        summary={result ? graphQuerySummary(result) : undefined}
        ran={
          result
            ? {
                count: { label: "Rows", value: result.rows.length.toLocaleString("en-US") },
                time: query.took === undefined ? undefined : graphQueryTime(query.took),
                more: graphQueryFacts(result),
              }
            : undefined
        }
        error={
          failure
            ? {
                title: failure.unconfirmed
                  ? "This write was not confirmed"
                  : "Unable to run this query",
                message: failure.message,
                data: failure.data
                  ? { label: "Server diagnostic", value: failure.data }
                  : undefined,
                unconfirmed: failure.unconfirmed,
              }
            : null
        }
        views={{
          value: view,
          options: [...GRAPH_QUERY_VIEWS],
          hrefFor: (chosen) => address({ view: chosen }),
        }}
        raw={{
          request: graphQueryRawRequest(form, result ? ranMode : "run"),
          response: result ? JSON.stringify(result, null, 2) : null,
        }}
        copy={
          result && result.rows.length > 0
            ? { label: "Copy rows", value: graphRowsText(result) }
            : undefined
        }
        extending={
          isExpanding && openedNode
            ? `Adding the neighbors of ${openedNode.value.identity.key}.`
            : null
        }
      >
        {result ? (
          <div className="flex flex-col gap-4">
            {query.notice ? (
              <p role="status" className="text-sm text-muted-foreground">
                {query.notice}
              </p>
            ) : null}
            {view === "plan" ? (
              <CodeValue value={planJson(result)} label="Plan" copyName="plan" tall />
            ) : result.rows.length === 0 ? (
              <p className="text-sm text-muted-foreground">{GRAPH_QUERY_EMPTY}</p>
            ) : view === "graph" ? (
              <QueryDrawing
                result={result}
                added={query.added}
                definition={graph?.definition}
                opened={opened}
                onOpen={setOpened}
              />
            ) : (
              <QueryRows result={result} onOpen={setOpened} />
            )}
            {opened && (view === "table" || view === "graph") ? (
              <OpenedValue
                value={opened}
                expanding={isExpanding || isRunning}
                expandUnavailable={
                  openedNode && openedNode.value.labels.length === 0
                    ? "This node has no label to read it by."
                    : drawn?.clipped
                      ? DRAWING_FULL
                      : undefined
                }
                onExpand={
                  openedNode
                    ? () =>
                        void query.expand(openedNode).then((read) => {
                          if (read) setOpened(read);
                        })
                    : undefined
                }
              />
            ) : null}
          </div>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Graph query: one Cypher statement at a time against a graph, with the rows it returns. */
export function GraphQueryPage() {
  const graphs = useGraphs();
  if (graphs.isLoading) return <WorkbenchPageSkeleton />;
  const failed = graphs.isError;
  if (failed || graphs.denied || graphs.graphs.length === 0) {
    return (
      <WorkbenchPage
        title="Graph query"
        description={graphs.denied ? undefined : GRAPH_QUERY_DESCRIPTION}
        notice={graphs.denied ? GRAPHS_READ_NOTICE : undefined}
        loadError={
          failed
            ? {
                title: "Unable to load the graphs",
                message: graphErrorMessage("load", graphs.error),
                onRetry: graphs.refetch,
                retrying: graphs.isFetching,
              }
            : null
        }
        missing={
          failed || graphs.denied
            ? null
            : { sentence: NO_GRAPHS, action: { label: "Create graph", href: CREATE_GRAPH_PATH } }
        }
        run={{ label: RUN }}
        onRun={() => {}}
        onCancel={() => {}}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  return <GraphQuery graphs={graphs.graphs} />;
}
