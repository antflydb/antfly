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
  type MenuAction,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GraphValue } from "@antfly/sdk";
import { useEffect, useId, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useGraphProperties, useGraphQuery, useGraphs } from "@/hooks/use-graphs";
import {
  defaultGraphQueryForm,
  GRAPH_QUERY_BEFORE,
  GRAPH_QUERY_DESCRIPTION,
  GRAPH_QUERY_EMPTY,
  GRAPH_QUERY_VIEWS,
  type GraphQueryForm,
  type GraphQueryMode,
  graphIndexPathForGraph,
  graphQueryRequest,
  graphQuerySummary,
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
} from "@/lib/graphs";
import { OpenedValue, QueryDrawing, QueryRows } from "./query-result";

const RUN = "Run query";
const UNRESOLVED = "Inspect the last write before running another statement.";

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
  const { result, failure, write, isRunning } = query;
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

  const address = (next: { graph?: string; statement?: string; view?: string }) => {
    const search = new URLSearchParams(params);
    for (const [name, value] of Object.entries(next)) {
      if (value && !(name === "view" && value === "table")) search.set(name, value);
      else search.delete(name);
    }
    const text = search.toString();
    return text ? `${GRAPH_QUERY_PATH}?${text}` : GRAPH_QUERY_PATH;
  };

  const unresolved = writeIsUnresolved(write);
  const needs = graphQueryRequest(form, "run").needs;
  const run = (mode: GraphQueryMode) => {
    if (!graph || needs || isRunning) return;
    if (mode !== "explain" && unresolved) return;
    written.current = form.statement;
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

  const busy = isRunning ? "A request is running." : undefined;
  const graphIndexPath = graph ? graphIndexPathForGraph(graph.definition) : null;
  const menu: MenuAction[] = [
    {
      label: "Explain statement",
      onSelect: () => run("explain"),
      unavailableReason: busy ?? needs ?? undefined,
    },
    {
      label: "Profile statement",
      onSelect: () => run("profile"),
      unavailableReason: busy ?? needs ?? (unresolved ? UNRESOLVED : undefined),
    },
    ...(write
      ? [
          {
            label: "Inspect transaction",
            onSelect: query.inspectWrite,
            unavailableReason:
              busy ?? (query.isInspecting ? "The transaction is being read." : undefined),
          },
        ]
      : []),
    ...(graph ? [{ label: "Query with SQL", href: sqlPathForGraph(graph.name) }] : []),
    ...(graphIndexPath ? [{ label: "Open graph index", href: graphIndexPath }] : []),
  ];

  const nothing = !failure && result !== undefined && result.rows.length === 0 && view !== "plan";
  const openedNode: NodeValue | null = opened?.type === "node" ? opened : null;

  return (
    <WorkbenchPage
      title="Graph query"
      description={GRAPH_QUERY_DESCRIPTION}
      menu={menu}
      run={{
        label: RUN,
        running: isRunning,
        needs,
        unavailableReason: unresolved ? UNRESOLVED : undefined,
      }}
      onRun={() => run("run")}
      onCancel={query.cancel}
    >
      <WorkbenchRequest
        options={
          <>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor={parametersId}>Parameters</Label>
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
            </div>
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
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={graphId}>Graph</Label>
          <Select
            value={graph?.name ?? ""}
            disabled={isRunning}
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
        </div>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={statementId}>Statement</Label>
          <Textarea
            ref={editor}
            id={statementId}
            rows={7}
            className="font-mono"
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
        </div>
        <div className="flex flex-col gap-1.5">
          <Label htmlFor={insertId}>Insert syntax</Label>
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
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        before={GRAPH_QUERY_BEFORE}
        summary={result ? graphQuerySummary(result) : undefined}
        empty={nothing ? GRAPH_QUERY_EMPTY : null}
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
        views={
          result
            ? {
                value: view,
                options: [...GRAPH_QUERY_VIEWS],
                hrefFor: (chosen) => address({ view: chosen }),
              }
            : undefined
        }
      >
        {result && !nothing ? (
          <div className="flex flex-col gap-4">
            {query.notice ? (
              <p role="status" className="text-sm text-muted-foreground">
                {query.notice}
              </p>
            ) : null}
            {view === "json" ? (
              <CodeValue
                value={JSON.stringify(result, null, 2)}
                label="Result as JSON"
                copyName="JSON"
              />
            ) : view === "plan" ? (
              <CodeValue value={planJson(result)} label="Plan" copyName="plan" />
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
                expanding={isRunning}
                expandUnavailable={
                  openedNode && openedNode.value.labels.length === 0
                    ? "This node has no label to read it by."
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
