import {
  Checkbox,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import {
  FormField,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GraphPathObjective } from "@antfly/sdk";
import { type ReactNode, useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useGraphQuery, useSampleDocuments } from "@/hooks/use-graph-index";
import { useIndexes } from "@/hooks/use-indexes";
import {
  defaultGraphForm,
  GRAPH_INDEX_BEFORE,
  GRAPH_INDEX_DESCRIPTION,
  GRAPH_INDEX_EMPTY,
  GRAPH_LIMITS,
  GRAPH_MODES,
  GRAPH_VIEWS,
  type GraphForm,
  type GraphIndex,
  type GraphMode,
  graphErrorMessage,
  graphFailureData,
  graphHref,
  graphIndexes,
  graphParams,
  graphQueryBody,
  graphRequestKey,
  graphSummary,
  indexHelpOf,
  NO_GRAPH_INDEX,
  PATH_OBJECTIVES,
  readGraphForm,
  readGraphView,
  requestOfForm,
  resultGraph,
  resultIsEmpty,
  sampleOf,
} from "@/lib/graph-index";
import { createIndexPath, indexPath } from "@/lib/indexes";
import { formatSearchTime } from "@/lib/search";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";
import { GraphResultViews } from "./graph-results";

const RUN = "Run query";

function Field({
  label,
  help,
  children,
  className,
}: {
  label: string;
  help?: string;
  children: (ids: { id: string; describedBy: string | undefined }) => ReactNode;
  className?: string;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id} className={className}>
      {children({ id, describedBy: help ? helpId : undefined })}
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </FormField>
  );
}

function Check({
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
      <Checkbox id={id} checked={checked} onCheckedChange={(value) => onChange(value === true)} />
      <Label htmlFor={id} className="font-normal">
        {label}
      </Label>
    </div>
  );
}

function GraphIndexWorkbench({
  table,
  indexes,
  onRefresh,
  refreshing,
}: {
  table: string;
  indexes: GraphIndex[];
  /** Reads the table's indexes again, with their counts. */
  onRefresh: () => void;
  refreshing: boolean;
}) {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const view = readGraphView(params);
  const first = indexes[0]?.name ?? "";

  // The address holds the request that was run. It runs only once the person
  // runs it in this visit: arriving from a link, a reload or the history fills
  // the form in and sends nothing.
  const addressKey = graphRequestKey(params);
  const [submitted, setSubmitted] = useState<string | null>(null);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address changes
  const inAddress = useMemo(() => readGraphForm(params), [addressKey]);
  const ran = submitted === addressKey ? inAddress : null;
  const ranRequest = useMemo(
    () => (ran ? requestOfForm(ran, indexes).request : null),
    [ran, indexes]
  );

  const [form, setForm] = useState<GraphForm>(() => {
    const held = inAddress ?? defaultGraphForm(first);
    // An address that names no index, or one the table does not have, gets the first.
    return indexes.some((index) => index.name === held.index) ? held : { ...held, index: first };
  });
  // Arriving at another request, by a link or the back button, shows that
  // request. The address this page wrote itself holds what is already shown.
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setSubmitted(null);
    setForm(inAddress ?? defaultGraphForm(first));
  }, [addressKey]);

  const query = useGraphQuery(table, ranRequest);
  const current = requestOfForm(form, indexes);
  const index = indexes.find((entry) => entry.name === form.index);
  const set = (patch: Partial<GraphForm>) => setForm((held) => ({ ...held, ...patch }));

  const run = () => {
    if (current.needs || !current.request) return;
    const key = graphParams(form).toString();
    if (ran && key === addressKey) {
      query.refetch();
      return;
    }
    setSubmitted(key);
    if (key === addressKey) return;
    written.current = key;
    navigate(graphHref(table, key, view), { preventScrollReset: true });
  };

  const samples = useSampleDocuments(table).map((document) => ({
    ...sampleOf(document),
    onSelect: () => set({ startKey: document.key }),
  }));

  const answer = query.answer;
  const result = answer?.result;
  const graph = useMemo(
    () => resultGraph(result ?? null, ran?.startKey.trim() ?? ""),
    [result, ran]
  );
  const failed = query.isError && !query.isFetching;
  const nothing = !failed && result !== undefined && resultIsEmpty(result, graph);
  const failureData = failed ? graphFailureData(query.error) : null;
  const indexHelp = indexHelpOf(index);
  const paths = result?.kind === "paths" ? result.paths.length : null;

  return (
    <WorkbenchPage
      title="Graph index"
      description={GRAPH_INDEX_DESCRIPTION}
      parents={[tableCrumb(table)]}
      samples={samples}
      actions={[
        { label: "Refresh counts", onSelect: onRefresh, pending: refreshing },
        ...(index ? [{ label: "View index", href: indexPath(table, index.name) }] : []),
      ]}
      run={{ label: RUN, running: query.isFetching, needs: current.needs }}
      onRun={run}
      onCancel={query.cancel}
    >
      <WorkbenchRequest>
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <Field label="Graph index" help={indexHelp || undefined}>
            {({ id, describedBy }) => (
              <Select value={form.index} onValueChange={(value) => set({ index: value })}>
                <SelectTrigger id={id} className="w-full" aria-describedby={describedBy}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {indexes.map((entry) => (
                    <SelectItem key={entry.name} value={entry.name}>
                      {entry.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          </Field>
          <Field
            label="Mode"
            help={
              form.mode === "neighbors"
                ? "The documents one edge from the start."
                : form.mode === "traverse"
                  ? "Every document within the depth of the start."
                  : "The best path from the start to the target."
            }
          >
            {({ id, describedBy }) => (
              <Select
                value={form.mode}
                onValueChange={(value) => set({ mode: value as GraphMode })}
              >
                <SelectTrigger id={id} className="w-full" aria-describedby={describedBy}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {GRAPH_MODES.map((mode) => (
                    <SelectItem key={mode.value} value={mode.value}>
                      {mode.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          </Field>
        </div>
        <Field label="Start key" help="The key of the document the query starts from.">
          {({ id, describedBy }) => (
            <Input
              id={id}
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              aria-describedby={describedBy}
              value={form.startKey}
              onChange={(event) => set({ startKey: event.target.value })}
            />
          )}
        </Field>
        {form.mode === "path" ? (
          <Field label="Target key" help="The key of the document the path ends at.">
            {({ id, describedBy }) => (
              <Input
                id={id}
                autoComplete="off"
                autoCapitalize="none"
                spellCheck={false}
                aria-describedby={describedBy}
                value={form.targetKey}
                onChange={(event) => set({ targetKey: event.target.value })}
              />
            )}
          </Field>
        ) : null}
        <div className="flex flex-wrap gap-4">
          {form.mode === "neighbors" ? null : (
            <Field
              label="Depth"
              help={`From ${GRAPH_LIMITS.depth.min} to ${GRAPH_LIMITS.depth.max} edges.`}
              className="w-40"
            >
              {({ id, describedBy }) => (
                <Input
                  id={id}
                  inputMode="numeric"
                  autoComplete="off"
                  aria-describedby={describedBy}
                  value={form.depth}
                  onChange={(event) => set({ depth: event.target.value })}
                />
              )}
            </Field>
          )}
          {form.mode === "path" ? (
            <Field label="Best path" className="w-64">
              {({ id }) => (
                <Select
                  value={form.objective}
                  onValueChange={(value) => set({ objective: value as GraphPathObjective })}
                >
                  <SelectTrigger id={id} className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {PATH_OBJECTIVES.map((objective) => (
                      <SelectItem key={objective.value} value={objective.value}>
                        {objective.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              )}
            </Field>
          ) : (
            <Field
              label="Limit"
              help={`From ${GRAPH_LIMITS.limit.min} to ${GRAPH_LIMITS.limit.max} documents.`}
              className="w-40"
            >
              {({ id, describedBy }) => (
                <Input
                  id={id}
                  inputMode="numeric"
                  autoComplete="off"
                  aria-describedby={describedBy}
                  value={form.limit}
                  onChange={(event) => set({ limit: event.target.value })}
                />
              )}
            </Field>
          )}
          <Field label="Minimum weight" help="Leave empty to follow every edge." className="w-40">
            {({ id, describedBy }) => (
              <Input
                id={id}
                inputMode="decimal"
                autoComplete="off"
                aria-describedby={describedBy}
                value={form.minWeight}
                onChange={(event) => set({ minWeight: event.target.value })}
              />
            )}
          </Field>
        </div>
        {index && index.edgeTypes.length > 0 ? (
          <fieldset className="flex min-w-0 flex-col">
            <legend className="text-sm font-medium text-foreground">Edge types</legend>
            <div className="flex flex-col gap-2 pt-2">
              <p className="text-xs text-muted-foreground">
                Check the kinds of edge to follow. With none checked, every kind is followed.
              </p>
              {index.edgeTypes.map((type) => (
                <Check
                  key={type.name}
                  label={
                    type.count === null
                      ? type.name
                      : `${type.name} (${type.count.toLocaleString("en-US")})`
                  }
                  checked={form.edgeTypes.includes(type.name)}
                  onChange={(on) =>
                    set({
                      edgeTypes: on
                        ? [...new Set([...form.edgeTypes, type.name])]
                        : form.edgeTypes.filter((name) => name !== type.name),
                    })
                  }
                />
              ))}
            </div>
          </fieldset>
        ) : null}
        {form.mode === "path" ? null : (
          <Check
            label="Return the path to every document"
            checked={form.includePaths}
            onChange={(includePaths) => set({ includePaths })}
          />
        )}
      </WorkbenchRequest>
      <WorkbenchResult
        before={GRAPH_INDEX_BEFORE}
        summary={result ? graphSummary(result, graph) : undefined}
        ran={
          answer
            ? {
                count: {
                  label: "Nodes",
                  value: graph.nodes.length.toLocaleString("en-US"),
                },
                time: answer.took === null ? undefined : formatSearchTime(answer.took),
                more: [
                  { label: "Edges", value: graph.edges.length.toLocaleString("en-US") },
                  ...(paths === null
                    ? []
                    : [{ label: "Paths", value: paths.toLocaleString("en-US") }]),
                ],
              }
            : undefined
        }
        empty={nothing ? GRAPH_INDEX_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to run this query",
                message: graphErrorMessage("query", query.error),
                data: failureData ? { label: "Server response", value: failureData } : undefined,
              }
            : null
        }
        views={{
          value: view,
          options: GRAPH_VIEWS,
          hrefFor: (next) => graphHref(table, addressKey, next),
        }}
        raw={{
          request: current.request
            ? JSON.stringify(graphQueryBody(current.request), null, 2)
            : null,
          response: answer?.json ?? null,
        }}
        copy={
          result && !nothing
            ? { label: "Copy result", value: JSON.stringify(result, null, 2) }
            : undefined
        }
      >
        {result && !nothing ? (
          <GraphResultViews result={result} graph={graph} view={view} />
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

function GraphIndexOf({ table }: { table: Table }) {
  const loaded = useIndexes(table.name);
  const indexes = useMemo(() => graphIndexes(loaded.indexes), [loaded.indexes]);
  if (loaded.isLoading) return <WorkbenchPageSkeleton />;
  const failed = loaded.isError || loaded.denied;
  if (failed || indexes.length === 0) {
    return (
      <WorkbenchPage
        title="Graph index"
        description={GRAPH_INDEX_DESCRIPTION}
        parents={[tableCrumb(table.name)]}
        run={{ label: RUN }}
        onRun={() => {}}
        onCancel={() => {}}
        loadError={
          failed
            ? {
                title: "Unable to load this table's indexes",
                message: graphErrorMessage("load", loaded.error),
                onRetry: loaded.refetch,
                retrying: loaded.isFetching,
              }
            : null
        }
        missing={
          failed
            ? null
            : {
                sentence: NO_GRAPH_INDEX,
                action: { label: "Create index", href: createIndexPath(table.name) },
              }
        }
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  return (
    <GraphIndexWorkbench
      table={table.name}
      indexes={indexes}
      onRefresh={() => void loaded.refetch()}
      refreshing={loaded.isFetching}
    />
  );
}

/** Graph index: the edges between the documents of one table, followed from a key. */
export function GraphIndexPage() {
  const page = useTablePage("workbench");
  if (page.state === "notice") {
    return (
      <WorkbenchPage
        title="Graph index"
        parents={[tableCrumb(page.name)]}
        notice={page.notice}
        run={{ label: RUN }}
        onRun={() => {}}
        onCancel={() => {}}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <GraphIndexOf key={page.table.name} table={page.table} />;
}
