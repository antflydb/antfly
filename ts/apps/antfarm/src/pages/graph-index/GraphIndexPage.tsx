import {
  Button,
  Checkbox,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Spinner,
} from "@antfly/design-system";
import {
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GraphPathObjective } from "@antfly/sdk";
import { type ReactNode, useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useGraphQuery, useSampleKeys } from "@/hooks/use-graph-index";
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
  graphIndexes,
  graphIndexPath,
  graphParams,
  graphRequestKey,
  graphSummary,
  NO_GRAPH_INDEX,
  PATH_OBJECTIVES,
  readGraphForm,
  readGraphView,
  requestOfForm,
  resultGraph,
  resultIsEmpty,
  SAMPLE_KEYS_SHOWN,
  shortKey,
} from "@/lib/graph-index";
import { createIndexPath, indexPath } from "@/lib/indexes";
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
    <div className={`flex min-w-0 flex-col gap-1.5 ${className ?? ""}`}>
      <Label htmlFor={id}>{label}</Label>
      {children({ id, describedBy: help ? helpId : undefined })}
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </div>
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

/**
 * "Load sample keys": the keys of a few of the table's documents, each a
 * button that puts the key in "Start key".
 */
function SampleKeys({ table, onUse }: { table: string; onUse: (key: string) => void }) {
  const sample = useSampleKeys(table);
  const keys = (sample.data ?? []).slice(0, SAMPLE_KEYS_SHOWN);
  return (
    <div className="flex flex-col items-start gap-2" data-slot="sample-keys">
      <Button
        type="button"
        variant="outline"
        size="sm"
        onClick={() => sample.mutate()}
        disabled={sample.isPending}
        aria-busy={sample.isPending || undefined}
      >
        {sample.isPending ? <Spinner aria-hidden="true" /> : null}
        Load sample keys
      </Button>
      {sample.isError && !sample.isPending ? (
        <p role="alert" className="text-sm text-destructive">
          {graphErrorMessage("keys", sample.error)}
        </p>
      ) : null}
      {sample.isSuccess && keys.length === 0 ? (
        <p className="text-xs text-muted-foreground">This table holds no documents.</p>
      ) : null}
      {keys.length > 0 ? (
        <ul aria-label="Sample keys" className="flex flex-wrap gap-1.5">
          {keys.map((key) => (
            <li key={key}>
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="font-mono text-xs"
                aria-label={`Use key ${key}`}
                onClick={() => onUse(key)}
              >
                {shortKey(key)}
              </Button>
            </li>
          ))}
        </ul>
      ) : null}
    </div>
  );
}

function GraphIndexWorkbench({ table, indexes }: { table: string; indexes: GraphIndex[] }) {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const view = readGraphView(params);
  const first = indexes[0]?.name ?? "";

  // The request in the address is the request that was run.
  const addressKey = graphRequestKey(params);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address changes
  const ran = useMemo(() => readGraphForm(params), [addressKey]);
  const ranRequest = useMemo(
    () => (ran ? requestOfForm(ran, indexes).request : null),
    [ran, indexes]
  );

  const [form, setForm] = useState<GraphForm>(() => {
    const held = ran ?? defaultGraphForm(first);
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
    setForm(ran ?? defaultGraphForm(first));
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
    written.current = key;
    const next = new URLSearchParams(key);
    if (view !== "table") next.set("view", view);
    navigate(`${graphIndexPath(table)}?${next.toString()}`, { preventScrollReset: true });
  };

  const result = query.result;
  const graph = useMemo(
    () => resultGraph(result ?? null, ran?.startKey.trim() ?? ""),
    [result, ran]
  );
  const failed = query.isError && !query.isFetching;
  const nothing = !failed && result !== undefined && resultIsEmpty(result, graph);
  const drawable = result?.kind === "nodes" || result?.kind === "paths";

  const viewHref = (value: string) => {
    const next = new URLSearchParams(params);
    if (value === "table") next.delete("view");
    else next.set("view", value);
    const queryString = next.toString();
    return queryString ? `${graphIndexPath(table)}?${queryString}` : graphIndexPath(table);
  };

  const indexHelp = index
    ? [
        index.totalEdges === null
          ? ""
          : `${index.totalEdges.toLocaleString("en-US")} ${index.totalEdges === 1 ? "edge" : "edges"}.`,
        index.rebuilding ? "This index is being rebuilt, so a result can be incomplete." : "",
      ]
        .filter(Boolean)
        .join(" ")
    : "";

  return (
    <WorkbenchPage
      title="Graph index"
      description={GRAPH_INDEX_DESCRIPTION}
      parents={[tableCrumb(table)]}
      actions={index ? [{ label: "View index", href: indexPath(table, index.name) }] : undefined}
      run={{ label: RUN, running: query.isFetching, needs: current.needs }}
      onRun={run}
      onCancel={query.cancel}
    >
      <WorkbenchRequest
        options={
          form.mode === "path" ? undefined : (
            <Check
              label="Return the path to every document"
              checked={form.includePaths}
              onChange={(includePaths) => set({ includePaths })}
            />
          )
        }
      >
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
        <SampleKeys table={table} onUse={(startKey) => set({ startKey })} />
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
      </WorkbenchRequest>
      <WorkbenchResult
        before={GRAPH_INDEX_BEFORE}
        summary={result ? graphSummary(result, graph) : undefined}
        empty={nothing ? GRAPH_INDEX_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to run this query",
                message: graphErrorMessage("query", query.error),
              }
            : null
        }
        views={drawable ? { value: view, options: GRAPH_VIEWS, hrefFor: viewHref } : undefined}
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
  return <GraphIndexWorkbench table={table.name} indexes={indexes} />;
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
