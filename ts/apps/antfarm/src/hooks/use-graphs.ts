/**
 * Every request the Graphs pages and Graph query make. A refusal is thrown
 * with the HTTP status the page's sentence is chosen by.
 */

import type { GraphValue } from "@antfly/sdk";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useRef, useState } from "react";
import { useApiConnection } from "@/hooks/use-api-connection";
import { useAuth } from "@/hooks/use-auth";
import { useTablesApi } from "@/hooks/use-tables";
import { isDenied } from "@/lib/api-request";
import {
  collectGraph,
  GRAPH_CHANGED,
  type GraphQueryAnswer,
  type GraphQueryFailure,
  type GraphQueryForm,
  type GraphQueryMode,
  graphIdentity,
  graphQueryFailure,
  graphQueryRequest,
  graphQueryStatement,
  INCOMPLETE_RESULT,
  NEIGHBORS_ADDED,
  type NodeValue,
  neighborsRequest,
  newWriteId,
  RECEIPT_NOT_READY,
  readWriteRecord,
  recordOfCommit,
  recordOfFailedWrite,
  storeWriteRecord,
  type WriteRecord,
  writeIsUnresolved,
  writeRecordKey,
} from "@/lib/graph-query";
import {
  checkGraphReadiness,
  createGraph,
  dropGraph,
  type Graph,
  type GraphDefinition,
  getGraph,
  graphQueryKey,
  graphsQueryKey,
  listGraphs,
  quoteName,
  updateGraph,
} from "@/lib/graphs";

interface Loaded {
  isLoading: boolean;
  /** True when loading failed for a reason other than a refusal. */
  isError: boolean;
  error: unknown;
  /** True when the server refused this person. */
  denied: boolean;
  isFetching: boolean;
  refetch: () => void;
}

function loaded(query: {
  isLoading: boolean;
  isError: boolean;
  error: unknown;
  isFetching: boolean;
  refetch: () => unknown;
}): Loaded {
  const denied = query.isError && isDenied(query.error);
  return {
    isLoading: query.isLoading,
    isError: query.isError && !denied,
    error: query.error,
    denied,
    isFetching: query.isFetching,
    refetch: () => void query.refetch(),
  };
}

/** The graphs of this instance. */
export function useGraphs(): Loaded & { graphs: Graph[] } {
  const connection = useApiConnection();
  const query = useQuery({
    queryKey: graphsQueryKey(connection.apiUrl),
    queryFn: ({ signal }) => listGraphs(connection, signal),
  });
  return { ...loaded(query), graphs: query.data ?? [] };
}

/** One graph. `graph` is null when the instance has none with that name, and undefined until it is known. */
export function useGraph(name: string): Loaded & { graph: Graph | null | undefined } {
  const connection = useApiConnection();
  const query = useQuery({
    queryKey: graphQueryKey(connection.apiUrl, name),
    queryFn: ({ signal }) => getGraph(connection, name, signal),
    enabled: name !== "",
  });
  return { ...loaded(query), graph: query.data };
}

/** A change to the graphs. Every query about graphs is asked again after it. */
function useGraphChange<Input, Output>(
  change: (connection: ReturnType<typeof useApiConnection>, input: Input) => Promise<Output>
) {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: Input) => change(connection, input),
    onSettled: () => queryClient.invalidateQueries({ queryKey: graphsQueryKey(connection.apiUrl) }),
  });
}

export function useCreateGraph() {
  return useGraphChange((connection, input: { name: string; definition: GraphDefinition }) =>
    createGraph(connection, input.name, input.definition)
  );
}

export function useUpdateGraph(name: string) {
  return useGraphChange((connection, input: { revision: string; definition: GraphDefinition }) =>
    updateGraph(connection, name, input.revision, input.definition)
  );
}

/** Drops a graph. What was read about it is forgotten, so it is not asked for again. */
export function useDropGraph() {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (name: string) => dropGraph(connection, name),
    onSuccess: (_result, name) =>
      queryClient.removeQueries({ queryKey: graphQueryKey(connection.apiUrl, name) }),
    onSettled: () => queryClient.invalidateQueries({ queryKey: graphsQueryKey(connection.apiUrl) }),
  });
}

/** Asks whether a graph can be queried now. */
export function useCheckGraph(name: string) {
  const api = useTablesApi();
  return useMutation({ mutationFn: () => checkGraphReadiness(api, name) });
}

/**
 * The property names of the tables a graph's labels read, as the statement
 * field offers them: "n.`title`". A table whose schema cannot be read adds none.
 */
export function useGraphProperties(graph: Graph | null): string[] {
  const api = useTablesApi();
  const query = useQuery({
    queryKey: [
      ...graphsQueryKey(api.connection.apiUrl),
      graph?.name ?? "",
      graph?.revision ?? "",
      "properties",
    ],
    enabled: graph !== null,
    staleTime: 60_000,
    queryFn: async () => {
      const names = new Set<string>();
      await Promise.allSettled(
        (graph?.definition.labels ?? []).map(async (label) => {
          const target = label.table;
          const table =
            typeof target === "string"
              ? await api.client.tables.get(target)
              : await api.client.tables.get(target.table, {
                  database: target.database ?? "default",
                  namespace: target.namespace ?? "public",
                });
          for (const definition of Object.values(table?.schema?.document_schemas ?? {})) {
            for (const property of Object.keys(definition.schema?.properties ?? {})) {
              names.add(`n.${quoteName(property)}`);
            }
          }
        })
      );
      return [...names].sort();
    },
  });
  return query.data ?? [];
}

/**
 * The queries of one graph. A statement is read by the server first: one that
 * changes the graph is recorded, with the ID the server will know it by,
 * before it is sent, and no other statement is sent until its outcome is
 * known. The record is kept in the browser, for this server and this person.
 */
export function useGraphQuery(graph: Graph | null): {
  result: GraphQueryAnswer | undefined;
  /** The mode the result was run in. */
  mode: GraphQueryMode | null;
  /** Values added to the drawing by "Expand neighbors". */
  added: GraphValue[];
  failure: GraphQueryFailure | null;
  /** One sentence about the last request that is not a failure, or null. */
  notice: string | null;
  write: WriteRecord | null;
  /** True while a statement runs, in any mode. */
  isRunning: boolean;
  /** True while "Expand neighbors" reads a node again. The result stays as it is. */
  isExpanding: boolean;
  /** How long the last statement took, in milliseconds, from sending it to its answer. */
  took: number | undefined;
  run: (form: GraphQueryForm, mode: GraphQueryMode) => void;
  cancel: () => void;
  /** Asks the server how the recorded write ended. */
  inspectWrite: () => void;
  isInspecting: boolean;
  /** Reads a node again with its neighbors and adds them to the drawing. It returns the node as read. */
  expand: (node: NodeValue) => Promise<NodeValue | null>;
} {
  const api = useTablesApi();
  const username = useAuth().user?.username ?? null;
  const key = writeRecordKey(api.connection.apiUrl, username);
  const [write, setWriteState] = useState<WriteRecord | null>(() => readWriteRecord(key));
  const writeRef = useRef(write);
  const setWrite = useCallback(
    (record: WriteRecord | null) => {
      writeRef.current = record;
      // The record is stored before the request is sent, so a reload keeps its ID.
      storeWriteRecord(key, record);
      setWriteState(record);
    },
    [key]
  );
  useEffect(() => {
    const restored = readWriteRecord(key);
    writeRef.current = restored;
    setWriteState(restored);
  }, [key]);

  const [result, setResult] = useState<GraphQueryAnswer>();
  const [mode, setMode] = useState<GraphQueryMode | null>(null);
  const [added, setAdded] = useState<GraphValue[]>([]);
  const [failure, setFailure] = useState<GraphQueryFailure | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [took, setTook] = useState<number>();
  const controller = useRef<AbortController | null>(null);
  const name = graph?.name ?? "";
  const definition = graph?.definition;

  const query = useMutation({
    mutationFn: async (input: { form: GraphQueryForm; mode: GraphQueryMode }) => {
      const built = graphQueryRequest(input.form, input.mode);
      if (!built.request || !name) return;
      const request = built.request;
      const abort = new AbortController();
      controller.current = abort;
      setResult(undefined);
      setAdded([]);
      setFailure(null);
      setNotice(null);
      setMode(input.mode);
      let writeId: string | undefined;
      let sent = request.query;
      try {
        if (input.mode !== "explain") {
          // The server says whether the statement changes the graph.
          sent = `EXPLAIN ${graphQueryStatement(input.form.statement)}`;
          const preview = await api.client.graphs.execute(
            name,
            { ...request, query: sent },
            { signal: abort.signal }
          );
          if (controller.current !== abort) return;
          if (preview.read_only !== true) {
            writeId = newWriteId();
            request.write_request_id = writeId;
            setWrite({ id: writeId, graph: name, disposition: "active" });
          }
        }
        sent = request.query;
        const started = performance.now();
        const answer = await api.client.graphs.execute(name, request, { signal: abort.signal });
        if (controller.current !== abort) return;
        setTook(performance.now() - started);
        setResult(answer);
        const committed = recordOfCommit(name, answer);
        if (committed) setWrite(committed);
        else if (writeId) setWrite(null);
        if (!answer.complete && !answer.commit) setNotice(INCOMPLETE_RESULT);
      } catch (cause) {
        if (controller.current !== abort) return;
        const record = writeId ? recordOfFailedWrite(writeId, name, cause) : null;
        if (record) setWrite(record);
        setFailure(
          graphQueryFailure(cause, {
            typed: input.form.statement,
            sent,
            write: record,
            canceled: abort.signal.aborted,
          })
        );
      } finally {
        if (controller.current === abort) controller.current = null;
      }
    },
  });

  const inspect = useMutation({
    mutationFn: async () => {
      const record = writeRef.current;
      if (!record) return;
      try {
        const status = await api.client.graphs.writeStatus(record.id);
        if (writeRef.current?.id !== record.id) return;
        setWrite({ ...record, disposition: status.disposition });
        setNotice(null);
      } catch {
        if (writeRef.current?.id === record.id) setNotice(RECEIPT_NOT_READY);
      }
    },
  });

  const expanding = useMutation({
    mutationFn: async (node: NodeValue): Promise<NodeValue | null> => {
      if (!name || !result) return null;
      const abort = new AbortController();
      controller.current = abort;
      setNotice(null);
      try {
        const answer = await api.client.graphs.execute(name, neighborsRequest(node), {
          signal: abort.signal,
        });
        if (controller.current !== abort) return null;
        if (
          answer.graph_incarnation !== result.graph_incarnation ||
          answer.graph_revision !== result.graph_revision
        ) {
          setNotice(GRAPH_CHANGED);
          return null;
        }
        const values = answer.rows.flat();
        setAdded((held) => [...held, ...values].slice(-1000));
        setNotice(NEIGHBORS_ADDED);
        const id = graphIdentity(node.value.identity);
        return collectGraph(values, definition).nodes.find(([found]) => found === id)?.[1] ?? null;
      } catch (cause) {
        if (controller.current === abort && !abort.signal.aborted) {
          setNotice(
            graphQueryFailure(cause, { typed: "", sent: "", write: null, canceled: false }).message
          );
        }
        return null;
      } finally {
        if (controller.current === abort) controller.current = null;
      }
    },
  });

  // Another server, person, graph or definition starts with no request and no result.
  const { reset: resetQuery } = query;
  const { reset: resetExpanding } = expanding;
  // biome-ignore lint/correctness/useExhaustiveDependencies: these four are what a result belongs to
  useEffect(() => {
    return () => {
      controller.current?.abort();
      controller.current = null;
      setResult(undefined);
      setAdded([]);
      setFailure(null);
      setNotice(null);
      setMode(null);
      resetQuery();
      resetExpanding();
    };
  }, [api, username, name, graph?.revision]);

  const { mutate } = query;
  const run = useCallback(
    (form: GraphQueryForm, runMode: GraphQueryMode) => {
      if (controller.current) return;
      // A plan changes nothing, so it can be asked for while a write is unresolved.
      if (runMode !== "explain" && writeIsUnresolved(writeRef.current)) return;
      mutate({ form, mode: runMode });
    },
    [mutate]
  );

  return {
    result,
    mode,
    added,
    failure,
    notice,
    write,
    isRunning: query.isPending,
    isExpanding: expanding.isPending,
    took,
    run,
    cancel: () => controller.current?.abort(),
    inspectWrite: () => inspect.mutate(),
    isInspecting: inspect.isPending,
    expand: (node) => expanding.mutateAsync(node),
  };
}
