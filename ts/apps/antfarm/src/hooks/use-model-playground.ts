/**
 * What the pages of the model playground share: the connection that runs the
 * model, the models it offers, the form that follows the address and keeps a
 * draft in this browser, and the run of one request.
 */

import type { ConnectedModelType, Connection } from "@antfly/sdk";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useRef } from "react";
import { useSearchParams } from "react-router-dom";
import { useAddressForm } from "@/hooks/use-address-form";
import { useApiConfig } from "@/hooks/use-api-config";
import { useInferenceConnection } from "@/hooks/use-api-connection";
import { useConnectedModels, useSelectedInferenceModels } from "@/hooks/use-connections";
import type { ApiConnection } from "@/lib/api-request";
import {
  boundDraft,
  CONNECTION_PARAM,
  clearBoundDraft,
  keepBoundDraft,
  MODEL_PARAM,
  type ModelTool,
  modelsTaking,
  toolConnections,
  toolQueryKey,
} from "@/lib/model-playground";

/** The connection a page runs its model on, as its picker shows it. */
export interface ToolConnection {
  /** The connections a page can run on. */
  connections: Connection[];
  /** The one in use, by its ID. */
  id: string;
  /** True until the list of connections has answered. */
  checking: boolean;
  /** True when the one in use cannot be reached, or no connection can run the page's model. */
  unreachable: boolean;
  /** The sentence that says why, when it is unreachable. */
  problem: string | null;
  /** Chooses another connection, for every playground page. */
  choose: (id: string) => void;
  /** Asks the server for the connections again. */
  retry: () => void;
}

/**
 * The inference connection the playground pages run on. A `connection` in the address is
 * taken once, when the page opens with it. A choice that names no connection
 * a page can run on moves to the first one that can.
 */
export function useToolConnection(): ToolConnection {
  const { inferenceConnectionId, setInferenceConnectionId } = useApiConfig();
  const { providers, loading, error, retry } = useConnectedModels();
  const [params] = useSearchParams();
  const named = params.get(CONNECTION_PARAM);
  const connections = useMemo(() => toolConnections(providers), [providers]);
  const applied = useRef(false);
  useEffect(() => {
    if (applied.current || !named) return;
    applied.current = true;
    if (named !== inferenceConnectionId) setInferenceConnectionId(named);
  }, [named, inferenceConnectionId, setInferenceConnectionId]);
  const selected = connections.find((connection) => connection.id === inferenceConnectionId);
  // A connection the address names is waited for until the list has answered.
  const waiting = !!named && named !== inferenceConnectionId && !applied.current;
  useEffect(() => {
    if (loading || waiting || selected) return;
    const first = connections[0];
    if (first) setInferenceConnectionId(first.id);
  }, [connections, loading, waiting, selected, setInferenceConnectionId]);
  const unreachable = !loading && selected?.status !== "connected";
  return {
    connections,
    id: inferenceConnectionId,
    checking: loading,
    unreachable,
    problem: !unreachable
      ? null
      : (error ??
        (connections.length === 0
          ? "No connection here can run the model playground. Configure an inference address in Preferences."
          : "The connection in use cannot be reached.")),
    choose: setInferenceConnectionId,
    retry,
  };
}

/** The names of the models of one kind the connection in use offers a page, and whether they are loading. */
export function useToolModels(
  kind: ConnectedModelType,
  input?: string
): { models: string[]; loading: boolean } {
  const { models, loading } = useSelectedInferenceModels(kind);
  return {
    models: useMemo(() => modelsTaking(models, input).map((model) => model.name), [models, input]),
    loading,
  };
}

/** A form a page fills in names the model it runs. */
export interface ToolFormBase {
  model: string;
}

/**
 * The form of a page. The address holds the choices of the request that was
 * run, never its texts, and the form follows it, as an explorer's does. The
 * page starts from the draft this browser kept, when it was entered for the
 * same connection and the model the address names, with the choices the
 * address holds, and a `model` in the address is chosen. Nothing runs until
 * the person runs it. What is filled in is kept as the draft. "Reset request"
 * lets the draft go.
 */
export function useToolForm<Form extends ToolFormBase>({
  tool,
  path,
  read,
  write,
  initial,
  draft = true,
  shown,
  strip,
}: {
  tool: ModelTool;
  path: string;
  /**
   * The request the address holds, with the texts of `held`, or null when it
   * holds none to run. With no form held, a request that needs a text is null.
   */
  read: (params: URLSearchParams, held: Form | null) => Form | null;
  /** The address of a request, without its texts, its model and its connection. */
  write: (form: Form) => URLSearchParams;
  /** The form a page starts with when nothing is kept. */
  initial: () => Form;
  /** False for a page whose input is not text, which keeps no draft. */
  draft?: boolean;
  /** Address parameters that choose what is shown of a result, as the view does. */
  shown?: string[];
  /** Address parameters an older address held texts in, taken out when the page opens. */
  strip?: string[];
}) {
  const [params] = useSearchParams();
  const { inferenceConnectionId } = useApiConfig();
  const named = params.get(MODEL_PARAM) ?? "";
  // The connection the page opens with: the one the address names, or the one in use.
  const destination = params.get(CONNECTION_PARAM) ?? inferenceConnectionId;
  const start = useCallback((): Form => {
    const kept = draft ? boundDraft<Form>(tool, destination, named) : null;
    const form = { ...initial(), ...(kept ?? {}) } as Form;
    return named ? { ...form, model: named } : form;
  }, [draft, tool, initial, named, destination]);
  const writeAll = useCallback(
    (form: Form) => {
      const next = write(form);
      if (form.model) next.set(MODEL_PARAM, form.model);
      if (inferenceConnectionId) next.set(CONNECTION_PARAM, inferenceConnectionId);
      return next;
    },
    [write, inferenceConnectionId]
  );
  const address = useAddressForm<Form>({
    path,
    read,
    write: writeAll,
    initial: start,
    shown,
    strip,
  });
  const { form } = address;
  // The form the page opened with is not kept over the draft, which may be
  // another destination's. A form changed since is kept, with its connection.
  const opened = useRef(form);
  useEffect(() => {
    if (!draft || form === opened.current) return;
    keepBoundDraft(tool, inferenceConnectionId, form);
  }, [draft, tool, form, inferenceConnectionId]);
  return {
    ...address,
    /** Runs what the form holds: the address takes its choices, with its model and connection. */
    submit: (refetch: () => void) => address.submit(refetch, writeAll(form)),
    /** Empties the form and the address, and lets the draft go. */
    reset: () => {
      clearBoundDraft(tool, inferenceConnectionId);
      address.reset();
    },
    /** The connection the address ran on, or null when it names none. */
    ranConnection: params.get(CONNECTION_PARAM),
  };
}

/** The result of the run a page's address holds. */
export interface ToolRun<Result> {
  /** Undefined until the answer arrives, and for a request of another connection. */
  result: Result | undefined;
  isFetching: boolean;
  isError: boolean;
  error: unknown;
  refetch: () => void;
  cancel: () => void;
}

/**
 * Runs the request a page's address holds, at the inference address in use.
 * Nothing is asked until a request is given. A request that was run on
 * another connection than the one in use is not run, so choosing another
 * connection lets the result go and runs nothing until the person runs it.
 */
export function useToolRun<Request, Result>(
  tool: ModelTool,
  request: Request | null,
  ranConnection: string | null,
  run: (inference: ApiConnection, request: Request, signal: AbortSignal) => Promise<Result>
): ToolRun<Result> {
  const inference = useInferenceConnection();
  const { inferenceConnectionId } = useApiConfig();
  const queryClient = useQueryClient();
  const asked = ranConnection === null || ranConnection === inferenceConnectionId ? request : null;
  const queryKey = toolQueryKey(inference.apiUrl, tool, asked ? JSON.stringify(asked) : "");
  const query = useQuery({
    queryKey,
    queryFn: ({ signal }) => run(inference, asked as Request, signal),
    enabled: asked !== null,
    // A request answers once. It is asked again when the person runs it again.
    staleTime: Number.POSITIVE_INFINITY,
    // A result no page shows is let go, so a request the person runs again
    // after the history returns to it is asked again.
    gcTime: 0,
    retry: false,
  });
  return {
    result: asked ? query.data : undefined,
    isFetching: query.isFetching,
    isError: asked !== null && query.isError,
    error: query.error,
    refetch: () => void query.refetch(),
    cancel: () => void queryClient.cancelQueries({ queryKey }),
  };
}
