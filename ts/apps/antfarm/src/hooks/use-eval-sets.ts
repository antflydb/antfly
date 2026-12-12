/**
 * The eval sets this browser keeps, behind query hooks, and the evaluation of
 * one set against a table. A change to the sets is written to the browser's
 * storage and the list is read again.
 */

import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useRef, useState } from "react";
import { useTablesApi } from "@/hooks/use-tables";
import {
  addEvalItem,
  createEvalSet,
  deleteEvalSet,
  EVAL_SETS_QUERY_KEY,
  type EvalItem,
  type EvalSet,
  type EvaluationOptions,
  type EvaluationRow,
  evalSetsStorageKey,
  evaluateItem,
  evaluationCannotGoOn,
  failedEvaluationRow,
  readEvalSets,
  removeEvalItem,
} from "@/lib/eval-sets";

/** Every eval set this browser keeps for the person using it, by name. Reading storage does not wait. */
export function useEvalSets(): { sets: EvalSet[] } {
  const query = useQuery({
    queryKey: [...EVAL_SETS_QUERY_KEY, evalSetsStorageKey()],
    queryFn: () => readEvalSets(),
    initialData: readEvalSets,
    // Another tab can change the sets, so a page that is opened reads them again.
    staleTime: 0,
  });
  return { sets: query.data };
}

/** One eval set by name, or null when this browser has none with that name. */
export function useEvalSet(name: string): EvalSet | null {
  const { sets } = useEvalSets();
  return sets.find((set) => set.name === name) ?? null;
}

/** A change to the sets: written to storage, then the list is read again. */
function useEvalSetChange<Input, Output>(change: (input: Input) => Output) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: async (input: Input) => change(input),
    onSettled: () => queryClient.invalidateQueries({ queryKey: EVAL_SETS_QUERY_KEY }),
  });
}

/** Creates a set, empty or with the items of an imported file. */
export function useCreateEvalSet() {
  return useEvalSetChange(
    (input: { name: string; items?: Array<{ question: string; referenceAnswer: string }> }) =>
      createEvalSet(input.name, input.items)
  );
}

export function useDeleteEvalSet() {
  return useEvalSetChange((name: string) => deleteEvalSet(name));
}

export function useAddEvalItem(set: string) {
  return useEvalSetChange((input: { question: string; expectedAnswer: string }) =>
    addEvalItem(set, input.question, input.expectedAnswer)
  );
}

export function useRemoveEvalItem(set: string) {
  return useEvalSetChange((itemId: string) => removeEvalItem(set, itemId));
}

/** How an evaluation ended. */
export type EvaluationEnd = "finished" | "stopped" | "failed";

/**
 * The evaluation of one set against a table. The items are asked one after
 * another, and each row is added as its item finishes. An evaluation that is
 * stopped keeps the rows that finished.
 */
export function useEvaluation(table: string): {
  rows: EvaluationRow[];
  /** How many items the evaluation that is running, or ran last, holds. */
  total: number;
  isRunning: boolean;
  /** True when the last evaluation was stopped before its last item. */
  stopped: boolean;
  /** The failure that ended the last evaluation, until the next one is run. */
  error: unknown;
  run: (items: EvalItem[], options: EvaluationOptions) => Promise<EvaluationEnd>;
  cancel: () => void;
  /** Stops a running evaluation and takes its rows away. */
  clear: () => void;
} {
  const api = useTablesApi();
  const [rows, setRows] = useState<EvaluationRow[]>([]);
  const [total, setTotal] = useState(0);
  const [stopped, setStopped] = useState(false);
  const controller = useRef<AbortController | null>(null);

  const mutation = useMutation({
    mutationFn: async (input: {
      items: EvalItem[];
      options: EvaluationOptions;
    }): Promise<EvaluationEnd> => {
      controller.current?.abort();
      const request = new AbortController();
      controller.current = request;
      setRows([]);
      setTotal(input.items.length);
      setStopped(false);
      try {
        for (const item of input.items) {
          if (request.signal.aborted) break;
          const started = performance.now();
          try {
            const row = await evaluateItem(api, table, item, input.options, request.signal);
            if (request.signal.aborted) break;
            setRows((held) => [...held, row]);
          } catch (cause) {
            if (request.signal.aborted) break;
            // A failure every item would meet ends the evaluation.
            if (evaluationCannotGoOn(cause)) throw cause;
            setRows((held) => [
              ...held,
              failedEvaluationRow(item, cause, performance.now() - started),
            ]);
          }
        }
        if (request.signal.aborted) {
          if (controller.current === request) setStopped(true);
          return "stopped";
        }
        return "finished";
      } finally {
        if (controller.current === request) controller.current = null;
      }
    },
  });
  const { mutateAsync, reset } = mutation;

  const run = useCallback(
    (items: EvalItem[], options: EvaluationOptions) =>
      mutateAsync({ items, options }).catch((): EvaluationEnd => "failed"),
    [mutateAsync]
  );
  const cancel = useCallback(() => controller.current?.abort(), []);
  const clear = useCallback(() => {
    controller.current?.abort();
    controller.current = null;
    setRows([]);
    setTotal(0);
    setStopped(false);
    reset();
  }, [reset]);

  // An evaluation that is still running when the page is left is stopped.
  useEffect(() => () => controller.current?.abort(), []);

  return {
    rows,
    total,
    isRunning: mutation.isPending,
    stopped,
    error: mutation.isError ? mutation.error : null,
    run,
    cancel,
    clear,
  };
}
