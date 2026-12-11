/**
 * The request the Ask and Answer pipeline pages make: one question, streamed.
 * A refusal is thrown with the HTTP status the page's sentence is chosen by.
 */

import type { GeneratorConfig } from "@antfly/sdk";
import { useMutation } from "@tanstack/react-query";
import { useCallback, useEffect, useRef, useState } from "react";
import { useTablesApi } from "@/hooks/use-tables";
import {
  type AskEvent,
  type AskOptions,
  type AskTurn,
  applyAskEvent,
  askRequest,
  newAskTurn,
  streamAnswer,
} from "@/lib/ask";

export interface AskInput {
  question: string;
  options: AskOptions;
  /** The generator the request is sent with. */
  generator: GeneratorConfig;
}

/** How a question ended. */
export type AskOutcome = "answered" | "stopped" | "failed";

/**
 * The turns of a table's questions, and the question that is running. With
 * `exchange`, each question is added to the turns before it and reads them as
 * its history. Without it, a question replaces the one before.
 *
 * A turn that was stopped keeps what arrived. In an exchange, a turn that
 * ended with no words of an answer is left out, so the failure or the
 * question in the form stands for it.
 */
export function useAsk(
  table: string,
  { exchange }: { exchange: boolean }
): {
  turns: AskTurn[];
  isRunning: boolean;
  /** The failure of the last question, until the next one is asked. */
  error: unknown;
  ask: (input: AskInput) => Promise<AskOutcome>;
  cancel: () => void;
  /** Stops a running question and empties the turns. */
  clear: () => void;
} {
  const api = useTablesApi();
  const [turns, setTurns] = useState<AskTurn[]>([]);
  const held = useRef<AskTurn[]>([]);
  held.current = turns;
  const controller = useRef<AbortController | null>(null);
  const count = useRef(0);

  const update = useCallback((id: string, event: AskEvent) => {
    setTurns((current) =>
      current.map((turn) => (turn.id === id ? applyAskEvent(turn, event, Date.now()) : turn))
    );
  }, []);

  /** Ends a turn that did not finish. One with nothing to show is left out of an exchange. */
  const end = useCallback(
    (id: string, event: AskEvent) => {
      setTurns((current) =>
        current.flatMap((turn) => {
          if (turn.id !== id) return [turn];
          if (exchange && !turn.answer.trim()) return [];
          return [applyAskEvent(turn, event, Date.now())];
        })
      );
    },
    [exchange]
  );

  const mutation = useMutation({
    mutationFn: async ({ question, options, generator }: AskInput): Promise<AskOutcome> => {
      controller.current?.abort();
      const request = new AbortController();
      controller.current = request;
      const history = exchange ? held.current : [];
      count.current += 1;
      const sent = askRequest(table, question, options, generator, history);
      const turn = newAskTurn(
        `turn-${count.current}`,
        question,
        options,
        generator,
        Date.now(),
        sent
      );
      setTurns([...history, turn]);
      try {
        await streamAnswer(api, sent, (event) => update(turn.id, event), request.signal);
        return "answered";
      } catch (cause) {
        if (request.signal.aborted) {
          end(turn.id, { type: "stopped" });
          return "stopped";
        }
        end(turn.id, { type: "failed" });
        throw cause;
      } finally {
        if (controller.current === request) controller.current = null;
      }
    },
  });
  const { mutateAsync, reset } = mutation;

  const ask = useCallback(
    (input: AskInput) => mutateAsync(input).catch((): AskOutcome => "failed"),
    [mutateAsync]
  );
  const cancel = useCallback(() => controller.current?.abort(), []);
  const clear = useCallback(() => {
    controller.current?.abort();
    setTurns([]);
    reset();
  }, [reset]);

  // A question that is still running when the page is left is stopped.
  useEffect(() => () => controller.current?.abort(), []);

  return {
    turns,
    isRunning: mutation.isPending,
    error: mutation.isError ? mutation.error : null,
    ask,
    cancel,
    clear,
  };
}
