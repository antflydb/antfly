/**
 * The statements the SQL page runs, and the session they share. A statement
 * is sent once. A failure is read into what the page shows of it.
 */

import { useMutation } from "@tanstack/react-query";
import { useCallback, useEffect, useRef, useState } from "react";
import { useTablesApi } from "@/hooks/use-tables";
import {
  runStatement,
  type SqlFailure,
  type SqlResult,
  type SqlStatement,
  sqlFailure,
} from "@/lib/sql";

export function useSql(): {
  /** The result of the last statement, until the next one is run. */
  result: SqlResult | undefined;
  /** How long the last statement took to answer, in milliseconds. */
  took: number | undefined;
  /** How the last statement failed, until the next one is run. */
  failure: SqlFailure | null;
  /** The open session, while a transaction is open. */
  session: string | undefined;
  /** True while it is not known whether the last statement was applied. No statement is sent. */
  held: boolean;
  isRunning: boolean;
  /** Runs one statement in the open session, if there is one. */
  run: (statement: Omit<SqlStatement, "session">) => void;
  /** Stops waiting for the answer. The statement may still have been applied. */
  cancel: () => void;
  /** The person has checked the outcome of the last statement: statements can run again. */
  release: () => void;
} {
  const api = useTablesApi();
  const [result, setResult] = useState<SqlResult>();
  const [took, setTook] = useState<number>();
  const [failure, setFailure] = useState<SqlFailure | null>(null);
  const [session, setSession] = useState<string>();
  const [held, setHeld] = useState(false);
  const controller = useRef<AbortController | null>(null);
  const sessionRef = useRef<string | undefined>(undefined);
  sessionRef.current = session;
  const heldRef = useRef(false);
  heldRef.current = held;

  const mutation = useMutation({
    mutationFn: async (statement: Omit<SqlStatement, "session">) => {
      const request = new AbortController();
      controller.current = request;
      setResult(undefined);
      setFailure(null);
      const started = performance.now();
      try {
        const answer = await runStatement(
          api,
          { ...statement, session: sessionRef.current },
          request.signal
        );
        if (controller.current !== request) return;
        setTook(performance.now() - started);
        setResult(answer);
        setSession(answer.session_id);
      } catch (cause) {
        if (controller.current !== request) return;
        const read = sqlFailure(cause);
        if (read.sessionEnded) setSession(undefined);
        setHeld(read.unknownOutcome);
        setFailure(read);
      } finally {
        if (controller.current === request) controller.current = null;
      }
    },
  });
  const { mutate, reset } = mutation;

  // A session belongs to the server and the person it was opened for. Another
  // connection starts with none, and what the last one showed is taken away.
  // biome-ignore lint/correctness/useExhaustiveDependencies: the connection is the only thing that resets the page
  useEffect(() => {
    return () => {
      controller.current?.abort();
      controller.current = null;
      setResult(undefined);
      setFailure(null);
      setSession(undefined);
      setHeld(false);
      reset();
    };
  }, [api]);

  const run = useCallback(
    (statement: Omit<SqlStatement, "session">) => {
      if (controller.current || heldRef.current) return;
      mutate(statement);
    },
    [mutate]
  );
  const cancel = useCallback(() => controller.current?.abort(), []);
  const release = useCallback(() => setHeld(false), []);

  return {
    result,
    took,
    failure,
    session,
    held,
    isRunning: mutation.isPending,
    run,
    cancel,
    release,
  };
}
