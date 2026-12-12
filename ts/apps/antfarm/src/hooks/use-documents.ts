/**
 * Every request the Upload documents and Add document pages make. A refusal
 * is thrown with the HTTP status the page's sentence is chosen by.
 */

import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useCallback, useRef, useState } from "react";
import { useTablesApi } from "@/hooks/use-tables";
import { type Document, insertDocuments, UPLOAD_BATCH_SIZE } from "@/lib/documents";
import { tablesQueryKey } from "@/lib/tables";

/** Documents change a table's count and status, so every query that shows the table is asked for again. */
function useInvalidateTables() {
  const api = useTablesApi();
  const queryClient = useQueryClient();
  return useCallback(
    () => queryClient.invalidateQueries({ queryKey: tablesQueryKey(api.connection.apiUrl) }),
    [api.connection.apiUrl, queryClient]
  );
}

/** Adds one document under its key. */
export function useAddDocument(table: string) {
  const api = useTablesApi();
  const invalidate = useInvalidateTables();
  return useMutation({
    mutationFn: (input: { key: string; document: Document }) =>
      insertDocuments(api, table, [[input.key, input.document]]),
    onSuccess: invalidate,
  });
}

/** Where an upload is. */
export type Upload =
  | { state: "idle" }
  | { state: "running"; total: number; sent: number }
  | { state: "done"; total: number; inserted: number }
  | { state: "failed"; total: number; sent: number; error: unknown };

/**
 * Uploads documents as a run of requests, so a large file shows how far it
 * has come. A failure stops the run: the documents already sent stay in the
 * table.
 */
export function useUploadDocuments(table: string) {
  const api = useTablesApi();
  const invalidate = useInvalidateTables();
  const [upload, setUpload] = useState<Upload>({ state: "idle" });
  const run = useRef(0);

  const start = useCallback(
    async (inserts: Array<[string, Document]>) => {
      const id = ++run.current;
      const total = inserts.length;
      let sent = 0;
      let inserted = 0;
      setUpload({ state: "running", total, sent });
      try {
        while (sent < total) {
          const batch = inserts.slice(sent, sent + UPLOAD_BATCH_SIZE);
          inserted += await insertDocuments(api, table, batch);
          sent += batch.length;
          if (run.current !== id) return;
          setUpload({ state: "running", total, sent });
        }
        setUpload({ state: "done", total, inserted });
      } catch (error) {
        if (run.current === id) setUpload({ state: "failed", total, sent, error });
      } finally {
        if (sent > 0) void invalidate();
      }
    },
    [api, table, invalidate]
  );

  const reset = useCallback(() => {
    run.current += 1;
    setUpload({ state: "idle" });
  }, []);

  return { upload, start, reset };
}
