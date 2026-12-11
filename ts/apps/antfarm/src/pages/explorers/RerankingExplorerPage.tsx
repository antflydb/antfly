import {
  RecordsTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useMemo } from "react";
import { TextField } from "@/components/fields";
import { useAddressForm } from "@/hooks/use-address-form";
import { useSelectedInferenceModelNames } from "@/hooks/use-connections";
import { useReranking } from "@/hooks/use-explorers";
import {
  defaultRerankingForm,
  explorerErrorMessage,
  FULL_TEXT,
  formatExplorerScore,
  movedLabel,
  NO_RERANKING_MODEL,
  RERANKING_BEFORE,
  RERANKING_DESCRIPTION,
  RERANKING_EMPTY,
  RERANKING_LIMITS,
  type RerankingForm,
  type RerankingRow,
  readRerankingForm,
  rerankingExplorerPath,
  rerankingParams,
  rerankingRequest,
  rerankingSummary,
  TEXT_FIELDS,
} from "@/lib/explorers";
import type { SearchIndex } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { DocumentCell, ExplorerPage, IndexField, ScoreCell } from "./explorer-parts";

const RUN = "Rerank results";
/** The reranking model a server runs by itself, chosen first when it is listed. */
const BUILT_IN = "antfly-builtin-reranker";

function RerankingExplorer({ table, indexes }: { table: string; indexes: SearchIndex[] }) {
  const { models, loading } = useSelectedInferenceModelNames("reranker");
  const address = useAddressForm<RerankingForm>({
    path: rerankingExplorerPath(table),
    read: readRerankingForm,
    write: rerankingParams,
    initial: () => defaultRerankingForm(indexes[0]?.name ?? FULL_TEXT, ""),
  });
  const { form, ran, setForm } = address;
  // A form that names no model takes the first one the connection lists.
  const offered = models.includes(BUILT_IN) ? BUILT_IN : (models[0] ?? "");
  useEffect(() => {
    if (!offered) return;
    setForm((held) => (held.model ? held : { ...held, model: offered }));
  }, [offered, setForm]);

  const ranRequest = useMemo(() => (ran ? rerankingRequest(ran).request : null), [ran]);
  const query = useReranking(table, ranRequest);
  const current = rerankingRequest(form);
  const set = (patch: Partial<RerankingForm>) => setForm((held) => ({ ...held, ...patch }));
  const result = query.result;
  const failed = query.isError && !query.isFetching;
  const nothing = !failed && result !== undefined && result.rows.length === 0;

  return (
    <WorkbenchPage
      title="Reranking explorer"
      description={RERANKING_DESCRIPTION}
      parents={[tableCrumb(table)]}
      actions={[
        {
          label: "Reset request",
          onSelect: () => {
            query.cancel();
            address.reset();
          },
        },
      ]}
      run={{ label: RUN, running: query.isFetching, needs: current.needs }}
      onRun={() => {
        if (current.request) address.submit(query.refetch);
      }}
      onCancel={query.cancel}
    >
      <WorkbenchRequest>
        <IndexField
          value={form.index}
          indexes={indexes}
          fullText
          help={
            indexes.length > 0
              ? "With a vector index the search is by meaning. A full-text search matches words."
              : "This table has no vector index, so the search is a full-text search."
          }
          onChange={(index) => set({ index })}
        />
        <TextField label="Query" value={form.query} onChange={(text) => set({ query: text })} />
        <TextField
          label="Reranking model"
          help={
            loading || models.length > 0
              ? "The model scores each document the search found against the query."
              : NO_RERANKING_MODEL
          }
          suggestions={models}
          value={form.model}
          onChange={(model) => set({ model })}
        />
        <TextField
          label="Field to rerank on"
          help={`The field whose text the model reads. Left empty, it reads the text fields a document holds: ${TEXT_FIELDS.join(", ")}.`}
          value={form.field}
          onChange={(field) => set({ field })}
        />
        <div className="w-40">
          <TextField
            label="Limit"
            help={`From ${RERANKING_LIMITS.min} to ${RERANKING_LIMITS.max} documents.`}
            numeric
            value={form.limit}
            onChange={(limit) => set({ limit })}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Documents"
        before={RERANKING_BEFORE}
        summary={result ? rerankingSummary(result) : undefined}
        empty={nothing ? RERANKING_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to rerank these results",
                message: explorerErrorMessage("rerank", query.error),
              }
            : null
        }
      >
        {result && !nothing ? (
          <div className="flex flex-col gap-2">
            <RecordsTable<RerankingRow>
              label="Reranked documents"
              rows={result.rows}
              rowKey={(row) => row.key}
              columns={[
                { header: "Reranked position", cell: (row) => row.position },
                { header: "Search position", cell: (row) => row.searchPosition },
                { header: "Change", cell: (row) => movedLabel(row.moved) },
                {
                  header: "Rerank score",
                  align: "end",
                  cell: (row) => (
                    <ScoreCell score={formatExplorerScore(row.score)} share={row.share} />
                  ),
                },
                {
                  header: "Search score",
                  align: "end",
                  cell: (row) => (
                    <span className="font-mono text-xs tabular-nums">
                      {formatExplorerScore(row.searchScore)}
                    </span>
                  ),
                },
                {
                  header: "Document",
                  cell: (row) => <DocumentCell documentKey={row.key} preview={row.preview} />,
                },
              ]}
            />
            <p className="text-xs text-muted-foreground">
              The search finds candidates quickly. The reranking model then reads each one with the
              query and scores it. A document that moved far was scored differently by the two.
            </p>
          </div>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Reranking explorer: a search of one table, put in another order by a reranking model. */
export function RerankingExplorerPage() {
  return (
    <ExplorerPage title="Reranking explorer" description={RERANKING_DESCRIPTION} run={RUN}>
      {(table, indexes) => <RerankingExplorer table={table.name} indexes={indexes} />}
    </ExplorerPage>
  );
}
