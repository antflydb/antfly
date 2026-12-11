import {
  RecordsTable,
  StatusLabel,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useMemo } from "react";
import { ChoiceField, TextField } from "@/components/fields";
import { useAddressForm } from "@/hooks/use-address-form";
import { useSelectedInferenceModelNames } from "@/hooks/use-connections";
import { useRerank } from "@/hooks/use-explorers";
import { useSearch } from "@/hooks/use-search";
import {
  defaultRerankingForm,
  type ExplorerIndex,
  explorerErrorMessage,
  explorerFailureData,
  FULL_TEXT,
  FULL_TEXT_LABEL,
  formatExplorerScore,
  movedStatus,
  NO_RERANKING_MODEL,
  RERANKING_BEFORE,
  RERANKING_DESCRIPTION,
  RERANKING_EMPTY,
  RERANKING_LIMITS,
  RERANKING_VIEWS,
  type RerankingForm,
  type RerankingRow,
  readRerankingForm,
  readView,
  rerankedIn,
  rerankingExplorerPath,
  rerankingJson,
  rerankingParams,
  rerankingRows,
  rerankingSearch,
  rerankingStep,
  rerankingSummary,
  type SearchOrderRow,
  searchOrderRows,
  TEXT_FIELDS,
} from "@/lib/explorers";
import { formatSearchTime, searchHits } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { DocumentCell, ExplorerPage, IndexField, ScoreCell } from "./explorer-parts";

const RUN = "Search documents";
const RERANK = "Rerank results";
/** The reranking model a server runs by itself, chosen first when it is listed. */
const BUILT_IN = "antfly-builtin-reranker";

const sameRequest = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

/** One order of the documents, a row each: the place, the document, the score. */
function OrderList({
  title,
  rows,
  scoreLabel,
}: {
  title: string;
  rows: Array<SearchOrderRow | RerankingRow>;
  scoreLabel: string;
}) {
  return (
    <section aria-label={title} className="flex min-w-0 flex-col gap-1">
      <h3 className="text-sm font-medium">{title}</h3>
      <ol className="flex flex-col divide-y divide-border border-y border-border">
        {rows.map((row) => (
          <li key={row.key} className="flex items-start gap-3 py-2">
            <span className="w-6 shrink-0 text-right font-mono text-sm tabular-nums text-muted-foreground">
              {row.position}
            </span>
            <div className="flex min-w-0 flex-1 flex-col gap-1.5">
              <DocumentCell documentKey={row.key} preview={row.preview} />
              <div className="flex flex-wrap items-center gap-x-4 gap-y-1">
                <ScoreCell
                  score={formatExplorerScore(row.score)}
                  share={row.share}
                  label={scoreLabel}
                />
                {"moved" in row ? <StatusLabel {...movedStatus(row.moved)} /> : null}
              </div>
            </div>
          </li>
        ))}
      </ol>
    </section>
  );
}

function RerankingExplorer({ table, indexes }: { table: string; indexes: ExplorerIndex[] }) {
  const { models, loading } = useSelectedInferenceModelNames("reranker");
  const address = useAddressForm<RerankingForm>({
    path: rerankingExplorerPath(table),
    read: readRerankingForm,
    write: (form) => rerankingParams(form),
    initial: () => defaultRerankingForm(indexes[0]?.name ?? FULL_TEXT, ""),
  });
  const { form, ran, setForm } = address;
  // A form that names no model takes the first one the connection lists.
  const offered = models.includes(BUILT_IN) ? BUILT_IN : (models[0] ?? "");
  useEffect(() => {
    if (!offered) return;
    setForm((held) => (held.model ? held : { ...held, model: offered }));
  }, [offered, setForm]);

  const reranked = rerankedIn(address.params);
  const ranSearch = useMemo(() => (ran ? rerankingSearch(ran).request : null), [ran]);
  const ranStep = useMemo(
    () => (ran && reranked ? rerankingStep(ran).request : null),
    [ran, reranked]
  );
  const search = useSearch(table, ranSearch);
  const hits = useMemo(() => (search.result ? searchHits(search.result) : null), [search.result]);
  const rerank = useRerank(table, search.isFetching ? null : hits, ranStep);

  const currentSearch = rerankingSearch(form);
  const currentStep = rerankingStep(form);
  const searchChanged = ran !== null && !sameRequest(currentSearch.request, ranSearch);
  const view = readView(address.params, RERANKING_VIEWS);
  const set = (patch: Partial<RerankingForm>) => setForm((held) => ({ ...held, ...patch }));

  const searchRows = useMemo(() => (hits ? searchOrderRows(hits) : null), [hits]);
  const answer = ranStep ? rerank.result : undefined;
  const rows = useMemo(
    () => (hits && answer ? rerankingRows(hits, answer.scores) : null),
    [hits, answer]
  );
  const searchFailed = search.isError && !search.isFetching;
  const rerankFailed = !searchFailed && ranStep !== null && rerank.isError && !rerank.isFetching;
  const nothing = !searchFailed && searchRows !== null && searchRows.length === 0;
  const shown = !searchFailed && !nothing && searchRows !== null;
  const took = search.result?.took;
  const indexLabel = ran
    ? ran.index === FULL_TEXT
      ? FULL_TEXT_LABEL
      : (indexes.find((index) => index.name === ran.index)?.label ?? ran.index)
    : "";

  const cancel = () => {
    search.cancel();
    rerank.cancel();
  };
  const runSearch = () => {
    if (!currentSearch.request) return;
    // The search is asked again even when the address only lets go of the reranking.
    const moved = address.submit(search.refetch, rerankingParams(form));
    if (moved && !searchChanged) search.refetch();
  };
  const runRerank = () => {
    if (!currentStep.request) return;
    const moved = address.submit(rerank.refetch, rerankingParams(form, true));
    if (moved && ranStep && sameRequest(currentStep.request, ranStep)) rerank.refetch();
  };

  const modelOptions = [
    ...models.map((model) => ({ value: model, label: model })),
    ...(form.model && !models.includes(form.model)
      ? [{ value: form.model, label: form.model }]
      : []),
  ];

  return (
    <WorkbenchPage
      title="Reranking explorer"
      description={RERANKING_DESCRIPTION}
      parents={[tableCrumb(table)]}
      reset={{
        label: "Reset request",
        onSelect: () => {
          cancel();
          address.reset();
        },
      }}
      run={{
        label: RUN,
        running: search.isFetching,
        needs: currentSearch.needs,
        next: {
          label: RERANK,
          onRun: runRerank,
          running: rerank.isFetching,
          needs: searchChanged
            ? "Search the documents again: the search fields changed."
            : nothing
              ? RERANKING_EMPTY
              : currentStep.needs,
        },
      }}
      onRun={runSearch}
      onCancel={cancel}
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
        <div className="w-40">
          <TextField
            label="Limit"
            help={`From ${RERANKING_LIMITS.min} to ${RERANKING_LIMITS.max} documents.`}
            numeric
            value={form.limit}
            onChange={(limit) => set({ limit })}
          />
        </div>
        {loading || models.length > 0 ? (
          <ChoiceField
            label="Reranking model"
            help="The model scores each document the search found against the query."
            value={form.model}
            options={modelOptions}
            onChange={(model) => set({ model })}
          />
        ) : (
          <TextField
            label="Reranking model"
            help={NO_RERANKING_MODEL}
            value={form.model}
            onChange={(model) => set({ model })}
          />
        )}
        <TextField
          label="Field to rerank on"
          help={`The field whose text the model reads. Left empty, it reads the text fields a document holds: ${TEXT_FIELDS.join(", ")}.`}
          value={form.field}
          onChange={(field) => set({ field })}
        />
      </WorkbenchRequest>
      <WorkbenchResult
        title="Documents"
        before={RERANKING_BEFORE}
        summary={
          shown && searchRows
            ? rerankingSummary(searchRows.length, answer?.model ?? null)
            : undefined
        }
        ran={
          shown && searchRows
            ? {
                count: { label: "Documents", value: `${searchRows.length}` },
                ...(answer ? { model: answer.model, time: formatSearchTime(answer.took) } : {}),
                ...(!answer && typeof took === "number" ? { time: formatSearchTime(took) } : {}),
                more: [
                  ...(answer && typeof took === "number"
                    ? [{ label: "Search time", value: formatSearchTime(took) }]
                    : []),
                  { label: "Index", value: indexLabel },
                ],
              }
            : undefined
        }
        empty={nothing ? RERANKING_EMPTY : null}
        // When the reranking fails, the search order on the page is this run's first step.
        partial={rerankFailed}
        error={
          searchFailed
            ? {
                title: "Unable to search the documents",
                message: explorerErrorMessage("search", search.error),
                data: explorerFailureData(search.error) ?? undefined,
              }
            : rerankFailed
              ? {
                  title: "Unable to rerank these results",
                  message: explorerErrorMessage("rerank", rerank.error),
                  data: explorerFailureData(rerank.error) ?? undefined,
                  onRetry: rerank.refetch,
                }
              : null
        }
        views={{
          value: view,
          options: [...RERANKING_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "orders"),
        }}
        raw={{
          request: currentSearch.request
            ? JSON.stringify(
                {
                  search: currentSearch.request,
                  rerank: answer?.sent ?? currentStep.request,
                },
                null,
                2
              )
            : null,
          response: search.result
            ? JSON.stringify({ search: search.result, rerank: answer?.answer ?? null }, null, 2)
            : null,
        }}
        copy={
          shown && searchRows
            ? { label: "Copy documents", value: rerankingJson(rows ?? searchRows) }
            : undefined
        }
      >
        {shown && searchRows ? (
          view === "table" ? (
            rows ? (
              <RecordsTable<RerankingRow>
                label="Reranked documents"
                rows={rows}
                rowKey={(row) => row.key}
                columns={[
                  { header: "Reranked position", cell: (row) => row.position },
                  { header: "Search position", cell: (row) => row.searchPosition },
                  { header: "Change", cell: (row) => <StatusLabel {...movedStatus(row.moved)} /> },
                  {
                    header: "Rerank score",
                    align: "end",
                    cell: (row) => (
                      <ScoreCell
                        score={formatExplorerScore(row.score)}
                        share={row.share}
                        label="Rerank score"
                      />
                    ),
                  },
                  {
                    header: "Search score",
                    align: "end",
                    cell: (row) => (
                      <ScoreCell
                        score={formatExplorerScore(row.searchScore)}
                        share={row.searchShare}
                        label="Search score"
                      />
                    ),
                  },
                  {
                    header: "Document",
                    cell: (row) => <DocumentCell documentKey={row.key} preview={row.preview} />,
                  },
                ]}
              />
            ) : (
              <RecordsTable<SearchOrderRow>
                label="Documents the search found"
                rows={searchRows}
                rowKey={(row) => row.key}
                columns={[
                  { header: "Search position", cell: (row) => row.position },
                  {
                    header: "Search score",
                    align: "end",
                    cell: (row) => (
                      <ScoreCell
                        score={formatExplorerScore(row.score)}
                        share={row.share}
                        label="Search score"
                      />
                    ),
                  },
                  {
                    header: "Document",
                    cell: (row) => <DocumentCell documentKey={row.key} preview={row.preview} />,
                  },
                ]}
              />
            )
          ) : (
            <div className="grid gap-6 @min-[36rem]:grid-cols-2">
              <OrderList title="Search order" rows={searchRows} scoreLabel="Search score" />
              {rows ? (
                <OrderList title="Reranked order" rows={rows} scoreLabel="Rerank score" />
              ) : null}
            </div>
          )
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
