import { Textarea } from "@antfly/design-system";
import {
  FormField,
  RecordsTable,
  RepeatingGroup,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useMemo } from "react";
import { TextField } from "@/components/fields";
import {
  useToolConnection,
  useToolForm,
  useToolModels,
  useToolRun,
} from "@/hooks/use-model-playground";
import { formatExplorerScore, readView } from "@/lib/explorers";
import {
  formatToolTime,
  startingModel,
  toolErrorMessage,
  toolFailureData,
} from "@/lib/model-playground";
import {
  BUILT_IN_RERANKER,
  defaultRerankForm,
  RERANK_BEFORE,
  RERANK_DESCRIPTION,
  RERANK_EMPTY,
  RERANK_FAILURE,
  RERANK_MOST_DOCUMENTS,
  RERANK_PATH,
  RERANK_SAMPLE,
  RERANK_VIEWS,
  type RerankForm,
  type RerankRow,
  readPartialRerankForm,
  readRerankForm,
  rerankDocument,
  rerankJson,
  rerankParams,
  rerankRequest,
  rerankRows,
  rerankSummary,
  runRerankTool,
} from "@/lib/playground/rerank";
import { RankChange, ScoreCell } from "../explorers/explorer-parts";
import { ConnectionField, ModelField, noModelNotice } from "./playground-parts";

const RUN = "Rerank documents";

/** Rerank: documents a person enters, scored against a query by a reranking model. */
export function RerankPlaygroundPage() {
  const connection = useToolConnection();
  const { models, loading } = useToolModels("reranker", "text");
  const address = useToolForm<RerankForm>({
    tool: "rerank",
    path: RERANK_PATH,
    read: readRerankForm,
    readPartial: readPartialRerankForm,
    write: rerankParams,
    initial: defaultRerankForm,
  });
  const { form, ran, setForm } = address;
  const set = (patch: Partial<RerankForm>) => setForm((held) => ({ ...held, ...patch }));

  // A form that names no model takes the built-in reranker, or the first one listed.
  const offered = startingModel("", models, BUILT_IN_RERANKER);
  useEffect(() => {
    if (!offered) return;
    setForm((held) => (held.model ? held : { ...held, model: offered }));
  }, [offered, setForm]);

  const ranRequest = useMemo(() => (ran ? rerankRequest(ran).request : null), [ran]);
  const run = useToolRun("rerank", ranRequest, address.ranConnection, runRerankTool);
  const current = rerankRequest(form);
  const view = readView(address.params, RERANK_VIEWS);
  const rows = useMemo(() => (run.result ? rerankRows(run.result) : null), [run.result]);
  const failed = run.isError && !run.isFetching;
  const nothing = !failed && rows !== null && rows.length === 0;
  const model = run.result ? run.result.answer.model || run.result.sent.model : "";

  const runRerank = () => {
    if (!current.request) return;
    address.submit(run.refetch);
  };

  return (
    <WorkbenchPage
      title="Rerank"
      description={RERANK_DESCRIPTION}
      samples={[
        {
          name: RERANK_SAMPLE.name,
          description: RERANK_SAMPLE.description,
          onSelect: () =>
            set({
              query: RERANK_SAMPLE.query,
              documents: RERANK_SAMPLE.documents.map((text) => rerankDocument(text)),
            }),
        },
      ]}
      reset={{
        label: "Reset request",
        onSelect: () => {
          run.cancel();
          address.reset();
        },
      }}
      run={{ label: RUN, running: run.isFetching, needs: current.needs }}
      onRun={runRerank}
      onCancel={run.cancel}
      missing={
        !loading && models.length === 0
          ? noModelNotice({ kind: "reranking", type: "reranker" })
          : null
      }
    >
      <WorkbenchRequest>
        <ConnectionField connection={connection} onChoose={run.cancel} />
        <ModelField
          label="Reranking model"
          help="The model reads the query with each document and scores how well it answers it."
          value={form.model}
          models={models}
          loading={loading}
          onChange={(model) => {
            run.cancel();
            set({ model });
          }}
        />
        <TextField label="Query" value={form.query} onChange={(query) => set({ query })} />
        <div className="flex w-full flex-col gap-2">
          <span className="text-sm font-medium">Documents</span>
          <RepeatingGroup
            label="Documents"
            noun="document"
            items={form.documents}
            itemKey={(document) => document.id}
            onAdd={() => set({ documents: [...form.documents, rerankDocument()] })}
            onRemove={(at) => set({ documents: form.documents.filter((_, index) => index !== at) })}
            min={1}
            max={RERANK_MOST_DOCUMENTS}
          >
            {(document, at) => (
              <FormField label={`Document ${at + 1}`} className="w-full">
                {(control) => (
                  <Textarea
                    {...control}
                    className="min-h-16 text-sm"
                    value={document.text}
                    onChange={(event) =>
                      set({
                        documents: form.documents.map((held) =>
                          held.id === document.id ? { ...held, text: event.target.value } : held
                        ),
                      })
                    }
                  />
                )}
              </FormField>
            )}
          </RepeatingGroup>
          <p className="text-xs text-muted-foreground">
            {`At most ${RERANK_MOST_DOCUMENTS} documents. An empty document is left out of the request.`}
          </p>
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Documents"
        before={RERANK_BEFORE}
        summary={rows && !nothing ? rerankSummary(rows, model) : undefined}
        ran={
          run.result && rows
            ? {
                count: { label: "Documents", value: `${rows.length}` },
                model,
                time: formatToolTime(run.result.took),
              }
            : undefined
        }
        empty={nothing ? RERANK_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to rerank these documents",
                message: toolErrorMessage(RERANK_FAILURE, run.error),
                data: toolFailureData(run.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...RERANK_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "table"),
        }}
        raw={{
          request: current.request ? JSON.stringify(current.request, null, 2) : null,
          response: run.result ? JSON.stringify(run.result.answer, null, 2) : null,
        }}
        copy={rows && !nothing ? { label: "Copy documents", value: rerankJson(rows) } : undefined}
      >
        {rows && !nothing ? (
          <RecordsTable<RerankRow>
            label="Documents in the model's order"
            rows={rows}
            rowKey={(row) => `${row.position}`}
            columns={[
              { header: "Rank", cell: (row) => row.rank },
              { header: "Original position", cell: (row) => row.position },
              { header: "Change", cell: (row) => <RankChange moved={row.moved} /> },
              {
                header: "Score",
                align: "end",
                cell: (row) => (
                  <ScoreCell
                    score={formatExplorerScore(row.score)}
                    share={row.share}
                    label="Score"
                  />
                ),
              },
              {
                header: "Document",
                cell: (row) => (
                  <span className="line-clamp-3 max-w-xl min-w-56 whitespace-normal text-sm">
                    {row.text}
                  </span>
                ),
              },
            ]}
          />
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}
