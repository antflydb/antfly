import { CodeBlock, CodeBlockContent, Label, Switch } from "@antfly/design-system";
import {
  RecordsTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useId, useMemo, useState } from "react";
import { TextField } from "@/components/fields";
import { useAddressForm } from "@/hooks/use-address-form";
import { useSearch } from "@/hooks/use-search";
import {
  defaultEmbeddingForm,
  EMBEDDING_BEFORE,
  EMBEDDING_DESCRIPTION,
  EMBEDDING_EMPTY,
  EMBEDDING_LIMITS,
  EMBEDDING_VIEWS,
  type EmbeddingForm,
  type EmbeddingRow,
  type ExplorerIndex,
  embeddingExplorerPath,
  embeddingJson,
  embeddingParams,
  embeddingRequest,
  embeddingRows,
  embeddingSummary,
  explorerErrorMessage,
  explorerFailureData,
  formatExplorerScore,
  NO_VECTOR_INDEX,
  readEmbeddingForm,
  readView,
} from "@/lib/explorers";
import { createIndexPath } from "@/lib/indexes";
import { formatSearchTime, searchHits } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { DocumentCell, ExplorerPage, IndexField, ScoreCell } from "./explorer-parts";

const RUN = "Run search";

function EmbeddingExplorer({ table, indexes }: { table: string; indexes: ExplorerIndex[] }) {
  const first = indexes[0]?.name ?? "";
  const address = useAddressForm<EmbeddingForm>({
    path: embeddingExplorerPath(table),
    read: readEmbeddingForm,
    write: embeddingParams,
    initial: () => defaultEmbeddingForm(first),
  });
  const { form, ran } = address;
  const ranRequest = useMemo(() => (ran ? embeddingRequest(ran).request : null), [ran]);
  const query = useSearch(table, ranRequest);
  const current = embeddingRequest(form);
  const view = readView(address.params, EMBEDDING_VIEWS);
  const [showScores, setShowScores] = useState(false);
  const scoresId = useId();

  const set = (patch: Partial<EmbeddingForm>) => address.setForm((held) => ({ ...held, ...patch }));
  const rows = useMemo(
    () => (query.result ? embeddingRows(searchHits(query.result)) : null),
    [query.result]
  );
  const failed = query.isError && !query.isFetching;
  const nothing = !failed && rows !== null && rows.length === 0;
  const ranIndex = indexes.find((index) => index.name === ran?.index);
  const took = query.result?.took;

  return (
    <WorkbenchPage
      title="Embedding explorer"
      description={EMBEDDING_DESCRIPTION}
      parents={[tableCrumb(table)]}
      reset={{
        label: "Reset request",
        onSelect: () => {
          query.cancel();
          address.reset();
        },
      }}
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
          help="The query is embedded with this index's model and compared with its vectors."
          onChange={(index) => set({ index })}
        />
        <TextField
          label="Query"
          help="Words or a sentence. Documents are ranked by how near their meaning is."
          value={form.query}
          onChange={(text) => set({ query: text })}
        />
        <div className="w-40">
          <TextField
            label="Limit"
            help={`From ${EMBEDDING_LIMITS.min} to ${EMBEDDING_LIMITS.max} documents.`}
            numeric
            value={form.limit}
            onChange={(limit) => set({ limit })}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Documents"
        before={EMBEDDING_BEFORE}
        summary={rows && ran ? embeddingSummary(rows, ran.index, took ?? undefined) : undefined}
        ran={
          rows && ran
            ? {
                count: { label: "Documents", value: `${rows.length}` },
                ...(ranIndex?.model ? { model: ranIndex.model } : {}),
                ...(typeof took === "number" ? { time: formatSearchTime(took) } : {}),
                more: [{ label: "Index", value: ran.index }],
              }
            : undefined
        }
        empty={nothing ? EMBEDDING_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to run this search",
                message: explorerErrorMessage("search", query.error),
                data: explorerFailureData(query.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...EMBEDDING_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "table"),
        }}
        raw={{
          request: current.request ? JSON.stringify(current.request, null, 2) : null,
          response: query.result ? JSON.stringify(query.result, null, 2) : null,
        }}
        refine={
          <div className="flex items-center gap-2">
            <Switch id={scoresId} checked={showScores} onCheckedChange={setShowScores} />
            <Label htmlFor={scoresId}>Show raw scores</Label>
          </div>
        }
        copy={
          rows && !nothing ? { label: "Copy documents", value: embeddingJson(rows) } : undefined
        }
      >
        {rows && !nothing ? (
          <div className="flex flex-col gap-2">
            <RecordsTable<EmbeddingRow>
              label="Documents nearest the query"
              rows={rows}
              rowKey={(row) => row.key}
              columns={[
                { header: "Rank", cell: (row) => row.rank },
                {
                  header: "Document",
                  cell: (row) => (
                    <DocumentCell documentKey={row.key} preview={row.preview}>
                      {showScores ? (
                        <CodeBlock className="mt-1.5 max-w-md">
                          <CodeBlockContent
                            role="group"
                            aria-label={`Raw scores of ${row.key}`}
                            wrap
                            className="px-2 py-1 text-xs break-all"
                          >
                            {JSON.stringify(row.rawScores)}
                          </CodeBlockContent>
                        </CodeBlock>
                      ) : null}
                    </DocumentCell>
                  ),
                },
                {
                  header: "Score",
                  align: "end",
                  cell: (row) => (
                    <ScoreCell score={formatExplorerScore(row.score)} share={row.share} />
                  ),
                },
              ]}
            />
            <p className="text-xs text-muted-foreground">
              A score is the similarity of the document's vector to the query's. The bar shows it as
              a share of the highest score.
            </p>
          </div>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Embedding explorer: the documents of one table nearest a query, in one vector index. */
export function EmbeddingExplorerPage() {
  return (
    <ExplorerPage
      title="Embedding explorer"
      description={EMBEDDING_DESCRIPTION}
      run={RUN}
      missing={(table, indexes) =>
        indexes.length === 0
          ? {
              sentence: NO_VECTOR_INDEX,
              action: { label: "Create index", href: createIndexPath(table.name) },
            }
          : null
      }
    >
      {(table, indexes) => <EmbeddingExplorer table={table.name} indexes={indexes} />}
    </ExplorerPage>
  );
}
