import {
  CodeValue,
  RecordsTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useId, useMemo } from "react";
import { ChoiceField, TextField } from "@/components/fields";
import { useAddressForm } from "@/hooks/use-address-form";
import { useSelectedInferenceModelNames } from "@/hooks/use-connections";
import { useChunking } from "@/hooks/use-explorers";
import {
  CHUNKING_BEFORE,
  CHUNKING_DESCRIPTION,
  CHUNKING_EMPTY,
  CHUNKING_LIMITS,
  CHUNKING_VIEWS,
  type Chunk,
  type ChunkedDocument,
  type ChunkingForm,
  chunkerConfigurationJson,
  chunkingExplorerPath,
  chunkingParams,
  chunkingRequest,
  chunkingSummary,
  chunkSpans,
  defaultChunkingForm,
  explorerErrorMessage,
  FIXED_CHUNKER,
  FIXED_CHUNKER_LABEL,
  readChunkingForm,
  readView,
  SEPARATORS,
} from "@/lib/explorers";
import type { SearchIndex } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { ExplorerPage, IndexField } from "./explorer-parts";

const RUN = "Chunk documents";

/** The surfaces that tell one chunk from the next in the Text view. */
const CHUNK_SURFACES = [
  "af-chart-surface af-chart-surface-1",
  "af-chart-surface af-chart-surface-2",
  "af-chart-surface af-chart-surface-3",
  "af-chart-surface af-chart-surface-4",
  "af-chart-surface af-chart-surface-5",
  "af-chart-surface af-chart-surface-6",
];

function DocumentSection({
  document,
  children,
}: {
  document: ChunkedDocument;
  children: React.ReactNode;
}) {
  const titleId = useId();
  return (
    <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
      <h3 id={titleId} className="break-all font-mono text-sm font-medium text-foreground">
        {document.key}
      </h3>
      <p className="text-xs text-muted-foreground">
        {document.chunks.length} {document.chunks.length === 1 ? "chunk" : "chunks"} of{" "}
        {document.text.length.toLocaleString("en-US")} characters.
      </p>
      {children}
    </section>
  );
}

function ChunkTable({ document }: { document: ChunkedDocument }) {
  return (
    <RecordsTable<Chunk & { at: number }>
      label={`Chunks of ${document.key}`}
      rows={document.chunks.map((chunk, at) => ({ ...chunk, at }))}
      rowKey={(chunk) => `${chunk.at}`}
      columns={[
        { header: "Chunk", cell: (chunk) => chunk.at + 1 },
        { header: "Tokens", align: "end", cell: (chunk) => `About ${chunk.tokens}` },
        {
          header: "Characters",
          cell: (chunk) => (
            <span className="font-mono text-xs tabular-nums">
              {chunk.start} to {chunk.end}
            </span>
          ),
        },
        {
          header: "Text",
          cell: (chunk) => (
            <span className="line-clamp-3 max-w-xl min-w-64 whitespace-normal text-xs">
              {chunk.text}
            </span>
          ),
        },
      ]}
    />
  );
}

/** A document's text with each chunk on its own surface, numbered where it starts. */
function ChunkText({ document }: { document: ChunkedDocument }) {
  return (
    <div className="max-h-96 overflow-y-auto rounded-md border border-border p-3">
      <p className="whitespace-pre-wrap break-words text-sm leading-6">
        {chunkSpans(document).map((span, at) =>
          span.chunk === null ? (
            // biome-ignore lint/suspicious/noArrayIndexKey: the spans of one text never change order
            <span key={at}>{span.text}</span>
          ) : (
            <mark
              // biome-ignore lint/suspicious/noArrayIndexKey: the spans of one text never change order
              key={at}
              className={`rounded-sm px-0.5 text-foreground ${CHUNK_SURFACES[span.chunk % CHUNK_SURFACES.length]}`}
            >
              <sup className="mr-0.5 font-mono text-[10px]">{span.chunk + 1}</sup>
              {span.text}
            </mark>
          )
        )}
      </p>
    </div>
  );
}

function ChunkingExplorer({ table, indexes }: { table: string; indexes: SearchIndex[] }) {
  const { models } = useSelectedInferenceModelNames("chunker");
  const address = useAddressForm<ChunkingForm>({
    path: chunkingExplorerPath(table),
    read: readChunkingForm,
    write: chunkingParams,
    initial: defaultChunkingForm,
  });
  const { form, ran, setForm } = address;
  const ranRequest = useMemo(() => (ran ? chunkingRequest(ran).request : null), [ran]);
  const query = useChunking(table, ranRequest);
  const current = chunkingRequest(form);
  const view = readView(address.params, CHUNKING_VIEWS);
  const set = (patch: Partial<ChunkingForm>) => setForm((held) => ({ ...held, ...patch }));
  const fixed = form.model === FIXED_CHUNKER;
  const modelOptions = useMemo(
    () =>
      [...new Set([FIXED_CHUNKER, ...models, form.model].filter(Boolean))].map((model) => ({
        value: model,
        label: model === FIXED_CHUNKER ? FIXED_CHUNKER_LABEL : model,
      })),
    [models, form.model]
  );
  const result = query.result;
  const failed = query.isError && !query.isFetching;
  const nothing = !failed && result !== undefined && result.documents.length === 0;

  return (
    <WorkbenchPage
      title="Chunking explorer"
      description={CHUNKING_DESCRIPTION}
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
      <WorkbenchRequest
        options={
          <>
            <IndexField
              value={form.index}
              indexes={indexes}
              fullText
              help="How the query finds its documents: by meaning in a vector index, or by words."
              onChange={(index) => set({ index })}
            />
            <div className="w-40">
              <TextField
                label="Documents"
                help={`From ${CHUNKING_LIMITS.documents.min} to ${CHUNKING_LIMITS.documents.max}. The first documents the query finds are chunked.`}
                numeric
                value={form.documents}
                onChange={(documents) => set({ documents })}
              />
            </div>
            <TextField
              label="Document key"
              help="Chunks this one document in place of the documents the query finds."
              value={form.key}
              onChange={(key) => set({ key })}
            />
            {fixed ? (
              <ChoiceField
                label="Separator"
                help="Where the fixed token size chunker prefers to cut."
                value={form.separator}
                options={SEPARATORS}
                onChange={(separator) => set({ separator })}
              />
            ) : (
              <div className="w-40">
                <TextField
                  label="Threshold"
                  help="From 0 to 1. How sure the model must be to cut."
                  value={form.threshold}
                  onChange={(threshold) => set({ threshold })}
                />
              </div>
            )}
            <div className="w-40">
              <TextField
                label="Most chunks"
                help={`From ${CHUNKING_LIMITS.maxChunks.min} to ${CHUNKING_LIMITS.maxChunks.max} for each document.`}
                numeric
                value={form.maxChunks}
                onChange={(maxChunks) => set({ maxChunks })}
              />
            </div>
          </>
        }
      >
        <TextField
          label="Query"
          help="Finds the documents to chunk. The text of a document is its text fields, or the whole document as JSON."
          value={form.query}
          onChange={(text) => set({ query: text })}
        />
        <ChoiceField
          label="Chunking model"
          help="The fixed token size chunker cuts by length. A model cuts where the meaning changes."
          value={form.model}
          options={modelOptions}
          onChange={(model) => set({ model })}
        />
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <TextField
            label="Target tokens"
            help={
              fixed
                ? `From ${CHUNKING_LIMITS.fixedTarget.min} to ${CHUNKING_LIMITS.fixedTarget.max} for each chunk.`
                : `From ${CHUNKING_LIMITS.target.min} to ${CHUNKING_LIMITS.target.max}. 0 leaves the size to the model.`
            }
            numeric
            value={form.target}
            onChange={(target) => set({ target })}
          />
          {fixed ? (
            <TextField
              label="Overlap tokens"
              help={`From ${CHUNKING_LIMITS.overlap.min} to ${CHUNKING_LIMITS.overlap.max}. What a chunk repeats of the one before.`}
              numeric
              value={form.overlap}
              onChange={(overlap) => set({ overlap })}
            />
          ) : null}
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Chunks"
        before={CHUNKING_BEFORE}
        summary={result ? chunkingSummary(result) : undefined}
        empty={nothing ? CHUNKING_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to chunk these documents",
                message: explorerErrorMessage("chunk", query.error),
              }
            : null
        }
        views={{
          value: view,
          options: [...CHUNKING_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "table"),
        }}
      >
        {result && !nothing && ranRequest ? (
          view === "configuration" ? (
            <div className="flex flex-col gap-2">
              <p className="text-xs text-muted-foreground">
                The chunker these chunks were cut with, as the request that creates a vector index
                takes it.
              </p>
              <CodeValue
                value={chunkerConfigurationJson(ranRequest.settings)}
                label="Chunker configuration"
                copyName="chunker configuration"
              />
            </div>
          ) : (
            <div className="flex flex-col gap-6">
              {result.documents.map((document) => (
                <DocumentSection key={document.key} document={document}>
                  {view === "text" ? (
                    <ChunkText document={document} />
                  ) : (
                    <ChunkTable document={document} />
                  )}
                </DocumentSection>
              ))}
            </div>
          )
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Chunking explorer: documents of one table, cut into chunks by a chunker. */
export function ChunkingExplorerPage() {
  return (
    <ExplorerPage title="Chunking explorer" description={CHUNKING_DESCRIPTION} run={RUN}>
      {(table, indexes) => <ChunkingExplorer table={table.name} indexes={indexes} />}
    </ExplorerPage>
  );
}
