import {
  Button,
  Checkbox,
  Label,
  RadioGroup,
  RadioGroupItem,
  Textarea,
  toast,
} from "@antfly/design-system";
import {
  CodeValue,
  FormField,
  HighlightedText,
  RecordsTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useId, useMemo } from "react";
import { ChoiceField, TextField } from "@/components/fields";
import { useAddressForm } from "@/hooks/use-address-form";
import { useSelectedInferenceModelNames } from "@/hooks/use-connections";
import { useChunk, useFind } from "@/hooks/use-explorers";
import {
  CHUNKING_BEFORE,
  CHUNKING_DESCRIPTION,
  CHUNKING_EMPTY,
  CHUNKING_LIMITS,
  CHUNKING_VIEWS,
  type Chunk,
  type ChunkedDocument,
  type ChunkingForm,
  type ChunkingSource,
  chunkCount,
  chunkedIn,
  chunkerConfigurationJson,
  chunkerSettings,
  chunkingExplorerPath,
  chunkingParams,
  chunkingSummary,
  chunkNumbers,
  chunksJson,
  defaultChunkingForm,
  type ExplorerIndex,
  explorerErrorMessage,
  explorerFailureData,
  FIXED_CHUNKER,
  FIXED_CHUNKER_LABEL,
  type FoundDocument,
  findRequest,
  foundSummary,
  pickedDocuments,
  readChunkingForm,
  readView,
  SEPARATORS,
  textRequest,
  textSize,
} from "@/lib/explorers";
import { formatSearchTime } from "@/lib/search";
import { tableCrumb } from "../tables/use-table-page";
import { DocumentCell, ExplorerPage, IndexField } from "./explorer-parts";

const FIND = "Find documents";
const CHUNK_DOCUMENTS = "Chunk documents";
const CHUNK_TEXT = "Chunk text";

/** The two tints HighlightedText gives unlabeled spans in turn, so a chunk's number matches its band. */
const BANDS = ["bg-chart-1/20", "bg-chart-2/20"] as const;

const sameRequest = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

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
        {document.key || "Text"}
      </h3>
      <p className="text-xs text-muted-foreground">
        {document.chunks.length} {document.chunks.length === 1 ? "chunk" : "chunks"} of{" "}
        {textSize(document.text)}.
      </p>
      {children}
    </section>
  );
}

function ChunkTable({ document }: { document: ChunkedDocument }) {
  return (
    <RecordsTable<Chunk & { at: number }>
      label={`Chunks of ${document.key || "the text"}`}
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

/**
 * A text with each chunk marked and numbered where it starts, and under it
 * the chunks, each numbered in the tint of its band.
 */
function ChunkText({ document }: { document: ChunkedDocument }) {
  const numbers = chunkNumbers(document);
  return (
    <div className="flex flex-col gap-3">
      <div className="max-h-96 overflow-y-auto">
        <HighlightedText
          text={document.text}
          spans={document.chunks.map((chunk) => ({ start: chunk.start, end: chunk.end }))}
          noun="chunk"
        />
      </div>
      <ol
        aria-label={`Chunks of ${document.key || "the text"}`}
        className="flex flex-col divide-y divide-border border-y border-border"
      >
        {document.chunks.map((chunk, at) => {
          const number = numbers[at] ?? null;
          return (
            <li
              key={`${chunk.id}:${chunk.start}:${chunk.end}`}
              className="flex flex-col gap-1 py-2"
            >
              <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-xs">
                <span
                  className={`rounded px-1.5 py-0.5 text-sm font-medium text-foreground ${
                    number === null ? "" : BANDS[(number - 1) % 2]
                  }`}
                >
                  Chunk {at + 1}
                </span>
                <span className="text-muted-foreground">About {chunk.tokens} tokens</span>
                <span className="font-mono tabular-nums text-muted-foreground">
                  Characters {chunk.start} to {chunk.end}
                </span>
                {number === null ? (
                  <span className="text-muted-foreground">Inside the chunk before it</span>
                ) : null}
              </div>
              <p className="line-clamp-3 whitespace-pre-wrap text-xs text-foreground">
                {chunk.text}
              </p>
            </li>
          );
        })}
      </ol>
    </div>
  );
}

/** The documents the first step found, before they are chunked. */
function FoundList({ documents }: { documents: FoundDocument[] }) {
  return (
    <ol
      aria-label="Documents found"
      className="flex flex-col divide-y divide-border border-y border-border"
    >
      {documents.map((document) => (
        <li key={document.key} className="py-2">
          <DocumentCell documentKey={document.key} preview={document.preview}>
            <span className="text-xs text-muted-foreground">{textSize(document.text)}</span>
          </DocumentCell>
        </li>
      ))}
    </ol>
  );
}

/** The found documents to chunk, each with a way to load its text into the form to change it. */
function PickList({
  documents,
  picked,
  onPick,
  onEdit,
}: {
  documents: FoundDocument[];
  picked: string[];
  onPick: (key: string, chosen: boolean) => void;
  onEdit: (document: FoundDocument) => void;
}) {
  const titleId = useId();
  const baseId = useId();
  return (
    <div role="group" aria-labelledby={titleId} className="flex flex-col gap-2">
      <span id={titleId} className="text-sm font-medium">
        Documents to chunk
      </span>
      <ul className="flex flex-col divide-y divide-border border-y border-border">
        {documents.map((document, at) => {
          const id = `${baseId}-${at}`;
          return (
            <li key={document.key} className="flex items-start gap-3 py-2">
              <Checkbox
                id={id}
                className="mt-0.5"
                checked={picked.includes(document.key)}
                onCheckedChange={(chosen) => onPick(document.key, chosen === true)}
              />
              <div className="flex min-w-0 flex-1 flex-col gap-0.5">
                <Label htmlFor={id} className="break-all font-mono text-xs">
                  {document.key}
                </Label>
                {document.preview.title ? (
                  <span className="line-clamp-1 text-sm">{document.preview.title}</span>
                ) : null}
                <span className="text-xs text-muted-foreground">{textSize(document.text)}</span>
              </div>
              <Button
                type="button"
                variant="outline"
                size="sm"
                aria-label={`Edit the text of ${document.key}`}
                onClick={() => onEdit(document)}
              >
                Edit text
              </Button>
            </li>
          );
        })}
      </ul>
      <p className="text-xs text-muted-foreground">
        Edit text puts the document's text in the form, where it can be changed and chunked.
      </p>
    </div>
  );
}

function ChunkingExplorer({ table, indexes }: { table: string; indexes: ExplorerIndex[] }) {
  const { models } = useSelectedInferenceModelNames("chunker");
  const address = useAddressForm<ChunkingForm>({
    path: chunkingExplorerPath(table),
    read: readChunkingForm,
    write: (form) => chunkingParams(form),
    initial: defaultChunkingForm,
  });
  const { form, ran, setForm } = address;
  const chunked = chunkedIn(address.params);
  const sourceId = useId();
  const textId = useId();
  const textHelpId = useId();

  // The first step: the documents the address names.
  const ranFind = useMemo(
    () => (ran?.source === "documents" ? findRequest(ran).request : null),
    [ran]
  );
  const find = useFind(table, ranFind);
  const found = ranFind ? find.result : undefined;

  // The second step: the texts the address picks, cut by its chunker.
  const ranSettings = useMemo(
    () => (ran && chunked ? chunkerSettings(ran).settings : null),
    [ran, chunked]
  );
  const texts = useMemo(() => {
    if (!ran || !chunked) return null;
    if (ran.source === "text") return [{ key: "", text: ran.text }];
    if (!found || find.isFetching) return null;
    return pickedDocuments(found.documents, ran.picks).map(({ key, text }) => ({ key, text }));
  }, [ran, chunked, found, find.isFetching]);
  const chunk = useChunk(table, texts, ranSettings);
  const result = texts && ranSettings ? chunk.result : undefined;

  const set = (patch: Partial<ChunkingForm>) => setForm((held) => ({ ...held, ...patch }));
  const fixed = form.model === FIXED_CHUNKER;
  const byText = form.source === "text";
  const live = chunkerSettings(form);
  const currentFind = findRequest(form);
  const currentText = textRequest(form);
  const findChanged = ran?.source === "documents" && !sameRequest(currentFind.request, ranFind);
  const foundKeys = found?.documents.map((document) => document.key) ?? [];
  const picked = form.picks ?? foundKeys;
  const view = readView(address.params, CHUNKING_VIEWS);
  const modelOptions = useMemo(
    () =>
      [...new Set([FIXED_CHUNKER, ...models, form.model].filter(Boolean))].map((model) => ({
        value: model,
        label: model === FIXED_CHUNKER ? FIXED_CHUNKER_LABEL : model,
      })),
    [models, form.model]
  );

  const findFailed = !!ranFind && find.isError && !find.isFetching;
  const chunkFailed = !findFailed && texts !== null && chunk.isError && !chunk.isFetching;
  const nothing = !findFailed && found !== undefined && found.documents.length === 0;
  const running = find.isFetching || chunk.isFetching;

  const cancel = () => {
    find.cancel();
    chunk.cancel();
  };
  const runFind = () => {
    if (!currentFind.request) return;
    // A new search picks every document it finds.
    const next = { ...form, picks: null };
    setForm(next);
    const moved = address.submit(find.refetch, chunkingParams(next));
    if (moved && !findChanged) find.refetch();
  };
  const runChunk = () => {
    if (!live.settings) return;
    const next = byText ? form : { ...form, picks: picked };
    setForm(next);
    const moved = address.submit(chunk.refetch, chunkingParams(next, true));
    const same =
      chunked &&
      sameRequest(live.settings, ranSettings) &&
      (byText ? ran?.text === form.text : sameRequest(next.picks, ran?.picks));
    if (moved && same) chunk.refetch();
  };
  const copyConfiguration = () => {
    if (!live.settings) return;
    void navigator.clipboard
      .writeText(chunkerConfigurationJson(live.settings))
      .then(() => toast.success("Chunker configuration copied."))
      .catch(() => toast.error("The chunker configuration could not be copied."));
  };

  const chunkNeeds = findChanged
    ? "Find the documents again: the search fields changed."
    : nothing
      ? CHUNKING_EMPTY
      : picked.length === 0
        ? "Pick at least one document to chunk."
        : live.needs;

  const rawRequest = byText
    ? currentText.request
      ? { input: currentText.request.text, config: currentText.request.settings }
      : null
    : currentFind.request
      ? {
          find: currentFind.request.search ?? { key: currentFind.request.key },
          chunk: result?.sent ?? (live.settings ? { config: live.settings } : null),
        }
      : null;
  const rawResponse =
    ran?.source === "text"
      ? (result?.answers ?? null)
      : found
        ? { find: found.answer, chunk: result?.answers ?? null }
        : null;

  return (
    <WorkbenchPage
      title="Chunking explorer"
      description={CHUNKING_DESCRIPTION}
      parents={[tableCrumb(table)]}
      reset={{
        label: "Reset request",
        onSelect: () => {
          cancel();
          address.reset();
        },
      }}
      actions={[
        {
          label: "Copy chunker configuration",
          onSelect: copyConfiguration,
          ...(live.needs ? { unavailableReason: live.needs } : {}),
        },
      ]}
      run={
        byText
          ? { label: CHUNK_TEXT, running, needs: currentText.needs }
          : {
              label: FIND,
              running: find.isFetching,
              needs: currentFind.needs,
              next: {
                label: CHUNK_DOCUMENTS,
                onRun: runChunk,
                running: chunk.isFetching,
                needs: chunkNeeds,
              },
            }
      }
      onRun={byText ? runChunk : runFind}
      onCancel={cancel}
    >
      <WorkbenchRequest
        options={
          byText ? undefined : (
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
                  label="Documents to find"
                  help={`From ${CHUNKING_LIMITS.documents.min} to ${CHUNKING_LIMITS.documents.max}.`}
                  numeric
                  value={form.documents}
                  onChange={(documents) => set({ documents })}
                />
              </div>
              <TextField
                label="Document key"
                help="Finds this one document in place of the documents the query finds."
                value={form.key}
                onChange={(key) => set({ key })}
              />
            </>
          )
        }
      >
        <div className="flex flex-col gap-2">
          <span id={sourceId} className="text-sm font-medium">
            Text to chunk
          </span>
          <RadioGroup
            aria-labelledby={sourceId}
            value={form.source}
            onValueChange={(source) => set({ source: source as ChunkingSource })}
            className="flex flex-wrap gap-x-6 gap-y-2"
          >
            <div className="flex items-center gap-2">
              <RadioGroupItem id={`${sourceId}-documents`} value="documents" />
              <Label htmlFor={`${sourceId}-documents`}>Documents of this table</Label>
            </div>
            <div className="flex items-center gap-2">
              <RadioGroupItem id={`${sourceId}-text`} value="text" />
              <Label htmlFor={`${sourceId}-text`}>Typed or pasted text</Label>
            </div>
          </RadioGroup>
        </div>
        {byText ? (
          <FormField label="Text" htmlFor={textId}>
            <Textarea
              id={textId}
              className="min-h-48 font-mono text-sm"
              aria-describedby={textHelpId}
              value={form.text}
              onChange={(event) => set({ text: event.target.value })}
            />
            <p id={textHelpId} className="text-xs text-muted-foreground">
              {form.text
                ? `${textSize(form.text)}.`
                : "Paste or type the text to chunk, or load a document's text with Edit text."}
            </p>
          </FormField>
        ) : (
          <>
            <TextField
              label="Query"
              help="Finds the documents to chunk. The text of a document is its text fields, or the whole document as JSON."
              value={form.query}
              onChange={(text) => set({ query: text })}
            />
            {found && found.documents.length > 0 ? (
              <PickList
                documents={found.documents}
                picked={picked}
                onPick={(key, chosen) =>
                  set({
                    picks: chosen
                      ? foundKeys.filter((held) => held === key || picked.includes(held))
                      : picked.filter((held) => held !== key),
                  })
                }
                onEdit={(document) => set({ source: "text", text: document.text })}
              />
            ) : null}
          </>
        )}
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
          ) : (
            <TextField
              label="Threshold"
              help="From 0 to 1. How sure the model must be to cut."
              value={form.threshold}
              onChange={(threshold) => set({ threshold })}
            />
          )}
          {fixed ? (
            <ChoiceField
              label="Separator"
              help="Where the fixed token size chunker prefers to cut."
              value={form.separator}
              options={SEPARATORS}
              onChange={(separator) => set({ separator })}
            />
          ) : null}
          <TextField
            label="Most chunks"
            help={`From ${CHUNKING_LIMITS.maxChunks.min} to ${CHUNKING_LIMITS.maxChunks.max} for each text.`}
            numeric
            value={form.maxChunks}
            onChange={(maxChunks) => set({ maxChunks })}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Chunks"
        before={CHUNKING_BEFORE}
        summary={result ? chunkingSummary(result) : found ? foundSummary(found) : undefined}
        ran={
          result
            ? {
                count: { label: "Chunks", value: `${chunkCount(result)}` },
                model: result.model === FIXED_CHUNKER ? FIXED_CHUNKER_LABEL : result.model,
                time: formatSearchTime(result.took),
                more:
                  ran?.source === "text"
                    ? [{ label: "Text", value: textSize(ran.text) }]
                    : [{ label: "Documents", value: `${result.documents.length}` }],
              }
            : found && !nothing
              ? {
                  count: { label: "Documents", value: `${found.documents.length}` },
                  time: formatSearchTime(found.took),
                }
              : undefined
        }
        empty={nothing ? CHUNKING_EMPTY : null}
        error={
          findFailed
            ? {
                title: "Unable to find the documents",
                message: explorerErrorMessage("search", find.error),
                data: explorerFailureData(find.error) ?? undefined,
              }
            : chunkFailed
              ? {
                  title:
                    ran?.source === "text"
                      ? "Unable to chunk this text"
                      : "Unable to chunk these documents",
                  message: explorerErrorMessage("chunk", chunk.error),
                  data: explorerFailureData(chunk.error) ?? undefined,
                  ...(ran?.source === "documents" ? { onRetry: chunk.refetch } : {}),
                }
              : null
        }
        // When the chunking fails, the documents on the page are this run's first step.
        partial={chunkFailed && ran?.source === "documents"}
        views={{
          value: view,
          options: [...CHUNKING_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "text"),
        }}
        raw={{
          request: rawRequest ? JSON.stringify(rawRequest, null, 2) : null,
          response: rawResponse ? JSON.stringify(rawResponse, null, 2) : null,
        }}
        copy={result ? { label: "Copy chunks", value: chunksJson(result) } : undefined}
      >
        {result && ranSettings ? (
          view === "configuration" ? (
            <div className="flex flex-col gap-2">
              <p className="text-xs text-muted-foreground">
                The chunker these chunks were cut with, as the request that creates a vector index
                takes it.
              </p>
              <CodeValue
                value={chunkerConfigurationJson(ranSettings)}
                label="Chunker configuration"
                copyName="chunker configuration"
              />
            </div>
          ) : (
            <div className="flex flex-col gap-6">
              {result.documents.map((document) => (
                <DocumentSection key={document.key || "text"} document={document}>
                  {view === "table" ? (
                    <ChunkTable document={document} />
                  ) : (
                    <ChunkText document={document} />
                  )}
                </DocumentSection>
              ))}
            </div>
          )
        ) : found && !nothing && !findFailed ? (
          <FoundList documents={found.documents} />
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Chunking explorer: documents of one table, or entered text, cut into chunks by a chunker. */
export function ChunkingExplorerPage() {
  return (
    <ExplorerPage title="Chunking explorer" description={CHUNKING_DESCRIPTION} run={FIND}>
      {(table, indexes) => <ChunkingExplorer table={table.name} indexes={indexes} />}
    </ExplorerPage>
  );
}
