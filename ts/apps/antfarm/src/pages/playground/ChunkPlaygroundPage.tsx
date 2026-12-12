import { Textarea } from "@antfly/design-system";
import {
  FormField,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useId, useMemo } from "react";
import { ChoiceField, TextField } from "@/components/fields";
import {
  useToolConnection,
  useToolForm,
  useToolModels,
  useToolRun,
} from "@/hooks/use-model-playground";
import { CHUNKING_LIMITS, FIXED_CHUNKER, readView, SEPARATORS, textSize } from "@/lib/explorers";
import { formatToolTime, toolErrorMessage, toolFailureData } from "@/lib/model-playground";
import {
  CHUNK_BEFORE,
  CHUNK_DESCRIPTION,
  CHUNK_EMPTY,
  CHUNK_FAILURE,
  CHUNK_PATH,
  CHUNK_SAMPLES,
  CHUNK_VIEWS,
  CHUNK_WITHOUT_MODEL,
  type ChunkForm,
  chunkedText,
  chunkerName,
  chunkJson,
  chunkModel,
  chunkParams,
  chunkRequest,
  chunkSummary,
  defaultChunkForm,
  readChunkForm,
  readPartialChunkForm,
  runChunkTool,
} from "@/lib/playground/chunk";
import { ChunkTable, ChunkText } from "../explorers/chunk-parts";
import { ConnectionField, ModelField, noModelNotice } from "./playground-parts";

const RUN = "Chunk text";

/** Chunk text: a text a person enters, cut into chunks by a chunker. */
export function ChunkPlaygroundPage() {
  const connection = useToolConnection();
  const listed = useToolModels("chunker", "text");
  const loading = listed.loading;
  // The fixed token size chunker is offered on its own, whether the connection lists it or not.
  const models = useMemo(
    () => listed.models.filter((model) => model !== FIXED_CHUNKER),
    [listed.models]
  );
  const address = useToolForm<ChunkForm>({
    tool: "chunk",
    path: CHUNK_PATH,
    read: readChunkForm,
    readPartial: readPartialChunkForm,
    write: chunkParams,
    initial: defaultChunkForm,
  });
  const { form, ran, setForm } = address;
  const set = (patch: Partial<ChunkForm>) => setForm((held) => ({ ...held, ...patch }));
  const textId = useId();
  const textHelpId = useId();

  const ranRequest = useMemo(() => (ran ? chunkRequest(ran).request : null), [ran]);
  const run = useToolRun("chunk", ranRequest, address.ranConnection, runChunkTool);
  const current = chunkRequest(form);
  const view = readView(address.params, CHUNK_VIEWS);
  const chunked = useMemo(() => (run.result ? chunkedText(run.result) : null), [run.result]);
  const failed = run.isError && !run.isFetching;
  const nothing = !failed && chunked !== null && chunked.chunks.length === 0;
  const model = run.result ? chunkModel(run.result) : "";
  const fixed = form.model.trim() === FIXED_CHUNKER;

  return (
    <WorkbenchPage
      title="Chunk text"
      description={CHUNK_DESCRIPTION}
      samples={CHUNK_SAMPLES.map((sample) => ({
        name: sample.name,
        description: sample.description,
        onSelect: () => set({ text: sample.text }),
      }))}
      reset={{
        label: "Reset request",
        onSelect: () => {
          run.cancel();
          address.reset();
        },
      }}
      run={{ label: RUN, running: run.isFetching, needs: current.needs }}
      onRun={() => {
        if (current.request) address.submit(run.refetch);
      }}
      onCancel={run.cancel}
      missing={
        !loading && models.length === 0
          ? noModelNotice({
              kind: "chunking",
              type: "chunker",
              without: CHUNK_WITHOUT_MODEL,
              exclude: [FIXED_CHUNKER],
            })
          : null
      }
    >
      <WorkbenchRequest>
        <ConnectionField connection={connection} onChoose={run.cancel} />
        <ModelField
          label="Chunking model"
          help="The fixed token size chunker cuts by length. A model cuts where the meaning changes."
          value={form.model}
          models={models}
          loading={loading}
          extra={[{ value: FIXED_CHUNKER, label: chunkerName(FIXED_CHUNKER) }]}
          onChange={(model) => {
            run.cancel();
            set({ model });
          }}
        />
        <FormField label="Text" htmlFor={textId}>
          <Textarea
            id={textId}
            className="min-h-64 font-mono text-sm"
            aria-describedby={textHelpId}
            value={form.text}
            onChange={(event) => set({ text: event.target.value })}
          />
          <p id={textHelpId} className="text-xs text-muted-foreground">
            {form.text ? `${textSize(form.text)}.` : "Paste or type the text to chunk."}
          </p>
        </FormField>
        <div className="grid w-full grid-cols-1 gap-4 sm:grid-cols-2">
          <TextField
            label="Target tokens"
            help={
              fixed
                ? `From ${CHUNKING_LIMITS.fixedTarget.min} to ${CHUNKING_LIMITS.fixedTarget.max} for each chunk.`
                : `From ${CHUNKING_LIMITS.target.min} to ${CHUNKING_LIMITS.target.max}. Small chunks are joined up to this size. 0 keeps the model's cuts.`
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
              help="From 0 to 1. How sure the model must be to cut. Higher cuts less often."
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
            help={`From ${CHUNKING_LIMITS.maxChunks.min} to ${CHUNKING_LIMITS.maxChunks.max}.`}
            numeric
            value={form.maxChunks}
            onChange={(maxChunks) => set({ maxChunks })}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Chunks"
        before={CHUNK_BEFORE}
        summary={chunked && !nothing ? chunkSummary(chunked, model) : undefined}
        ran={
          run.result && chunked
            ? {
                count: { label: "Chunks", value: `${chunked.chunks.length}` },
                model: chunkerName(model),
                time: formatToolTime(run.result.took),
                more: [
                  { label: "Text", value: textSize(chunked.text) },
                  ...(run.result.answer?.cache_hit ? [{ label: "Cache", value: "Hit" }] : []),
                ],
              }
            : undefined
        }
        empty={nothing ? CHUNK_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to chunk this text",
                message: toolErrorMessage(CHUNK_FAILURE, run.error),
                data: toolFailureData(run.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...CHUNK_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "text"),
        }}
        raw={{
          request: current.request ? JSON.stringify(current.request, null, 2) : null,
          response: run.result ? JSON.stringify(run.result.answer, null, 2) : null,
        }}
        copy={chunked && !nothing ? { label: "Copy chunks", value: chunkJson(chunked) } : undefined}
      >
        {chunked && !nothing ? (
          view === "table" ? (
            <ChunkTable document={chunked} />
          ) : (
            <ChunkText document={chunked} />
          )
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}
