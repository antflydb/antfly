import { Label, Switch, Textarea } from "@antfly/design-system";
import {
  FormField,
  RecordsTable,
  RepeatingGroup,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useId, useMemo } from "react";
import { useNavigate } from "react-router-dom";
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
  defaultEmbedForm,
  EMBED_BEFORE,
  EMBED_DESCRIPTION,
  EMBED_FAILURE,
  EMBED_MOST_DOCUMENTS,
  EMBED_PATH,
  EMBED_SAMPLE,
  EMBED_VIEWS,
  type EmbedForm,
  type EmbedRow,
  embedDocument,
  embedJson,
  embedParams,
  embedRequest,
  embedResult,
  embedSummary,
  formatVectorValue,
  preferredEmbedder,
  readEmbedForm,
  readPartialEmbedForm,
  readShowVectors,
  runEmbedTool,
  SPARKLINE_DIMENSIONS,
  sparklineValues,
  VECTORS_PARAM,
} from "@/lib/playground/embed";
import { ScoreCell } from "../explorers/explorer-parts";
import { ConnectionField, ModelField, noModelNotice } from "./playground-parts";

const RUN = "Embed documents";

/** Sizes of the sparkline's drawing, in the units of its view box. */
const WIDTH = 120;
const HEIGHT = 24;

/**
 * The first dimensions of a vector, one bar each, above the middle line for a
 * value above zero and below it for one under zero. The tallest bar reaches
 * the largest value by size, which is written beside the bars.
 */
function VectorSparkline({ vector, label }: { vector: number[]; label: string }) {
  const { values, largest } = sparklineValues(vector);
  if (values.length === 0) return null;
  const middle = HEIGHT / 2;
  const width = WIDTH / values.length;
  const first = values.slice(0, 3).map(formatVectorValue).join(", ");
  return (
    <div className="flex min-w-0 flex-col gap-1">
      <div className="flex items-center gap-2">
        <svg
          role="img"
          aria-label={`${label}: the first ${values.length} of ${vector.length} dimensions, at most ${formatVectorValue(largest)} from zero`}
          viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
          className="h-6 w-30 shrink-0 rounded-sm bg-muted"
        >
          <line
            x1={0}
            y1={middle}
            x2={WIDTH}
            y2={middle}
            className="stroke-border"
            strokeWidth={0.5}
          />
          {values.map((value, at) => {
            const height = largest === 0 ? 0 : (Math.abs(value) / largest) * middle;
            return (
              <rect
                // biome-ignore lint/suspicious/noArrayIndexKey: one bar for each dimension, in order
                key={at}
                x={at * width}
                y={value >= 0 ? middle - height : middle}
                width={Math.max(width - 0.3, 0.3)}
                height={height}
                className={value >= 0 ? "fill-chart-1" : "fill-chart-2"}
              />
            );
          })}
        </svg>
        <span className="font-mono text-xs tabular-nums text-muted-foreground">
          {`±${formatVectorValue(largest)}`}
        </span>
      </div>
      <span className="font-mono text-xs whitespace-nowrap tabular-nums text-muted-foreground">{`[${first}, …]`}</span>
    </div>
  );
}

/** Embed: a query and documents a person enters, ranked by the similarity of their vectors. */
export function EmbedPlaygroundPage() {
  const connection = useToolConnection();
  const { models, loading } = useToolModels("embedder", "text");
  const address = useToolForm<EmbedForm>({
    tool: "embed",
    path: EMBED_PATH,
    read: readEmbedForm,
    readPartial: readPartialEmbedForm,
    write: embedParams,
    initial: defaultEmbedForm,
    shown: [VECTORS_PARAM],
  });
  const navigate = useNavigate();
  const { form, ran, setForm } = address;
  const set = (patch: Partial<EmbedForm>) => setForm((held) => ({ ...held, ...patch }));
  // Showing the vectors changes the result without a run, and is kept in the address.
  const showVectors = readShowVectors(address.params);
  const setShowVectors = (show: boolean) =>
    navigate(address.shownHref(VECTORS_PARAM, show ? null : "hidden"), {
      replace: true,
      preventScrollReset: true,
    });
  const vectorsId = useId();

  // A form that names no model takes a small BGE model, or the first one listed.
  const offered = startingModel("", models, preferredEmbedder(models));
  useEffect(() => {
    if (!offered) return;
    setForm((held) => (held.model ? held : { ...held, model: offered }));
  }, [offered, setForm]);

  const ranRequest = useMemo(() => (ran ? embedRequest(ran).request : null), [ran]);
  const run = useToolRun("embed", ranRequest, address.ranConnection, runEmbedTool);
  const current = embedRequest(form);
  const view = readView(address.params, EMBED_VIEWS);
  const result = useMemo(() => (run.result ? embedResult(run.result) : null), [run.result]);
  const failed = run.isError && !run.isFetching;
  const model = run.result ? run.result.answer.model || run.result.sent.model : "";

  return (
    <WorkbenchPage
      title="Embed"
      description={EMBED_DESCRIPTION}
      samples={[
        {
          name: EMBED_SAMPLE.name,
          description: EMBED_SAMPLE.description,
          onSelect: () =>
            set({
              query: EMBED_SAMPLE.query,
              documents: EMBED_SAMPLE.documents.map((text) => embedDocument(text)),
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
      onRun={() => {
        if (current.request) address.submit(run.refetch);
      }}
      onCancel={run.cancel}
      missing={
        !loading && models.length === 0
          ? noModelNotice({ kind: "embedding", type: "embedder" })
          : null
      }
    >
      <WorkbenchRequest>
        <ConnectionField connection={connection} onChoose={run.cancel} />
        <ModelField
          label="Embedding model"
          help="The model turns the query and each document into a vector on its own."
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
            onAdd={() => set({ documents: [...form.documents, embedDocument()] })}
            onRemove={(at) => set({ documents: form.documents.filter((_, index) => index !== at) })}
            min={1}
            max={EMBED_MOST_DOCUMENTS}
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
            {`At most ${EMBED_MOST_DOCUMENTS} documents. An empty document is left out of the request.`}
          </p>
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Documents"
        before={EMBED_BEFORE}
        summary={result ? embedSummary(result.rows, model) : undefined}
        ran={
          run.result && result
            ? {
                count: { label: "Documents", value: `${result.rows.length}` },
                model,
                time: formatToolTime(run.result.took),
                more: [{ label: "Dimensions", value: `${result.dimensions}` }],
              }
            : undefined
        }
        error={
          failed
            ? {
                title: "Unable to embed these documents",
                message: toolErrorMessage(EMBED_FAILURE, run.error),
                data: toolFailureData(run.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...EMBED_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "table"),
        }}
        raw={{
          request: current.request ? JSON.stringify(current.request, null, 2) : null,
          response: run.result ? JSON.stringify(run.result.answer, null, 2) : null,
        }}
        refine={
          <div className="flex items-center gap-2">
            <Switch id={vectorsId} checked={showVectors} onCheckedChange={setShowVectors} />
            <Label htmlFor={vectorsId}>Show vectors</Label>
          </div>
        }
        copy={result ? { label: "Copy documents", value: embedJson(result.rows) } : undefined}
      >
        {result ? (
          <div className="flex flex-col gap-3">
            {showVectors ? (
              <div className="flex flex-col gap-1">
                <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
                  <span className="text-sm font-medium">Query vector</span>
                  <VectorSparkline vector={result.query} label="Query vector" />
                </div>
                <p className="text-xs text-muted-foreground">
                  {`Each vector is drawn as its first ${Math.min(SPARKLINE_DIMENSIONS, result.dimensions)} of ${result.dimensions} dimensions, one bar each, above the line for a value over zero. The tallest bar reaches the value after ±. Raw holds every value.`}
                </p>
              </div>
            ) : null}
            <RecordsTable<EmbedRow>
              label="Documents by similarity to the query"
              rows={result.rows}
              rowKey={(row) => `${row.position}`}
              columns={[
                { header: "Rank", cell: (row) => row.rank },
                { header: "Original position", cell: (row) => row.position },
                {
                  header: "Similarity",
                  align: "end",
                  cell: (row) => (
                    <ScoreCell
                      score={formatExplorerScore(row.similarity)}
                      share={row.share}
                      label="Similarity"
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
                ...(showVectors
                  ? [
                      {
                        header: "Vector",
                        cell: (row: EmbedRow) => (
                          <VectorSparkline
                            vector={row.vector}
                            label={`Vector of document ${row.position}`}
                          />
                        ),
                      },
                    ]
                  : []),
              ]}
            />
          </div>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}
