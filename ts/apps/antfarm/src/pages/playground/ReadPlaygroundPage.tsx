import { Button, FileUpload, Label, Switch } from "@antfly/design-system";
import {
  RecordsTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import {
  type CSSProperties,
  useCallback,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
} from "react";
import { useSearchParams } from "react-router-dom";
import { ChoiceField, TextField } from "@/components/fields";
import { useAppleOcr } from "@/hooks/use-apple-ocr";
import {
  useToolConnection,
  useToolForm,
  useToolModels,
  useToolRun,
} from "@/hooks/use-model-playground";
import type { ApiConnection } from "@/lib/api-request";
import { readView } from "@/lib/explorers";
import { formatToolTime, toolErrorMessage, toolFailureData } from "@/lib/model-playground";
import {
  APPLE_OCR_NAME,
  APPLE_OCR_READER,
  APPLE_OCR_TYPES,
  autoPrompt,
  defaultReadForm,
  findIndexedResult,
  formatBox,
  IMAGE_PARAM,
  imageSize,
  READ_BEFORE,
  READ_DESCRIPTION,
  READ_EMPTY,
  READ_FAILURE,
  READ_IMAGE_EMPTY,
  READ_OLD_PARAMS,
  READ_PATH,
  READ_SAMPLE,
  READ_VIEWS,
  type ReadAsked,
  type ReadForm,
  type ReadImage,
  type ReadResult,
  type RecognitionLevel,
  readFields,
  readFound,
  readImageFile,
  readImagesMissing,
  readNothing,
  readParams,
  readRawRequest,
  readReadForm,
  readRequest,
  readSummary,
  regionBox,
  runReadTool,
  sampleInvoice,
  type TextRegion,
} from "@/lib/playground/read";
import { ConnectionField, ModelField, noModelNotice } from "./playground-parts";

const RUN = "Read images";

/** Read image: images a person adds, read by a reader for their text, fields and regions. */
export function ReadPlaygroundPage() {
  const connection = useToolConnection();
  const { models, loading: modelsLoading } = useToolModels("reader", "image");
  const appleOcr = useAppleOcr();
  const loading = modelsLoading || appleOcr.loading;
  const address = useToolForm<ReadForm>({
    tool: "read",
    path: READ_PATH,
    read: readReadForm,
    write: readParams,
    initial: defaultReadForm,
    shown: [IMAGE_PARAM],
    strip: READ_OLD_PARAMS,
  });
  const { form, ran, setForm } = address;
  // The run the address holds, said before it is run again, since its images are not kept.
  const [params] = useSearchParams();
  const addressed = ran ?? readReadForm(params, null);
  const set = (patch: Partial<ReadForm>) => setForm((held) => ({ ...held, ...patch }));

  // The images of the form, and the images of the run in the address, which stay with its result.
  const [images, setImages] = useState<ReadImage[]>([]);
  const [ranImages, setRanImages] = useState<ReadImage[]>([]);
  const ranImagesRef = useRef(ranImages);
  ranImagesRef.current = ranImages;
  useEffect(() => {
    setForm((held) => (held.images === images.length ? held : { ...held, images: images.length }));
  }, [images.length, setForm]);

  // A form that names no reader takes the first the connection lists, or Apple Vision OCR.
  const offered = loading ? "" : (models[0] ?? (appleOcr.available ? APPLE_OCR_READER : ""));
  useEffect(() => {
    if (!offered) return;
    setForm((held) =>
      held.model && (held.model !== APPLE_OCR_READER || appleOcr.available)
        ? held
        : { ...held, model: offered, prompt: autoPrompt(offered, held.prompt) }
    );
  }, [offered, appleOcr.available, setForm]);

  const ranRequest = useMemo(
    () =>
      ran && ranImages.length > 0
        ? readRequest(ran, ranImages, { available: appleOcr.available }).request
        : null,
    [ran, ranImages, appleOcr.available]
  );
  const runRead = useCallback(
    (inference: ApiConnection, asked: ReadAsked, signal: AbortSignal) =>
      runReadTool(
        inference,
        asked,
        ranImagesRef.current.filter((image) => asked.images.includes(image.id)),
        signal
      ),
    []
  );
  const run = useToolRun("read", ranRequest, address.ranConnection, runRead);
  const current = readRequest(form, images, appleOcr);
  const result = run.result;
  const found = result ? readFound(result) : { fields: false, regions: false };
  const views = READ_VIEWS.filter(
    (view) =>
      view.value === "text" ||
      (view.value === "fields" && found.fields) ||
      (view.value === "regions" && found.regions)
  );
  const view = readView(address.params, views);
  const failed = run.isError && !run.isFetching;
  const nothing = !failed && !!result && readNothing(result);
  const model = result ? result.answer.model || `${result.sent.body.model ?? APPLE_OCR_NAME}` : "";

  // The image shown, from the address, as its place in the run from 1.
  const shownCount = result?.images.length ?? 0;
  const named = Number(address.params.get(IMAGE_PARAM) ?? "1");
  const shown = Number.isInteger(named) && named >= 1 && named <= shownCount ? named : 1;
  const shownImage = result?.images[shown - 1] ?? null;
  const shownResult = result ? findIndexedResult(result.answer.data, shown - 1) : null;
  const tokens = result?.answer.usage?.completion_tokens;

  const runImages = () => {
    if (!current.request) return;
    const same =
      images.length === ranImages.length &&
      images.every((image, at) => image.id === ranImages[at]?.id);
    if (!same) setRanImages(images);
    // New images make a request of their own, which runs as it is given.
    address.submit(same ? run.refetch : () => {});
  };

  const addFiles = async (files: FileList | null) => {
    if (!files) return;
    const read = await Promise.all(Array.from(files).map(readImageFile));
    const added = read.filter((image): image is ReadImage => image !== null);
    if (added.length > 0) setImages((held) => [...held, ...added]);
  };

  const apple = form.model === APPLE_OCR_READER;

  return (
    <WorkbenchPage
      title="Read image"
      description={READ_DESCRIPTION}
      samples={[
        {
          name: READ_SAMPLE.name,
          description: READ_SAMPLE.description,
          onSelect: () => {
            const sample = sampleInvoice();
            if (sample) setImages([sample]);
          },
        },
      ]}
      reset={{
        label: "Reset request",
        onSelect: () => {
          run.cancel();
          setImages([]);
          setRanImages([]);
          address.reset();
        },
      }}
      run={{ label: RUN, running: run.isFetching, needs: current.needs }}
      onRun={runImages}
      onCancel={run.cancel}
      missing={
        !loading && models.length === 0
          ? noModelNotice({
              kind: "reader",
              type: "reader",
              without: appleOcr.available
                ? `${APPLE_OCR_NAME} still reads the text of PNG and JPEG images on this server. Download a reader for fields and prompts, or enter the name of one the connection can run.`
                : undefined,
            })
          : null
      }
    >
      <WorkbenchRequest>
        <ConnectionField connection={connection} onChoose={run.cancel} />
        <ModelField
          label="Reader"
          help={
            apple
              ? "Reads the visible text of PNG and JPEG images on the Mac that runs this server. For descriptions of an image or questions about it, choose a vision model."
              : "The model reads each image, and a prompt guides a vision model that takes one."
          }
          value={form.model}
          models={models}
          loading={loading}
          extra={appleOcr.available ? [{ value: APPLE_OCR_READER, label: APPLE_OCR_NAME }] : []}
          onChange={(next) => {
            run.cancel();
            // A reader that needs a prompt has it filled in.
            set({ model: next, prompt: autoPrompt(next, form.prompt) });
          }}
        />
        {apple ? (
          <>
            <ChoiceField
              label="Recognition"
              help="Accurate reads more carefully. Fast answers sooner. The first request may take longer."
              value={form.level}
              options={[
                { value: "accurate", label: "Accurate" },
                { value: "fast", label: "Fast" },
              ]}
              onChange={(level) => set({ level: level as RecognitionLevel })}
            />
            <TextField
              label="Languages"
              help="Language codes, separated by commas: en-US, fr-FR."
              value={form.languages}
              onChange={(languages) => set({ languages })}
            />
          </>
        ) : (
          <>
            <TextField
              label="Prompt"
              help="Optional. Asks a vision model to extract text, describe the image, or answer a question about it."
              value={form.prompt}
              onChange={(prompt) => set({ prompt })}
            />
            <TextField
              label="Max tokens"
              help="Optional. The most tokens the reader writes for each image."
              numeric
              value={form.maxTokens}
              onChange={(maxTokens) => set({ maxTokens })}
            />
          </>
        )}
        <ImagesField
          images={images}
          accept={apple ? APPLE_OCR_TYPES.join(",") : "image/*"}
          kinds={apple ? "PNG and JPEG images." : "PNG, JPEG, WebP and other images."}
          onAdd={(files) => void addFiles(files)}
          onRemove={(id) => setImages((held) => held.filter((image) => image.id !== id))}
        />
      </WorkbenchRequest>
      <WorkbenchResult
        title="Text"
        before={
          addressed && ranImages.length === 0 ? readImagesMissing(addressed.images) : READ_BEFORE
        }
        summary={result && !nothing ? readSummary(result, model) : undefined}
        ran={
          result
            ? {
                count: { label: "Images", value: `${result.images.length}` },
                model,
                time: formatToolTime(result.took),
                more: [
                  ...(tokens !== undefined ? [{ label: "Output tokens", value: `${tokens}` }] : []),
                  ...(shownResult?.status ? [{ label: "Status", value: shownResult.status }] : []),
                ],
              }
            : undefined
        }
        empty={nothing ? READ_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to read these images",
                message: toolErrorMessage(READ_FAILURE, run.error),
                data: toolFailureData(run.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...views],
          hrefFor: (chosen) => address.viewHref(chosen, "text"),
        }}
        raw={{
          request: current.request ? readRawRequest(current.request, images) : null,
          response: result ? JSON.stringify(result.answer, null, 2) : null,
        }}
        parts={
          result && shownCount > 1
            ? {
                label: "Image",
                value: `${shown}`,
                options: result.images.map((_, at) => ({
                  value: `${at + 1}`,
                  label: `Image ${at + 1}`,
                })),
                hrefFor: (chosen) => address.shownHref(IMAGE_PARAM, chosen === "1" ? null : chosen),
              }
            : undefined
        }
        copy={
          result && !nothing && shownResult?.text
            ? { label: "Copy text", value: shownResult.text }
            : undefined
        }
      >
        {result && !nothing ? (
          <ReadOutput view={view} image={shownImage} result={shownResult} />
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** The images of the request: a place to drop them or choose them, and the list of those added. */
function ImagesField({
  images,
  accept,
  kinds,
  onAdd,
  onRemove,
}: {
  images: ReadImage[];
  accept: string;
  kinds: string;
  onAdd: (files: FileList | null) => void;
  onRemove: (id: string) => void;
}) {
  const listId = useId();
  return (
    <div className="flex w-full min-w-0 flex-col gap-2">
      <span className="text-sm font-medium" id={listId}>
        Images
      </span>
      <FileUpload
        label="Drop images here"
        description={`Or choose them from this computer. ${kinds}`}
        actionLabel="Choose images"
        accept={accept}
        multiple
        aria-labelledby={listId}
        onFilesChange={onAdd}
        // The same files can be chosen again after they are removed.
        onClick={(event) => {
          event.currentTarget.value = "";
        }}
      />
      {images.length > 0 ? (
        <ul aria-labelledby={listId} className="flex flex-col divide-y border-y">
          {images.map((image, at) => (
            <li key={image.id} className="flex min-w-0 items-center gap-3 py-2">
              <img
                src={image.dataUri}
                alt={image.name}
                className="h-12 w-16 shrink-0 border bg-muted object-contain"
              />
              <div className="flex min-w-0 flex-1 flex-col">
                <span className="truncate text-sm">{`Image ${at + 1}: ${image.name}`}</span>
                <span className="text-xs text-muted-foreground">{imageSize(image)}</span>
              </div>
              <Button
                type="button"
                variant="outline"
                size="sm"
                aria-label={`Remove ${image.name}`}
                onClick={() => onRemove(image.id)}
              >
                Remove
              </Button>
            </li>
          ))}
        </ul>
      ) : null}
    </div>
  );
}

/** What the reader found in the image shown, in the view chosen. */
function ReadOutput({
  view,
  image,
  result,
}: {
  view: string;
  image: ReadImage | null;
  result: ReadResult | null;
}) {
  if (view === "fields") {
    const fields = readFields(result);
    if (fields.length === 0) {
      return (
        <p className="text-sm text-muted-foreground">The reader found no fields in this image.</p>
      );
    }
    return (
      <RecordsTable
        label="Fields"
        rows={fields}
        rowKey={(row) => row.name}
        columns={[
          { header: "Field", cell: (row) => <span className="font-mono text-xs">{row.name}</span> },
          {
            header: "Value",
            cell: (row) => (
              <span className="block min-w-32 font-mono text-xs whitespace-pre-wrap [overflow-wrap:anywhere]">
                {row.value}
              </span>
            ),
          },
        ]}
      />
    );
  }
  if (view === "regions") {
    return <Regions image={image} regions={result?.regions ?? []} />;
  }
  const text = result?.text ?? "";
  return text.trim() ? (
    <p className="font-mono text-sm whitespace-pre-wrap [overflow-wrap:anywhere]">{text}</p>
  ) : (
    <p className="text-sm text-muted-foreground">{READ_IMAGE_EMPTY}</p>
  );
}

/** The regions the reader found, drawn as boxes over the image, and the same regions as a table. */
function Regions({ image, regions }: { image: ReadImage | null; regions: TextRegion[] }) {
  const switchId = useId();
  const [boxes, setBoxes] = useState(true);
  if (regions.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">The reader found no regions in this image.</p>
    );
  }
  const labels = regions.some((region) => region.label);
  const confidences = regions.some((region) => region.confidence !== undefined);
  const numbered = regions.map((region, at) => ({ region, number: at + 1 }));
  return (
    <div className="flex min-w-0 flex-col gap-3">
      {image ? (
        <>
          <div className="flex items-center gap-2">
            <Switch id={switchId} checked={boxes} onCheckedChange={setBoxes} />
            <Label htmlFor={switchId}>Show boxes</Label>
          </div>
          <figure className="flex min-w-0 flex-col gap-2">
            <div className="relative inline-block max-w-full self-start border bg-muted">
              <img src={image.dataUri} alt={image.name} className="block h-auto max-w-full" />
              {boxes
                ? numbered.map(({ region, number }) => {
                    const box = regionBox(region, image);
                    if (!box) return null;
                    return (
                      <span
                        key={number}
                        aria-hidden="true"
                        className="pointer-events-none absolute border-2 border-(--box)"
                        style={
                          {
                            "--box": `var(--chart-series-${((number - 1) % 6) + 1})`,
                            left: `${box.left}%`,
                            top: `${box.top}%`,
                            width: `${box.width}%`,
                            height: `${box.height}%`,
                          } as CSSProperties
                        }
                      >
                        <span className="absolute -top-4 -left-0.5 bg-(--box) px-1 font-mono text-[10px] leading-4 text-background">
                          {number}
                        </span>
                      </span>
                    );
                  })
                : null}
            </div>
            <figcaption className="text-xs text-muted-foreground">
              {`Each box is a region the reader found, numbered as in the table. Boxes are in pixels of the image, which is ${image.width} by ${image.height}.`}
            </figcaption>
          </figure>
        </>
      ) : null}
      <RecordsTable
        label="Regions"
        rows={numbered}
        rowKey={(row) => `${row.number}`}
        columns={[
          { header: "Region", cell: (row) => row.number },
          {
            header: "Text",
            cell: (row) => (
              <span className="block min-w-32 font-mono text-xs whitespace-pre-wrap [overflow-wrap:anywhere]">
                {row.region.text}
              </span>
            ),
          },
          ...(labels
            ? [
                {
                  header: "Label",
                  cell: (row: { region: TextRegion }) => row.region.label ?? "None",
                },
              ]
            : []),
          ...(confidences
            ? [
                {
                  header: "Confidence",
                  align: "end" as const,
                  cell: (row: { region: TextRegion }) =>
                    row.region.confidence === undefined
                      ? "None"
                      : `${(row.region.confidence * 100).toFixed(1)}%`,
                },
              ]
            : []),
          {
            header: "Box (px)",
            cell: (row) => <span className="font-mono text-xs">{formatBox(row.region)}</span>,
          },
        ]}
      />
    </div>
  );
}
