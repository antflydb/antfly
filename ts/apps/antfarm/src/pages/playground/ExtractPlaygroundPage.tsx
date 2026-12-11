import {
  Button,
  Input,
  Label,
  RadioGroup,
  RadioGroupItem,
  Switch,
  Textarea,
} from "@antfly/design-system";
import {
  FormField,
  HighlightedText,
  RecordsTable,
  RepeatingGroup,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { X } from "lucide-react";
import { useEffect, useId, useMemo, useState } from "react";
import { useNavigate } from "react-router-dom";
import { ChoiceField, TextField } from "@/components/fields";
import { ResultJson } from "@/components/result-json";
import {
  useToolConnection,
  useToolForm,
  useToolModels,
  useToolRun,
} from "@/hooks/use-model-playground";
import { readView } from "@/lib/explorers";
import {
  formatToolTime,
  startingModel,
  toolErrorMessage,
  toolFailureData,
} from "@/lib/model-playground";
import {
  DEFAULT_LOWEST,
  dataJson,
  dataRows,
  dataSummary,
  defaultExtractForm,
  EXTRACT_BEFORE,
  EXTRACT_DESCRIPTION,
  EXTRACT_EMPTY,
  EXTRACT_FAILURE,
  EXTRACT_PATH,
  EXTRACT_SAMPLES,
  EXTRACT_VIEWS,
  type ExtractDataRow,
  type ExtractEntity,
  type ExtractFieldType,
  type ExtractForm,
  type ExtractMode,
  type ExtractRun,
  type ExtractStructure,
  entitiesJson,
  entitiesSummary,
  extractField,
  extractParams,
  extractRequest,
  extractStructure,
  formatConfidence,
  formatPosition,
  foundEntities,
  foundStructures,
  instanceCount,
  LOWEST_PARAM,
  labelCounts,
  normalLabel,
  RUN_LABEL,
  ranEntities,
  readExtractForm,
  readLowest,
  readPartialExtractForm,
  runExtractTool,
  shownEntities,
  withSample,
} from "@/lib/playground/extract";
import { ConnectionField, ModelField, noModelNotice } from "./playground-parts";

const FIELD_TYPES = [
  { value: "str", label: "One value (str)" },
  { value: "list", label: "Several values (list)" },
];

/** Extract: entities found by label in a text, or a schema filled from it, by an extraction model. */
export function ExtractPlaygroundPage() {
  const connection = useToolConnection();
  const { models, loading } = useToolModels("extractor", "text");
  const address = useToolForm<ExtractForm>({
    tool: "extract",
    path: EXTRACT_PATH,
    read: readExtractForm,
    readPartial: readPartialExtractForm,
    write: extractParams,
    initial: defaultExtractForm,
    shown: [LOWEST_PARAM],
  });
  const navigate = useNavigate();
  const { form, ran, setForm } = address;
  const set = (patch: Partial<ExtractForm>) => setForm((held) => ({ ...held, ...patch }));

  // A form that names no model takes the first one listed.
  const offered = startingModel("", models);
  useEffect(() => {
    if (!offered) return;
    setForm((held) => (held.model ? held : { ...held, model: offered }));
  }, [offered, setForm]);

  const ranRequest = useMemo(() => (ran ? extractRequest(ran).request : null), [ran]);
  const run = useToolRun("extract", ranRequest, address.ranConnection, runExtractTool);
  const current = extractRequest(form);
  const view = readView(address.params, EXTRACT_VIEWS);
  const failed = run.isError && !run.isFetching;
  const result = run.result;
  const model = result ? result.answer.model || result.sent.model : "";

  const entities = result && ranEntities(result);
  const found = useMemo(
    () => (result && ranEntities(result) ? foundEntities(result) : []),
    [result]
  );
  // The lowest confidence shown filters the result without a run, and is kept in the address.
  const lowest = readLowest(address.params);
  const setLowest = (next: string) =>
    navigate(address.shownHref(LOWEST_PARAM, next === DEFAULT_LOWEST ? null : next), {
      replace: true,
      preventScrollReset: true,
    });
  const shown = useMemo(() => shownEntities(found, lowest), [found, lowest]);
  const rows = useMemo(() => (result && !ranEntities(result) ? dataRows(result) : []), [result]);
  const instances = result && !entities ? instanceCount(result) : 0;
  const nothing = !failed && !!result && (entities ? found.length === 0 : instances === 0);
  const resultMode: ExtractMode = result ? (entities ? "entities" : "structured") : form.mode;

  const runExtract = () => {
    if (!current.request) return;
    address.submit(run.refetch);
  };

  return (
    <WorkbenchPage
      title="Extract"
      description={EXTRACT_DESCRIPTION}
      samples={EXTRACT_SAMPLES.map((sample) => ({
        name: sample.name,
        description: sample.description,
        onSelect: () => setForm((held) => withSample(held, sample)),
      }))}
      reset={{
        label: "Reset request",
        onSelect: () => {
          run.cancel();
          address.reset();
        },
      }}
      run={{ label: RUN_LABEL[form.mode], running: run.isFetching, needs: current.needs }}
      onRun={runExtract}
      onCancel={run.cancel}
      missing={
        !loading && models.length === 0
          ? noModelNotice({ kind: "extraction", type: "extractor" })
          : null
      }
    >
      <WorkbenchRequest>
        <ConnectionField connection={connection} onChoose={run.cancel} />
        <ModelField
          label="Extraction model"
          help="The model reads the text and finds what the labels or the schema name. Choose one the connection lists, or enter the name of another it can run."
          value={form.model}
          models={models}
          loading={loading}
          typed
          onChange={(chosen) => {
            run.cancel();
            set({ model: chosen });
          }}
        />
        <ModeField mode={form.mode} onChange={(mode) => set({ mode })} />
        <TextInput text={form.text} onChange={(text) => set({ text })} />
        {form.mode === "entities" ? (
          <LabelsField labels={form.labels} onChange={(labels) => set({ labels })} />
        ) : (
          <>
            <SchemaField
              structures={form.structures}
              onChange={(structures) => set({ structures })}
            />
            <TextField
              label="Threshold"
              help="The lowest confidence, in percent, at which the model keeps a value."
              numeric
              value={form.threshold}
              onChange={(threshold) => set({ threshold })}
            />
            <div className="flex flex-wrap gap-x-6 gap-y-3">
              <SwitchField
                label="Include confidence"
                checked={form.confidence}
                onChange={(confidence) => set({ confidence })}
              />
              <SwitchField
                label="Include spans"
                checked={form.spans}
                onChange={(spans) => set({ spans })}
              />
            </div>
          </>
        )}
      </WorkbenchRequest>
      <WorkbenchResult
        title={resultMode === "entities" ? "Entities" : "Data"}
        before={EXTRACT_BEFORE[form.mode]}
        summary={
          result && !nothing
            ? entities
              ? entitiesSummary(shown.length, found.length, model)
              : dataSummary(instances, model)
            : undefined
        }
        ran={
          result
            ? {
                count: entities
                  ? {
                      label: "Entities",
                      value:
                        shown.length === found.length
                          ? `${found.length}`
                          : `${shown.length} of ${found.length}`,
                    }
                  : { label: "Instances", value: `${instances}` },
                model,
                time: formatToolTime(result.took),
              }
            : undefined
        }
        empty={nothing ? EXTRACT_EMPTY[resultMode] : null}
        error={
          failed
            ? {
                title: "Unable to extract from this text",
                message: toolErrorMessage(EXTRACT_FAILURE, run.error),
                data: toolFailureData(run.error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...EXTRACT_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "text"),
        }}
        raw={{
          request: current.request ? JSON.stringify(current.request, null, 2) : null,
          response: result ? JSON.stringify(result.answer, null, 2) : null,
        }}
        refine={
          entities && found.length > 0 ? (
            <LowestField lowest={lowest} onChange={setLowest} />
          ) : undefined
        }
        copy={
          result && !nothing
            ? entities
              ? { label: "Copy entities", value: entitiesJson(shown) }
              : { label: "Copy data", value: dataJson(result) }
            : undefined
        }
      >
        {result && !nothing ? (
          entities ? (
            <EntitiesResult run={result} found={found} shown={shown} view={view} />
          ) : (
            <DataResult run={result} rows={rows} view={view} />
          )
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

// The request.

function ModeField({
  mode,
  onChange,
}: {
  mode: ExtractMode;
  onChange: (mode: ExtractMode) => void;
}) {
  const id = useId();
  return (
    <div className="flex w-full flex-col gap-2">
      <span id={id} className="text-sm font-medium">
        Extract
      </span>
      <RadioGroup
        aria-labelledby={id}
        value={mode}
        onValueChange={(value) => onChange(value as ExtractMode)}
        className="flex flex-wrap gap-x-6 gap-y-2"
      >
        <div className="flex items-center gap-2">
          <RadioGroupItem id={`${id}-entities`} value="entities" />
          <Label htmlFor={`${id}-entities`}>Entities</Label>
        </div>
        <div className="flex items-center gap-2">
          <RadioGroupItem id={`${id}-structured`} value="structured" />
          <Label htmlFor={`${id}-structured`}>Structured data</Label>
        </div>
      </RadioGroup>
    </div>
  );
}

function TextInput({ text, onChange }: { text: string; onChange: (text: string) => void }) {
  const helpId = useId();
  return (
    <FormField label="Text" className="w-full">
      {(control) => (
        <>
          <Textarea
            {...control}
            aria-describedby={helpId}
            className="min-h-48 font-mono text-sm"
            value={text}
            onChange={(event) => onChange(event.target.value)}
          />
          <p id={helpId} className="text-xs text-muted-foreground">
            {`${text.length} ${text.length === 1 ? "character" : "characters"}`}
          </p>
        </>
      )}
    </FormField>
  );
}

function LabelsField({
  labels,
  onChange,
}: {
  labels: string[];
  onChange: (labels: string[]) => void;
}) {
  const [typed, setTyped] = useState("");
  const listId = useId();
  const add = () => {
    const label = normalLabel(typed);
    if (!label) return;
    if (!labels.includes(label)) onChange([...labels, label]);
    setTyped("");
  };
  return (
    <div className="flex w-full flex-col gap-2">
      <span id={listId} className="text-sm font-medium">
        Entity labels
      </span>
      {labels.length > 0 ? (
        <ul aria-labelledby={listId} className="flex flex-wrap gap-2">
          {labels.map((label) => (
            <li key={label}>
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => onChange(labels.filter((held) => held !== label))}
              >
                <span className="sr-only">Remove label </span>
                {label}
                <X aria-hidden="true" />
              </Button>
            </li>
          ))}
        </ul>
      ) : (
        <p className="text-sm text-muted-foreground">No labels yet.</p>
      )}
      <div className="flex flex-wrap items-end gap-2">
        <FormField label="New label" className="min-w-0 flex-[1_1_12rem]">
          {(control) => (
            <Input
              {...control}
              autoComplete="off"
              value={typed}
              onChange={(event) => setTyped(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter" && !event.metaKey && !event.ctrlKey) {
                  event.preventDefault();
                  add();
                }
              }}
            />
          )}
        </FormField>
        <Button type="button" variant="outline" disabled={!normalLabel(typed)} onClick={add}>
          Add label
        </Button>
      </div>
      <p className="text-xs text-muted-foreground">
        The model looks for an entity of each label, which can be any word. Select a label to remove
        it.
      </p>
    </div>
  );
}

function SchemaField({
  structures,
  onChange,
}: {
  structures: ExtractStructure[];
  onChange: (structures: ExtractStructure[]) => void;
}) {
  const change = (id: string, patch: Partial<ExtractStructure>) =>
    onChange(
      structures.map((structure) => (structure.id === id ? { ...structure, ...patch } : structure))
    );
  return (
    <div className="flex w-full flex-col gap-2">
      <span className="text-sm font-medium">Schema</span>
      <RepeatingGroup
        label="Structures"
        noun="structure"
        items={structures}
        itemKey={(structure) => structure.id}
        itemName={(structure, at) => structure.name || `Structure ${at + 1}`}
        onAdd={() => onChange([...structures, extractStructure()])}
        onRemove={(at) => onChange(structures.filter((_, index) => index !== at))}
        min={1}
      >
        {(structure) => (
          <div className="flex w-full min-w-0 flex-col gap-3 border-l pl-3">
            <TextField
              label="Structure name"
              value={structure.name}
              onChange={(name) => change(structure.id, { name })}
            />
            <RepeatingGroup
              label={`Fields of ${structure.name || "this structure"}`}
              noun="field"
              items={structure.fields}
              itemKey={(field) => field.id}
              itemName={(field, at) => field.name || `Field ${at + 1}`}
              onAdd={() => change(structure.id, { fields: [...structure.fields, extractField()] })}
              onRemove={(at) =>
                change(structure.id, {
                  fields: structure.fields.filter((_, index) => index !== at),
                })
              }
              min={1}
            >
              {(field) => (
                <>
                  <div className="min-w-0 flex-[1_1_10rem]">
                    <TextField
                      label="Field name"
                      value={field.name}
                      onChange={(name) =>
                        change(structure.id, {
                          fields: structure.fields.map((held) =>
                            held.id === field.id ? { ...held, name } : held
                          ),
                        })
                      }
                    />
                  </div>
                  <div className="min-w-0 flex-[1_1_10rem]">
                    <ChoiceField
                      label="Type"
                      value={field.type}
                      options={FIELD_TYPES}
                      onChange={(type) =>
                        change(structure.id, {
                          fields: structure.fields.map((held) =>
                            held.id === field.id
                              ? { ...held, type: type as ExtractFieldType }
                              : held
                          ),
                        })
                      }
                    />
                  </div>
                </>
              )}
            </RepeatingGroup>
          </div>
        )}
      </RepeatingGroup>
      <p className="text-xs text-muted-foreground">
        Each structure is a kind of record the model fills from the text, once for each it finds. A
        field holds one value, or a list of several.
      </p>
    </div>
  );
}

function SwitchField({
  label,
  checked,
  onChange,
}: {
  label: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
}) {
  const id = useId();
  return (
    <div className="flex items-center gap-2">
      <Switch id={id} checked={checked} onCheckedChange={onChange} />
      <Label htmlFor={id}>{label}</Label>
    </div>
  );
}

function LowestField({ lowest, onChange }: { lowest: string; onChange: (lowest: string) => void }) {
  const helpId = useId();
  return (
    <FormField label="Lowest confidence shown" className="w-56">
      {(control) => (
        <>
          <div className="flex items-center gap-2">
            <Input
              {...control}
              aria-describedby={helpId}
              type="number"
              min={0}
              max={100}
              step={5}
              className="w-24"
              value={lowest}
              onChange={(event) => onChange(event.target.value)}
            />
            <span className="text-sm text-muted-foreground">%</span>
          </div>
          <p id={helpId} className="text-xs text-muted-foreground">
            Filters the entities shown without a run.
          </p>
        </>
      )}
    </FormField>
  );
}

// The result.

function EntityTable({ entities }: { entities: ExtractEntity[] }) {
  return (
    <RecordsTable<ExtractEntity>
      label="Entities found"
      rows={entities}
      rowKey={(entity) => `${entity.start}-${entity.end}-${entity.label}`}
      columns={[
        { header: "Entity", cell: (entity) => <span className="font-mono">{entity.text}</span> },
        { header: "Label", cell: (entity) => entity.label },
        {
          header: "Confidence",
          align: "end",
          cell: (entity) => <span className="tabular-nums">{formatConfidence(entity.score)}</span>,
        },
        {
          header: "Position",
          align: "end",
          cell: (entity) => (
            <span className="tabular-nums text-muted-foreground">
              {formatPosition(entity.start, entity.end)}
            </span>
          ),
        },
      ]}
    />
  );
}

function EntitiesResult({
  run,
  found,
  shown,
  view,
}: {
  run: ExtractRun;
  found: ExtractEntity[];
  shown: ExtractEntity[];
  view: string;
}) {
  if (shown.length === 0) {
    return (
      <p className="text-sm text-muted-foreground">
        {`No entity reaches the lowest confidence shown. Lower it to see the ${found.length} the model found.`}
      </p>
    );
  }
  if (view === "json") {
    return <ResultJson value={entitiesJson(shown)} label="Entities as JSON" />;
  }
  if (view === "table") return <EntityTable entities={shown} />;
  const counts = labelCounts(shown);
  return (
    <div className="flex min-w-0 flex-col gap-4">
      <HighlightedText
        text={run.sent.inputs[0]?.content ?? ""}
        noun="entity"
        spans={shown.map((entity) => ({
          start: entity.start,
          end: entity.end,
          label: entity.label,
        }))}
      />
      <p className="text-sm text-muted-foreground">
        {`By label: ${counts.map(({ label, count }) => `${label} ${count}`).join(", ")}.`}
      </p>
      <EntityTable entities={shown} />
    </div>
  );
}

function DataTable({ rows }: { rows: ExtractDataRow[] }) {
  const scored = rows.some((row) => row.score !== undefined);
  const placed = rows.some((row) => row.start !== undefined && row.end !== undefined);
  return (
    <RecordsTable<ExtractDataRow>
      label="Values found"
      rows={rows}
      rowKey={(row) => `${row.structure}-${row.instance}-${row.field}-${row.value}-${row.start}`}
      columns={[
        { header: "Structure", cell: (row) => row.structure },
        { header: "Instance", align: "end", cell: (row) => row.instance },
        { header: "Field", cell: (row) => row.field },
        { header: "Value", cell: (row) => <span className="font-mono">{row.value}</span> },
        ...(scored
          ? [
              {
                header: "Confidence",
                align: "end" as const,
                cell: (row: ExtractDataRow) => (
                  <span className="tabular-nums">
                    {row.score === undefined ? "" : formatConfidence(row.score)}
                  </span>
                ),
              },
            ]
          : []),
        ...(placed
          ? [
              {
                header: "Position",
                align: "end" as const,
                cell: (row: ExtractDataRow) => (
                  <span className="tabular-nums text-muted-foreground">
                    {row.start === undefined || row.end === undefined
                      ? ""
                      : formatPosition(row.start, row.end)}
                  </span>
                ),
              },
            ]
          : []),
      ]}
    />
  );
}

function DataResult({
  run,
  rows,
  view,
}: {
  run: ExtractRun;
  rows: ExtractDataRow[];
  view: string;
}) {
  if (view === "json") {
    return <ResultJson value={dataJson(run)} label="Data as JSON" />;
  }
  if (view === "table") return <DataTable rows={rows} />;
  const placed = rows.filter((row) => row.start !== undefined && row.end !== undefined);
  return (
    <div className="flex min-w-0 flex-col gap-6">
      {placed.length > 0 ? (
        <HighlightedText
          text={run.sent.inputs[0]?.content ?? ""}
          noun="value"
          spans={placed.map((row) => ({
            start: row.start ?? 0,
            end: row.end ?? 0,
            label: `${row.structure} ${row.field}`,
          }))}
        />
      ) : null}
      {foundStructures(run).map((structure) => (
        <section key={structure.name} className="flex min-w-0 flex-col gap-2">
          <h3 className="text-sm font-medium">{structure.name}</h3>
          {structure.instances.length === 0 ? (
            <p className="text-sm text-muted-foreground">The model found none.</p>
          ) : (
            <ol className="flex flex-col divide-y rounded-md border">
              {structure.instances.map((instance, at) => (
                <li
                  // biome-ignore lint/suspicious/noArrayIndexKey: the instances of one result keep their order
                  key={at}
                  className="flex flex-col gap-1 p-3"
                  aria-label={`${structure.name} ${at + 1}`}
                >
                  <dl className="grid grid-cols-[minmax(6rem,auto)_1fr] gap-x-4 gap-y-1 text-sm">
                    {structure.fields.map((field) => (
                      <div key={field} className="contents">
                        <dt className="text-muted-foreground">{field}</dt>
                        <dd className="min-w-0 font-mono break-words">
                          {(instance[field] ?? []).length === 0 ? (
                            <span className="text-muted-foreground">Not found</span>
                          ) : (
                            (instance[field] ?? []).map((value, index) => (
                              <span key={`${value.value}-${value.start ?? index}`}>
                                {index > 0 ? ", " : ""}
                                {value.value}
                                {value.score !== undefined ? (
                                  <span className="ml-1 text-muted-foreground">
                                    {`(${formatConfidence(value.score)})`}
                                  </span>
                                ) : null}
                                {value.start !== undefined && value.end !== undefined ? (
                                  <span className="ml-1 text-muted-foreground">
                                    {`at ${formatPosition(value.start, value.end)}`}
                                  </span>
                                ) : null}
                              </span>
                            ))
                          )}
                        </dd>
                      </div>
                    ))}
                  </dl>
                </li>
              ))}
            </ol>
          )}
        </section>
      ))}
    </div>
  );
}
