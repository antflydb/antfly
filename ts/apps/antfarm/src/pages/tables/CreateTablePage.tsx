import { Input, Label, RadioGroup, RadioGroupItem, toast } from "@antfly/design-system";
import { CodeValue, CreatePage, RepeatingGroup, Step } from "@antfly/design-system/console";
import { type CreateIndexRequest, timeSeriesTable } from "@antfly/sdk";
import { zodResolver } from "@hookform/resolvers/zod";
import { useId, useMemo, useState } from "react";
import { FormProvider, useFieldArray, useForm } from "react-hook-form";
import { useNavigate } from "react-router-dom";
import { z } from "zod";
import IndexForm from "@/components/IndexForm";
import { useAuth } from "@/hooks/use-auth";
import { useCreateTable } from "@/hooks/use-tables";
import { createIndexArguments } from "@/lib/create-index";
import { indexNameError } from "@/lib/indexes";
import { schemaFieldNames } from "@/lib/table-schema";
import {
  type CreateTableRequest,
  createTableUnavailable,
  TABLE_NAME_RULE,
  TABLES_PATH,
  tableErrorMessage,
  tableNameError,
  tablePath,
} from "@/lib/tables";
import { SchemaFields, useSchemaEditor } from "./schema-editor";

const DESCRIPTION =
  "A table holds your documents and the indexes that search them. Start from an empty table, or from one shaped for readings over time.";

const vectorIndexSchema = z.object({
  name: z.string().trim().min(1, "Enter an index name."),
  type: z.literal("embeddings"),
  sourceType: z.enum(["field", "template"]),
  field: z.string().optional(),
  template: z.string().optional(),
  dimension: z.coerce.number().optional(),
  embedder: z.object({
    provider: z.enum(["ollama", "gemini", "openai", "bedrock", "mock"]),
    model: z.string().trim().min(1, "Enter a model."),
    api_key: z.string().optional(),
    url: z.string().optional(),
    aws_access_key_id: z.string().optional(),
    aws_secret_access_key: z.string().optional(),
    region: z.string().optional(),
  }),
});

const indexesSchema = z.object({ indexes: z.array(vectorIndexSchema) });
type IndexesInput = z.input<typeof indexesSchema>;
type IndexesOutput = z.output<typeof indexesSchema>;

/** The indexes of the form, as the create request takes them: by name, without the name inside. */
export function tableIndexRequests(
  indexes: IndexesOutput["indexes"]
): Record<string, CreateIndexRequest> {
  const requests: Record<string, CreateIndexRequest> = {};
  for (const index of indexes) {
    const { sourceType, field, template, ...rest } = index;
    const { indexName, request } = createIndexArguments({
      ...rest,
      dimension: rest.dimension || 0,
      ...(sourceType === "field" ? { field } : { template }),
    } as Parameters<typeof createIndexArguments>[0]);
    requests[indexName] = request;
  }
  return requests;
}

/** What is wrong with the indexes of the form, as one sentence, or null. */
function indexesProblem(indexes: IndexesInput["indexes"]): string | null {
  const names = new Set<string>();
  for (const index of indexes) {
    const nameError = indexNameError(index.name ?? "");
    if (nameError) return nameError;
    const name = (index.name ?? "").trim();
    if (names.has(name)) return `Two indexes are named "${name}". Rename one.`;
    names.add(name);
    if (!index.embedder?.model?.trim()) return `Enter a model for the index "${name}".`;
    if (index.sourceType === "field" && !index.field?.trim()) {
      return `Enter the field the index "${name}" embeds.`;
    }
    if (index.sourceType === "template" && !index.template?.trim()) {
      return `Enter the template the index "${name}" embeds.`;
    }
  }
  return null;
}

type Start = "empty" | "time-series";

/** Create table: a new table, empty or shaped for readings over time. */
export function CreateTablePage() {
  const navigate = useNavigate();
  const { hasPermission } = useAuth();
  const createTable = useCreateTable();
  const emptyId = useId();
  const timeSeriesId = useId();
  const nameId = useId();
  const nameHelpId = useId();
  const shardsId = useId();
  const timestampId = useId();
  const dimensionId = useId();
  const measurementId = useId();
  const retentionId = useId();

  const [start, setStart] = useState<Start>("empty");
  const [name, setName] = useState("");
  const [shards, setShards] = useState("1");
  const [timestamp, setTimestamp] = useState("observed_at");
  const [dimension, setDimension] = useState("device_id");
  const [measurement, setMeasurement] = useState("temperature");
  const [retention, setRetention] = useState("7d");
  const [showErrors, setShowErrors] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const editor = useSchemaEditor(null);
  const indexesForm = useForm<IndexesInput, unknown, IndexesOutput>({
    resolver: zodResolver(indexesSchema),
    defaultValues: { indexes: [] },
  });
  const indexes = useFieldArray({ control: indexesForm.control, name: "indexes" });
  const indexValues = indexesForm.watch("indexes");

  const tableName = name.trim();
  const nameError = tableNameError(name);
  const shardCount = Number(shards);
  const shardsError =
    Number.isInteger(shardCount) && shardCount >= 1
      ? null
      : "Enter a whole number of shards, 1 or more.";

  // The table a time-series start makes, or why its fields cannot be used.
  const preset = useMemo((): { request?: CreateTableRequest; problem?: string } => {
    if (start !== "time-series") return {};
    try {
      return {
        request: timeSeriesTable({
          timestamp: timestamp.trim(),
          dimensions: [dimension.trim()],
          measurements: [measurement.trim()],
          retention: retention.trim() || undefined,
          numShards: shardsError ? 1 : shardCount,
        }),
      };
    } catch {
      return {
        problem:
          "Give the timestamp, the dimension and the measurement three different names, of letters, numbers and underscores, and a retention such as 7d.",
      };
    }
  }, [start, timestamp, dimension, measurement, retention, shardCount, shardsError]);

  const needs =
    nameError ??
    (start === "time-series"
      ? (preset.problem ?? null)
      : (editor.problem ?? indexesProblem(indexValues ?? []))) ??
    shardsError;

  const submit = async () => {
    setError(null);
    let request: CreateTableRequest;
    if (start === "time-series") {
      if (!preset.request) return;
      request = preset.request;
    } else {
      if (!editor.schema) return;
      let parsed: IndexesOutput;
      try {
        parsed = indexesSchema.parse(indexesForm.getValues());
      } catch {
        void indexesForm.trigger();
        return;
      }
      const hasTypes = Object.keys(editor.schema.document_schemas ?? {}).length > 0;
      const indexRequests = tableIndexRequests(parsed.indexes);
      request = {
        num_shards: shardCount,
        ...(hasTypes ? { schema: editor.schema } : {}),
        ...(Object.keys(indexRequests).length > 0 ? { indexes: indexRequests } : {}),
      };
    }
    try {
      await createTable.mutateAsync({ name: tableName, request });
      toast.success("Table created");
      navigate(tablePath(tableName));
    } catch (cause) {
      setError(tableErrorMessage("create", cause));
    }
  };

  const afterName = nameError !== null;

  return (
    <FormProvider {...indexesForm}>
      <CreatePage
        title="Create table"
        description={DESCRIPTION}
        cancelHref={TABLES_PATH}
        submit={{
          label: "Create table",
          pending: createTable.isPending,
          needs,
          unavailableReason: createTableUnavailable(hasPermission),
        }}
        onSubmit={() => void submit()}
        onIncomplete={() => setShowErrors(true)}
        error={error}
      >
        <Step title="Start from" description="What the table is shaped for.">
          <RadioGroup
            value={start}
            onValueChange={(value) => setStart(value as Start)}
            aria-label="Start from"
            className="flex flex-col gap-3"
          >
            <div className="flex items-start gap-3">
              <RadioGroupItem id={emptyId} value="empty" className="mt-0.5" />
              <div className="flex flex-col gap-0.5">
                <Label htmlFor={emptyId}>An empty table</Label>
                <p className="text-sm text-muted-foreground">
                  You describe its document types and its indexes, or leave both for later.
                </p>
              </div>
            </div>
            <div className="flex items-start gap-3">
              <RadioGroupItem id={timeSeriesId} value="time-series" className="mt-0.5" />
              <div className="flex flex-col gap-0.5">
                <Label htmlFor={timeSeriesId}>A time-series table</Label>
                <p className="text-sm text-muted-foreground">
                  For readings over time. It has a timestamp, a dimension and a measurement, and
                  indexes that add readings up in five-minute steps.
                </p>
              </div>
            </div>
          </RadioGroup>
        </Step>

        <Step title="Name" description="What the table is called in searches and in the API.">
          <div className="flex max-w-md flex-col gap-1.5">
            <Label htmlFor={nameId}>Table name</Label>
            <Input
              id={nameId}
              name="table-name"
              className="font-mono"
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              value={name}
              onChange={(event) => setName(event.target.value)}
              onBlur={() => setShowErrors(true)}
              aria-invalid={showErrors && nameError ? true : undefined}
              aria-describedby={nameHelpId}
            />
            <p
              id={nameHelpId}
              className={
                showErrors && nameError
                  ? "text-sm text-destructive"
                  : "text-sm text-muted-foreground"
              }
            >
              {showErrors && nameError ? nameError : TABLE_NAME_RULE}
            </p>
          </div>
        </Step>

        {start === "time-series" ? (
          <Step
            title="Time series"
            description="The fields of a reading. Raw readings older than the retention are removed, with what they added to the totals."
            inactive={afterName}
          >
            <div className="flex max-w-md flex-col gap-1.5">
              <Label htmlFor={timestampId}>Timestamp field</Label>
              <Input
                id={timestampId}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                value={timestamp}
                onChange={(event) => setTimestamp(event.target.value)}
              />
            </div>
            <div className="flex max-w-md flex-col gap-1.5">
              <Label htmlFor={dimensionId}>Dimension</Label>
              <Input
                id={dimensionId}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                value={dimension}
                onChange={(event) => setDimension(event.target.value)}
              />
            </div>
            <div className="flex max-w-md flex-col gap-1.5">
              <Label htmlFor={measurementId}>Measurement</Label>
              <Input
                id={measurementId}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                value={measurement}
                onChange={(event) => setMeasurement(event.target.value)}
              />
            </div>
            <div className="flex max-w-md flex-col gap-1.5">
              <Label htmlFor={retentionId}>Raw retention</Label>
              <Input
                id={retentionId}
                className="font-mono"
                autoComplete="off"
                spellCheck={false}
                value={retention}
                onChange={(event) => setRetention(event.target.value)}
              />
              <p className="text-sm text-muted-foreground">
                How long raw readings are kept, such as 7d. Leave it empty to keep them.
              </p>
            </div>
            {preset.problem ? (
              <p role="alert" className="max-w-2xl text-sm text-destructive">
                {preset.problem}
              </p>
            ) : preset.request ? (
              <div className="flex flex-col gap-1.5">
                <p className="text-sm font-medium">Generated schema and indexes</p>
                <CodeValue
                  label="generated schema and indexes"
                  value={JSON.stringify(preset.request, null, 2)}
                />
              </div>
            ) : null}
          </Step>
        ) : (
          <>
            <Step
              title="Schema"
              description="The document types the table holds, and how the fields of each are indexed. A table without a schema indexes each document as it finds it."
              inactive={afterName}
            >
              <SchemaFields editor={editor} />
            </Step>
            <Step
              title="Indexes"
              description="Vector indexes to build with the table. This step is optional: every table has a full-text index, and indexes can be added later."
              inactive={afterName}
            >
              <RepeatingGroup
                label="Indexes"
                noun="index"
                items={indexes.fields}
                itemKey={(index) => index.id}
                itemName={(_index, at) => indexValues?.[at]?.name?.trim() || `index ${at + 1}`}
                onAdd={() =>
                  indexes.append({
                    name: "",
                    type: "embeddings",
                    sourceType: "field",
                    field: "",
                    dimension: 0,
                    embedder: { provider: "ollama", model: "all-minilm" },
                  })
                }
                onRemove={(at) => indexes.remove(at)}
              >
                {(_index, at) => (
                  <div className="flex w-full max-w-2xl flex-col gap-4">
                    <IndexForm
                      fieldPrefix={`indexes.${at}`}
                      schemaFields={schemaFieldNames(editor.schema)}
                    />
                  </div>
                )}
              </RepeatingGroup>
            </Step>
          </>
        )}

        <Step
          title="Advanced"
          description="How the table is spread over the cluster."
          inactive={afterName}
        >
          <div className="flex max-w-md flex-col gap-1.5">
            <Label htmlFor={shardsId}>Number of shards</Label>
            <Input
              id={shardsId}
              type="number"
              min={1}
              step={1}
              inputMode="numeric"
              value={shards}
              onChange={(event) => setShards(event.target.value)}
              aria-invalid={shardsError ? true : undefined}
            />
            <p
              className={shardsError ? "text-sm text-destructive" : "text-sm text-muted-foreground"}
            >
              {shardsError ??
                "A shard is one part of the table. One is enough until the table outgrows a node."}
            </p>
          </div>
        </Step>
      </CreatePage>
    </FormProvider>
  );
}
