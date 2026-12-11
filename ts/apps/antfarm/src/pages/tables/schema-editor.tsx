import {
  Button,
  Checkbox,
  Input,
  Label,
  MultiSelect,
  MultiSelectContent,
  MultiSelectItem,
  MultiSelectTrigger,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Textarea,
} from "@antfly/design-system";
import { JsonEditable, RepeatingGroup } from "@antfly/design-system/console";
import type { AntflyType, TableSchema } from "@antfly/sdk";
import { type ReactNode, useCallback, useId, useMemo, useState } from "react";
import {
  addDetectedFields,
  documentsFromText,
  FIELD_TYPES,
  type FieldType,
  INDEX_TYPES,
  newDocumentType,
  newField,
  parseSchemaJson,
  type SchemaDocumentType,
  type SchemaField,
  type SchemaForm,
  schemaFormError,
  schemaFormFromSchema,
  schemaFromForm,
  schemaJson,
  searchableTogether,
} from "@/lib/table-schema";

/** The value of the default type's select that stands for no default. */
const NO_DEFAULT = "__none__";

function withoutVersion(schema: unknown): unknown {
  if (typeof schema !== "object" || schema === null || Array.isArray(schema)) return schema;
  const { version: _version, ...rest } = schema as Record<string, unknown>;
  return rest;
}

/** A value as text that reads the same whatever order its keys are in. */
function canonical(value: unknown): string {
  return JSON.stringify(value, (_key, inner: unknown) =>
    typeof inner === "object" && inner !== null && !Array.isArray(inner)
      ? Object.fromEntries(
          Object.entries(inner as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b))
        )
      : inner
  );
}

interface EditorState {
  form: SchemaForm;
  /** True while the schema is shown as JSON. */
  editing: boolean;
  json: string;
  refused: string | null;
  /** What the schema read as when the editor was last given one. */
  saved: string;
}

function stateFor(schema: unknown): EditorState {
  const read = schemaFormFromSchema(schema);
  if (read.form) {
    const value = schemaFromForm(read.form);
    return {
      form: read.form,
      editing: false,
      json: schemaJson(value),
      refused: null,
      saved: canonical(value),
    };
  }
  // A schema the form cannot show is edited as JSON.
  const value = withoutVersion(schema);
  return {
    form: { defaultType: "", types: [], rest: {} },
    editing: true,
    json: schemaJson(value),
    refused: null,
    saved: canonical(value),
  };
}

export interface SchemaEditor {
  form: SchemaForm;
  setForm: (form: SchemaForm) => void;
  /** The schema as it stands, or null while it cannot be used. */
  schema: TableSchema | null;
  /** Why the schema cannot be used as it stands, as one sentence, or null. */
  problem: string | null;
  /** True when the schema differs from the one the editor was given. */
  dirty: boolean;
  /** Takes a schema as the saved one, after it was saved or loaded again. */
  reset: (schema: unknown) => void;
  /** What `JsonEditable` needs to show the same schema as JSON. */
  json: {
    editing: boolean;
    onEditingChange: (editing: boolean) => void;
    json: string;
    onJsonChange: (json: string) => void;
    refused: string | null;
    error: string | null;
  };
}

/**
 * A schema being edited, as a form or as JSON. Both hold the same schema, and
 * switching back to the form is refused when the JSON holds something the
 * form cannot show.
 */
export function useSchemaEditor(initial: unknown): SchemaEditor {
  const [state, setState] = useState<EditorState>(() => stateFor(initial));

  const parsed = useMemo(
    () => (state.editing ? parseSchemaJson(state.json) : null),
    [state.editing, state.json]
  );
  const formProblem = state.editing ? null : schemaFormError(state.form);
  const schema = state.editing
    ? (parsed?.schema ?? null)
    : formProblem
      ? null
      : schemaFromForm(state.form);
  const problem = state.editing ? (parsed?.error ?? null) : formProblem;

  const setForm = useCallback((form: SchemaForm) => setState((s) => ({ ...s, form })), []);
  const reset = useCallback((next: unknown) => setState(stateFor(next)), []);

  const onEditingChange = useCallback((editing: boolean) => {
    setState((current) => {
      if (editing) {
        return {
          ...current,
          editing: true,
          refused: null,
          json: schemaJson(schemaFromForm(current.form)),
        };
      }
      const read = parseSchemaJson(current.json);
      if (read.error) return { ...current, refused: "Fix the JSON before switching to the form." };
      const formed = schemaFormFromSchema(read.schema);
      if (!formed.form) return { ...current, refused: formed.refused };
      return { ...current, editing: false, refused: null, form: formed.form };
    });
  }, []);
  const onJsonChange = useCallback(
    (json: string) => setState((current) => ({ ...current, json, refused: null })),
    []
  );

  return {
    form: state.form,
    setForm,
    schema,
    problem,
    dirty: schema === null ? true : canonical(schema) !== state.saved,
    reset,
    json: {
      editing: state.editing,
      onEditingChange,
      json: state.json,
      onJsonChange,
      refused: state.refused,
      error: state.editing ? (parsed?.error ?? null) : null,
    },
  };
}

function FieldRow({
  field,
  onChange,
  disabled,
}: {
  field: SchemaField;
  onChange: (field: SchemaField) => void;
  disabled?: boolean;
}) {
  const nameId = useId();
  const typeId = useId();
  const indexedAsId = useId();
  const descriptionId = useId();
  const indexedId = useId();
  return (
    <>
      <div className="flex w-full flex-col gap-1.5 sm:w-44">
        <Label htmlFor={nameId}>Field name</Label>
        <Input
          id={nameId}
          value={field.name}
          autoComplete="off"
          autoCapitalize="none"
          spellCheck={false}
          disabled={disabled}
          onChange={(event) => onChange({ ...field, name: event.target.value })}
        />
      </div>
      <div className="flex w-full flex-col gap-1.5 sm:w-32">
        <Label htmlFor={typeId}>Type</Label>
        <Select
          value={field.type}
          disabled={disabled}
          onValueChange={(type) => onChange({ ...field, type: type as FieldType })}
        >
          <SelectTrigger id={typeId} className="w-full">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {FIELD_TYPES.map((type) => (
              <SelectItem key={type.value} value={type.value}>
                {type.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>
      <div className="flex w-full flex-col gap-1.5 sm:w-56">
        <Label htmlFor={indexedAsId}>Indexed as</Label>
        <MultiSelect
          value={field.indexTypes}
          onValueChange={(indexTypes) =>
            onChange({ ...field, indexTypes: indexTypes as AntflyType[] })
          }
        >
          <MultiSelectTrigger
            id={indexedAsId}
            placeholder="Chosen by Antfly"
            disabled={disabled || !field.indexed}
          >
            {field.indexTypes.length > 0
              ? field.indexTypes
                  .map((type) => INDEX_TYPES.find((known) => known.value === type)?.label ?? type)
                  .join(", ")
              : null}
          </MultiSelectTrigger>
          <MultiSelectContent searchPlaceholder="Search index types">
            {INDEX_TYPES.map((type) => (
              <MultiSelectItem key={type.value} value={type.value}>
                {type.label}
              </MultiSelectItem>
            ))}
          </MultiSelectContent>
        </MultiSelect>
      </div>
      <div className="flex w-full min-w-48 flex-col gap-1.5 sm:w-auto sm:flex-1">
        <Label htmlFor={descriptionId}>Description</Label>
        <Input
          id={descriptionId}
          value={field.description}
          disabled={disabled}
          onChange={(event) => onChange({ ...field, description: event.target.value })}
        />
      </div>
      <div className="flex h-9 items-center gap-2">
        <Checkbox
          id={indexedId}
          checked={field.indexed}
          disabled={disabled}
          onCheckedChange={(checked) =>
            onChange({ ...field, indexed: checked === true, indexStated: true })
          }
        />
        <Label htmlFor={indexedId} className="font-normal">
          Index this field
        </Label>
      </div>
    </>
  );
}

function DocumentTypeRow({
  type,
  onChange,
  disabled,
}: {
  type: SchemaDocumentType;
  onChange: (type: SchemaDocumentType) => void;
  disabled?: boolean;
}) {
  const nameId = useId();
  const togetherId = useId();
  const searchable = searchableTogether(type);
  const named = type.name.trim() || "this document type";
  return (
    <>
      <div className="flex w-full flex-col gap-1.5 sm:w-64">
        <Label htmlFor={nameId}>Document type</Label>
        <Input
          id={nameId}
          value={type.name}
          autoComplete="off"
          autoCapitalize="none"
          spellCheck={false}
          disabled={disabled}
          onChange={(event) => onChange({ ...type, name: event.target.value })}
        />
      </div>
      <div className="flex basis-full flex-col gap-4 border-l border-border pl-4">
        <RepeatingGroup
          label={`Fields of ${named}`}
          noun="field"
          items={type.fields}
          itemKey={(field) => field.id}
          itemName={(field, index) => field.name.trim() || `field ${index + 1}`}
          onAdd={() => onChange({ ...type, fields: [...type.fields, newField()] })}
          onRemove={(index) =>
            onChange({ ...type, fields: type.fields.filter((_field, at) => at !== index) })
          }
          empty="No fields yet. Documents of this type are indexed as Antfly finds them."
        >
          {(field, index) => (
            <FieldRow
              field={field}
              disabled={disabled}
              onChange={(next) =>
                onChange({
                  ...type,
                  fields: type.fields.map((other, at) => (at === index ? next : other)),
                })
              }
            />
          )}
        </RepeatingGroup>
        {searchable.length > 0 ? (
          <div className="flex max-w-md flex-col gap-1.5">
            <Label htmlFor={togetherId}>Fields searched together</Label>
            <MultiSelect
              value={type.searchedTogether.filter((name) => searchable.includes(name))}
              onValueChange={(searchedTogether) => onChange({ ...type, searchedTogether })}
            >
              <MultiSelectTrigger id={togetherId} placeholder="No fields" disabled={disabled}>
                {type.searchedTogether.filter((name) => searchable.includes(name)).join(", ") ||
                  null}
              </MultiSelectTrigger>
              <MultiSelectContent searchPlaceholder="Search fields">
                {searchable.map((name) => (
                  <MultiSelectItem key={name} value={name}>
                    {name}
                  </MultiSelectItem>
                ))}
              </MultiSelectContent>
            </MultiSelect>
            <p className="text-sm text-muted-foreground">
              A full-text search that names no field searches these.
            </p>
          </div>
        ) : null}
      </div>
    </>
  );
}

/** Pasting or choosing documents, and adding the fields found in them to the form. */
function DetectFromJson({
  form,
  onChange,
  disabled,
}: {
  form: SchemaForm;
  onChange: (form: SchemaForm) => void;
  disabled?: boolean;
}) {
  const textId = useId();
  const fileId = useId();
  const [text, setText] = useState("");
  const [result, setResult] = useState<{ ok: boolean; sentence: string } | null>(null);

  const detect = () => {
    const documents = documentsFromText(text);
    if (!documents) {
      setResult({
        ok: false,
        sentence:
          "No documents were found. Paste one JSON object, an array of them, or one object to a line.",
      });
      return;
    }
    const detected = addDetectedFields(form, documents);
    onChange(detected.form);
    setResult({
      ok: true,
      sentence:
        detected.added === 0
          ? "The form already has every field these documents hold."
          : detected.added === 1
            ? "1 field was added."
            : `${detected.added} fields were added.`,
    });
  };

  return (
    <div className="flex w-full max-w-2xl flex-col gap-3">
      <div className="flex flex-col gap-1.5">
        <Label htmlFor={textId}>Detect from JSON</Label>
        <Textarea
          id={textId}
          rows={4}
          className="font-mono text-sm"
          value={text}
          disabled={disabled}
          spellCheck={false}
          onChange={(event) => {
            setText(event.target.value);
            setResult(null);
          }}
        />
        <p className="text-sm text-muted-foreground">
          Paste a few documents, or choose a file of them. The fields they hold are added to the
          document types above.
        </p>
      </div>
      <div className="flex flex-col gap-1.5">
        <Label htmlFor={fileId}>File of documents</Label>
        <Input
          id={fileId}
          type="file"
          accept=".json,.jsonl,.ndjson,application/json"
          disabled={disabled}
          className="max-w-md"
          onChange={(event) => {
            const file = event.target.files?.[0];
            if (!file) return;
            void file.text().then((content) => {
              setText(content);
              setResult(null);
            });
          }}
        />
      </div>
      <div className="flex flex-wrap items-center gap-3">
        <Button
          type="button"
          variant="outline"
          disabled={disabled || text.trim() === ""}
          onClick={detect}
        >
          Detect fields
        </Button>
        {result ? (
          <p
            role={result.ok ? "status" : "alert"}
            className={result.ok ? "text-sm text-muted-foreground" : "text-sm text-destructive"}
          >
            {result.sentence}
          </p>
        ) : null}
      </div>
    </div>
  );
}

export interface SchemaFieldsProps {
  editor: SchemaEditor;
  disabled?: boolean;
  /** Another way to fill the form, after "Detect from JSON": detecting from the table's documents. */
  detect?: ReactNode;
}

/**
 * The fields of a schema: its document types, each with its fields, and the
 * default document type. The same schema can be edited as JSON.
 */
export function SchemaFields({ editor, disabled, detect }: SchemaFieldsProps) {
  const defaultId = useId();
  const { form, setForm } = editor;
  const typeNames = form.types.map((type) => type.name.trim()).filter(Boolean);
  // A default the form was given stays offered, so it is not dropped by showing it.
  const defaults = [...new Set([...typeNames, ...(form.defaultType ? [form.defaultType] : [])])];

  return (
    <JsonEditable label="Schema" disabled={disabled} {...editor.json}>
      <div className="flex w-full flex-col gap-6">
        <RepeatingGroup
          label="Document types"
          noun="document type"
          items={form.types}
          itemKey={(type) => type.id}
          itemName={(type, index) => type.name.trim() || `document type ${index + 1}`}
          onAdd={() => setForm({ ...form, types: [...form.types, newDocumentType()] })}
          onRemove={(index) =>
            setForm({ ...form, types: form.types.filter((_type, at) => at !== index) })
          }
          empty="No document types yet. Without one, Antfly indexes each document as it finds it."
        >
          {(type, index) => (
            <DocumentTypeRow
              type={type}
              disabled={disabled}
              onChange={(next) =>
                setForm({
                  ...form,
                  types: form.types.map((other, at) => (at === index ? next : other)),
                })
              }
            />
          )}
        </RepeatingGroup>
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={defaultId}>Default document type</Label>
          <Select
            value={form.defaultType || NO_DEFAULT}
            disabled={disabled}
            onValueChange={(value) =>
              setForm({ ...form, defaultType: value === NO_DEFAULT ? "" : value })
            }
          >
            <SelectTrigger id={defaultId} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={NO_DEFAULT}>None</SelectItem>
              {defaults.map((name) => (
                <SelectItem key={name} value={name}>
                  {name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <p className="text-sm text-muted-foreground">
            The type of a document that does not name one in its _type field.
          </p>
        </div>
        <DetectFromJson form={form} onChange={setForm} disabled={disabled} />
        {detect}
      </div>
    </JsonEditable>
  );
}
