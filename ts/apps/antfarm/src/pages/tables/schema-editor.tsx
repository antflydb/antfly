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
import {
  FormField,
  formatCount,
  JsonEditable,
  RecordsTable,
  RepeatingGroup,
} from "@antfly/design-system/console";
import type { AntflyType, TableSchema } from "@antfly/sdk";
import { type ReactNode, useCallback, useId, useMemo, useState } from "react";
import {
  addDetectedFields,
  type DetectedField,
  documentsFromText,
  FIELD_TYPES,
  type FieldType,
  INDEX_TYPES,
  newDocumentType,
  newField,
  parseSchemaJson,
  replaceFieldsFromDocuments,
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
      <FormField label="Field name" htmlFor={nameId} className="sm:w-44">
        <Input
          id={nameId}
          value={field.name}
          autoComplete="off"
          autoCapitalize="none"
          spellCheck={false}
          disabled={disabled}
          onChange={(event) => onChange({ ...field, name: event.target.value })}
        />
      </FormField>
      <FormField label="Type" htmlFor={typeId} className="sm:w-32">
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
      </FormField>
      <FormField label="Indexed as" htmlFor={indexedAsId} className="sm:w-56">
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
      </FormField>
      <FormField
        label="Description"
        htmlFor={descriptionId}
        className="min-w-48 sm:w-auto sm:flex-1"
      >
        <Input
          id={descriptionId}
          value={field.description}
          disabled={disabled}
          onChange={(event) => onChange({ ...field, description: event.target.value })}
        />
      </FormField>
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
  const [importing, setImporting] = useState(false);
  return (
    <>
      <FormField label="Document type" htmlFor={nameId} className="sm:w-64">
        <Input
          id={nameId}
          value={type.name}
          autoComplete="off"
          autoCapitalize="none"
          spellCheck={false}
          disabled={disabled}
          onChange={(event) => onChange({ ...type, name: event.target.value })}
        />
      </FormField>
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
        {importing ? (
          <ImportFields
            type={type}
            onChange={onChange}
            onDone={() => setImporting(false)}
            disabled={disabled}
          />
        ) : (
          <div>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={disabled}
              aria-label={`Import from JSON into the fields of ${named}`}
              onClick={() => setImporting(true)}
            >
              Import from JSON
            </Button>
          </div>
        )}
        {searchable.length > 0 ? (
          <FormField label="Fields searched together" htmlFor={togetherId} className="max-w-md">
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
          </FormField>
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
  const [result, setResult] = useState<{
    ok: boolean;
    sentence: string;
    detected?: DetectedField[];
  } | null>(null);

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
    const types = documentTypesSentence(detected.types);
    setResult({
      ok: true,
      sentence:
        detected.added === 0
          ? `The form already has every field these documents hold. They are of ${types}.`
          : detected.added === 1
            ? `1 field was added, from documents of ${types}.`
            : `${detected.added} fields were added, from documents of ${types}.`,
      detected: detected.detected,
    });
  };

  return (
    <div className="flex w-full max-w-2xl flex-col gap-3">
      <FormField label="Detect from JSON" htmlFor={textId}>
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
      </FormField>
      <FormField label="File of documents" htmlFor={fileId}>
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
      </FormField>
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
      {result?.detected ? <DetectedFields fields={result.detected} /> : null}
    </div>
  );
}

/** The fields detection found: how often each was seen, a value it holds, and whether it was added. */
export function DetectedFields({ fields }: { fields: DetectedField[] }) {
  if (fields.length === 0) return null;
  return (
    <RecordsTable
      label="Fields found"
      rows={fields}
      rowKey={(field) => `${field.type}\u0000${field.name}`}
      columns={DETECTED_COLUMNS}
    />
  );
}

/** "documents of 2 document types". */
export function documentTypesSentence(types: number): string {
  return types === 1 ? "1 document type" : `${formatCount(types)} document types`;
}

/** An example value on one line, cut short. */
function exampleText(value: unknown): string {
  const text = typeof value === "string" ? value : JSON.stringify(value);
  if (text === undefined) return "";
  return text.length > 60 ? `${text.slice(0, 59)}…` : text;
}

const DETECTED_COLUMNS = [
  {
    header: "Field",
    cell: (field: DetectedField) => <span className="font-mono">{field.name}</span>,
  },
  { header: "Document type", cell: (field: DetectedField) => field.type },
  {
    header: "Seen in",
    cell: (field: DetectedField) =>
      `${formatCount(field.seen)} of ${formatCount(field.of)} ${field.of === 1 ? "document" : "documents"}`,
  },
  {
    header: "Example",
    cell: (field: DetectedField) =>
      field.example === null ? (
        <span className="text-muted-foreground">Only null</span>
      ) : (
        <span className="font-mono">{exampleText(field.example)}</span>
      ),
  },
  {
    header: "In the form",
    cell: (field: DetectedField) => (field.added ? "Added" : "Already there"),
  },
];

/**
 * Reading one document type's fields from documents, in place of the fields it
 * has. The change is to the form, which is saved or cancelled with the rest.
 */
function ImportFields({
  type,
  onChange,
  onDone,
  disabled,
}: {
  type: SchemaDocumentType;
  onChange: (type: SchemaDocumentType) => void;
  onDone: () => void;
  disabled?: boolean;
}) {
  const textId = useId();
  const [text, setText] = useState("");
  const [error, setError] = useState<string | null>(null);
  const named = type.name.trim() || "this document type";

  const replace = () => {
    const documents = documentsFromText(text);
    const next = documents ? replaceFieldsFromDocuments(type, documents) : null;
    if (!next) {
      setError(
        documents
          ? "These documents hold no field. Paste documents with at least one field."
          : "No documents were found. Paste one JSON object, an array of them, or one object to a line."
      );
      return;
    }
    onChange(next);
    onDone();
  };

  return (
    <div className="flex w-full max-w-2xl flex-col gap-3">
      <FormField
        label={`Import fields of ${named} from JSON`}
        htmlFor={textId}
        description="Paste one or more documents. Their fields replace the fields of this document type."
        error={error ?? undefined}
      >
        {(control) => (
          <Textarea
            {...control}
            rows={4}
            className="font-mono text-sm"
            value={text}
            disabled={disabled}
            spellCheck={false}
            onChange={(event) => {
              setText(event.target.value);
              setError(null);
            }}
          />
        )}
      </FormField>
      <div className="flex flex-wrap gap-2">
        <Button
          type="button"
          variant="outline"
          disabled={disabled || text.trim() === ""}
          onClick={replace}
        >
          Replace fields
        </Button>
        <Button type="button" variant="ghost" onClick={onDone}>
          Cancel
        </Button>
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
        <FormField label="Default document type" htmlFor={defaultId} className="max-w-md">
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
        </FormField>
        <DetectFromJson form={form} onChange={setForm} disabled={disabled} />
        {detect}
      </div>
    </JsonEditable>
  );
}
