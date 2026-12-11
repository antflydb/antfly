import {
  Checkbox,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Textarea,
  toast,
} from "@antfly/design-system";
import { CreatePage, JsonEditable, Step } from "@antfly/design-system/console";
import { useId, useState } from "react";
import { useAuth } from "@/hooks/use-auth";
import { useAddDocument } from "@/hooks/use-documents";
import {
  addDocumentsUnavailable,
  type DocumentField,
  type DocumentFormValues,
  documentErrorMessage,
  documentFields,
  documentFromForm,
  documentTypes,
  emptyDocumentForm,
  formFromDocument,
  isJsonField,
  parseDocumentJson,
  typedDocument,
} from "@/lib/documents";
import { type Table, tablePath } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

const DESCRIPTION =
  "Add one document to this table. A document whose key is already in the table replaces the one there.";

const EMPTY_JSON = "{}";

function FieldInput({
  field,
  value,
  onChange,
}: {
  field: DocumentField;
  value: string;
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  const describedBy = field.description ? helpId : undefined;
  const help = field.description ? (
    <p id={helpId} className="text-sm text-muted-foreground">
      {field.description}
    </p>
  ) : null;

  if (field.type === "boolean") {
    return (
      <div className="flex flex-col gap-1.5">
        <div className="flex items-center gap-2">
          <Checkbox
            id={id}
            checked={value === "true"}
            onCheckedChange={(checked) => onChange(checked === true ? "true" : "false")}
            aria-describedby={describedBy}
          />
          <Label htmlFor={id} className="font-mono">
            {field.name}
          </Label>
        </div>
        {help}
      </div>
    );
  }
  return (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor={id} className="font-mono">
        {field.name}
      </Label>
      {isJsonField(field) ? (
        <Textarea
          id={id}
          rows={3}
          className="font-mono text-sm"
          spellCheck={false}
          autoComplete="off"
          placeholder={field.type === "array" ? "[]" : "{}"}
          value={value}
          onChange={(event) => onChange(event.target.value)}
          aria-describedby={describedBy}
        />
      ) : (
        <Input
          id={id}
          inputMode={
            field.type === "integer" ? "numeric" : field.type === "number" ? "decimal" : undefined
          }
          autoComplete="off"
          value={value}
          onChange={(event) => onChange(event.target.value)}
          aria-describedby={describedBy}
        />
      )}
      {help}
    </div>
  );
}

function AddDocument({ table }: { table: Table }) {
  const { hasPermission } = useAuth();
  const unavailable = addDocumentsUnavailable(hasPermission, table.name);
  const addDocument = useAddDocument(table.name);
  const typeId = useId();
  const keyId = useId();
  const jsonId = useId();
  const jsonErrorId = useId();

  const types = documentTypes(table.schema);
  const [type, setType] = useState(() => {
    const preferred = table.schema?.default_type;
    return preferred && types.includes(preferred) ? preferred : (types[0] ?? "");
  });
  const fields = documentFields(table.schema, type);
  // A type with no fields listed has no form: its document is typed as JSON.
  const jsonAlone = fields.length === 0;

  const [key, setKey] = useState("");
  const [values, setValues] = useState<DocumentFormValues>(() => emptyDocumentForm(fields));
  const [editing, setEditing] = useState(false);
  const [json, setJson] = useState(EMPTY_JSON);
  const [refused, setRefused] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const asJson = jsonAlone || editing;
  const parsed = asJson ? parseDocumentJson(json) : documentFromForm(fields, values);
  const needs = !key.trim()
    ? "Enter the document key."
    : (parsed.error ?? (parsed.document ? null : "Fill in the document."));

  const chooseType = (next: string) => {
    setType(next);
    setValues(emptyDocumentForm(documentFields(table.schema, next)));
    setEditing(false);
    setJson(EMPTY_JSON);
    setRefused(null);
  };

  const onEditingChange = (next: boolean) => {
    if (next) {
      const current = documentFromForm(fields, values);
      setJson(JSON.stringify(current.document ?? {}, null, 2));
      setRefused(null);
      setEditing(true);
      return;
    }
    const typed = parseDocumentJson(json);
    if (!typed.document) {
      setRefused(`${typed.error} Correct the JSON to switch back to the form.`);
      return;
    }
    const shown = formFromDocument(fields, typed.document);
    if (!shown.values) {
      setRefused(shown.refused ?? null);
      return;
    }
    setValues(shown.values);
    setRefused(null);
    setEditing(false);
  };

  const submit = async () => {
    if (!parsed.document) return;
    setError(null);
    try {
      await addDocument.mutateAsync({
        key: key.trim(),
        document: typedDocument(parsed.document, type, table.schema),
      });
      toast.success("Document added");
      setKey("");
      setValues(emptyDocumentForm(fields));
      setJson(EMPTY_JSON);
    } catch (cause) {
      setError(documentErrorMessage("add", cause));
    }
  };

  const keyField = (
    <div className="flex max-w-md flex-col gap-1.5">
      <Label htmlFor={keyId}>Document key</Label>
      <Input
        id={keyId}
        className="font-mono"
        autoComplete="off"
        autoCapitalize="none"
        spellCheck={false}
        value={key}
        onChange={(event) => setKey(event.target.value)}
      />
    </div>
  );

  return (
    <CreatePage
      title="Add document"
      description={DESCRIPTION}
      parents={[tableCrumb(table.name)]}
      cancelHref={tablePath(table.name)}
      submit={{
        label: "Add document",
        pending: addDocument.isPending,
        needs,
        unavailableReason: unavailable,
      }}
      onSubmit={() => void submit()}
      error={error}
    >
      {types.length > 0 ? (
        <Step title="Document type" description="Which of the table's document types this is.">
          <div className="flex max-w-md flex-col gap-1.5">
            <Label htmlFor={typeId}>Document type</Label>
            <Select value={type} onValueChange={chooseType}>
              <SelectTrigger id={typeId} className="w-full">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {types.map((name) => (
                  <SelectItem key={name} value={name}>
                    {name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </Step>
      ) : null}

      <Step
        title="Document"
        description={
          jsonAlone
            ? "The key that identifies the document, and the document as JSON."
            : "The key that identifies the document, and a value for each field of its type."
        }
      >
        <div className="flex w-full max-w-2xl flex-col gap-4">
          {keyField}
          {jsonAlone ? (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor={jsonId}>Document as JSON</Label>
              <Textarea
                id={jsonId}
                rows={Math.min(24, Math.max(8, json.split("\n").length + 1))}
                className="font-mono text-sm"
                spellCheck={false}
                autoComplete="off"
                value={json}
                onChange={(event) => setJson(event.target.value)}
                aria-invalid={parsed.error ? true : undefined}
                aria-describedby={parsed.error ? jsonErrorId : undefined}
              />
              {parsed.error ? (
                <p id={jsonErrorId} role="alert" className="text-sm text-destructive">
                  {parsed.error}
                </p>
              ) : null}
            </div>
          ) : (
            <JsonEditable
              label="Document"
              editing={editing}
              onEditingChange={onEditingChange}
              json={json}
              onJsonChange={(text) => {
                setJson(text);
                setRefused(null);
              }}
              refused={refused}
              error={editing ? (parsed.error ?? null) : null}
            >
              <div className="flex flex-col gap-4">
                {fields.map((field) => (
                  <FieldInput
                    key={field.name}
                    field={field}
                    value={values[field.name] ?? ""}
                    onChange={(value) => setValues((held) => ({ ...held, [field.name]: value }))}
                  />
                ))}
                {!editing && parsed.error ? (
                  <p role="alert" className="text-sm text-destructive">
                    {parsed.error}
                  </p>
                ) : null}
              </div>
            </JsonEditable>
          )}
        </div>
      </Step>
    </CreatePage>
  );
}

/** Add document: one document added to one table. */
export function AddDocumentPage() {
  const page = useTablePage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Add document"
        parents={[tableCrumb(page.name)]}
        cancelHref={tablePath(page.name)}
        notice={page.notice}
        submit={{ label: "Add document" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  // A table of another name is another form.
  return <AddDocument key={page.table.name} table={page.table} />;
}
