import { Button, Input, Label } from "@antfly/design-system";
import { CodeValue, CreatePage, Operation, Step } from "@antfly/design-system/console";
import { useEffect, useId, useMemo, useRef, useState } from "react";
import { useAuth } from "@/hooks/use-auth";
import { useUploadDocuments } from "@/hooks/use-documents";
import {
  addDocumentsUnavailable,
  countDocuments,
  type Document,
  defaultKeyField,
  documentErrorMessage,
  documentKey,
  keyDocuments,
  keyFieldsOf,
  parseDocuments,
  previewDocuments,
  UPLOAD_PREVIEW_SIZE,
  UPLOAD_SIZE_LIMIT,
} from "@/lib/documents";
import { tablePagePath } from "@/lib/routes";
import { type Table, tablePath } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

const DESCRIPTION =
  "Add many documents to this table from one file. A document whose key is already in the table replaces the one there.";

const LIMIT = `${UPLOAD_SIZE_LIMIT / (1024 * 1024)} MB`;

/** What was read from the chosen file. */
type Chosen =
  | { state: "none" }
  | { state: "reading"; name: string }
  | { state: "unreadable"; name: string; error: string }
  | { state: "read"; name: string; documents: Document[] };

function UploadDocuments({ table }: { table: Table }) {
  const { hasPermission } = useAuth();
  const unavailable = addDocumentsUnavailable(hasPermission, table.name);
  const { upload, start, reset } = useUploadDocuments(table.name);
  const fileId = useId();
  const fileHelpId = useId();
  const keyId = useId();
  const keyHelpId = useId();
  const previewId = useId();
  const fileRef = useRef<HTMLInputElement>(null);
  const keyRef = useRef<HTMLInputElement>(null);
  const reading = useRef(0);
  const caret = useRef<number | null>(null);

  const [chosen, setChosen] = useState<Chosen>({ state: "none" });
  const [key, setKey] = useState(() => defaultKeyField(table.schema));

  const choose = async (file: File | undefined) => {
    const id = ++reading.current;
    reset();
    if (!file) {
      setChosen({ state: "none" });
      return;
    }
    if (file.size > UPLOAD_SIZE_LIMIT) {
      setChosen({
        state: "unreadable",
        name: file.name,
        error: `This file is larger than ${LIMIT}. Split it into smaller files.`,
      });
      return;
    }
    setChosen({ state: "reading", name: file.name });
    let text: string;
    try {
      text = await file.text();
    } catch {
      if (reading.current === id) {
        setChosen({
          state: "unreadable",
          name: file.name,
          error: "This file could not be read. Choose it again.",
        });
      }
      return;
    }
    if (reading.current !== id) return;
    const parsed = parseDocuments(text);
    setChosen(
      parsed.error
        ? { state: "unreadable", name: file.name, error: parsed.error }
        : { state: "read", name: file.name, documents: parsed.documents }
    );
  };

  const documents = chosen.state === "read" ? chosen.documents : null;
  const fields = documents ? keyFieldsOf(documents) : [];
  const keyed = useMemo(
    () => (documents && key.trim() ? keyDocuments(key, documents) : null),
    [documents, key]
  );
  const firstKey = documents?.[0] && key.trim() ? documentKey(key, documents[0]).key : undefined;

  const needs =
    chosen.state === "none"
      ? "Choose a file."
      : chosen.state === "reading"
        ? "The file is being read."
        : chosen.state === "unreadable"
          ? chosen.error
          : !key.trim()
            ? "Enter the field or the template each key is made from."
            : (keyed?.error ?? null);

  const insertField = (field: string) => {
    const input = keyRef.current;
    const template = `{{${field}}}`;
    const at = input?.selectionStart ?? key.length;
    const end = input?.selectionEnd ?? at;
    setKey(key.slice(0, at) + template + key.slice(end));
    caret.current = at + template.length;
  };
  // Once the new key is shown, the cursor is put after the field that was added.
  // biome-ignore lint/correctness/useExhaustiveDependencies: runs when the key changes.
  useEffect(() => {
    if (caret.current === null) return;
    const at = caret.current;
    caret.current = null;
    keyRef.current?.focus();
    keyRef.current?.setSelectionRange(at, at);
  }, [key]);

  const submit = () => {
    if (!keyed?.inserts) return;
    void start(keyed.inserts);
  };

  const uploadAgain = () => {
    reading.current += 1;
    reset();
    setChosen({ state: "none" });
    if (fileRef.current) {
      fileRef.current.value = "";
      fileRef.current.focus();
    }
  };

  const running = upload.state === "running";

  return (
    <CreatePage
      title="Upload documents"
      description={DESCRIPTION}
      parents={[tableCrumb(table.name)]}
      cancelHref={tablePath(table.name)}
      submit={{
        label: "Upload documents",
        pending: running,
        needs,
        unavailableReason: unavailable,
      }}
      onSubmit={submit}
    >
      <Step title="File" description="The documents, one JSON object on each line.">
        <div className="flex w-full max-w-2xl flex-col gap-4">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor={fileId}>Newline-delimited JSON file</Label>
            <Input
              ref={fileRef}
              id={fileId}
              type="file"
              accept=".json,.jsonl,.ndjson,application/json,application/x-ndjson"
              disabled={running}
              onChange={(event) => void choose(event.target.files?.[0])}
              aria-invalid={chosen.state === "unreadable" ? true : undefined}
              aria-describedby={fileHelpId}
            />
            <p id={fileHelpId} className="text-sm text-muted-foreground">
              {`A file can be up to ${LIMIT}.`}
            </p>
            {chosen.state === "unreadable" ? (
              <p role="alert" className="text-sm text-destructive">
                {chosen.error}
              </p>
            ) : null}
          </div>
          {documents ? (
            <div className="flex min-w-0 flex-col gap-2">
              <p id={previewId} className="text-sm font-medium">
                {documents.length <= UPLOAD_PREVIEW_SIZE
                  ? `${countDocuments(documents.length)} in ${chosen.state === "read" ? chosen.name : "this file"}`
                  : `The first ${UPLOAD_PREVIEW_SIZE} of ${countDocuments(documents.length)}`}
              </p>
              <CodeValue
                value={previewDocuments(documents)}
                label="preview"
                labelledBy={previewId}
              />
            </div>
          ) : null}
        </div>
      </Step>

      <Step
        title="Document key"
        description="What identifies each document in the table."
        inactive={!documents}
      >
        <div className="flex w-full max-w-2xl flex-col gap-3">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor={keyId}>Key field or template</Label>
            <Input
              ref={keyRef}
              id={keyId}
              className="font-mono"
              autoComplete="off"
              autoCapitalize="none"
              spellCheck={false}
              value={key}
              disabled={running}
              onChange={(event) => setKey(event.target.value)}
              aria-invalid={keyed?.error ? true : undefined}
              aria-describedby={keyHelpId}
            />
            <p id={keyHelpId} className="text-sm text-muted-foreground">
              {"The name of one field, such as id, or a template made of several, such as "}
              <code className="font-mono text-xs">{"{{category}}-{{slug}}"}</code>
              {"."}
            </p>
            {keyed?.error ? (
              <p role="alert" className="text-sm text-destructive">
                {keyed.error}
              </p>
            ) : firstKey ? (
              <p className="text-sm text-muted-foreground">
                {"The first document's key is "}
                <span className="break-all font-mono text-foreground">{firstKey}</span>
                {"."}
              </p>
            ) : null}
          </div>
          {fields.length > 0 ? (
            <fieldset className="flex flex-col gap-2">
              <legend className="mb-2 text-sm text-muted-foreground">
                Fields found in the file. Choose one to add it to the key.
              </legend>
              <div className="flex flex-wrap gap-2">
                {fields.map((field) => (
                  <Button
                    key={field}
                    type="button"
                    variant="outline"
                    size="sm"
                    className="font-mono"
                    disabled={running}
                    aria-label={`Add field ${field}`}
                    onClick={() => insertField(field)}
                  >
                    {field}
                  </Button>
                ))}
              </div>
            </fieldset>
          ) : null}
        </div>
      </Step>

      <Operation
        title="Upload"
        started={upload.state !== "idle"}
        waiting="How far the upload has come, and how many documents were added, appear here."
        status={
          upload.state === "running"
            ? { kind: "info", label: "Uploading" }
            : upload.state === "done"
              ? { kind: "ok", label: "Complete" }
              : upload.state === "failed"
                ? { kind: "error", label: "Failed" }
                : null
        }
        progress={
          upload.state === "running"
            ? {
                label: "Uploading documents",
                percent: upload.total === 0 ? 0 : (upload.sent / upload.total) * 100,
              }
            : null
        }
        sentence={
          upload.state === "done"
            ? `${countDocuments(upload.inserted)} ${upload.inserted === 1 ? "was" : "were"} added to ${table.name}.`
            : upload.state === "failed"
              ? upload.sent === 0
                ? "No documents were added."
                : `${countDocuments(upload.sent)} of ${upload.total.toLocaleString("en-US")} were sent before the upload stopped. They stay in the table.`
              : undefined
        }
        error={
          upload.state === "failed"
            ? { message: documentErrorMessage("upload", upload.error) }
            : null
        }
        actions={
          upload.state === "done"
            ? [
                { label: "Search documents", href: tablePagePath(table.name, "search") },
                { label: "Upload another file", onSelect: uploadAgain },
              ]
            : undefined
        }
      />
    </CreatePage>
  );
}

/** Upload documents: many documents added to one table from a file. */
export function UploadDocumentsPage() {
  const page = useTablePage("create");
  if (page.state === "notice") {
    return (
      <CreatePage
        title="Upload documents"
        parents={[tableCrumb(page.name)]}
        cancelHref={tablePath(page.name)}
        notice={page.notice}
        submit={{ label: "Upload documents" }}
        onSubmit={() => {}}
      >
        {null}
      </CreatePage>
    );
  }
  if (page.state === "standing") return page.stand;
  // A table of another name is another form.
  return <UploadDocuments key={page.table.name} table={page.table} />;
}
