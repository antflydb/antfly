/**
 * How documents are added to a table: the addresses of Upload documents and
 * Add document, how a file of documents is read, how each document's key is
 * made, the request that inserts them, and what to say when it fails.
 */

import type { TableSchema } from "@antfly/sdk";
import { sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import type { HasPermission, TablesApi } from "@/lib/tables";

export type Document = Record<string, unknown>;

// Addresses.

export function uploadDocumentsPath(table: string): string {
  return tablePagePath(table, "uploadDocuments");
}

export function addDocumentPath(table: string): string {
  return tablePagePath(table, "addDocument");
}

// Reading a file of documents.

/** The largest file Upload documents reads, in bytes. The file is read whole in the browser. */
export const UPLOAD_SIZE_LIMIT = 32 * 1024 * 1024;

/** How many documents one request inserts. A file is sent as a run of these. */
export const UPLOAD_BATCH_SIZE = 500;

/** How many documents the preview of a file shows. */
export const UPLOAD_PREVIEW_SIZE = 3;

function isDocument(value: unknown): value is Document {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * The documents of a newline-delimited JSON file, one for each line that is
 * not blank, or the first line that is not a JSON object.
 */
export function parseDocuments(text: string): { documents: Document[]; error: string | null } {
  const documents: Document[] = [];
  const lines = text.split("\n");
  for (let at = 0; at < lines.length; at += 1) {
    const line = (lines[at] ?? "").trim();
    if (!line) continue;
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      return { documents: [], error: `Line ${at + 1} is not valid JSON.` };
    }
    if (!isDocument(parsed)) {
      return { documents: [], error: `Line ${at + 1} is not a JSON object.` };
    }
    documents.push(parsed);
  }
  if (documents.length === 0) return { documents: [], error: "This file holds no documents." };
  return { documents, error: null };
}

/** The first documents of a file, as the preview shows them. */
export function previewDocuments(documents: Document[]): string {
  return documents
    .slice(0, UPLOAD_PREVIEW_SIZE)
    .map((document) => JSON.stringify(document, null, 2))
    .join("\n");
}

/** The fields of the first document, which the key can be made from. */
export function keyFieldsOf(documents: Document[]): string[] {
  return Object.keys(documents[0] ?? {});
}

// Making a key.

const TEMPLATE_FIELD = /\{\{\s*([\w.-]+)\s*\}\}/g;

/** True when the key is a template such as `{{category}}-{{slug}}`, and not one field's name. */
export function isKeyTemplate(key: string): boolean {
  return key.includes("{{");
}

function keyPart(value: unknown): string | null {
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return null;
}

/**
 * The key of one document, made from a field's name or a template, or why it
 * cannot be made.
 */
export function documentKey(key: string, document: Document): { key?: string; error?: string } {
  const source = key.trim();
  if (!source) return { error: "Enter the field or the template each key is made from." };
  if (!isKeyTemplate(source)) {
    const value = keyPart(document[source]);
    if (value === null || value === "") {
      return { error: `A document has no value in the field "${source}".` };
    }
    return { key: value };
  }
  let missing: string | null = null;
  const made = source.replace(TEMPLATE_FIELD, (_match, field: string) => {
    const value = keyPart(document[field]);
    if (value === null || value === "") missing ??= field;
    return value ?? "";
  });
  if (missing) return { error: `A document has no value in the field "${missing}".` };
  if (made.includes("{{") || made.includes("}}")) {
    return { error: "The template has a field that is not closed. Write fields as {{field}}." };
  }
  if (!made) return { error: "The template makes an empty key." };
  return { key: made };
}

/**
 * Every document of a file under its key, or why a key cannot be made, with
 * the line of the document it fails on. A key that two documents share keeps
 * the later one, as the server would.
 */
export function keyDocuments(
  key: string,
  documents: Document[]
): { inserts?: Array<[string, Document]>; error?: string } {
  const inserts = new Map<string, Document>();
  for (let at = 0; at < documents.length; at += 1) {
    const made = documentKey(key, documents[at] as Document);
    if (made.key === undefined) {
      return { error: `Document ${at + 1}: ${made.error}` };
    }
    inserts.set(made.key, documents[at] as Document);
  }
  return { inserts: [...inserts.entries()] };
}

/** The key field the table's default document type names, or an empty string. */
export function defaultKeyField(schema: TableSchema | undefined): string {
  const type = schema?.default_type;
  if (!type) return "";
  const key = (schema?.document_schemas?.[type] as { key?: unknown } | undefined)?.key;
  return typeof key === "string" ? key : "";
}

// The form of Add document.

export interface DocumentField {
  name: string;
  /** The JSON Schema type of the field. */
  type: string;
  description?: string;
}

/** The document types of a table, by name. */
export function documentTypes(schema: TableSchema | undefined): string[] {
  return Object.keys(schema?.document_schemas ?? {});
}

/** The fields the schema lists for one document type. */
export function documentFields(schema: TableSchema | undefined, type: string): DocumentField[] {
  const properties = (
    schema?.document_schemas?.[type] as
      | { schema?: { properties?: Record<string, { type?: unknown; description?: unknown }> } }
      | undefined
  )?.schema?.properties;
  return Object.entries(properties ?? {}).map(([name, property]) => ({
    name,
    type: typeof property?.type === "string" ? property.type : "string",
    ...(typeof property?.description === "string" ? { description: property.description } : {}),
  }));
}

/** What the form holds for each field, as text. A checkbox holds "true" or "false". */
export type DocumentFormValues = Record<string, string>;

/** True for a field whose value is typed as JSON. */
export function isJsonField(field: DocumentField): boolean {
  return field.type === "array" || field.type === "object";
}

/** The form before anything is filled in. */
export function emptyDocumentForm(fields: DocumentField[]): DocumentFormValues {
  return Object.fromEntries(
    fields.map((field) => [field.name, field.type === "boolean" ? "false" : ""])
  );
}

/**
 * The document the form holds, or what is wrong with a field. A field left
 * empty is left out of the document.
 */
export function documentFromForm(
  fields: DocumentField[],
  values: DocumentFormValues
): { document?: Document; error?: string } {
  const document: Document = {};
  for (const field of fields) {
    const text = values[field.name] ?? "";
    if (field.type === "boolean") {
      document[field.name] = text === "true";
      continue;
    }
    if (text.trim() === "") continue;
    if (field.type === "number" || field.type === "integer") {
      const number = Number(text);
      if (!Number.isFinite(number) || (field.type === "integer" && !Number.isInteger(number))) {
        return {
          error:
            field.type === "integer"
              ? `Enter a whole number in "${field.name}".`
              : `Enter a number in "${field.name}".`,
        };
      }
      document[field.name] = number;
      continue;
    }
    if (isJsonField(field)) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(text);
      } catch {
        return { error: `Enter valid JSON in "${field.name}".` };
      }
      if (field.type === "array" ? !Array.isArray(parsed) : !isDocument(parsed)) {
        return {
          error:
            field.type === "array"
              ? `Enter a JSON array in "${field.name}".`
              : `Enter a JSON object in "${field.name}".`,
        };
      }
      document[field.name] = parsed;
      continue;
    }
    document[field.name] = text;
  }
  return { document };
}

/**
 * The form for a document written as JSON, or why the form cannot show it:
 * the form has one field for each field of the schema and holds nothing else.
 */
export function formFromDocument(
  fields: DocumentField[],
  document: Document
): { values?: DocumentFormValues; refused?: string } {
  const known = new Map(fields.map((field) => [field.name, field]));
  const values = emptyDocumentForm(fields);
  for (const [name, value] of Object.entries(document)) {
    const field = known.get(name);
    if (!field) {
      return { refused: `The form has no field for "${name}". Add the document from the JSON.` };
    }
    const fits =
      field.type === "boolean"
        ? typeof value === "boolean"
        : field.type === "number" || field.type === "integer"
          ? typeof value === "number"
          : field.type === "array"
            ? Array.isArray(value)
            : field.type === "object"
              ? isDocument(value)
              : typeof value === "string";
    if (!fits) {
      return {
        refused: `The form cannot show the value of "${name}". Add the document from the JSON.`,
      };
    }
    values[name] =
      typeof value === "string"
        ? value
        : isJsonField(field)
          ? JSON.stringify(value, null, 2)
          : String(value);
  }
  return { values };
}

/** A document typed as JSON, or why it cannot be used. */
export function parseDocumentJson(text: string): { document?: Document; error?: string } {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return { error: "This is not valid JSON." };
  }
  if (!isDocument(parsed)) return { error: "A document is one JSON object." };
  return { document: parsed };
}

/**
 * The document as it is sent: one of a type other than the table's default
 * names its type in `_type`.
 */
export function typedDocument(
  document: Document,
  type: string,
  schema: TableSchema | undefined
): Document {
  if (!type || type === schema?.default_type || "_type" in document) return document;
  return { _type: type, ...document };
}

// Requests.

/** Inserts documents under their keys, and returns how many the server inserted. */
export async function insertDocuments(
  api: TablesApi,
  table: string,
  inserts: Array<[string, Document]>
): Promise<number> {
  const result = await api.client.tables.batch(table, { inserts: Object.fromEntries(inserts) });
  const inserted = (result as { inserted?: unknown } | undefined)?.inserted;
  return typeof inserted === "number" ? inserted : inserts.length;
}

// Permissions. The server asks for the Write permission on a table to add documents to it.

/** Why this person may not add documents to a table, or undefined when they may. */
export function addDocumentsUnavailable(
  hasPermission: HasPermission,
  table: string
): string | undefined {
  return hasPermission(table, "table", "write")
    ? undefined
    : "Only a person with the Write permission on this table can add documents to it.";
}

// Sentences.

/** How many documents, in words: "1 document", "12 documents". */
export function countDocuments(count: number): string {
  return count === 1 ? "1 document" : `${count.toLocaleString("en-US")} documents`;
}

export type DocumentAction = "upload" | "add";

const FALLBACK: Record<DocumentAction, string> = {
  upload: "The documents could not be uploaded. Try again in a moment.",
  add: "The document could not be added. Try again in a moment.",
};

/** What to say when adding documents fails. Text from the server is never shown. */
export function documentErrorMessage(action: DocumentAction, error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (status === 400) {
    return action === "upload"
      ? "The server did not accept these documents. Check that they fit the table's schema."
      : "The server did not accept this document. Check that it fits the table's schema.";
  }
  if (status === 404) return "This table no longer exists.";
  if (status === 413) {
    return "The server did not accept a request of this size. Upload a smaller file.";
  }
  if (status === 503) return "The server is busy. Try again in a moment.";
  return FALLBACK[action];
}
