/**
 * A table's schema as a form holds it: document types, each with its fields.
 * Create table and Table settings edit a schema with what is here, and show
 * the same values as JSON. Anything in a schema the form has no field for is
 * carried through unchanged, so saving the form never drops it.
 */

import type { AntflyType, TableSchema } from "@antfly/sdk";

/** The JSON types a field may have, in the order they are offered. */
export const FIELD_TYPES = [
  { value: "string", label: "String" },
  { value: "number", label: "Number" },
  { value: "integer", label: "Integer" },
  { value: "boolean", label: "Boolean" },
  { value: "object", label: "Object" },
  { value: "array", label: "Array" },
] as const;

export type FieldType = (typeof FIELD_TYPES)[number]["value"];

/** The ways Antfly can index a field, in the order they are offered. */
export const INDEX_TYPES: ReadonlyArray<{ value: AntflyType; label: string }> = [
  { value: "text", label: "Text" },
  { value: "keyword", label: "Keyword" },
  { value: "html", label: "HTML" },
  { value: "numeric", label: "Numeric" },
  { value: "boolean", label: "Boolean" },
  { value: "datetime", label: "Date and time" },
  { value: "geopoint", label: "Geo point" },
  { value: "geoshape", label: "Geo shape" },
  { value: "embedding", label: "Embedding" },
  { value: "link", label: "Link" },
  { value: "blob", label: "Blob" },
  { value: "search_as_you_type", label: "Search as you type" },
  { value: "substring", label: "Substring" },
];

/** Index types whose fields can be searched as text, and so can be searched together. */
const TEXT_INDEX_TYPES = ["text", "html", "keyword", "search_as_you_type", "substring", "link"];

/** Names Antfly keeps for itself in every document. */
export const RESERVED_FIELD_NAMES = ["_type", "_id", "_embeddings", "_summaries"];

type Json = Record<string, unknown>;

export interface SchemaField {
  /** Tells the row from the others while it is edited. It is not part of the schema. */
  id: string;
  name: string;
  type: FieldType;
  description: string;
  /** False for a field that is stored and not indexed. */
  indexed: boolean;
  /** True when the schema states whether the field is indexed. A field indexes when it does not. */
  indexStated: boolean;
  indexTypes: AntflyType[];
  /** What the schema says about the field that the form has no input for. */
  rest: Json;
}

export interface SchemaDocumentType {
  id: string;
  name: string;
  fields: SchemaField[];
  /** The fields searched together when a search names no field. */
  searchedTogether: string[];
  /** What the schema says about the type that the form has no input for. */
  rest: Json;
  /** What the type's JSON schema says that the form has no input for. */
  schemaRest: Json;
}

export interface SchemaForm {
  defaultType: string;
  types: SchemaDocumentType[];
  /** What the schema says that the form has no input for. */
  rest: Json;
}

let nextId = 0;
function rowId(): string {
  nextId += 1;
  return `row-${nextId}`;
}

export function emptySchemaForm(): SchemaForm {
  return { defaultType: "", types: [], rest: {} };
}

export function newDocumentType(name = ""): SchemaDocumentType {
  return { id: rowId(), name, fields: [], searchedTogether: [], rest: {}, schemaRest: {} };
}

export function newField(values: Partial<Omit<SchemaField, "id">> = {}): SchemaField {
  return {
    id: rowId(),
    name: "",
    type: "string",
    description: "",
    indexed: true,
    indexStated: true,
    indexTypes: [],
    rest: {},
    ...values,
  };
}

function isObject(value: unknown): value is Json {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isFieldType(value: unknown): value is FieldType {
  return FIELD_TYPES.some((type) => type.value === value);
}

function stringsOf(value: unknown): string[] | null {
  return Array.isArray(value) && value.every((item) => typeof item === "string")
    ? (value as string[])
    : null;
}

/**
 * The form for a schema, or the reason the form cannot show it. The version
 * is the server's to set, so the form does not hold it.
 */
export function schemaFormFromSchema(
  schema: unknown
): { form: SchemaForm; refused?: never } | { refused: string; form?: never } {
  if (schema === null || schema === undefined) return { form: emptySchemaForm() };
  if (!isObject(schema)) return { refused: "A schema is one JSON object." };
  const { default_type, document_schemas, version: _version, ...rest } = schema;
  if (default_type !== undefined && typeof default_type !== "string") {
    return { refused: 'The form cannot show a "default_type" that is not text.' };
  }
  if (document_schemas !== undefined && !isObject(document_schemas)) {
    return { refused: 'The form cannot show "document_schemas" that is not an object.' };
  }

  const types: SchemaDocumentType[] = [];
  for (const [name, documentSchema] of Object.entries(document_schemas ?? {})) {
    if (!isObject(documentSchema)) {
      return {
        refused: `The form cannot show the document type "${name}", which is not an object.`,
      };
    }
    const { schema: jsonSchema, ...typeRest } = documentSchema;
    if (jsonSchema !== undefined && !isObject(jsonSchema)) {
      return { refused: `The form cannot show the schema of "${name}", which is not an object.` };
    }
    const {
      type: _type,
      properties,
      "x-antfly-include-in-all": includeInAll,
      ...schemaRest
    } = jsonSchema ?? {};
    if (properties !== undefined && !isObject(properties)) {
      return {
        refused: `The form cannot show the fields of "${name}", which are not an object.`,
      };
    }
    const searchedTogether = includeInAll === undefined ? [] : stringsOf(includeInAll);
    if (searchedTogether === null) {
      return {
        refused: `The form cannot show "x-antfly-include-in-all" of "${name}", which is not a list of field names.`,
      };
    }
    const fields: SchemaField[] = [];
    for (const [fieldName, property] of Object.entries(properties ?? {})) {
      if (!isObject(property)) {
        return {
          refused: `The form cannot show the field "${fieldName}" of "${name}", which is not an object.`,
        };
      }
      const {
        type,
        description,
        "x-antfly-index": indexed,
        "x-antfly-types": indexTypes,
        ...fieldRest
      } = property;
      const types = indexTypes === undefined ? [] : stringsOf(indexTypes);
      if (
        !isFieldType(type) ||
        (description !== undefined && typeof description !== "string") ||
        (indexed !== undefined && typeof indexed !== "boolean") ||
        types === null
      ) {
        return {
          refused: `The form cannot show the field "${fieldName}" of "${name}". Its type, description or index settings are not ones the form offers.`,
        };
      }
      fields.push({
        id: rowId(),
        name: fieldName,
        type,
        description: description ?? "",
        indexed: indexed !== false,
        indexStated: indexed !== undefined,
        indexTypes: types as AntflyType[],
        rest: fieldRest,
      });
    }
    types.push({
      id: rowId(),
      name,
      fields,
      searchedTogether,
      rest: typeRest,
      schemaRest,
    });
  }
  return { form: { defaultType: default_type ?? "", types, rest } };
}

/** The schema a form holds, as the API takes it. Rows without a name are left out. */
export function schemaFromForm(form: SchemaForm): TableSchema {
  const documentSchemas: Record<string, Json> = {};
  for (const type of form.types) {
    const name = type.name.trim();
    if (!name) continue;
    const properties: Record<string, Json> = {};
    for (const field of type.fields) {
      const fieldName = field.name.trim();
      if (!fieldName) continue;
      properties[fieldName] = {
        type: field.type,
        ...(field.description.trim() ? { description: field.description.trim() } : {}),
        ...(field.indexStated || !field.indexed ? { "x-antfly-index": field.indexed } : {}),
        ...(field.indexed && field.indexTypes.length > 0
          ? { "x-antfly-types": field.indexTypes }
          : {}),
        ...field.rest,
      };
    }
    const searchedTogether = type.searchedTogether.filter((field) => field in properties);
    documentSchemas[name] = {
      ...type.rest,
      schema: {
        type: "object",
        ...(Object.keys(properties).length > 0 || type.fields.length > 0 ? { properties } : {}),
        ...(searchedTogether.length > 0 ? { "x-antfly-include-in-all": searchedTogether } : {}),
        ...type.schemaRest,
      },
    };
  }
  const defaultType = form.defaultType.trim();
  return {
    ...form.rest,
    ...(defaultType ? { default_type: defaultType } : {}),
    document_schemas: documentSchemas,
  } as TableSchema;
}

/** The schema as the text the JSON editor shows. */
export function schemaJson(schema: unknown): string {
  return JSON.stringify(schema ?? { document_schemas: {} }, null, 2);
}

/** The schema a text holds, or why it cannot be used. */
export function parseSchemaJson(
  text: string
): { schema: TableSchema; error?: never } | { error: string; schema?: never } {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return { error: "This is not valid JSON. Check its brackets, quotes and commas." };
  }
  if (!isObject(value)) return { error: "A schema is one JSON object." };
  // The version is the server's to set.
  const { version: _version, ...schema } = value;
  return { schema: schema as TableSchema };
}

/** What is wrong with a form's rows, as one sentence, or null. */
export function schemaFormError(form: SchemaForm): string | null {
  const typeNames = new Set<string>();
  for (const type of form.types) {
    const name = type.name.trim();
    if (!name) return "Enter a name for every document type, or remove the ones without one.";
    if (typeNames.has(name)) return `Two document types are named "${name}". Rename one.`;
    typeNames.add(name);
    const fieldNames = new Set<string>();
    for (const field of type.fields) {
      const fieldName = field.name.trim();
      if (!fieldName)
        return `Enter a name for every field of "${name}", or remove the ones without one.`;
      if (RESERVED_FIELD_NAMES.includes(fieldName)) {
        return `A field cannot be named "${fieldName}". Antfly keeps that name for itself.`;
      }
      if (fieldNames.has(fieldName)) {
        return `Two fields of "${name}" are named "${fieldName}". Rename one.`;
      }
      fieldNames.add(fieldName);
    }
  }
  const defaultType = form.defaultType.trim();
  if (defaultType && !typeNames.has(defaultType)) {
    return `The default document type "${defaultType}" is not one of the document types.`;
  }
  return null;
}

/** The fields of a type that can be searched together: the ones indexed as text. */
export function searchableTogether(type: SchemaDocumentType): string[] {
  return type.fields
    .filter(
      (field) =>
        field.name.trim() !== "" &&
        field.indexed &&
        field.indexTypes.some((indexType) => TEXT_INDEX_TYPES.includes(indexType))
    )
    .map((field) => field.name.trim());
}

/** Every field name a form's document types hold, once each, in order of name. */
export function schemaFieldNames(schema: unknown): string[] {
  if (!isObject(schema) || !isObject(schema.document_schemas)) return [];
  const names = new Set<string>();
  for (const documentSchema of Object.values(schema.document_schemas)) {
    const properties =
      isObject(documentSchema) && isObject(documentSchema.schema)
        ? documentSchema.schema.properties
        : undefined;
    if (isObject(properties)) for (const name of Object.keys(properties)) names.add(name);
  }
  return [...names].sort((a, b) => a.localeCompare(b));
}

// Detecting fields from documents.

function jsonType(value: unknown): FieldType {
  if (Array.isArray(value)) return "array";
  if (value === null || value === undefined) return "string";
  if (typeof value === "object") return "object";
  if (typeof value === "number") return "number";
  if (typeof value === "boolean") return "boolean";
  return "string";
}

function indexTypesFor(type: FieldType, value: unknown): AntflyType[] {
  if (type === "number") return ["numeric"];
  if (type === "array") return ["keyword"];
  if (type === "boolean" || type === "object") return [];
  if (typeof value === "string") {
    if (/^\d{4}-\d{2}-\d{2}(T|\s)?\d{2}:\d{2}/.test(value)) return ["datetime"];
    if (/<[a-z][\s\S]*>/i.test(value)) return ["html"];
  }
  return ["text"];
}

/**
 * The documents a pasted or chosen text holds: one JSON object, an array of
 * them, or one object to a line. Null when the text is none of these.
 */
export function documentsFromText(text: string): Json[] | null {
  const trimmed = text.trim();
  if (!trimmed) return null;
  try {
    const parsed: unknown = JSON.parse(trimmed);
    const items = Array.isArray(parsed) ? parsed : [parsed];
    const documents = items.filter(isObject);
    return documents.length > 0 ? documents : null;
  } catch {
    // One object to a line.
  }
  const documents: Json[] = [];
  for (const line of trimmed.split("\n")) {
    if (!line.trim()) continue;
    try {
      const parsed: unknown = JSON.parse(line);
      if (isObject(parsed)) documents.push(parsed);
    } catch {
      return null;
    }
  }
  return documents.length > 0 ? documents : null;
}

/** A field found in documents: how many of its type's documents hold it, and a value it holds. */
export interface DetectedField {
  /** The document type, from `_type`, or "default". */
  type: string;
  name: string;
  /** How many documents of the type hold the field. */
  seen: number;
  /** How many documents of the type there are. */
  of: number;
  /** The first value that is not null, or null when every value is. */
  example: unknown;
  /** True when the field was added to the form; false when the form had it. */
  added: boolean;
}

/** The fields of documents, by document type, most often seen first. */
function detect(
  documents: Json[]
): Map<string, { count: number; fields: Map<string, { seen: number; example: unknown }> }> {
  const byType = new Map<
    string,
    { count: number; fields: Map<string, { seen: number; example: unknown }> }
  >();
  for (const document of documents) {
    const typeName =
      typeof document._type === "string" && document._type ? document._type : "default";
    const found = byType.get(typeName) ?? { count: 0, fields: new Map() };
    byType.set(typeName, found);
    found.count += 1;
    for (const [key, value] of Object.entries(document)) {
      if (key.startsWith("_") || RESERVED_FIELD_NAMES.includes(key)) continue;
      const known = found.fields.get(key);
      if (known) {
        known.seen += 1;
        if (known.example === null && value !== null) known.example = value;
      } else {
        found.fields.set(key, { seen: 1, example: value });
      }
    }
  }
  return byType;
}

function fieldFrom(name: string, example: unknown): SchemaField {
  const fieldType = jsonType(example);
  return newField({ name, type: fieldType, indexTypes: indexTypesFor(fieldType, example) });
}

/**
 * Adds to a form the document types and fields found in documents. A document
 * names its type in `_type`, and one without it is of the type "default". A
 * field the form already has is left as it is. Returns the form, how many
 * fields were added, and every field found with how often it was seen.
 */
export function addDetectedFields(
  form: SchemaForm,
  documents: Json[]
): { form: SchemaForm; added: number; detected: DetectedField[]; types: number } {
  const byType = detect(documents);
  let added = 0;
  const detected: DetectedField[] = [];
  const types = form.types.map((type) => ({ ...type, fields: [...type.fields] }));
  for (const [typeName, found] of byType) {
    let type = types.find((candidate) => candidate.name.trim() === typeName);
    if (!type) {
      type = newDocumentType(typeName);
      types.push(type);
    }
    const existing = new Set(type.fields.map((field) => field.name.trim()));
    const fields = [...found.fields.entries()].sort((a, b) => b[1].seen - a[1].seen);
    for (const [name, { seen, example }] of fields) {
      const isNew = !existing.has(name);
      detected.push({ type: typeName, name, seen, of: found.count, example, added: isNew });
      if (!isNew) continue;
      type.fields.push(fieldFrom(name, example));
      added += 1;
    }
  }
  return { form: { ...form, types }, added, detected, types: byType.size };
}

/**
 * The fields of one document type, read from documents in place of the ones
 * it has. Every document is read as one of this type, whatever its `_type`.
 * The fields searched together keep only the names that are still fields.
 * Returns null when the documents hold no field.
 */
export function replaceFieldsFromDocuments(
  type: SchemaDocumentType,
  documents: Json[]
): SchemaDocumentType | null {
  const found = detect(documents.map((document) => ({ ...document, _type: "default" })));
  const fields = [...(found.get("default")?.fields.entries() ?? [])].sort(
    (a, b) => b[1].seen - a[1].seen
  );
  if (fields.length === 0) return null;
  const names = new Set(fields.map(([name]) => name));
  return {
    ...type,
    fields: fields.map(([name, { example }]) => fieldFrom(name, example)),
    searchedTogether: type.searchedTogether.filter((name) => names.has(name)),
  };
}
