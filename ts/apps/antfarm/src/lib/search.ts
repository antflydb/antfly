/**
 * How a search reads on its page: its address, the form its request is
 * filled in with, the request it sends, how its result is drawn and exported,
 * and what to say when a request fails. Search and Search component both
 * describe a table's fields and indexes with what is here.
 * Its two requests go through `@antfly/sdk`, whose refusals carry their HTTP
 * status and the server's answer.
 */

import {
  type GeneratorConfig,
  type IndexStatus,
  type QueryBuilderResult,
  type QueryHit,
  type QueryResult,
  queryResultHitsTotal,
  type TableQueryRequest,
  type TableStatus,
} from "@antfly/sdk";
import { ApiRequestError, sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import {
  emptyFilterGroup,
  type FilterGroup,
  filterProblem,
  groupFromQuery,
  queryFromGroup,
  rowId,
} from "@/lib/search-filters";
import {
  type ArtifactRetrievalDefaults,
  builderArtifactRetrievalDefaults,
  buildTableQueryRequest,
  parseTableQueryRequest,
  requestArtifactRetrievalDefaults,
  tableQueryBuilderConversionBlocker,
  tableQueryInput,
  tableQueryJsonSafetyBlocker,
  tableRequiresSafeProjection,
} from "@/lib/search-request";
import { type TablesApi, tableQueryKey } from "@/lib/tables";

export type SearchResult = QueryResult;
export type SearchHit = QueryHit;
export type SearchRequest = TableQueryRequest;

// The fields and indexes of a table.

/** A field a query or a filter can test, by the name the index knows it under. */
export interface SearchableField {
  /** The name sent to the API: `title`, or `title__keyword` for a field indexed more than one way. */
  name: string;
  /** The name shown: "title (keyword)". */
  label: string;
}

/** The fields of a table's schema, as Search and Search component offer them. */
export interface SchemaFields {
  /** The fields a query can test, with one entry for each way a field is indexed. */
  searchable: SearchableField[];
  /** The fields a result can show, by name. */
  returnable: string[];
  /**
   * The type of each field, by the name a query or a result uses for it, as a
   * person reads it: "string, indexed as text and keyword".
   */
  types: Record<string, string>;
}

type FieldProperty = {
  type?: string;
  "x-antfly-index"?: boolean;
  "x-antfly-types"?: string[];
};

/** The ways one field is indexed, as the names a query uses for them. */
function fieldVariations(field: string, types: string[]): SearchableField[] {
  const fields: SearchableField[] = [];
  const several = types.length > 1;
  if (types.includes("text") || types.length === 0) {
    fields.push({ name: field, label: several ? `${field} (text)` : field });
  }
  if (several && types.includes("keyword")) {
    fields.push({ name: `${field}__keyword`, label: `${field} (keyword)` });
  }
  if (types.includes("search_as_you_type")) {
    fields.push({ name: `${field}__2gram`, label: `${field} (as you type)` });
    // A field indexed as you type is indexed as text too.
    if (!types.includes("text")) fields.push({ name: field, label: `${field} (text)` });
  }
  return fields;
}

/** A field's type as a person reads it: "string, indexed as text and keyword". */
function typeText(property: FieldProperty, types: string[]): string {
  const indexed = types.map((type) => type.replace(/_/g, " "));
  const as =
    indexed.length > 0
      ? `indexed as ${indexed.length > 1 ? `${indexed.slice(0, -1).join(", ")} and ${indexed[indexed.length - 1]}` : indexed[0]}`
      : "";
  return [property.type ?? "", as].filter(Boolean).join(", ") || "No type named";
}

/** The fields a table's schema names. A field that is not indexed, an embedding and a blob are left out. */
export function schemaFields(table: Pick<TableStatus, "schema"> | null | undefined): SchemaFields {
  const searchable = new Map<string, SearchableField>();
  const returnable = new Set<string>();
  const typeOf: Record<string, string> = {};
  const documentSchemas = (table?.schema?.document_schemas ?? {}) as Record<
    string,
    { schema?: { properties?: Record<string, FieldProperty> } }
  >;
  for (const documentSchema of Object.values(documentSchemas)) {
    for (const [field, property] of Object.entries(documentSchema.schema?.properties ?? {})) {
      const types = property["x-antfly-types"] ?? [];
      if (property["x-antfly-index"] === false) continue;
      if (types.some((type) => type === "embedding" || type === "blob")) continue;
      returnable.add(field);
      const text = typeText(property, types);
      typeOf[field] ??= text;
      for (const variation of fieldVariations(field, types)) {
        if (!searchable.has(variation.name)) searchable.set(variation.name, variation);
        typeOf[variation.name] ??= text;
      }
    }
  }
  return {
    searchable: [...searchable.values()].sort((a, b) => a.name.localeCompare(b.name)),
    returnable: [...returnable].sort((a, b) => a.localeCompare(b)),
    types: typeOf,
  };
}

type IndexConfig = {
  distance_metric?: string;
  sparse?: boolean;
  name?: string;
  type?: string;
  embedder?: { model?: string };
};

function configOf(index: IndexStatus): IndexConfig {
  return (index.config ?? {}) as IndexConfig;
}

/** An index a search can name, with the model a vector index embeds with. */
export interface SearchIndex {
  /** Only dense indexes accept a distance threshold. */
  metric?: string;
  name: string;
  /** The name with the model beside it: "by_meaning (all-minilm)". */
  label: string;
}

function searchIndexes(indexes: IndexStatus[], type: string): SearchIndex[] {
  return indexes
    .filter((index) => configOf(index).type === type)
    .map((index) => {
      const { name = "", embedder, sparse, distance_metric } = configOf(index);
      const metric =
        type === "embeddings" && !sparse ? (distance_metric ?? "l2_squared") : undefined;
      return { name, metric, label: embedder?.model ? `${name} (${embedder.model})` : name };
    })
    .filter((index) => index.name !== "")
    .sort((a, b) => a.name.localeCompare(b.name));
}

/** The vector indexes of a table: the ones a semantic search can use. */
export function vectorIndexes(indexes: IndexStatus[]): SearchIndex[] {
  return searchIndexes(indexes, "embeddings");
}

/** The full-text indexes of a table. */
export function fullTextIndexes(indexes: IndexStatus[]): SearchIndex[] {
  return searchIndexes(indexes, "full_text");
}

// The form.

export interface OrderRow {
  id: string;
  field: string;
  descending: boolean;
}

export interface RangeRow {
  id: string;
  name: string;
  from: string;
  to: string;
}

export const BUCKET_AGGREGATIONS = [
  { value: "terms", label: "Terms" },
  { value: "range", label: "Number ranges" },
  { value: "date_range", label: "Date ranges" },
  { value: "histogram", label: "Histogram" },
  { value: "date_histogram", label: "Date histogram" },
] as const;

export const METRIC_AGGREGATIONS = [
  { value: "sum", label: "Sum" },
  { value: "avg", label: "Average" },
  { value: "min", label: "Lowest" },
  { value: "max", label: "Highest" },
  { value: "count", label: "Count" },
  { value: "stats", label: "Statistics" },
  { value: "cardinality", label: "Distinct values" },
] as const;

export type AggregationType =
  | (typeof BUCKET_AGGREGATIONS)[number]["value"]
  | (typeof METRIC_AGGREGATIONS)[number]["value"];

const AGGREGATION_TYPES: string[] = [...BUCKET_AGGREGATIONS, ...METRIC_AGGREGATIONS].map(
  (type) => type.value
);

export const CALENDAR_INTERVALS = [
  "minute",
  "hour",
  "day",
  "week",
  "month",
  "quarter",
  "year",
] as const;

/** One aggregation. It holds the values of every kind, so changing its kind keeps what was typed. */
export interface AggregationRow {
  id: string;
  name: string;
  type: AggregationType;
  field: string;
  /** The most buckets of a terms aggregation. */
  size: string;
  /** The width of a histogram's buckets. */
  interval: string;
  calendarInterval: string;
  ranges: RangeRow[];
}

export function newRangeRow(): RangeRow {
  return { id: rowId("range"), name: "", from: "", to: "" };
}

export function newAggregationRow(): AggregationRow {
  return {
    id: rowId("aggregation"),
    name: "",
    type: "terms",
    field: "",
    size: "10",
    interval: "10",
    calendarInterval: "day",
    ranges: [newRangeRow()],
  };
}

export function newOrderRow(): OrderRow {
  return { id: rowId("order"), field: "", descending: false };
}

/** What the request form holds. Numbers are kept as typed. */
export interface SearchForm {
  query: string;
  /** The vector indexes a query is run against. With none, a query is a full-text search. */
  vectorIndexes: string[];
  /** Per-index threshold as typed, in cosine similarity or native distance. */
  thresholds: Record<string, string>;
  /** The full-text index a query is run against. Empty is the index of the table's schema. */
  fullTextIndex: string;
  /** The fields to return, separated by commas. Empty returns every field. */
  fields: string;
  filter: FilterGroup;
  /** Empty is the server's number of results for this kind of search. */
  limit: string;
  offset: string;
  order: OrderRow[];
  aggregations: AggregationRow[];
  /** True to ask for the trace of how the search was run. */
  trace: boolean;
}

export function emptySearchForm(): SearchForm {
  return {
    query: "",
    vectorIndexes: [],
    thresholds: {},
    fullTextIndex: "",
    fields: "",
    filter: emptyFilterGroup(),
    limit: "",
    offset: "",
    order: [],
    aggregations: [],
    trace: false,
  };
}

/** The field names typed into "Fields to return". */
export function splitFields(text: string): string[] {
  return [
    ...new Set(
      text
        .split(",")
        .map((field) => field.trim())
        .filter(Boolean)
    ),
  ];
}

/** "Fields to return" with one more field named. */
export function addField(text: string, field: string): string {
  return [...new Set([...splitFields(text), field])].join(", ");
}

type Json = Record<string, unknown>;

function isObject(value: unknown): value is Json {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function wholeNumber(text: string, least: number): number | null {
  const typed = text.trim();
  if (!/^\d+$/.test(typed)) return null;
  const value = Number(typed);
  return value >= least ? value : null;
}

/** One aggregation as the API takes it. */
function aggregationRequest(row: AggregationRow): Json {
  const request: Json = { type: row.type, field: row.field.trim() };
  if (row.type === "terms") request.size = Number(row.size);
  if (row.type === "histogram") request.interval = Number(row.interval);
  if (row.type === "date_histogram") request.calendar_interval = row.calendarInterval;
  if (row.type === "range" || row.type === "date_range") {
    const numeric = row.type === "range";
    const bound = (text: string) => (numeric ? Number(text) : text.trim());
    request[numeric ? "ranges" : "date_ranges"] = row.ranges.map((range) => ({
      name: range.name.trim(),
      ...(range.from.trim() ? { from: bound(range.from) } : {}),
      ...(range.to.trim() ? { to: bound(range.to) } : {}),
    }));
  }
  return request;
}

/** The aggregations of the form as the API takes them, by name, or undefined when there are none. */
export function aggregationsRequest(rows: AggregationRow[]): Json | undefined {
  if (rows.length === 0) return undefined;
  return Object.fromEntries(rows.map((row) => [row.name.trim(), aggregationRequest(row)]));
}

function rangeRows(value: unknown, numeric: boolean): RangeRow[] | null {
  if (!Array.isArray(value)) return null;
  const rows: RangeRow[] = [];
  for (const range of value) {
    if (!isObject(range) || typeof range.name !== "string") return null;
    if (!Object.keys(range).every((key) => ["name", "from", "to"].includes(key))) return null;
    const bound = (entry: unknown) =>
      entry === undefined
        ? ""
        : typeof entry === (numeric ? "number" : "string")
          ? String(entry)
          : null;
    const from = bound(range.from);
    const to = bound(range.to);
    if (from === null || to === null) return null;
    rows.push({ id: rowId("range"), name: range.name, from, to });
  }
  return rows;
}

/** The rows of the form for the aggregations of a request, or null when the form has no fields for one. */
export function aggregationRows(aggregations: unknown): AggregationRow[] | null {
  if (aggregations === undefined) return [];
  if (!isObject(aggregations)) return null;
  const rows: AggregationRow[] = [];
  for (const [name, value] of Object.entries(aggregations)) {
    if (!isObject(value) || typeof value.field !== "string") return null;
    const type = value.type;
    if (typeof type !== "string" || !AGGREGATION_TYPES.includes(type)) return null;
    const row = { ...newAggregationRow(), name, type: type as AggregationType, field: value.field };
    const own: Record<string, string[]> = {
      terms: ["size"],
      histogram: ["interval"],
      date_histogram: ["calendar_interval"],
      range: ["ranges"],
      date_range: ["date_ranges"],
    };
    const allowed = ["type", "field", ...(own[type] ?? [])];
    if (!Object.keys(value).every((key) => allowed.includes(key))) return null;
    if (type === "terms") {
      if (typeof value.size !== "number") return null;
      row.size = String(value.size);
    }
    if (type === "histogram") {
      if (typeof value.interval !== "number") return null;
      row.interval = String(value.interval);
    }
    if (type === "date_histogram") {
      if (!(CALENDAR_INTERVALS as readonly unknown[]).includes(value.calendar_interval))
        return null;
      row.calendarInterval = value.calendar_interval as string;
    }
    if (type === "range" || type === "date_range") {
      const ranges = rangeRows(
        type === "range" ? value.ranges : value.date_ranges,
        type === "range"
      );
      if (!ranges) return null;
      row.ranges = ranges;
    }
    rows.push(row);
  }
  return rows;
}

function orderRequest(rows: OrderRow[]): Array<{ field: string; desc: boolean }> | undefined {
  if (rows.length === 0) return undefined;
  return rows.map((row) => ({ field: row.field.trim(), desc: row.descending }));
}

function orderRows(order: unknown): OrderRow[] | null {
  if (order === undefined) return [];
  if (!Array.isArray(order)) return null;
  const rows: OrderRow[] = [];
  for (const entry of order) {
    if (!isObject(entry) || typeof entry.field !== "string") return null;
    if (!Object.keys(entry).every((key) => key === "field" || key === "desc")) return null;
    if (entry.desc !== undefined && typeof entry.desc !== "boolean") return null;
    rows.push({ id: rowId("order"), field: entry.field, descending: entry.desc === true });
  }
  return rows;
}

/** What the form still needs before its request can be sent, as one sentence, or null. */
export function formProblem(form: SearchForm): string | null {
  if (form.limit.trim() && wholeNumber(form.limit, 1) === null) {
    return "Enter the limit as a whole number above zero.";
  }
  if (form.offset.trim() && wholeNumber(form.offset, 0) === null) {
    return "Enter the offset as a whole number.";
  }
  const filter = filterProblem(form.filter);
  if (filter) return filter;
  if (form.order.some((row) => !row.field.trim())) return "Enter a field for every sort field.";
  const names = form.aggregations.map((row) => row.name.trim());
  if (names.some((name) => !name)) return "Enter a name for every aggregation.";
  if (new Set(names).size !== names.length) return "Give every aggregation its own name.";
  for (const row of form.aggregations) {
    if (!row.field.trim()) return "Enter a field for every aggregation.";
    if (row.type === "terms" && wholeNumber(row.size, 1) === null) {
      return "Enter the size of a terms aggregation as a whole number above zero.";
    }
    if (row.type === "histogram" && !(Number(row.interval) > 0)) {
      return "Enter the interval of a histogram as a number above zero.";
    }
    if (row.type === "range" || row.type === "date_range") {
      if (row.ranges.some((range) => !range.name.trim())) return "Enter a name for every range.";
      if (row.ranges.some((range) => !range.from.trim() && !range.to.trim())) {
        return "Enter where every range starts or ends.";
      }
      if (
        row.type === "range" &&
        row.ranges.some(
          (range) => !Number.isFinite(Number(range.from)) || !Number.isFinite(Number(range.to))
        )
      ) {
        return "Enter the bounds of a number range as numbers.";
      }
    }
  }
  return null;
}

/** What a request is built against: the table and its indexes. */
export interface SearchContext {
  table: TableStatus;
  indexes: IndexStatus[];
}

export type SearchKind = "semantic" | "full-text" | "filter" | "browse";

/** What kind of search a form runs. A query with a vector index is a semantic search. */
export function searchKind(
  form: Pick<SearchForm, "query" | "vectorIndexes" | "filter">
): SearchKind {
  const hasQuery = form.query.trim().length > 0;
  if (hasQuery) return form.vectorIndexes.length > 0 ? "semantic" : "full-text";
  return queryFromGroup(form.filter) ? "filter" : "browse";
}

/** What kind of search the form runs, as the one line under the query. */
export function searchKindSentence(form: SearchForm): string {
  const filtered = queryFromGroup(form.filter) !== null;
  switch (searchKind(form)) {
    case "semantic":
      return filtered
        ? "This runs a semantic search on the documents the filters match."
        : "This runs a semantic search.";
    case "full-text":
      return filtered
        ? "This runs a full-text search on the documents the filters match."
        : "This runs a full-text search.";
    case "filter":
      return "With no query, this returns the documents the filters match.";
    default:
      return "With no query and no filters, this returns the table's documents.";
  }
}

function artifactDefaults(
  form: SearchForm,
  context: SearchContext
): ArtifactRetrievalDefaults | null {
  return builderArtifactRetrievalDefaults(
    context.indexes,
    form.query,
    form.vectorIndexes,
    context.table,
    form.fullTextIndex
  );
}

/** What "Fields to return" says about a table that keeps large source fields, or null. */
export function projectionHint(form: SearchForm, context: SearchContext): string | null {
  if (!tableRequiresSafeProjection(context.indexes, context.table)) return null;
  if (splitFields(form.fields).length > 0) return null;
  const fields = artifactDefaults(form, context)?.projectionFields;
  if (fields && fields.length > 0) {
    return `This table keeps large source fields. With no fields named, a result holds ${fields.join(", ")} alone.`;
  }
  return "This table keeps large source fields. With no fields named, a result holds document keys alone.";
}

/** Cosine distance and similarity are complements. Avoid displaying
 * rounding noise such as 0.30000000000000004 in a request preview. */
function complement(value: number): number {
  return Number((1 - value).toPrecision(15));
}

export function maxDistance(metric: string, text: string): number | null {
  if (!/^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(text.trim())) return null;
  const value = Number(text);
  if (!Number.isFinite(Math.fround(value))) return null;
  if (metric === "cosine") return value >= -1 && value <= 1 ? complement(value) : null;
  if (metric === "l2_squared" && value < 0) return null;
  return value;
}

function thresholdsOfRequest(
  request: SearchRequest,
  context: SearchContext
): Record<string, string> {
  const indexes = vectorIndexes(context.indexes);
  return Object.fromEntries(
    Object.entries(request.index_distance_bounds ?? {}).flatMap(([name, bound]) => {
      const metric = indexes.find((index) => index.name === name)?.metric;
      const distance = bound?.max_distance;
      if (!metric || typeof distance !== "number") return [];
      return [[name, String(metric === "cosine" ? complement(distance) : distance)]];
    })
  );
}

/** The request the form sends, and what it still needs before it can be sent. */
export function requestOfForm(
  form: SearchForm,
  context: SearchContext
): { request: SearchRequest; needs: string | null; invalidThreshold?: true } {
  const artifacts = artifactDefaults(form, context);
  const filter = queryFromGroup(form.filter);
  const request = buildTableQueryRequest({
    query: form.query,
    queryIndexes: form.vectorIndexes,
    fullTextIndex: form.fullTextIndex,
    selectedFields: splitFields(form.fields),
    semanticQuery: JSON.stringify({
      limit: wholeNumber(form.limit, 1) ?? undefined,
      offset: wholeNumber(form.offset, 0) ?? undefined,
      order_by: orderRequest(form.order),
      aggregations: aggregationsRequest(form.aggregations),
    }),
    filterQuery: JSON.stringify(filter ?? {}),
    includeProfile: form.trace,
    artifactSearchFields: artifacts?.searchFields,
    artifactProjectionFields: artifacts?.projectionFields,
    returnArtifactMatches: artifacts?.returnMatches,
    requireSafeProjection: tableRequiresSafeProjection(context.indexes, context.table),
  });
  if (Object.keys(form.thresholds).length) {
    const metrics = new Map(
      vectorIndexes(context.indexes).map(({ name, metric }) => [name, metric])
    );
    const bounds = new Map<string, { max_distance: number }>();
    for (const [name, value] of Object.entries(form.thresholds)) {
      if (!value.trim()) continue;
      const metric = metrics.get(name);
      if (!metric) {
        return {
          request,
          needs: `The threshold for ${name} requires a dense index. Change the index selection or reset the request.`,
          invalidThreshold: true,
        };
      }
      if (!form.vectorIndexes.includes(name)) continue;
      const distance = maxDistance(metric, value);
      if (distance === null) {
        const range =
          metric === "cosine"
            ? "a similarity from -1 to 1"
            : metric === "l2_squared"
              ? "a nonnegative distance"
              : "a finite distance";
        return { request, needs: `Enter ${range} for ${name}.`, invalidThreshold: true };
      }
      bounds.set(name, { max_distance: distance });
    }
    if (request.semantic_search && bounds.size)
      request.index_distance_bounds = Object.fromEntries(bounds);
  }
  const selection = searchKind(form) === "semantic" ? artifacts?.selectionError : undefined;
  return { request, needs: formProblem(form) ?? selection ?? null };
}

/** A request as the text the JSON editor shows. */
export function requestJson(request: SearchRequest): string {
  return JSON.stringify(request, null, 2);
}

/** The request the JSON editor holds, and what it still needs before it can be sent. */
export function requestOfJson(
  json: string,
  context: SearchContext
): { request: SearchRequest | null; needs: string | null } {
  const request = parseTableQueryRequest(json);
  if (!request) return { request: null, needs: "Enter the request as one JSON object." };
  const projection =
    tableRequiresSafeProjection(context.indexes, context.table) ||
    requestArtifactRetrievalDefaults(context.indexes, request, context.table) !== null;
  return { request, needs: tableQueryJsonSafetyBlocker(projection, request) };
}

function strings(value: unknown): string[] {
  return Array.isArray(value)
    ? value.filter((item): item is string => typeof item === "string")
    : [];
}

/**
 * The form for a request written as JSON, or why the form cannot show it. The
 * form takes a request up only when it would send the same request back.
 */
export function formOfRequest(
  request: SearchRequest,
  context: SearchContext
): { form: SearchForm; refused?: never } | { refused: string; form?: never } {
  const source = request as Json;
  const artifacts = requestArtifactRetrievalDefaults(context.indexes, request, context.table);
  const aggregations = aggregationRows(source.aggregations);
  const order = orderRows(source.order_by);
  const form: SearchForm = {
    query: tableQueryInput(request, artifacts?.searchFields),
    vectorIndexes: strings(source.indexes),
    thresholds: thresholdsOfRequest(request, context),
    fullTextIndex: typeof source.full_text_index === "string" ? source.full_text_index : "",
    fields: strings(source.fields).join(", "),
    filter: groupFromQuery(source.filter_query),
    limit: typeof source.limit === "number" ? String(source.limit) : "",
    offset: typeof source.offset === "number" ? String(source.offset) : "",
    order: order ?? [],
    aggregations: aggregations ?? [],
    trace: source.profile === true,
  };
  const refused = tableQueryBuilderConversionBlocker(request, requestOfForm(form, context).request);
  return refused ? { refused } : { form };
}

// The request, in the address.

/** What the page holds for its request: the form, or the same request as JSON. */
export type SearchDraft = { mode: "form"; form: SearchForm } | { mode: "json"; json: string };

const REQUEST_PARAMS = [
  "q",
  "index",
  "text-index",
  "threshold",
  "fields",
  "filter",
  "limit",
  "offset",
  "order",
  "aggregations",
  "trace",
  "mode",
];

/** The parameter that says a request was written as JSON. The JSON itself is never in the address. */
const MODE_PARAM = "mode";

/**
 * Parameters an older address held a request's JSON in. They are not read,
 * and are taken out of the address.
 */
export const SEARCH_OLD_PARAMS = ["request"];

/** The result's own views, as the address names them. The first is the default, and "Raw" follows them. */
export const SEARCH_VIEWS = [
  { value: "list", label: "List" },
  { value: "table", label: "Table" },
];

export type SearchView = "list" | "table" | "raw";

/** The view an address names. An address from before "Raw" named it "json". */
export function readSearchView(params: URLSearchParams): SearchView {
  const view = params.get("view");
  if (view === "raw" || view === "json") return "raw";
  return view === "table" ? "table" : "list";
}

/**
 * The parameters that hold a request. A request that was run always names `q`,
 * or `mode=json` for one written as JSON, whose JSON stays on the page.
 */
export function searchParamsOfDraft(draft: SearchDraft): URLSearchParams {
  const params = new URLSearchParams();
  if (draft.mode === "json") {
    params.set(MODE_PARAM, "json");
    return params;
  }
  const { form } = draft;
  params.set("q", form.query);
  for (const index of form.vectorIndexes) params.append("index", index);
  for (const [name, value] of Object.entries(form.thresholds)) {
    if (form.vectorIndexes.includes(name) && value.trim())
      params.append("threshold", `${name}:${value.trim()}`);
  }
  if (form.fullTextIndex) params.set("text-index", form.fullTextIndex);
  const fields = splitFields(form.fields);
  if (fields.length > 0) params.set("fields", fields.join(","));
  const filter = queryFromGroup(form.filter);
  if (filter) params.set("filter", JSON.stringify(filter));
  if (form.limit.trim()) params.set("limit", form.limit.trim());
  if (form.offset.trim()) params.set("offset", form.offset.trim());
  for (const row of form.order) {
    params.append("order", `${row.field.trim()}:${row.descending ? "desc" : "asc"}`);
  }
  const aggregations = aggregationsRequest(form.aggregations);
  if (aggregations) params.set("aggregations", JSON.stringify(aggregations));
  if (form.trace) params.set("trace", "1");
  return params;
}

function parseJson(text: string | null): unknown {
  if (!text) return undefined;
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

/** True when the address names a request written as JSON. */
export function namesJsonRequest(params: URLSearchParams): boolean {
  return params.get(MODE_PARAM) === "json";
}

/**
 * The request an address holds, or null for an address that holds none: the
 * page as it is before the first run. An address that names a request written
 * as JSON takes it from `json`, the JSON that was run on the page, and is
 * null without it.
 */
export function readSearchDraft(
  params: URLSearchParams,
  json: string | null = null
): SearchDraft | null {
  if (namesJsonRequest(params)) return json === null ? null : { mode: "json", json };
  if (!params.has("q")) return null;
  const order = params.getAll("order").map((entry) => {
    const at = entry.lastIndexOf(":");
    const direction = at >= 0 ? entry.slice(at + 1) : "";
    const named = direction === "asc" || direction === "desc";
    return {
      id: rowId("order"),
      field: named ? entry.slice(0, at) : entry,
      descending: direction === "desc",
    };
  });
  return {
    mode: "form",
    form: {
      query: params.get("q") ?? "",
      vectorIndexes: params.getAll("index").filter(Boolean),
      thresholds: Object.fromEntries(
        params.getAll("threshold").flatMap((entry) => {
          const at = entry.lastIndexOf(":");
          return at > 0 ? [[entry.slice(0, at), entry.slice(at + 1)]] : [];
        })
      ),
      fullTextIndex: params.get("text-index") ?? "",
      fields: splitFields(params.get("fields") ?? "").join(", "),
      filter: groupFromQuery(parseJson(params.get("filter"))),
      limit: params.get("limit") ?? "",
      offset: params.get("offset") ?? "",
      order,
      aggregations: aggregationRows(parseJson(params.get("aggregations"))) ?? [],
      trace: params.get("trace") === "1",
    },
  };
}

/** The request part of an address, as one text: two addresses hold the same request when it is equal. */
export function searchRequestKey(params: URLSearchParams): string {
  const kept = new URLSearchParams();
  for (const name of REQUEST_PARAMS) {
    for (const value of params.getAll(name)) kept.append(name, value);
  }
  return kept.toString();
}

/** Search, with the request it shows when one is given. */
export function searchPath(table: string, draft?: SearchDraft, view?: SearchView): string {
  const params = draft ? searchParamsOfDraft(draft) : new URLSearchParams();
  if (view && view !== "list") params.set("view", view);
  const search = params.toString();
  const path = tablePagePath(table, "search");
  return search ? `${path}?${search}` : path;
}

/** The index a form drops when the table no longer has it. */
export function withLiveIndexes(form: SearchForm, indexes: IndexStatus[]): SearchForm {
  const vector = new Set(vectorIndexes(indexes).map((index) => index.name));
  const fullText = new Set(fullTextIndexes(indexes).map((index) => index.name));
  const kept = form.vectorIndexes.filter((name) => vector.has(name));
  const fullTextIndex = fullText.has(form.fullTextIndex) ? form.fullTextIndex : "";
  if (kept.length === form.vectorIndexes.length && fullTextIndex === form.fullTextIndex)
    return form;
  return { ...form, vectorIndexes: kept, fullTextIndex };
}

// Requests.

/**
 * The parts of a request that only read the table's own documents and
 * indexes. A semantic or hybrid search embeds its query with the embedder its
 * index is configured with.
 */
const READ_ONLY_PARTS = new Set([
  "table",
  "full_text_search",
  "full_text_index",
  "semantic_search",
  "indexes",
  "filter_prefix",
  "filter_query",
  "exclusion_query",
  "aggregations",
  "fields",
  "hierarchy",
  "highlight",
  "limit",
  "offset",
  "order_by",
  "search_effort",
  "search_after",
  "search_before",
  "distance_under",
  "distance_over",
  "index_distance_bounds",
  "count",
  "profile",
  "timeout_ms",
]);

/**
 * True when a request only reads the server's own tables and indexes, so it
 * may run when the page opens from a link, a reload or the history. A request
 * with any other part, such as a generator, an answer step, a reranker, an
 * evaluation or a model or connection of its own, waits for the person.
 */
export function searchOnlyReadsServer(request: SearchRequest): boolean {
  return Object.entries(request).every(
    ([part, value]) => value === undefined || READ_ONLY_PARTS.has(part)
  );
}

/** The key the result of one request is kept under in the query cache. */
export function searchQueryKey(apiUrl: string, table: string, request: string) {
  return [...tableQueryKey(apiUrl, table), "search", request] as const;
}

/** Runs one search and returns its result, or null when the server answered with none. */
export async function runSearch(
  api: TablesApi,
  table: string,
  request: SearchRequest,
  signal?: AbortSignal
): Promise<SearchResult | null> {
  const answer = await api.client.tables.query(table, request, { signal });
  const result = (answer?.responses?.[0] as SearchResult | undefined) ?? null;
  const status = (result as { status?: unknown } | null)?.status;
  // An answer can carry the refusal of its one request inside it.
  if (typeof status === "number" && status >= 400) {
    throw new ApiRequestError(`HTTP ${status}`, status, result);
  }
  return result;
}

/** A filter a model wrote from a description, with what the model says about it. */
export interface SearchProposal {
  /** The description the filter was written from. */
  description: string;
  /** The filter, as the API takes it. */
  filter: Record<string, unknown>;
  explanation: string | null;
  /** How sure the model is: "High confidence (85%)", or null when it does not say. */
  confidence: string | null;
  warnings: string[];
}

function confidenceLabel(confidence: number | undefined): string | null {
  if (typeof confidence !== "number") return null;
  const word = confidence >= 0.8 ? "High" : confidence >= 0.5 ? "Medium" : "Low";
  return `${word} confidence (${Math.round(confidence * 100)}%)`;
}

/** Asks a model to write the filter for a search described in words. */
export async function describeSearch(
  api: TablesApi,
  input: {
    table: string;
    description: string;
    fields: string[];
    generator: GeneratorConfig | null;
  },
  signal?: AbortSignal
): Promise<SearchProposal> {
  const result = (await api.client.queryBuilderAgent(
    {
      intent: input.description.trim(),
      table: input.table,
      ...(input.fields.length > 0 ? { schema_fields: input.fields } : {}),
      ...(input.generator ? { generator: input.generator } : {}),
    },
    { signal }
  )) as QueryBuilderResult | null;
  if (!result || !isObject(result.query)) {
    throw new ApiRequestError("The model wrote no request.", 502);
  }
  return {
    description: input.description.trim(),
    filter: result.query,
    explanation: result.explanation?.trim() || null,
    confidence: confidenceLabel(result.confidence),
    warnings: (result.warnings ?? []).filter(Boolean),
  };
}

// How a result reads.

export function searchHits(result: SearchResult | null | undefined): SearchHit[] {
  return result?.hits?.hits ?? [];
}

/** The fields the hits of a result hold, by name. */
export function resultFields(result: SearchResult | null | undefined): string[] {
  const fields = new Set<string>();
  for (const hit of searchHits(result)) {
    for (const field of Object.keys(hit._source ?? {})) fields.add(field);
  }
  return [...fields].sort((a, b) => a.localeCompare(b));
}

export const RESULT_ORDERS = [
  { value: "relevance", label: "Relevance" },
  { value: "key", label: "Document key" },
  { value: "returned", label: "As returned" },
] as const;

export type ResultOrder = (typeof RESULT_ORDERS)[number]["value"];

/**
 * The order the result is shown in until the person chooses one: best match
 * first, or as returned for a request that names its own order.
 */
export function defaultResultOrder(request: SearchRequest | null | undefined): ResultOrder {
  const order = (request as { order_by?: unknown } | null | undefined)?.order_by;
  return Array.isArray(order) && order.length > 0 ? "returned" : "relevance";
}

/** The hits in the order the result section shows them. The request's own order is "As returned". */
export function orderHits(hits: SearchHit[], order: ResultOrder): SearchHit[] {
  if (order === "relevance") return [...hits].sort((a, b) => (b._score ?? 0) - (a._score ?? 0));
  if (order === "key") return [...hits].sort((a, b) => (a._id ?? "").localeCompare(b._id ?? ""));
  return hits;
}

/** A score as the result shows it. */
export function formatScore(score: number | undefined): string | null {
  return typeof score === "number" ? score.toFixed(4) : null;
}

/** How long a search took. The API reports milliseconds. */
export function formatSearchTime(milliseconds: number): string {
  if (milliseconds < 1) return "under 1 ms";
  if (milliseconds < 1000) return `${Math.round(milliseconds)} ms`;
  return `${(milliseconds / 1000).toFixed(1)} s`;
}

/** How many documents came back, as the result bar shows it: "10 of 41". */
export function searchCount(result: SearchResult): string {
  const shown = searchHits(result).length.toLocaleString("en-US");
  const total = queryResultHitsTotal(result);
  if (!total) return shown;
  return `${shown} of ${total.relation === "gte" ? "at least " : ""}${total.value.toLocaleString("en-US")}`;
}

/** The models that embedded the query of a semantic search, or null for any other search. */
export function searchModels(
  request: SearchRequest | null | undefined,
  indexes: IndexStatus[]
): string | null {
  const named = strings((request as Json | null | undefined)?.indexes);
  if (named.length === 0 || !(request as Json).semantic_search) return null;
  const models = named.flatMap((name) => {
    const config = indexes.map(configOf).find((entry) => entry.name === name);
    return config?.embedder?.model ? [config.embedder.model] : [];
  });
  return models.length > 0 ? [...new Set(models)].join(", ") : null;
}

/** One line about a result: "10 of 41 matching documents, in 3 ms." */
export function searchSummary(result: SearchResult): string {
  const shown = searchHits(result).length;
  const total = queryResultHitsTotal(result);
  const took = typeof result.took === "number" ? `, in ${formatSearchTime(result.took)}` : "";
  if (!total)
    return `${shown.toLocaleString("en-US")} ${shown === 1 ? "document" : "documents"}${took}.`;
  const count = `${total.relation === "gte" ? "at least " : ""}${total.value.toLocaleString("en-US")}`;
  return `${shown.toLocaleString("en-US")} of ${count} matching ${total.value === 1 ? "document" : "documents"}${took}.`;
}

/** The first text a hit holds that says what the document is, cut to a few lines. */
export function hitPreview(hit: SearchHit): string | null {
  const source = hit._source ?? {};
  for (const field of ["title", "name", "description", "text", "content"]) {
    const value = source[field];
    if (value === undefined || value === null) continue;
    if (typeof value === "string") return value.length > 200 ? `${value.slice(0, 200)}…` : value;
    if (Array.isArray(value)) return `${value.length} ${value.length === 1 ? "item" : "items"}`;
    if (typeof value === "object") return `${Object.keys(value).length} fields`;
    return String(value);
  }
  return null;
}

/** One aggregation of a result: its buckets, or its measures. */
export type AggregationOutcome =
  | { name: string; kind: "buckets"; buckets: Array<{ label: string; count: number }> }
  | { name: string; kind: "measures"; measures: Array<{ label: string; value: number }> };

const MEASURES: ReadonlyArray<{ key: string; label: string }> = [
  { key: "value", label: "Value" },
  { key: "count", label: "Count" },
  { key: "min", label: "Lowest" },
  { key: "max", label: "Highest" },
  { key: "sum", label: "Sum" },
  { key: "avg", label: "Average" },
];

/** The aggregations of a result, in the order the request named them. */
export function aggregationOutcomes(result: SearchResult | null | undefined): AggregationOutcome[] {
  const outcomes: AggregationOutcome[] = [];
  for (const [name, value] of Object.entries(result?.aggregations ?? {})) {
    const aggregation = value as Json;
    if (Array.isArray(aggregation.buckets)) {
      outcomes.push({
        name,
        kind: "buckets",
        buckets: (aggregation.buckets as Json[]).map((bucket) => ({
          label: String(bucket.key_as_string || bucket.key),
          count: typeof bucket.doc_count === "number" ? bucket.doc_count : 0,
        })),
      });
      continue;
    }
    const measures = MEASURES.flatMap(({ key, label }) =>
      typeof aggregation[key] === "number" ? [{ label, value: aggregation[key] as number }] : []
    );
    if (measures.length > 0) outcomes.push({ name, kind: "measures", measures });
  }
  return outcomes;
}

/** A number of an aggregation, with two decimals at most. */
export function formatMeasure(value: number): string {
  return value.toLocaleString("en-US", { maximumFractionDigits: 2 });
}

// Export.

function csvCell(value: unknown): string {
  if (value === undefined || value === null) return "";
  const text = typeof value === "object" ? JSON.stringify(value) : String(value);
  return `"${text.replace(/"/g, '""')}"`;
}

/** The hits of a result as CSV: the key, the score, then every field any hit holds. */
export function resultsCsv(result: SearchResult): string {
  const fields = resultFields(result);
  const rows = searchHits(result).map((hit) =>
    [
      csvCell(hit._id),
      hit._score === undefined ? "" : String(hit._score),
      ...fields.map((field) => csvCell(hit._source?.[field])),
    ].join(",")
  );
  return [["_id", "_score", ...fields].join(","), ...rows].join("\n");
}

/** A result as the API returned it, as indented JSON. */
export function resultJson(result: SearchResult): string {
  return JSON.stringify(result, null, 2);
}

/** The trace of a result as indented JSON, or null for a search run without one. */
export function traceJson(result: SearchResult): string | null {
  return result.profile ? JSON.stringify(result.profile, null, 2) : null;
}

// Sentences.

export const SEARCH_DESCRIPTION =
  "Find documents in this table by meaning, by text and by filters, and read what each match holds.";

export const SEARCH_BEFORE = "Run the search to see the documents it matches.";

export const SEARCH_EMPTY = "No documents match this search.";

export const NO_TRACE = "The server returned no trace for this search.";

export const SEARCH_QUERY_PLACEHOLDER = "Words to search for";

export type SearchAction = "search" | "describe" | "load";

const FALLBACK: Record<SearchAction, string> = {
  search: "The search could not be run. Retry in a moment.",
  describe: "The request could not be written. Try again in a moment.",
  load: "The table's indexes could not be loaded. Retry in a moment.",
};

/**
 * What the server answered a refused or failed request with, as text to show
 * as data under the page's own sentence, or null when it answered with
 * nothing. A refusal of the session is the shared sentence alone.
 */
export function searchRefusalData(error: unknown): string | null {
  const status = statusOfError(error);
  if (status === null || status < 400 || status === 401 || status === 403) {
    return null;
  }
  const body = (error as { body?: unknown }).body;
  if (body === undefined || body === null || body === "") return null;
  return typeof body === "string" ? body : JSON.stringify(body, null, 2);
}

/** What to say when a request of Search fails. The sentence never holds text from the server. */
export function searchErrorMessage(action: SearchAction, error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (action === "search") {
    if (status === 400 || status === 422) {
      return "The server did not accept this search. Check the query, the filters, the order and the aggregations.";
    }
    if (status === 404) return "This table or an index the search names no longer exists.";
    if (status === 408 || status === 504) {
      return "The search took too long. Narrow it with a filter or a lower limit, then retry.";
    }
  }
  if (action === "describe") {
    if (status === 400 || status === 422) {
      return "The server could not write a request from this description. Describe the search another way.";
    }
    if (status === 404 || status === 501) {
      return "This server cannot write a request from a description.";
    }
    if (status === 502) return "The model wrote no request. Describe the search another way.";
  }
  if (status === 503) return "The server is busy. Try again in a moment.";
  return FALLBACK[action];
}
