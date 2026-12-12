/**
 * The filter of a search, as the form holds it and as the API takes it. A
 * filter is a group of conditions: the ones a document must match, the ones
 * it should match and the ones it must not match. A condition is one test of
 * a field, or a group of its own. What the form has no fields for is kept as
 * JSON, so nothing a request holds is lost by showing it in the form.
 */

export type FilterType =
  | "match"
  | "match_phrase"
  | "term"
  | "prefix"
  | "wildcard"
  | "regexp"
  | "fuzzy"
  | "query_string"
  | "numeric_range"
  | "match_all"
  | "match_none"
  | "group"
  | "all_of"
  | "any_of"
  | "json";

/** The kinds of condition, in the order the form offers them. */
export const FILTER_TYPES: ReadonlyArray<{ value: FilterType; label: string }> = [
  { value: "match", label: "Match" },
  { value: "match_phrase", label: "Match phrase" },
  { value: "term", label: "Term" },
  { value: "prefix", label: "Prefix" },
  { value: "wildcard", label: "Wildcard" },
  { value: "regexp", label: "Regular expression" },
  { value: "fuzzy", label: "Fuzzy term" },
  { value: "query_string", label: "Query string" },
  { value: "numeric_range", label: "Number range" },
  { value: "match_all", label: "Every document" },
  { value: "match_none", label: "No document" },
  { value: "group", label: "Group" },
  { value: "all_of", label: "All of" },
  { value: "any_of", label: "Any of" },
  { value: "json", label: "JSON" },
];

/** The API's name for the value of each condition that tests one field for text. */
const TEXT_KEYS = {
  match: "match",
  match_phrase: "match_phrase",
  term: "term",
  prefix: "prefix",
  wildcard: "wildcard",
  regexp: "regexp",
} as const;

type TextType = keyof typeof TEXT_KEYS;

function isTextType(type: FilterType): type is TextType {
  return type in TEXT_KEYS;
}

/** True for a condition that names the field it tests. */
export function filterTypeHasField(type: FilterType): boolean {
  return isTextType(type) || type === "fuzzy" || type === "numeric_range";
}

/** True for a condition that holds one typed value. */
export function filterTypeHasValue(type: FilterType): boolean {
  return isTextType(type) || type === "fuzzy" || type === "query_string";
}

export interface FilterGroup {
  must: FilterCondition[];
  should: FilterCondition[];
  mustNot: FilterCondition[];
  /**
   * True for a group read from a filter that is one condition and no group.
   * While it still holds that one condition, it is written back the same way.
   */
  bare?: boolean;
}

/** One condition. It holds the values of every kind, so changing its kind keeps what was typed. */
export interface FilterCondition {
  id: string;
  type: FilterType;
  /** The text, the term, the pattern or the query string. */
  value: string;
  /** The field tested. Empty tests every field. */
  field: string;
  fuzziness: string;
  min: string;
  max: string;
  inclusiveMin: boolean;
  inclusiveMax: boolean;
  /** The conditions of a group. */
  group: FilterGroup;
  /** The conditions of "All of" and "Any of". */
  items: FilterCondition[];
  /** A condition the form has no fields for, as JSON. */
  json: string;
}

let lastId = 0;

/** An id that tells one row of a repeating group from the others while the page is open. */
export function rowId(prefix: string): string {
  lastId += 1;
  return `${prefix}-${lastId}`;
}

export function emptyFilterGroup(): FilterGroup {
  return { must: [], should: [], mustNot: [] };
}

export function newFilterCondition(type: FilterType = "match"): FilterCondition {
  return {
    id: rowId("condition"),
    type,
    value: "",
    field: "",
    fuzziness: "1",
    min: "",
    max: "",
    inclusiveMin: true,
    inclusiveMax: false,
    group: emptyFilterGroup(),
    items: [],
    json: "{}",
  };
}

export function isEmptyFilterGroup(group: FilterGroup): boolean {
  return group.must.length === 0 && group.should.length === 0 && group.mustNot.length === 0;
}

type Json = Record<string, unknown>;

function isObject(value: unknown): value is Json {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function hasOnly(value: Json, keys: string[]): boolean {
  return Object.keys(value).every((key) => keys.includes(key));
}

function isEmptyObject(value: unknown): boolean {
  return isObject(value) && Object.keys(value).length === 0;
}

function conditions(value: unknown): FilterCondition[] | null {
  if (!Array.isArray(value)) return null;
  return value.map(conditionFromQuery);
}

/** The part of a group one of its keys holds: `{ conjuncts: [...] }` or `{ disjuncts: [...] }`. */
function groupPart(value: unknown, key: "conjuncts" | "disjuncts"): FilterCondition[] | null {
  if (value === undefined) return [];
  if (!isObject(value) || !hasOnly(value, [key])) return null;
  return conditions(value[key]);
}

function groupFromBoolean(query: Json): FilterGroup | null {
  if (!hasOnly(query, ["must", "should", "must_not"]) || Object.keys(query).length === 0) {
    return null;
  }
  const must = groupPart(query.must, "conjuncts");
  const should = groupPart(query.should, "disjuncts");
  const mustNot = groupPart(query.must_not, "disjuncts");
  return must && should && mustNot ? { must, should, mustNot } : null;
}

/** One condition, read from a query of the API. A query the form has no fields for is kept as JSON. */
export function conditionFromQuery(query: unknown): FilterCondition {
  const condition = newFilterCondition();
  const asJson = (): FilterCondition => ({
    ...condition,
    type: "json",
    json: JSON.stringify(query ?? {}, null, 2),
  });
  if (!isObject(query)) return asJson();

  for (const type of Object.keys(TEXT_KEYS) as TextType[]) {
    const key = TEXT_KEYS[type];
    if (!(key in query)) continue;
    // A term with a fuzziness is a fuzzy term, read below.
    if (type === "term" && ("fuzziness" in query || "prefix_length" in query)) continue;
    if (typeof query[key] !== "string" || !hasOnly(query, [key, "field"])) return asJson();
    if (query.field !== undefined && typeof query.field !== "string") return asJson();
    return { ...condition, type, value: query[key], field: (query.field as string) ?? "" };
  }
  if ("term" in query) {
    if (
      typeof query.term !== "string" ||
      typeof query.fuzziness !== "number" ||
      !hasOnly(query, ["term", "fuzziness", "field"]) ||
      (query.field !== undefined && typeof query.field !== "string")
    ) {
      return asJson();
    }
    return {
      ...condition,
      type: "fuzzy",
      value: query.term,
      fuzziness: String(query.fuzziness),
      field: (query.field as string) ?? "",
    };
  }
  if ("query" in query) {
    if (typeof query.query !== "string" || !hasOnly(query, ["query"])) return asJson();
    return { ...condition, type: "query_string", value: query.query };
  }
  if ("match_all" in query) {
    return hasOnly(query, ["match_all"]) && isEmptyObject(query.match_all)
      ? { ...condition, type: "match_all" }
      : asJson();
  }
  if ("match_none" in query) {
    return hasOnly(query, ["match_none"]) && isEmptyObject(query.match_none)
      ? { ...condition, type: "match_none" }
      : asJson();
  }
  if ("conjuncts" in query || "disjuncts" in query) {
    const key = "conjuncts" in query ? "conjuncts" : "disjuncts";
    const items = hasOnly(query, [key]) ? conditions(query[key]) : null;
    return items
      ? { ...condition, type: key === "conjuncts" ? "all_of" : "any_of", items }
      : asJson();
  }
  if ("must" in query || "should" in query || "must_not" in query) {
    const group = groupFromBoolean(query);
    return group ? { ...condition, type: "group", group } : asJson();
  }
  if ("min" in query || "max" in query) {
    const bound = (value: unknown) => value === undefined || typeof value === "number";
    const flag = (value: unknown) => value === undefined || typeof value === "boolean";
    if (
      !hasOnly(query, ["min", "max", "inclusive_min", "inclusive_max", "field"]) ||
      !bound(query.min) ||
      !bound(query.max) ||
      !flag(query.inclusive_min) ||
      !flag(query.inclusive_max) ||
      (query.field !== undefined && typeof query.field !== "string")
    ) {
      return asJson();
    }
    return {
      ...condition,
      type: "numeric_range",
      min: query.min === undefined ? "" : String(query.min),
      max: query.max === undefined ? "" : String(query.max),
      // The API includes the lower bound and leaves out the upper one unless told otherwise.
      inclusiveMin: (query.inclusive_min as boolean | undefined) ?? true,
      inclusiveMax: (query.inclusive_max as boolean | undefined) ?? false,
      field: (query.field as string) ?? "",
    };
  }
  return asJson();
}

function withField(query: Json, field: string): Json {
  return field.trim() ? { ...query, field: field.trim() } : query;
}

/** One condition, as the API takes it. A JSON condition that does not parse is an empty query. */
export function queryFromCondition(condition: FilterCondition): Json {
  switch (condition.type) {
    case "fuzzy":
      return withField(
        { term: condition.value, fuzziness: Number(condition.fuzziness) || 0 },
        condition.field
      );
    case "query_string":
      return { query: condition.value };
    case "numeric_range": {
      const query: Json = {};
      if (condition.min.trim()) {
        query.min = Number(condition.min);
        query.inclusive_min = condition.inclusiveMin;
      }
      if (condition.max.trim()) {
        query.max = Number(condition.max);
        query.inclusive_max = condition.inclusiveMax;
      }
      return withField(query, condition.field);
    }
    case "match_all":
      return { match_all: {} };
    case "match_none":
      return { match_none: {} };
    case "group":
      return queryFromGroup({ ...condition.group, bare: false }) ?? { match_all: {} };
    case "all_of":
      return { conjuncts: condition.items.map(queryFromCondition) };
    case "any_of":
      return { disjuncts: condition.items.map(queryFromCondition) };
    case "json":
      try {
        const parsed: unknown = JSON.parse(condition.json);
        return isObject(parsed) ? parsed : {};
      } catch {
        return {};
      }
    default:
      return withField({ [TEXT_KEYS[condition.type]]: condition.value }, condition.field);
  }
}

/** The filter the form starts with for a query of the API. Nothing, or `{}`, is no filter. */
export function groupFromQuery(query: unknown): FilterGroup {
  if (query === undefined || query === null || isEmptyObject(query)) return emptyFilterGroup();
  if (isObject(query)) {
    const group = groupFromBoolean(query);
    if (group) return group;
  }
  return { must: [conditionFromQuery(query)], should: [], mustNot: [], bare: true };
}

/** The filter as the API takes it, or null for a group with no conditions. */
export function queryFromGroup(group: FilterGroup): Json | null {
  if (isEmptyFilterGroup(group)) return null;
  const [only] = group.must;
  if (
    group.bare &&
    only &&
    group.must.length === 1 &&
    !group.should.length &&
    !group.mustNot.length
  ) {
    return queryFromCondition(only);
  }
  const query: Json = {};
  if (group.must.length > 0) query.must = { conjuncts: group.must.map(queryFromCondition) };
  if (group.should.length > 0) query.should = { disjuncts: group.should.map(queryFromCondition) };
  if (group.mustNot.length > 0) {
    query.must_not = { disjuncts: group.mustNot.map(queryFromCondition) };
  }
  return query;
}

function conditionProblem(condition: FilterCondition): string | null {
  if (filterTypeHasValue(condition.type) && !condition.value.trim()) {
    return "Enter a value for every filter condition.";
  }
  switch (condition.type) {
    case "fuzzy":
      return /^\d+$/.test(condition.fuzziness.trim())
        ? null
        : "Enter the fuzziness of a fuzzy term as a whole number.";
    case "numeric_range": {
      const { min, max } = condition;
      if (!min.trim() && !max.trim())
        return "Enter a lowest or a highest number for every number range.";
      const numeric = (text: string) => !text.trim() || Number.isFinite(Number(text));
      return numeric(min) && numeric(max) ? null : "Enter the bounds of a number range as numbers.";
    }
    case "json":
      try {
        return isObject(JSON.parse(condition.json))
          ? null
          : "A filter condition written as JSON must be one JSON object.";
      } catch {
        return "A filter condition written as JSON is not valid JSON.";
      }
    case "group":
      return filterProblem(condition.group);
    case "all_of":
    case "any_of":
      return condition.items.map(conditionProblem).find(Boolean) ?? null;
    default:
      return null;
  }
}

/** What a filter still needs before it can be sent, as one sentence, or null. */
export function filterProblem(group: FilterGroup): string | null {
  return (
    [...group.must, ...group.should, ...group.mustNot].map(conditionProblem).find(Boolean) ?? null
  );
}

/** How many conditions a filter holds, counting the ones inside its groups. */
export function countConditions(group: FilterGroup): number {
  const count = (condition: FilterCondition): number =>
    condition.type === "group"
      ? countConditions(condition.group)
      : condition.type === "all_of" || condition.type === "any_of"
        ? condition.items.reduce((total, item) => total + count(item), 0)
        : 1;
  return [...group.must, ...group.should, ...group.mustNot].reduce(
    (total, condition) => total + count(condition),
    0
  );
}
