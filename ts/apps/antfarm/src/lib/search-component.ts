/**
 * The search component a person builds on Search component: what its form
 * holds, what it still needs, and the React code that draws it with
 * `@antfly/components`.
 */

import {
  jsStringArray,
  jsStringLiteral,
  jsxStringArrayProp,
  jsxStringProp,
} from "@/lib/code-literals";
import { tablePagePath } from "@/lib/routes";
import { splitFields } from "@/lib/search";
import { rowId } from "@/lib/search-filters";

export interface FacetRow {
  id: string;
  title: string;
  field: string;
}

export const THUMBNAIL_SIZES = [
  { value: "small", label: "Small, 64 pixels", className: "w-16 h-16" },
  { value: "medium", label: "Medium, 96 pixels", className: "w-24 h-24" },
  { value: "large", label: "Large, 160 pixels", className: "w-40 h-40" },
] as const;

export type ThumbnailSize = (typeof THUMBNAIL_SIZES)[number]["value"];

/** What the request form holds. Numbers are kept as typed, and lists of fields as text. */
export interface ComponentForm {
  /** True to search by meaning with vector indexes, false to search text fields. */
  semantic: boolean;
  searchFields: string;
  vectorIndexes: string[];
  /** The most results of a semantic search. */
  limit: string;
  autosuggest: boolean;
  autosuggestSemantic: boolean;
  autosuggestFields: string;
  autosuggestIndexes: string[];
  autosuggestLimit: string;
  autosuggestMinChars: string;
  showResults: boolean;
  pagination: boolean;
  itemsPerPage: string;
  resultFields: string;
  titleField: string;
  thumbnails: boolean;
  thumbnailField: string;
  thumbnailSize: ThumbnailSize;
  showFacets: boolean;
  facets: FacetRow[];
}

export function newFacetRow(): FacetRow {
  return { id: rowId("facet"), title: "", field: "" };
}

export function emptyComponentForm(): ComponentForm {
  return {
    semantic: false,
    searchFields: "",
    vectorIndexes: [],
    limit: "5",
    autosuggest: false,
    autosuggestSemantic: false,
    autosuggestFields: "",
    autosuggestIndexes: [],
    autosuggestLimit: "10",
    autosuggestMinChars: "2",
    showResults: true,
    pagination: true,
    itemsPerPage: "10",
    resultFields: "",
    titleField: "",
    thumbnails: false,
    thumbnailField: "",
    thumbnailSize: "medium",
    showFacets: true,
    facets: [],
  };
}

function within(text: string, least: number, most: number): number | null {
  if (!/^\d+$/.test(text.trim())) return null;
  const value = Number(text.trim());
  return value >= least && value <= most ? value : null;
}

/** What the form still needs before the component can be built, as one sentence, or null. */
export function componentProblem(form: ComponentForm): string | null {
  if (form.semantic) {
    if (form.vectorIndexes.length === 0) return "Choose a vector index to search.";
    if (within(form.limit, 1, 100) === null)
      return "Enter the result limit as a number from 1 to 100.";
  } else if (splitFields(form.searchFields).length === 0) {
    return "Enter a field to search.";
  }
  if (form.autosuggest) {
    if (within(form.autosuggestLimit, 1, 50) === null) {
      return "Enter the most suggestions as a number from 1 to 50.";
    }
    if (within(form.autosuggestMinChars, 1, 10) === null) {
      return "Enter the fewest characters as a number from 1 to 10.";
    }
  }
  if (form.showResults && form.pagination && !form.semantic) {
    if (within(form.itemsPerPage, 1, 100) === null) {
      return "Enter the results on a page as a number from 1 to 100.";
    }
  }
  if (form.showFacets && form.facets.some((facet) => !facet.title.trim() || !facet.field.trim())) {
    return "Enter a title and a field for every facet.";
  }
  return null;
}

/** The component as it is drawn and written as code: the form with its lists read and its numbers checked. */
export interface ComponentSpec {
  /** The address of the data API, as the component is given it. */
  url: string;
  table: string;
  semantic: boolean;
  searchFields: string[];
  vectorIndexes: string[];
  limit: number;
  /** The suggestions, or null when the component has none. */
  autosuggest: {
    fields: string[];
    /** The vector indexes of semantic suggestions, or null for suggestions from text. */
    vectorIndexes: string[] | null;
    limit: number;
    minChars: number;
  } | null;
  /** The results, or null when the component draws none. */
  results: {
    /** The results on a page, or null without pages. A semantic search has no pages. */
    itemsPerPage: number | null;
    fields: string[];
    titleField: string;
    /** The field that holds each result's image address, or empty. */
    thumbnailField: string;
    thumbnailSize: ThumbnailSize;
  } | null;
  facets: Array<{ id: string; title: string; field: string }>;
}

/** The component a form describes. Read it only for a form that has no problem. */
export function componentSpec(
  form: ComponentForm,
  at: { url: string; table: string }
): ComponentSpec {
  const suggestFields = splitFields(form.autosuggestFields);
  const suggests =
    form.autosuggest &&
    (form.autosuggestSemantic ? form.autosuggestIndexes.length > 0 : suggestFields.length > 0);
  return {
    url: at.url,
    table: at.table,
    semantic: form.semantic,
    searchFields: splitFields(form.searchFields),
    vectorIndexes: form.vectorIndexes,
    limit: within(form.limit, 1, 100) ?? 5,
    autosuggest: suggests
      ? {
          fields: suggestFields,
          vectorIndexes: form.autosuggestSemantic ? form.autosuggestIndexes : null,
          limit: within(form.autosuggestLimit, 1, 50) ?? 10,
          minChars: within(form.autosuggestMinChars, 1, 10) ?? 2,
        }
      : null,
    results: form.showResults
      ? {
          itemsPerPage:
            form.pagination && !form.semantic ? (within(form.itemsPerPage, 1, 100) ?? 10) : null,
          fields: splitFields(form.resultFields),
          titleField: form.titleField.trim(),
          thumbnailField: form.thumbnails ? form.thumbnailField.trim() : "",
          thumbnailSize: form.thumbnailSize,
        }
      : null,
    facets: form.showFacets
      ? form.facets.map((facet, index) => ({
          id: `facet-${index + 1}`,
          title: facet.title.trim(),
          field: facet.field.trim(),
        }))
      : [],
  };
}

/** The class names that size a thumbnail. */
export function thumbnailClassName(size: ThumbnailSize): string {
  return THUMBNAIL_SIZES.find((entry) => entry.value === size)?.className ?? "w-24 h-24";
}

/**
 * The React code of a component, as a person copies it into their app. Every
 * string from the form or the address is written as a string literal in braces.
 */
export function componentCode(spec: ComponentSpec): string {
  const facets = spec.facets
    .map(
      (facet) => `        <Facet
          ${jsxStringProp("id", facet.id)}
          ${jsxStringArrayProp("fields", [facet.field])}
          seeMore="See more"
          ${jsxStringProp("placeholder", `Filter ${facet.title}...`)}
        />`
    )
    .join("\n");

  const searchProps = spec.semantic
    ? `
        searchBoxId="main"
        ${jsxStringArrayProp("semanticIndexes", spec.vectorIndexes)}
        limit={${spec.limit}}`
    : `
        searchBoxId="main"
        ${jsxStringArrayProp("fields", spec.searchFields)}`;

  const autosuggest = spec.autosuggest
    ? `
        <Autosuggest${
          spec.autosuggest.vectorIndexes
            ? `
          ${jsxStringArrayProp("semanticIndexes", spec.autosuggest.vectorIndexes)}`
            : ""
        }
          ${jsxStringArrayProp("fields", spec.autosuggest.fields)}
          limit={${spec.autosuggest.limit}}
          minChars={${spec.autosuggest.minChars}}
        />`
    : "";

  const { results } = spec;
  const resultsCode = results
    ? `
      <Results${searchProps}
        id="result"
        items={(data) =>
          Array.isArray(data)
            ? data.map(({ _source, _id }) => {${
              results.thumbnailField
                ? `
                const thumbnailUrl = _source ? _source[${jsStringLiteral(results.thumbnailField)}] : null;`
                : ""
            }${
              results.titleField
                ? `
                const title = _source ? _source[${jsStringLiteral(results.titleField)}] : null;`
                : ""
            }
                return (
                  <div key={_id} className="p-2 border-b">
                    <div className="flex gap-4">${
                      results.thumbnailField
                        ? `
                      <div ${jsxStringProp("className", `shrink-0 ${thumbnailClassName(results.thumbnailSize)} bg-muted rounded-lg overflow-hidden flex items-center justify-center`)}>
                        {thumbnailUrl ? (
                          <img src={String(thumbnailUrl)} alt="" className="w-full h-full object-cover" />
                        ) : (
                          <div className="text-muted-foreground text-xs text-center p-2">No image</div>
                        )}
                      </div>`
                        : ""
                    }
                      <div className="flex-1 min-w-0">${
                        results.titleField
                          ? `
                        {title !== undefined && title !== null && (
                          <div className="text-lg font-semibold mb-2">{String(title)}</div>
                        )}`
                          : ""
                      }
                        {_source &&${
                          results.fields.length > 0
                            ? `
                          ${jsStringArray(results.fields)}.map((field) => {
                            const value = _source[field];
                            return value !== undefined ? (
                              <div key={field} className="text-sm">
                                <strong>{field}:</strong> {String(value)}
                              </div>
                            ) : null;
                          })`
                            : `
                          Object.entries(_source).map(([key, value]) => (
                            <div key={key} className="text-sm">
                              <strong>{key}:</strong> {String(value)}
                            </div>
                          ))`
                        }}
                      </div>
                    </div>
                  </div>
                );
              })
            : []
        }${
          results.itemsPerPage
            ? `
        itemsPerPage={${results.itemsPerPage}}`
            : ""
        }
      />`
    : "";

  const parts = ["Antfly", "QueryBox"];
  if (spec.facets.length > 0) parts.push("Facet");
  if (results) parts.push("Results");
  if (spec.autosuggest) parts.push("Autosuggest");

  return `import { ${parts.join(", ")} } from "@antfly/components";

export default function MySearchComponent() {
  return (
    <Antfly ${jsxStringProp("url", spec.url)} ${jsxStringProp("table", spec.table)}>
      <QueryBox id="main" mode="live">${autosuggest}
      </QueryBox>
${facets}${resultsCode}
    </Antfly>
  );
}`;
}

// The request, in the address.

export const COMPONENT_VIEWS = [
  { value: "preview", label: "Preview" },
  { value: "code", label: "Code" },
];

export type ComponentView = "preview" | "code" | "raw";

export function readComponentView(params: URLSearchParams): ComponentView {
  const view = params.get("view");
  return view === "code" || view === "raw" ? view : "preview";
}

/** The form as the address holds it. */
export function componentParam(form: ComponentForm): string {
  return JSON.stringify({
    ...form,
    facets: form.facets.map(({ title, field }) => ({ title, field })),
  });
}

/** The form an address holds, or null for an address that holds none. */
export function readComponentForm(params: URLSearchParams): ComponentForm | null {
  const text = params.get("component");
  if (!text) return null;
  let held: unknown;
  try {
    held = JSON.parse(text);
  } catch {
    return null;
  }
  if (typeof held !== "object" || held === null || Array.isArray(held)) return null;
  const empty = emptyComponentForm();
  const form: Record<string, unknown> = { ...empty };
  // A value is taken only when it is of the kind the form holds.
  for (const [key, standard] of Object.entries(empty)) {
    const value = (held as Record<string, unknown>)[key];
    if (key === "facets" || value === undefined) continue;
    if (Array.isArray(standard)) {
      if (Array.isArray(value)) form[key] = value.filter((item) => typeof item === "string");
    } else if (typeof value === typeof standard) {
      form[key] = value;
    }
  }
  if (!THUMBNAIL_SIZES.some((size) => size.value === form.thumbnailSize)) {
    form.thumbnailSize = empty.thumbnailSize;
  }
  const facets = (held as { facets?: unknown }).facets;
  form.facets = Array.isArray(facets)
    ? facets.flatMap((facet) =>
        typeof facet === "object" && facet !== null
          ? [
              {
                id: rowId("facet"),
                title: String((facet as { title?: unknown }).title ?? ""),
                field: String((facet as { field?: unknown }).field ?? ""),
              },
            ]
          : []
      )
    : [];
  return form as unknown as ComponentForm;
}

/** Search component, with the component it shows when one is given. */
export function searchComponentPath(
  table: string,
  form?: ComponentForm,
  view?: ComponentView
): string {
  const params = new URLSearchParams();
  if (form) params.set("component", componentParam(form));
  if (view && view !== "preview") params.set("view", view);
  const search = params.toString();
  const path = tablePagePath(table, "searchComponent");
  return search ? `${path}?${search}` : path;
}

// Sentences.

export const COMPONENT_DESCRIPTION =
  "Build a search box for this table with @antfly/components, try it, and copy its React code.";

export const COMPONENT_BEFORE =
  "Name a field to search, or choose a vector index, and the component is shown here to try, with its React code.";
