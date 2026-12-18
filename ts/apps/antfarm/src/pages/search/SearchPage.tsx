import {
  JsonEditable,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GeneratorConfig } from "@antfly/sdk";
import { useEffect, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import {
  formatGeneratorSummary,
  GENERATOR_DEFAULT_CONFIG,
  GeneratorSelector,
  getInheritedGeneratorLabels,
  QUERY_BUILDER_PROVIDERS,
} from "@/components/generator/GeneratorSelector";
import { useGeneratorPreference } from "@/hooks/use-generator-preference";
import { useIndexes } from "@/hooks/use-indexes";
import { useSearch } from "@/hooks/use-search";
import {
  aggregationOutcomes,
  defaultResultOrder,
  emptySearchForm,
  formatSearchTime,
  formOfRequest,
  fullTextIndexes,
  namesJsonRequest,
  projectionHint,
  type ResultOrder,
  readSearchDraft,
  readSearchView,
  requestJson,
  requestOfForm,
  requestOfJson,
  resultFields,
  resultJson,
  resultsCsv,
  SEARCH_BEFORE,
  SEARCH_DESCRIPTION,
  SEARCH_EMPTY,
  SEARCH_OLD_PARAMS,
  SEARCH_VIEWS,
  type SearchContext,
  type SearchDraft,
  type SearchForm,
  type SearchRequest,
  type SearchResult,
  schemaFields,
  searchCount,
  searchErrorMessage,
  searchHits,
  searchKindSentence,
  searchModels,
  searchOnlyReadsServer,
  searchParamsOfDraft,
  searchPath,
  searchRefusalData,
  searchRequestKey,
  searchSummary,
  vectorIndexes,
  withLiveIndexes,
} from "@/lib/search";
import { groupFromQuery, queryFromGroup } from "@/lib/search-filters";
import type { Table } from "@/lib/tables";
import { getAntfarmRuntimeConfig } from "@/runtime-config";
import { tableCrumb, useTablePage } from "../tables/use-table-page";
import { DescribeSearch, FilterModel } from "./describe-search";
import { SearchFormFields } from "./search-form";
import { ResultRefine, SearchResultBody, saveFile } from "./search-results";

const RUN = "Run search";

/** The request a draft sends, and what it still needs before it can be sent. */
function requestOfDraft(
  draft: SearchDraft,
  context: SearchContext
): { request: SearchRequest | null; needs: string | null } {
  return draft.mode === "json"
    ? requestOfJson(draft.json, context)
    : requestOfForm(draft.form, context);
}

function Search({ context }: { context: SearchContext }) {
  const table = context.table.name;
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const view = readSearchView(params);

  // The address holds the request that was run. A request written as JSON is
  // named in the address, and its JSON is held here: the JSON this visit ran
  // under that address. Arriving from a link, a reload or the history runs a
  // request that only reads the table. A request that reaches a model, a
  // generator or a connection fills the form in and waits until the person
  // runs it in this visit.
  const addressKey = searchRequestKey(params);
  const [ranJson, setRanJson] = useState<{ key: string; json: string } | null>(null);
  const heldJson = ranJson && ranJson.key === addressKey ? ranJson.json : null;
  const [submitted, setSubmitted] = useState<string | null>(null);
  const live = submitted === addressKey;
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address, or the JSON run, changes
  const inAddress = useMemo(() => {
    const held = readSearchDraft(params, heldJson);
    return held?.mode === "form"
      ? { ...held, form: withLiveIndexes(held.form, context.indexes) }
      : held;
  }, [addressKey, heldJson, context.indexes]);
  const addressRequest = useMemo(() => {
    if (!inAddress) return null;
    const { request, needs } = requestOfDraft(inAddress, context);
    return needs ? null : request;
  }, [inAddress, context]);
  const runs = live || (addressRequest !== null && searchOnlyReadsServer(addressRequest));
  const ran = runs ? inAddress : null;
  const ranRequest = runs ? addressRequest : null;

  // An address that names a request written as JSON, with none run, shows the
  // JSON editor with the request on the page, and runs nothing until the
  // person runs it.
  const shownDraft = (shown: SearchDraft | null): SearchDraft => {
    if (inAddress) return inAddress;
    if (!namesJsonRequest(params)) return { mode: "form", form: emptySearchForm() };
    if (shown?.mode === "json") return shown;
    const form = shown?.form ?? emptySearchForm();
    return { mode: "json", json: requestJson(requestOfForm(form, context).request) };
  };
  const [draft, setDraft] = useState<SearchDraft>(() => shownDraft(null));
  const [refused, setRefused] = useState<string | null>(null);
  // Arriving at another request, by a link or the back button, shows that
  // request. The address this page wrote itself holds what is already shown.
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setSubmitted(null);
    // The result of another request does not stand under this one.
    setHeld(null);
    setDraft(shownDraft);
    setRefused(null);
  }, [addressKey]);

  // An older address that holds a request's JSON loses it, and it is not read.
  // biome-ignore lint/correctness/useExhaustiveDependencies: only the address is compared
  useEffect(() => {
    if (!SEARCH_OLD_PARAMS.some((name) => params.has(name))) return;
    const next = new URLSearchParams(params);
    for (const name of SEARCH_OLD_PARAMS) next.delete(name);
    const query = next.toString();
    navigate(query ? `${searchPath(table)}?${query}` : searchPath(table), {
      replace: true,
      preventScrollReset: true,
    });
  }, [params]);

  const search = useSearch(table, ranRequest);
  // The last result stays on the page while the next request runs, and when it fails.
  const [held, setHeld] = useState<{ result: SearchResult; request: SearchRequest | null } | null>(
    null
  );
  useEffect(() => {
    if (search.result) setHeld({ result: search.result, request: ranRequest });
  }, [search.result, ranRequest]);
  const current = requestOfDraft(draft, context);
  const fields = useMemo(() => schemaFields(context.table), [context.table]);

  // The model that writes filters: the one chosen here, or the one in Preferences.
  const { dashboardGenerator: preferred } = useGeneratorPreference();
  // A personal plan is used by Ask and Answer pipeline alone.
  const inherited = preferred?.provider === "chatgpt" ? null : preferred;
  const [generator, setGenerator] = useState<GeneratorConfig | null>(null);
  const inheritedLabels = getInheritedGeneratorLabels(inherited);

  // What the result shows without a run, kept from one run to the next.
  const [hidden, setHidden] = useState<Set<string>>(new Set());
  const [order, setOrder] = useState<ResultOrder | null>(null);

  /** Runs the request the draft holds: the one on the page, or one just put in the form. */
  const run = (next: SearchDraft = draft) => {
    const { request, needs } = requestOfDraft(next, context);
    if (needs || !request) return;
    const key = searchRequestKey(searchParamsOfDraft(next));
    // JSON runs from here: the address only names it.
    if (next.mode === "json") setRanJson({ key, json: next.json });
    setSubmitted(key);
    const same =
      ran !== null &&
      (next.mode === "form" || JSON.stringify(request) === JSON.stringify(ranRequest));
    if (key === addressKey && same) {
      search.refetch();
      return;
    }
    // A request under the same address runs once it is submitted.
    if (key === addressKey) return;
    written.current = key;
    navigate(searchPath(table, next, view), { preventScrollReset: true });
  };

  const setForm = (form: SearchForm) => {
    setRefused(null);
    setDraft({ mode: "form", form });
  };

  const setEditing = (editing: boolean) => {
    setRefused(null);
    if (editing) {
      if (draft.mode === "form") {
        const { request, needs, invalidThreshold } = requestOfForm(draft.form, context);
        if (invalidThreshold) {
          setRefused(needs);
          return;
        }
        setDraft({ mode: "json", json: requestJson(request) });
      }
      return;
    }
    if (draft.mode !== "json") return;
    const { request } = requestOfJson(draft.json, context);
    if (!request) {
      setRefused("The form cannot show this text. Enter the request as one JSON object.");
      return;
    }
    const taken = formOfRequest(request, context);
    if (taken.form) setForm(taken.form);
    else setRefused(taken.refused);
  };

  const reset = () => {
    setRanJson(null);
    setSubmitted(null);
    setDraft({ mode: "form", form: emptySearchForm() });
    setRefused(null);
    setHeld(null);
    setHidden(new Set());
    setOrder(null);
    navigate(searchPath(table), { preventScrollReset: true });
  };

  const result = search.result ?? held?.result;
  const resultRequest = search.result ? ranRequest : held?.request;
  const hits = searchHits(result);
  const failed = search.isError && !search.isFetching;
  const refusalData = failed ? searchRefusalData(search.error) : null;
  // A source that is checked while results are shown says so above them, also when there are none.
  const checksSources = getAntfarmRuntimeConfig().sourceDiagnostics === true;
  const nothing =
    !failed &&
    result !== undefined &&
    result !== null &&
    hits.length === 0 &&
    aggregationOutcomes(result).length === 0 &&
    !checksSources;
  const returned = useMemo(() => resultFields(result), [result]);
  const shownFields = returned.filter((field) => !hidden.has(field));
  const shownOrder = order ?? defaultResultOrder(resultRequest);

  const viewHref = (value: string) => {
    const next = new URLSearchParams(params);
    if (value === "list") next.delete("view");
    else next.set("view", value);
    const query = next.toString();
    return query ? `${searchPath(table)}?${query}` : searchPath(table);
  };

  return (
    <WorkbenchPage
      title="Search"
      description={SEARCH_DESCRIPTION}
      parents={[tableCrumb(table)]}
      reset={{ label: "Reset request", onSelect: reset }}
      run={{
        label: RUN,
        running: search.isFetching,
        needs: current.needs,
        status: draft.mode === "form" ? searchKindSentence(draft.form) : null,
      }}
      onRun={() => run()}
      onCancel={search.cancel}
    >
      <WorkbenchRequest>
        <JsonEditable
          label="Search request"
          editing={draft.mode === "json"}
          onEditingChange={setEditing}
          json={draft.mode === "json" ? draft.json : ""}
          onJsonChange={(json) => {
            setRefused(null);
            setDraft({ mode: "json", json });
          }}
          refused={refused}
        >
          {draft.mode === "form" ? (
            <div className="flex w-full flex-col gap-6">
              <DescribeSearch
                table={table}
                fields={fields.searchable.map((field) => field.name)}
                generator={generator ?? inherited}
                current={queryFromGroup(draft.form.filter)}
                onUse={(filter) => setForm({ ...draft.form, filter: groupFromQuery(filter) })}
                onUseAndRun={(filter) => {
                  const next: SearchDraft = {
                    mode: "form",
                    form: { ...draft.form, filter: groupFromQuery(filter) },
                  };
                  setDraft(next);
                  run(next);
                }}
                modelPicker={
                  <FilterModel
                    chosen={
                      generator
                        ? formatGeneratorSummary(generator)
                        : inherited
                          ? `${formatGeneratorSummary(inherited)}, set in Preferences`
                          : "The server's default"
                    }
                  >
                    <GeneratorSelector
                      value={generator}
                      onChange={setGenerator}
                      defaultConfig={GENERATOR_DEFAULT_CONFIG}
                      defaultLabel={inheritedLabels.label}
                      defaultDescription={inheritedLabels.description}
                      customLabel="A model chosen here"
                      customDescription="Pick the provider and the model that write filters on this page."
                      providers={QUERY_BUILDER_PROVIDERS}
                      showTemperature={false}
                    />
                  </FilterModel>
                }
              />
              <SearchFormFields
                form={draft.form}
                onChange={setForm}
                vectorIndexes={vectorIndexes(context.indexes)}
                fullTextIndexes={fullTextIndexes(context.indexes)}
                fields={fields}
                projectionHint={projectionHint(draft.form, context)}
              />
            </div>
          ) : null}
        </JsonEditable>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Results"
        before={SEARCH_BEFORE}
        summary={result ? searchSummary(result) : undefined}
        ran={
          result
            ? {
                count: { label: "Documents", value: searchCount(result) },
                model: searchModels(resultRequest, context.indexes) ?? undefined,
                time: typeof result.took === "number" ? formatSearchTime(result.took) : undefined,
              }
            : undefined
        }
        empty={nothing ? SEARCH_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to run this search",
                message: searchErrorMessage("search", search.error),
                data: refusalData ? { label: "Server message", value: refusalData } : undefined,
              }
            : null
        }
        views={{ value: view, options: SEARCH_VIEWS, hrefFor: viewHref }}
        raw={{
          request: current.request ? requestJson(current.request) : null,
          response: result ? resultJson(result) : null,
        }}
        copy={result ? { label: "Copy results", value: resultJson(result) } : undefined}
        actions={
          result
            ? [
                {
                  label: "Export results as CSV",
                  onSelect: () =>
                    saveFile(`search-results-${Date.now()}.csv`, resultsCsv(result), "text/csv"),
                },
                {
                  label: "Export results as JSON",
                  onSelect: () =>
                    saveFile(
                      `search-results-${Date.now()}.json`,
                      resultJson(result),
                      "application/json"
                    ),
                },
              ]
            : undefined
        }
        refine={
          result && hits.length > 0 ? (
            <ResultRefine
              fields={returned}
              hidden={hidden}
              onHiddenChange={setHidden}
              order={shownOrder}
              onOrderChange={setOrder}
            />
          ) : undefined
        }
      >
        {result && !nothing && view !== "raw" ? (
          <SearchResultBody
            table={table}
            result={result}
            view={view}
            searchText={ran?.mode === "form" ? ran.form.query : ""}
            fields={shownFields}
            order={shownOrder}
            traceAsked={
              (resultRequest as { profile?: unknown } | null | undefined)?.profile === true
            }
          />
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

function SearchOf({ table }: { table: Table }) {
  const loaded = useIndexes(table.name);
  const context = useMemo(() => ({ table, indexes: loaded.indexes }), [table, loaded.indexes]);
  if (loaded.isLoading) return <WorkbenchPageSkeleton />;
  const failed = loaded.isError || loaded.denied;
  if (failed) {
    return (
      <WorkbenchPage
        title="Search"
        description={SEARCH_DESCRIPTION}
        parents={[tableCrumb(table.name)]}
        run={{ label: RUN }}
        onRun={() => {}}
        onCancel={() => {}}
        loadError={{
          title: "Unable to load this table's indexes",
          message: searchErrorMessage("load", loaded.error),
          onRetry: loaded.refetch,
          retrying: loaded.isFetching,
        }}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  return <Search context={context} />;
}

/** Search: a request to one table, and the documents it matches. */
export function SearchPage() {
  const page = useTablePage("workbench");
  if (page.state === "notice") {
    return (
      <WorkbenchPage
        title="Search"
        parents={[tableCrumb(page.name)]}
        notice={page.notice}
        run={{ label: RUN }}
        onRun={() => {}}
        onCancel={() => {}}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <SearchOf key={page.table.name} table={page.table} />;
}
