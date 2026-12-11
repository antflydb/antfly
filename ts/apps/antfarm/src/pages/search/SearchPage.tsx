import { Checkbox, Label } from "@antfly/design-system";
import {
  JsonEditable,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { GeneratorConfig } from "@antfly/sdk";
import { useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import {
  GENERATOR_DEFAULT_CONFIG,
  GeneratorSelector,
  getInheritedGeneratorLabels,
  QUERY_BUILDER_PROVIDERS,
} from "@/components/playground/GeneratorSelector";
import { useGeneratorPreference } from "@/hooks/use-generator-preference";
import { useIndexes } from "@/hooks/use-indexes";
import { useSearch } from "@/hooks/use-search";
import {
  aggregationOutcomes,
  emptySearchForm,
  formOfRequest,
  fullTextIndexes,
  projectionHint,
  readSearchDraft,
  readSearchView,
  requestJson,
  requestOfForm,
  requestOfJson,
  SEARCH_BEFORE,
  SEARCH_DESCRIPTION,
  SEARCH_EMPTY,
  SEARCH_VIEWS,
  type SearchContext,
  type SearchDraft,
  type SearchForm,
  type SearchRequest,
  schemaFields,
  searchErrorMessage,
  searchHits,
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
import { DescribeSearch } from "./describe-search";
import { SearchFormFields } from "./search-form";
import { SearchResultViews } from "./search-results";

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

  // The request in the address is the request that was run.
  const addressKey = searchRequestKey(params);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address changes
  const ran = useMemo(() => {
    const held = readSearchDraft(params);
    return held?.mode === "form"
      ? { ...held, form: withLiveIndexes(held.form, context.indexes) }
      : held;
  }, [addressKey, context.indexes]);
  const ranRequest = useMemo(() => {
    if (!ran) return null;
    const { request, needs } = requestOfDraft(ran, context);
    return needs ? null : request;
  }, [ran, context]);

  const [draft, setDraft] = useState<SearchDraft>(
    () => ran ?? { mode: "form", form: emptySearchForm() }
  );
  const [refused, setRefused] = useState<string | null>(null);
  // Arriving at another request, by a link or the back button, shows that
  // request. The address this page wrote itself holds what is already shown.
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setDraft(ran ?? { mode: "form", form: emptySearchForm() });
    setRefused(null);
  }, [addressKey]);

  const search = useSearch(table, ranRequest);
  const current = requestOfDraft(draft, context);
  const fields = useMemo(() => schemaFields(context.table), [context.table]);

  // The model that writes filters: the one chosen here, or the one in Preferences.
  const { dashboardGenerator: preferred } = useGeneratorPreference();
  // A personal plan is used by Ask and Answer pipeline alone.
  const inherited = preferred?.provider === "chatgpt" ? null : preferred;
  const [generator, setGenerator] = useState<GeneratorConfig | null>(null);
  const inheritedLabels = getInheritedGeneratorLabels(inherited);
  const traceId = useId();

  const run = () => {
    if (current.needs || !current.request) return;
    const next = searchParamsOfDraft(draft);
    const key = searchRequestKey(next);
    if (ran && key === addressKey) {
      search.refetch();
      return;
    }
    written.current = key;
    navigate(searchPath(table, draft, view), { preventScrollReset: true });
  };

  const setForm = (form: SearchForm) => setDraft({ mode: "form", form });

  const setEditing = (editing: boolean) => {
    setRefused(null);
    if (editing) {
      if (draft.mode === "form") {
        setDraft({ mode: "json", json: requestJson(requestOfForm(draft.form, context).request) });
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

  const result = search.result;
  const hits = searchHits(result);
  const failed = search.isError && !search.isFetching;
  const refusalData = failed && ran?.mode === "json" ? searchRefusalData(search.error) : null;
  // A source that is checked while results are shown says so above them, also when there are none.
  const checksSources = getAntfarmRuntimeConfig().sourceDiagnostics === true;
  const nothing =
    !failed &&
    result !== undefined &&
    hits.length === 0 &&
    aggregationOutcomes(result).length === 0 &&
    (view === "list" || view === "table") &&
    !checksSources;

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
      run={{ label: RUN, running: search.isFetching, needs: current.needs }}
      onRun={run}
      onCancel={search.cancel}
    >
      <WorkbenchRequest
        options={
          draft.mode === "form" ? (
            <>
              <div className="flex items-center gap-2">
                <Checkbox
                  id={traceId}
                  checked={draft.form.trace}
                  onCheckedChange={(checked) => setForm({ ...draft.form, trace: checked === true })}
                />
                <Label htmlFor={traceId} className="font-normal">
                  Include a trace of how the search was run
                </Label>
              </div>
              <fieldset className="flex min-w-0 flex-col gap-3">
                <legend className="text-sm font-medium text-foreground">
                  Model that writes filters
                </legend>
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
              </fieldset>
            </>
          ) : undefined
        }
      >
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
        empty={nothing ? SEARCH_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to run this search",
                message: searchErrorMessage("search", search.error),
                // A person who wrote the request as JSON reads what the server said about it.
                data: refusalData ? { label: "Server message", value: refusalData } : undefined,
              }
            : null
        }
        views={{ value: view, options: SEARCH_VIEWS, hrefFor: viewHref }}
      >
        {result && !nothing ? (
          <SearchResultViews
            table={table}
            result={result}
            view={view}
            searchText={ran?.mode === "form" ? ran.form.query : ""}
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
