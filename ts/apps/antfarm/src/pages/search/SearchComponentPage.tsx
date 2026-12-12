import { Antfly, Autosuggest, Facet, QueryBox, Results } from "@antfly/components";
import {
  Checkbox,
  HighlightedCodeBlock,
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
} from "@antfly/design-system";
import {
  FormField,
  RepeatingGroup,
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import type { QueryHit } from "@antfly/sdk";
import { type MutableRefObject, useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useApiConnection } from "@/hooks/use-api-connection";
import { useIndexes } from "@/hooks/use-indexes";
import { credentialsMayGoTo } from "@/lib/api-request";
import {
  addField,
  type SchemaFields,
  type SearchIndex,
  schemaFields,
  searchErrorMessage,
  splitFields,
  vectorIndexes as vectorIndexesOf,
} from "@/lib/search";
import {
  COMPONENT_BEFORE,
  COMPONENT_DESCRIPTION,
  COMPONENT_VIEWS,
  type ComponentForm,
  type ComponentSpec,
  componentCode,
  componentParam,
  componentProblem,
  componentSpec,
  emptyComponentForm,
  newFacetRow,
  readComponentForm,
  readComponentView,
  searchComponentPath,
  THUMBNAIL_SIZES,
  type ThumbnailSize,
  thumbnailClassName,
} from "@/lib/search-component";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";
import { FieldChips, type FieldOffer, RowField } from "./filter-fields";

/** The run of the pages that stand in for this one while it cannot be used. */
const STANDING_RUN = { on: "typing" as const, request: "" };

function Check({
  label,
  checked,
  onChange,
  disabled,
  help,
}: {
  label: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
  disabled?: boolean;
  help?: string;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <div className="flex flex-col gap-1">
      <div className="flex items-center gap-2">
        <Checkbox
          id={id}
          checked={checked}
          disabled={disabled}
          aria-describedby={help ? helpId : undefined}
          onCheckedChange={(value) => onChange(value === true)}
        />
        <Label htmlFor={id} className="font-normal">
          {label}
        </Label>
      </div>
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </div>
  );
}

/** A list of field names typed with commas, and the fields of the schema as buttons that add one. */
function FieldList({
  label,
  help,
  value,
  onChange,
  offered,
}: {
  label: string;
  help: string;
  value: string;
  onChange: (value: string) => void;
  offered: FieldOffer;
}) {
  const id = useId();
  const helpId = useId();
  const named = splitFields(value);
  const rest: FieldOffer = {
    ...offered,
    fields: offered.fields.filter((field) => !named.includes(field.name)),
  };
  return (
    <FormField label={label} htmlFor={id}>
      <Input
        id={id}
        className="font-mono"
        autoComplete="off"
        autoCapitalize="none"
        spellCheck={false}
        aria-describedby={helpId}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      <p id={helpId} className="text-xs text-muted-foreground">
        {help}
      </p>
      <FieldChips
        offer={rest}
        label={`Fields of the schema for ${label}`}
        actionLabel={(field) => `Add ${field.label} to ${label}`}
        onPick={(field) => onChange(addField(value, field))}
      />
    </FormField>
  );
}

function IndexChoice({
  label,
  value,
  onChange,
  indexes,
}: {
  label: string;
  value: string[];
  onChange: (value: string[]) => void;
  indexes: SearchIndex[];
}) {
  const id = useId();
  if (indexes.length === 0) {
    return (
      <div className="flex flex-col gap-1.5">
        <p className="text-[13px] font-medium text-foreground">{label}</p>
        <p className="text-sm text-muted-foreground">
          This table has no vector index. A vector index, created on Indexes, searches by meaning.
        </p>
      </div>
    );
  }
  return (
    <FormField label={label} htmlFor={id}>
      <MultiSelect value={value} onValueChange={onChange}>
        <MultiSelectTrigger id={id} placeholder="Choose an index" />
        <MultiSelectContent searchPlaceholder="Find an index">
          {indexes.map((index) => (
            <MultiSelectItem key={index.name} value={index.name}>
              {index.label}
            </MultiSelectItem>
          ))}
        </MultiSelectContent>
      </MultiSelect>
    </FormField>
  );
}

function Group({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <fieldset className="flex min-w-0 flex-col gap-4">
      <legend className="pb-1 text-sm font-medium text-foreground">{title}</legend>
      {children}
    </fieldset>
  );
}

function NumberField({
  label,
  value,
  onChange,
  help,
}: {
  label: string;
  value: string;
  onChange: (value: string) => void;
  help: string;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id}>
      <Input
        id={id}
        className="max-w-32"
        inputMode="numeric"
        aria-describedby={helpId}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      <p id={helpId} className="text-xs text-muted-foreground">
        {help}
      </p>
    </FormField>
  );
}

function ComponentFields({
  form,
  onChange,
  fields,
  indexes,
}: {
  form: ComponentForm;
  onChange: (form: ComponentForm) => void;
  fields: SchemaFields;
  indexes: SearchIndex[];
}) {
  const set = (change: Partial<ComponentForm>) => onChange({ ...form, ...change });
  const modeId = useId();
  const suggestModeId = useId();
  const titleId = useId();
  const thumbnailId = useId();
  const sizeId = useId();
  const returnableListId = useId();
  const searchableListId = useId();
  const searchable: FieldOffer = {
    listId: searchableListId,
    fields: fields.searchable,
    types: fields.types,
  };
  const returnable: FieldOffer = {
    listId: returnableListId,
    fields: fields.returnable.map((name) => ({ name, label: name })),
    types: fields.types,
  };
  const firstIndex = indexes[0]?.name;

  return (
    <div className="flex w-full flex-col gap-6">
      <datalist id={returnableListId}>
        {fields.returnable.map((field) => (
          <option key={field} value={field} />
        ))}
      </datalist>
      <datalist id={searchableListId}>
        {fields.searchable.map((field) => (
          <option key={field.name} value={field.name}>
            {field.label}
          </option>
        ))}
      </datalist>

      <FormField label="Search mode" htmlFor={modeId}>
        <Select
          value={form.semantic ? "semantic" : "text"}
          onValueChange={(value) => {
            const semantic = value === "semantic";
            // The first vector index is chosen with the mode, since the mode needs one.
            set({
              semantic,
              vectorIndexes:
                semantic && form.vectorIndexes.length === 0 && firstIndex
                  ? [firstIndex]
                  : form.vectorIndexes,
            });
          }}
        >
          <SelectTrigger id={modeId} className="w-full max-w-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="text">Text, in the fields you name</SelectItem>
            <SelectItem value="semantic">Semantic, by meaning</SelectItem>
          </SelectContent>
        </Select>
      </FormField>

      {form.semantic ? (
        <>
          <IndexChoice
            label="Vector indexes"
            value={form.vectorIndexes}
            onChange={(vectorIndexes) => set({ vectorIndexes })}
            indexes={indexes}
          />
          <NumberField
            label="Result limit"
            value={form.limit}
            onChange={(limit) => set({ limit })}
            help="The most results a search returns, from 1 to 100."
          />
        </>
      ) : (
        <FieldList
          label="Search fields"
          help="The fields a query is matched against. Separate field names with commas."
          value={form.searchFields}
          onChange={(searchFields) => set({ searchFields })}
          offered={searchable}
        />
      )}

      <Group title="Autosuggest">
        <Check
          label="Suggest queries as a person types"
          checked={form.autosuggest}
          onChange={(autosuggest) => set({ autosuggest })}
        />
        {form.autosuggest ? (
          <>
            <FormField label="Suggestions come from" htmlFor={suggestModeId}>
              <Select
                value={form.autosuggestSemantic ? "semantic" : "text"}
                onValueChange={(value) => set({ autosuggestSemantic: value === "semantic" })}
              >
                <SelectTrigger id={suggestModeId} className="w-full max-w-xs">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="text">Text fields</SelectItem>
                  <SelectItem value="semantic">Vector indexes</SelectItem>
                </SelectContent>
              </Select>
            </FormField>
            {form.autosuggestSemantic ? (
              <IndexChoice
                label="Vector indexes for suggestions"
                value={form.autosuggestIndexes}
                onChange={(autosuggestIndexes) => set({ autosuggestIndexes })}
                indexes={indexes}
              />
            ) : null}
            <FieldList
              label="Suggestion fields"
              help={
                form.autosuggestSemantic
                  ? "The fields a suggestion shows. Separate field names with commas."
                  : "The fields suggestions are read from. With none, the component suggests nothing."
              }
              value={form.autosuggestFields}
              onChange={(autosuggestFields) => set({ autosuggestFields })}
              offered={searchable}
            />
            <NumberField
              label="Most suggestions"
              value={form.autosuggestLimit}
              onChange={(autosuggestLimit) => set({ autosuggestLimit })}
              help="From 1 to 50."
            />
            <NumberField
              label="Fewest characters"
              value={form.autosuggestMinChars}
              onChange={(autosuggestMinChars) => set({ autosuggestMinChars })}
              help="What a person types before suggestions are shown, from 1 to 10."
            />
          </>
        ) : null}
      </Group>

      <Group title="Result display">
        <Check
          label="Show results"
          checked={form.showResults}
          onChange={(showResults) => set({ showResults })}
        />
        {form.showResults ? (
          <>
            <Check
              label="Page the results"
              checked={form.pagination && !form.semantic}
              disabled={form.semantic}
              onChange={(pagination) => set({ pagination })}
              help={form.semantic ? "A semantic search has no pages." : undefined}
            />
            {form.pagination && !form.semantic ? (
              <NumberField
                label="Results on a page"
                value={form.itemsPerPage}
                onChange={(itemsPerPage) => set({ itemsPerPage })}
                help="From 1 to 100."
              />
            ) : null}
            <FieldList
              label="Result fields"
              help="The fields each result shows. With none named, a result shows every field."
              value={form.resultFields}
              onChange={(resultFields) => set({ resultFields })}
              offered={returnable}
            />
            <FormField label="Title field" htmlFor={titleId}>
              <Input
                id={titleId}
                className="max-w-xs font-mono"
                list={returnableListId}
                autoComplete="off"
                autoCapitalize="none"
                spellCheck={false}
                value={form.titleField}
                onChange={(event) => set({ titleField: event.target.value })}
              />
              <p className="text-xs text-muted-foreground">
                The field shown larger, above the other fields of a result.
              </p>
            </FormField>
            <Check
              label="Show thumbnails"
              checked={form.thumbnails}
              onChange={(thumbnails) => set({ thumbnails })}
            />
            {form.thumbnails ? (
              <div className="flex flex-wrap gap-4">
                <FormField label="Thumbnail field" htmlFor={thumbnailId} className="w-56">
                  <Input
                    id={thumbnailId}
                    className="font-mono"
                    list={returnableListId}
                    autoComplete="off"
                    autoCapitalize="none"
                    spellCheck={false}
                    value={form.thumbnailField}
                    onChange={(event) => set({ thumbnailField: event.target.value })}
                  />
                  <p className="text-xs text-muted-foreground">
                    The field that holds the address of each result's image.
                  </p>
                </FormField>
                <FormField label="Thumbnail size" htmlFor={sizeId} className="w-56">
                  <Select
                    value={form.thumbnailSize}
                    onValueChange={(value) => set({ thumbnailSize: value as ThumbnailSize })}
                  >
                    <SelectTrigger id={sizeId} className="w-full">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {THUMBNAIL_SIZES.map((size) => (
                        <SelectItem key={size.value} value={size.value}>
                          {size.label}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </FormField>
              </div>
            ) : null}
          </>
        ) : null}
      </Group>

      <Group title="Facets">
        <Check
          label="Show facets"
          checked={form.showFacets}
          onChange={(showFacets) => set({ showFacets })}
          help="A facet lists the values of a field, and narrows the results to the ones a person picks."
        />
        {form.showFacets ? (
          <RepeatingGroup
            label="Facets"
            noun="facet"
            items={form.facets}
            itemKey={(facet) => facet.id}
            itemName={(facet, index) => facet.title || `facet ${index + 1}`}
            onAdd={() => set({ facets: [...form.facets, newFacetRow()] })}
            onRemove={(index) => set({ facets: form.facets.filter((_facet, at) => at !== index) })}
          >
            {(facet, index) => {
              const setFacet = (change: Partial<typeof facet>) =>
                set({
                  facets: form.facets.map((held, at) =>
                    at === index ? { ...held, ...change } : held
                  ),
                });
              return (
                <>
                  <RowField label="Facet title" className="w-48">
                    {(id) => (
                      <Input
                        id={id}
                        autoComplete="off"
                        value={facet.title}
                        onChange={(event) => setFacet({ title: event.target.value })}
                      />
                    )}
                  </RowField>
                  <RowField label="Facet field" className="w-48">
                    {(id) => (
                      <Input
                        id={id}
                        className="font-mono"
                        list={searchableListId}
                        autoComplete="off"
                        autoCapitalize="none"
                        spellCheck={false}
                        value={facet.field}
                        onChange={(event) => setFacet({ field: event.target.value })}
                      />
                    )}
                  </RowField>
                  {facet.field === "" ? (
                    <FieldChips
                      offer={searchable}
                      label="Fields a facet can list"
                      actionLabel="Facet on field"
                      onPick={(field) => setFacet({ field })}
                    />
                  ) : null}
                </>
              );
            }}
          </RepeatingGroup>
        ) : null}
      </Group>
    </div>
  );
}

/** One result of the working component, drawn as the generated code draws it. */
function ResultItem({
  hit,
  results,
}: {
  hit: QueryHit;
  results: NonNullable<ComponentSpec["results"]>;
}) {
  const source = hit._source;
  const [imageFailed, setImageFailed] = useState(false);
  const image = results.thumbnailField && source ? source[results.thumbnailField] : null;
  const title = results.titleField && source ? source[results.titleField] : null;
  const entries = source
    ? results.fields.length > 0
      ? results.fields.flatMap(
          (field): Array<[string, unknown]> =>
            source[field] === undefined ? [] : [[field, source[field]]]
        )
      : Object.entries(source)
    : [];
  return (
    <div className="border-b p-2">
      <div className="flex gap-4">
        {results.thumbnailField ? (
          <div
            className={`flex shrink-0 items-center justify-center overflow-hidden rounded-lg bg-muted ${thumbnailClassName(results.thumbnailSize)}`}
          >
            {image && !imageFailed ? (
              <img
                src={String(image)}
                alt=""
                className="h-full w-full object-cover"
                onError={() => setImageFailed(true)}
              />
            ) : (
              <div className="p-2 text-center text-xs text-muted-foreground">No image</div>
            )}
          </div>
        ) : null}
        <div className="min-w-0 flex-1">
          {title !== undefined && title !== null ? (
            <div className="mb-2 text-lg font-semibold">{String(title)}</div>
          ) : null}
          {entries.map(([field, value]) => (
            <div key={field} className="text-sm break-words">
              <strong>{field}:</strong>{" "}
              {typeof value === "object" ? JSON.stringify(value) : String(value)}
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

/** The working component: it searches the table as a person types into it. */
function ComponentPreview({
  spec,
  authorization,
  typed,
}: {
  spec: ComponentSpec;
  authorization?: string;
  /** What the person typed into the query box, kept when the component is built again. */
  typed: MutableRefObject<string>;
}) {
  const [initialQuery] = useState(() => typed.current);
  const headers = useMemo(
    () => (authorization ? { Authorization: authorization } : undefined),
    [authorization]
  );
  const { results, autosuggest } = spec;
  return (
    <div className="rounded-md border p-4" data-slot="component-preview">
      <Antfly url={spec.url} table={spec.table} headers={headers}>
        <div className="flex flex-col gap-6 sm:flex-row">
          {spec.facets.length > 0 ? (
            <div className="flex w-full shrink-0 flex-col gap-4 sm:w-56">
              {spec.facets.map((facet) => (
                <div key={facet.id}>
                  <h3 className="mb-2 px-1 text-sm font-semibold">{facet.title}</h3>
                  <Facet
                    id={facet.id}
                    fields={[facet.field]}
                    seeMore="See more"
                    placeholder={`Filter ${facet.title}...`}
                  />
                </div>
              ))}
            </div>
          ) : null}
          <div className="flex min-w-0 flex-1 flex-col gap-6">
            <QueryBox
              id="querybox"
              mode="live"
              initialValue={initialQuery}
              onInputChange={(value) => {
                typed.current = value;
              }}
            >
              {autosuggest ? (
                autosuggest.vectorIndexes ? (
                  <Autosuggest
                    semanticIndexes={autosuggest.vectorIndexes}
                    fields={autosuggest.fields}
                    limit={autosuggest.limit}
                    minChars={autosuggest.minChars}
                  />
                ) : (
                  <Autosuggest
                    fields={autosuggest.fields}
                    limit={autosuggest.limit}
                    minChars={autosuggest.minChars}
                  />
                )
              ) : null}
            </QueryBox>
            {results ? (
              <Results
                searchBoxId="querybox"
                id="results"
                items={(data: QueryHit[]) =>
                  Array.isArray(data)
                    ? data.map((hit, index) => (
                        <ResultItem key={hit._id || index} hit={hit} results={results} />
                      ))
                    : []
                }
                itemsPerPage={results.itemsPerPage ?? undefined}
                {...(spec.semantic
                  ? { semanticIndexes: spec.vectorIndexes, limit: spec.limit }
                  : { fields: spec.searchFields })}
              />
            ) : null}
          </div>
        </div>
      </Antfly>
    </div>
  );
}

function SearchComponent({ table, indexes }: { table: Table; indexes: SearchIndex[] }) {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const connection = useApiConnection();
  const view = readComponentView(params);
  const fields = useMemo(() => schemaFields(table), [table]);

  // The component in the address is the component that was built. It is shown
  // only once the person builds it in this visit: arriving from a link, a
  // reload or the history fills the form in, and the preview sends nothing.
  const held = params.get("component") ?? "";
  // biome-ignore lint/correctness/useExhaustiveDependencies: the component is read again only when its part of the address changes
  const built = useMemo(() => readComponentForm(params), [held]);
  const [shown, setShown] = useState<string | null>(null);
  const [form, setForm] = useState<ComponentForm>(() => built ?? emptyComponentForm());
  // Arriving at another component, by a link or the back button, shows it in the form.
  const written = useRef(held);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === held) return;
    written.current = held;
    setShown(null);
    setForm(built ?? emptyComponentForm());
  }, [held]);

  const needs = componentProblem(form);
  // The component is given the address of the API whole, so the code works outside this console.
  const at = { url: new URL(connection.apiUrl, window.location.origin).href, table: table.name };
  const spec =
    built && shown === held && !componentProblem(built) ? componentSpec(built, at) : null;
  const code = spec ? componentCode(spec) : null;
  // Raw reads the component the form holds, before it is built.
  const drafted = needs ? null : componentSpec(form, at);
  const typed = useRef("");

  // The form runs as it is filled in, after a pause: the address takes each component the form can build.
  const build = () => {
    if (needs) return;
    const param = componentParam(form);
    setShown(param);
    if (param === held) return;
    written.current = param;
    navigate(searchComponentPath(table.name, form, view), {
      replace: true,
      preventScrollReset: true,
    });
  };

  const reset = () => {
    typed.current = "";
    setShown(null);
    setForm(emptyComponentForm());
    written.current = "";
    navigate(searchComponentPath(table.name), { preventScrollReset: true });
  };

  return (
    <WorkbenchPage
      title="Search component"
      description={COMPONENT_DESCRIPTION}
      parents={[tableCrumb(table.name)]}
      reset={{ label: "Reset component", onSelect: reset }}
      run={{ on: "typing", request: componentParam(form), needs }}
      onRun={build}
      onCancel={() => {}}
    >
      <WorkbenchRequest>
        <ComponentFields form={form} onChange={setForm} fields={fields} indexes={indexes} />
      </WorkbenchRequest>
      <WorkbenchResult
        title="Component"
        before={COMPONENT_BEFORE}
        summary={
          spec
            ? spec.semantic
              ? `A semantic search of ${table.name}.`
              : `A text search of ${table.name}.`
            : undefined
        }
        ran={
          spec
            ? {
                more: [
                  { label: "Search", value: spec.semantic ? "Semantic" : "Text" },
                  {
                    label: spec.semantic ? "Vector indexes" : "Search fields",
                    value: (spec.semantic ? spec.vectorIndexes : spec.searchFields).join(", "),
                  },
                  { label: "Facets", value: String(spec.facets.length) },
                ],
              }
            : undefined
        }
        views={{
          value: view,
          options: COMPONENT_VIEWS,
          hrefFor: (value) =>
            searchComponentPath(
              table.name,
              built ?? undefined,
              value === "code" || value === "raw" ? value : "preview"
            ),
        }}
        raw={{ request: drafted ? JSON.stringify(drafted, null, 2) : null }}
        copy={code ? { label: "Copy code", value: code } : undefined}
      >
        {spec && code ? (
          view === "code" ? (
            <HighlightedCodeBlock
              role="group"
              aria-label="React code"
              code={code}
              language="tsx"
              copyable={false}
            />
          ) : (
            // A component built again starts with what was typed into its query box.
            <ComponentPreview
              key={held}
              spec={spec}
              authorization={
                credentialsMayGoTo(spec.url, connection.apiUrl)
                  ? connection.authorization
                  : undefined
              }
              typed={typed}
            />
          )
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

function SearchComponentOf({ table }: { table: Table }) {
  const loaded = useIndexes(table.name);
  const indexes = useMemo(() => vectorIndexesOf(loaded.indexes), [loaded.indexes]);
  if (loaded.isLoading) return <WorkbenchPageSkeleton />;
  if (loaded.isError || loaded.denied) {
    return (
      <WorkbenchPage
        title="Search component"
        description={COMPONENT_DESCRIPTION}
        parents={[tableCrumb(table.name)]}
        run={STANDING_RUN}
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
  return <SearchComponent table={table} indexes={indexes} />;
}

/** Search component: a search box for one table, tried on the page and copied as React code. */
export function SearchComponentPage() {
  const page = useTablePage("workbench");
  if (page.state === "notice") {
    return (
      <WorkbenchPage
        title="Search component"
        parents={[tableCrumb(page.name)]}
        notice={page.notice}
        run={STANDING_RUN}
        onRun={() => {}}
        onCancel={() => {}}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <SearchComponentOf key={page.table.name} table={page.table} />;
}
