import {
  Checkbox,
  Input,
  Label,
  MultiSelect,
  MultiSelectContent,
  MultiSelectItem,
  MultiSelectTrigger,
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectLabel,
  SelectTrigger,
  SelectValue,
} from "@antfly/design-system";
import { FormField, RepeatingGroup } from "@antfly/design-system/console";
import { useId } from "react";
import {
  type AggregationRow,
  type AggregationType,
  addField,
  BUCKET_AGGREGATIONS,
  CALENDAR_INTERVALS,
  METRIC_AGGREGATIONS,
  maxDistance,
  newAggregationRow,
  newOrderRow,
  newRangeRow,
  type OrderRow,
  type SchemaFields,
  SEARCH_QUERY_PLACEHOLDER,
  type SearchForm,
  type SearchIndex,
  splitFields,
} from "@/lib/search";
import { FieldChips, type FieldOffer, FilterGroupFields, RowField } from "./filter-fields";

/** The value of the choice that names no full-text index. */
const SCHEMA_INDEX = "__schema__";

function replaceAt<Item>(items: Item[], index: number, next: Item): Item[] {
  return items.map((item, at) => (at === index ? next : item));
}

function capitalized(word: string): string {
  return word.charAt(0).toUpperCase() + word.slice(1);
}

function AggregationFields({
  row,
  onChange,
  offer,
}: {
  row: AggregationRow;
  onChange: (row: AggregationRow) => void;
  offer: FieldOffer;
}) {
  const set = (change: Partial<AggregationRow>) => onChange({ ...row, ...change });
  const ranged = row.type === "range" || row.type === "date_range";
  return (
    <div className="flex basis-full flex-wrap items-end gap-3 border-l border-border pl-4">
      <RowField label="Name" className="w-40">
        {(id) => (
          <Input
            id={id}
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={row.name}
            onChange={(event) => set({ name: event.target.value })}
          />
        )}
      </RowField>
      <RowField label="Kind" className="w-44">
        {(id) => (
          <Select
            value={row.type}
            onValueChange={(value) => set({ type: value as AggregationType })}
          >
            <SelectTrigger id={id} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectGroup>
                <SelectLabel>Buckets</SelectLabel>
                {BUCKET_AGGREGATIONS.map((type) => (
                  <SelectItem key={type.value} value={type.value}>
                    {type.label}
                  </SelectItem>
                ))}
              </SelectGroup>
              <SelectGroup>
                <SelectLabel>Measures</SelectLabel>
                {METRIC_AGGREGATIONS.map((type) => (
                  <SelectItem key={type.value} value={type.value}>
                    {type.label}
                  </SelectItem>
                ))}
              </SelectGroup>
            </SelectContent>
          </Select>
        )}
      </RowField>
      <RowField label="Field" className="w-44">
        {(id) => (
          <Input
            id={id}
            list={offer.listId}
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={row.field}
            onChange={(event) => set({ field: event.target.value })}
          />
        )}
      </RowField>
      {row.field === "" ? (
        <FieldChips
          offer={offer}
          label="Fields the aggregation can read"
          actionLabel="Aggregate field"
          onPick={(field) => set({ field })}
        />
      ) : null}
      {row.type === "terms" ? (
        <RowField label="Most buckets" className="w-28">
          {(id) => (
            <Input
              id={id}
              inputMode="numeric"
              value={row.size}
              onChange={(event) => set({ size: event.target.value })}
            />
          )}
        </RowField>
      ) : null}
      {row.type === "histogram" ? (
        <RowField label="Interval" className="w-28">
          {(id) => (
            <Input
              id={id}
              inputMode="decimal"
              value={row.interval}
              onChange={(event) => set({ interval: event.target.value })}
            />
          )}
        </RowField>
      ) : null}
      {row.type === "date_histogram" ? (
        <RowField label="Calendar interval" className="w-40">
          {(id) => (
            <Select
              value={row.calendarInterval}
              onValueChange={(value) => set({ calendarInterval: value })}
            >
              <SelectTrigger id={id} className="w-full">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {CALENDAR_INTERVALS.map((interval) => (
                  <SelectItem key={interval} value={interval}>
                    {capitalized(interval)}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        </RowField>
      ) : null}
      {ranged ? (
        <div className="flex basis-full flex-col gap-2">
          <p className="text-sm font-medium text-foreground">Ranges</p>
          <RepeatingGroup
            label={`Ranges of ${row.name || "this aggregation"}`}
            noun="range"
            items={row.ranges}
            itemKey={(range) => range.id}
            min={1}
            onAdd={() => set({ ranges: [...row.ranges, newRangeRow()] })}
            onRemove={(index) => set({ ranges: row.ranges.filter((_range, at) => at !== index) })}
          >
            {(range, index) => {
              const setRange = (change: Partial<typeof range>) =>
                set({ ranges: replaceAt(row.ranges, index, { ...range, ...change }) });
              const date = row.type === "date_range";
              return (
                <>
                  <RowField label="Range name" className="w-40">
                    {(id) => (
                      <Input
                        id={id}
                        autoComplete="off"
                        value={range.name}
                        onChange={(event) => setRange({ name: event.target.value })}
                      />
                    )}
                  </RowField>
                  <RowField label={date ? "From date" : "From"} className="w-36">
                    {(id) => (
                      <Input
                        id={id}
                        inputMode={date ? "text" : "decimal"}
                        autoComplete="off"
                        value={range.from}
                        onChange={(event) => setRange({ from: event.target.value })}
                      />
                    )}
                  </RowField>
                  <RowField label={date ? "To date" : "To"} className="w-36">
                    {(id) => (
                      <Input
                        id={id}
                        inputMode={date ? "text" : "decimal"}
                        autoComplete="off"
                        value={range.to}
                        onChange={(event) => setRange({ to: event.target.value })}
                      />
                    )}
                  </RowField>
                </>
              );
            }}
          </RepeatingGroup>
        </div>
      ) : null}
    </div>
  );
}

function OrderFields({
  row,
  onChange,
  offer,
}: {
  row: OrderRow;
  onChange: (row: OrderRow) => void;
  offer: FieldOffer;
}) {
  return (
    <>
      <RowField label="Field" className="w-52">
        {(id) => (
          <Input
            id={id}
            list={offer.listId}
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={row.field}
            onChange={(event) => onChange({ ...row, field: event.target.value })}
          />
        )}
      </RowField>
      <RowField label="Direction" className="w-40">
        {(id) => (
          <Select
            value={row.descending ? "desc" : "asc"}
            onValueChange={(value) => onChange({ ...row, descending: value === "desc" })}
          >
            <SelectTrigger id={id} className="w-full">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="asc">Ascending</SelectItem>
              <SelectItem value="desc">Descending</SelectItem>
            </SelectContent>
          </Select>
        )}
      </RowField>
      {row.field === "" ? (
        <FieldChips
          offer={offer}
          label="Fields to sort by"
          actionLabel="Sort by field"
          onPick={(field) => onChange({ ...row, field })}
        />
      ) : null}
    </>
  );
}

function Group({
  title,
  help,
  children,
}: {
  title: string;
  help?: string;
  children: React.ReactNode;
}) {
  return (
    <fieldset className="flex min-w-0 flex-col gap-3">
      <legend className="text-sm font-medium text-foreground">{title}</legend>
      {help ? <p className="text-xs text-muted-foreground">{help}</p> : null}
      {children}
    </fieldset>
  );
}

/** The fields of a search request, in the order a person fills them in. */
export function SearchFormFields({
  form,
  onChange,
  vectorIndexes,
  fullTextIndexes,
  fields,
  projectionHint,
}: {
  form: SearchForm;
  onChange: (form: SearchForm) => void;
  vectorIndexes: SearchIndex[];
  fullTextIndexes: SearchIndex[];
  fields: SchemaFields;
  /** What "Fields to return" says about a table that keeps large source fields. */
  projectionHint: string | null;
}) {
  const set = (change: Partial<SearchForm>) => onChange({ ...form, ...change });
  const vectorId = useId();
  const vectorHelpId = useId();
  const fullTextId = useId();
  const fullTextHelpId = useId();
  const queryId = useId();
  const fieldsId = useId();
  const fieldsHelpId = useId();
  const limitId = useId();
  const offsetId = useId();
  const offsetHelpId = useId();
  const traceId = useId();
  const searchableListId = useId();
  const returnableListId = useId();
  const semantic = form.vectorIndexes.length > 0;
  const named = splitFields(form.fields);
  const searchable: FieldOffer = {
    listId: searchableListId,
    fields: fields.searchable,
    types: fields.types,
  };
  const returnable: FieldOffer = {
    listId: returnableListId,
    fields: fields.returnable.map((field) => ({ name: field, label: field })),
    types: fields.types,
  };
  const offered: FieldOffer = {
    ...returnable,
    fields: returnable.fields.filter((field) => !named.includes(field.name)),
  };

  return (
    <div className="flex w-full flex-col gap-6">
      <datalist id={searchableListId}>
        {fields.searchable.map((field) => (
          <option key={field.name} value={field.name}>
            {field.label}
          </option>
        ))}
      </datalist>
      <datalist id={returnableListId}>
        {fields.returnable.map((field) => (
          <option key={field} value={field} />
        ))}
      </datalist>

      <div className="flex flex-col gap-1.5">
        {vectorIndexes.length === 0 ? (
          <p className="text-[13px] font-medium text-foreground">Vector indexes</p>
        ) : (
          <Label htmlFor={vectorId}>Vector indexes</Label>
        )}
        {vectorIndexes.length === 0 ? (
          <p className="text-sm text-muted-foreground">
            This table has no vector index, so a query is run as a full-text search. A vector index,
            created on Indexes, searches by meaning.
          </p>
        ) : (
          <>
            <MultiSelect
              value={form.vectorIndexes}
              onValueChange={(vectorIndexes) =>
                set({
                  vectorIndexes,
                  thresholds: Object.fromEntries(
                    Object.entries(form.thresholds).filter(([name]) => vectorIndexes.includes(name))
                  ),
                })
              }
            >
              <MultiSelectTrigger
                id={vectorId}
                aria-describedby={vectorHelpId}
                placeholder="None: full-text search"
              />
              <MultiSelectContent searchPlaceholder="Find an index">
                {vectorIndexes.map((index) => (
                  <MultiSelectItem key={index.name} value={index.name}>
                    {index.label}
                  </MultiSelectItem>
                ))}
              </MultiSelectContent>
            </MultiSelect>
            <p id={vectorHelpId} className="text-xs text-muted-foreground">
              {form.vectorIndexes.length > 1
                ? "The results of each index are merged by reciprocal rank fusion."
                : "Choose a vector index to search by meaning. With none, a query is a full-text search."}
            </p>
          </>
        )}
      </div>

      {vectorIndexes.map(({ name, metric }) => {
        if (!metric || !form.vectorIndexes.includes(name)) return null;
        const value = Object.hasOwn(form.thresholds, name) ? form.thresholds[name] : "";
        const cosine = metric === "cosine";
        const distance = maxDistance(metric, value);
        const label = cosine ? "Similarity above" : "Distance below";
        return (
          <RowField key={name} label={`${label} for ${name}`}>
            {(id) => (
              <>
                <Input
                  id={id}
                  inputMode="decimal"
                  value={value}
                  placeholder="No cutoff"
                  aria-describedby={`${id}-hint`}
                  onChange={(event) =>
                    set({ thresholds: { ...form.thresholds, [name]: event.target.value } })
                  }
                />
                <p id={`${id}-hint`} className="text-xs text-muted-foreground">
                  {cosine
                    ? distance === null
                      ? "Cosine similarity ranges from −1 to 1."
                      : `Cosine distance below ${distance}.`
                    : metric === "inner_product"
                      ? "Inner product distance can be negative."
                      : "Use squared L2 distance."}{" "}
                  This cutoff applies only to this index, before results are merged.
                </p>
              </>
            )}
          </RowField>
        );
      })}

      {fullTextIndexes.length > 0 ? (
        <FormField label="Full-text index" htmlFor={fullTextId}>
          <Select
            value={form.fullTextIndex || SCHEMA_INDEX}
            onValueChange={(value) => set({ fullTextIndex: value === SCHEMA_INDEX ? "" : value })}
            disabled={semantic}
          >
            <SelectTrigger id={fullTextId} className="w-full" aria-describedby={fullTextHelpId}>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={SCHEMA_INDEX}>The index of the table's schema</SelectItem>
              {fullTextIndexes.map((index) => (
                <SelectItem key={index.name} value={index.name}>
                  {index.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
          <p id={fullTextHelpId} className="text-xs text-muted-foreground">
            {semantic
              ? "A full-text index is used when no vector index is chosen."
              : "The index a full-text search reads."}
          </p>
        </FormField>
      ) : null}

      <FormField label="Query" htmlFor={queryId}>
        <Input
          id={queryId}
          autoComplete="off"
          placeholder={SEARCH_QUERY_PLACEHOLDER}
          value={form.query}
          onChange={(event) => set({ query: event.target.value })}
        />
      </FormField>

      <FormField label="Fields to return" htmlFor={fieldsId}>
        <Input
          id={fieldsId}
          className="font-mono"
          autoComplete="off"
          autoCapitalize="none"
          spellCheck={false}
          aria-describedby={fieldsHelpId}
          value={form.fields}
          onChange={(event) => set({ fields: event.target.value })}
        />
        <p id={fieldsHelpId} className="text-xs text-muted-foreground">
          {projectionHint ??
            "Separate field names with commas. With no fields named, a result holds every field."}
        </p>
        <FieldChips
          offer={offered}
          label="Fields of the schema"
          actionLabel="Add field"
          onPick={(field) => set({ fields: addField(form.fields, field) })}
        />
      </FormField>

      <Group title="Filters" help="Filters narrow the documents a search reads.">
        <FilterGroupFields
          group={form.filter}
          onChange={(filter) => set({ filter })}
          offer={searchable}
        />
      </Group>

      <div className="flex flex-wrap gap-4">
        <FormField label="Limit" htmlFor={limitId} className="w-32">
          <Input
            id={limitId}
            inputMode="numeric"
            placeholder="10"
            value={form.limit}
            onChange={(event) => set({ limit: event.target.value })}
          />
        </FormField>
        <FormField label="Offset" htmlFor={offsetId} className="w-32">
          <Input
            id={offsetId}
            inputMode="numeric"
            placeholder="0"
            aria-describedby={semantic ? offsetHelpId : undefined}
            value={form.offset}
            onChange={(event) => set({ offset: event.target.value })}
            disabled={semantic}
          />
        </FormField>
        {semantic ? (
          <p id={offsetHelpId} className="basis-full text-xs text-muted-foreground">
            A semantic search has no offset.
          </p>
        ) : null}
      </div>

      <Group title="Order" help="With no sort field, results come in order of relevance.">
        <RepeatingGroup
          label="Order"
          noun="sort field"
          items={form.order}
          itemKey={(row) => row.id}
          itemName={(row, index) => row.field || `sort field ${index + 1}`}
          onAdd={() => set({ order: [...form.order, newOrderRow()] })}
          onRemove={(index) => set({ order: form.order.filter((_row, at) => at !== index) })}
        >
          {(row, index) => (
            <OrderFields
              row={row}
              onChange={(next) => set({ order: replaceAt(form.order, index, next) })}
              offer={returnable}
            />
          )}
        </RepeatingGroup>
      </Group>

      <Group
        title="Aggregations"
        help="An aggregation counts or measures the documents a search matches."
      >
        <RepeatingGroup
          label="Aggregations"
          noun="aggregation"
          items={form.aggregations}
          itemKey={(row) => row.id}
          itemName={(row, index) => row.name || `aggregation ${index + 1}`}
          onAdd={() => set({ aggregations: [...form.aggregations, newAggregationRow()] })}
          onRemove={(index) =>
            set({ aggregations: form.aggregations.filter((_row, at) => at !== index) })
          }
        >
          {(row, index) => (
            <AggregationFields
              row={row}
              onChange={(next) => set({ aggregations: replaceAt(form.aggregations, index, next) })}
              offer={searchable}
            />
          )}
        </RepeatingGroup>
      </Group>

      <div className="flex items-center gap-2">
        <Checkbox
          id={traceId}
          checked={form.trace}
          onCheckedChange={(checked) => set({ trace: checked === true })}
        />
        <Label htmlFor={traceId} className="font-normal">
          Include a trace of how the search was run
        </Label>
      </div>
    </div>
  );
}
