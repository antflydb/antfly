import {
  Button,
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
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
  Chart,
  CodeValue,
  type Column,
  CopyValue,
  FormField,
  RecordsTable,
} from "@antfly/design-system/console";
import { ChevronRight } from "lucide-react";
import { useEffect, useId, useMemo, useState } from "react";
import { microsoftSourceResult } from "@/lib/microsoft-source-result";
import {
  type AggregationOutcome,
  aggregationOutcomes,
  formatMeasure,
  formatScore,
  hitPreview,
  NO_TRACE,
  orderHits,
  RESULT_ORDERS,
  type ResultOrder,
  resultFields,
  resultJson,
  resultsCsv,
  SEARCH_EMPTY,
  type SearchHit,
  type SearchResult,
  type SearchView,
  searchHits,
  traceJson,
} from "@/lib/search";
import { FieldValue } from "./field-value";
import SourceStatusWarnings from "./source-status-warnings";

/** Hands a file to the browser to save. */
function saveFile(name: string, text: string, type: string) {
  const url = URL.createObjectURL(new Blob([text], { type }));
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  URL.revokeObjectURL(url);
}

function hitKey(hit: SearchHit, index: number): string {
  return hit._id || `result-${index + 1}`;
}

function Aggregations({ outcomes }: { outcomes: AggregationOutcome[] }) {
  if (outcomes.length === 0) return null;
  const measures = outcomes.flatMap((outcome) =>
    outcome.kind === "measures"
      ? outcome.measures.map((measure) => ({ aggregation: outcome.name, ...measure }))
      : []
  );
  return (
    <div className="flex flex-col gap-4" data-slot="search-aggregations">
      {outcomes.map((outcome) =>
        outcome.kind === "buckets" ? (
          <Chart
            key={outcome.name}
            title={outcome.name}
            unit="Documents in each bucket"
            kind="bar"
            labelHeader="Bucket"
            labels={outcome.buckets.map((bucket) => bucket.label)}
            series={[{ name: "Documents", values: outcome.buckets.map((bucket) => bucket.count) }]}
            formatValue={(value) => value.toLocaleString("en-US")}
            whole
            summary={
              outcome.buckets.length === 0
                ? `${outcome.name} has no buckets.`
                : `${outcome.name} has ${outcome.buckets.length} buckets. ${outcome.buckets
                    .slice(0, 5)
                    .map((bucket) => `${bucket.label}: ${bucket.count.toLocaleString("en-US")}`)
                    .join(", ")}.`
            }
          />
        ) : null
      )}
      {measures.length > 0 ? (
        <RecordsTable
          label="Measures"
          rows={measures}
          rowKey={(row) => `${row.aggregation}:${row.label}`}
          columns={[
            { header: "Aggregation", cell: (row) => row.aggregation },
            { header: "Measure", cell: (row) => row.label },
            { header: "Value", align: "end", cell: (row) => formatMeasure(row.value) },
          ]}
        />
      ) : null}
    </div>
  );
}

function HitRow({
  hit,
  index,
  fields,
  searchText,
  open,
  onToggle,
}: {
  hit: SearchHit;
  index: number;
  fields: string[];
  searchText: string;
  open: boolean;
  onToggle: (open: boolean) => void;
}) {
  const source = hit._source ?? {};
  const microsoft = useMemo(() => microsoftSourceResult(hit, searchText), [hit, searchText]);
  const score = formatScore(hit._score);
  const shown = fields.filter((field) => field in source);
  const key = hitKey(hit, index);
  const preview = microsoft?.snippet ?? hitPreview(hit);
  return (
    <li className="flex min-w-0 flex-col gap-2 py-4" data-slot="search-hit">
      <div className="flex min-w-0 flex-wrap items-center gap-x-4 gap-y-1">
        {hit._id ? (
          <CopyValue value={hit._id} label="document key" />
        ) : (
          <span className="text-sm">{`Result ${index + 1}`}</span>
        )}
        {score ? <span className="text-xs text-muted-foreground">{`Score ${score}`}</span> : null}
      </div>
      {microsoft ? (
        <div className="flex min-w-0 flex-col gap-1 text-xs text-muted-foreground">
          <p className="text-sm text-foreground">
            {microsoft.title}
            {microsoft.fileType ? ` (${microsoft.fileType})` : ""}
          </p>
          {microsoft.path ? (
            <p className="break-words">{microsoft.location || microsoft.path}</p>
          ) : null}
          {microsoft.modified ? <p>{`Modified ${microsoft.modified.toLocaleString()}`}</p> : null}
        </div>
      ) : null}
      {preview ? <p className="line-clamp-2 text-sm text-muted-foreground">{preview}</p> : null}
      {microsoft?.openUrl ? (
        <a
          className="w-fit text-sm text-primary underline-offset-4 hover:underline"
          href={microsoft.openUrl}
          target="_blank"
          rel="noopener noreferrer"
        >
          {microsoft.openLabel}
        </a>
      ) : null}
      <Collapsible open={open} onOpenChange={onToggle} className="flex flex-col items-start">
        <CollapsibleTrigger asChild>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="group h-auto min-h-8 max-w-full justify-start py-1.5 text-left break-all whitespace-normal"
          >
            <ChevronRight
              aria-hidden="true"
              className="transition-transform group-data-[state=open]:rotate-90"
            />
            {`Fields of ${key}`}
          </Button>
        </CollapsibleTrigger>
        <CollapsibleContent className="w-full min-w-0">
          {open ? (
            shown.length === 0 ? (
              <p className="pt-3 text-sm text-muted-foreground">
                This result holds none of the visible fields.
              </p>
            ) : (
              <dl className="grid gap-x-4 gap-y-3 pt-3 sm:grid-cols-[minmax(0,12rem)_minmax(0,1fr)]">
                {shown.map((field) => (
                  <div key={field} className="contents">
                    <dt className="font-mono text-xs break-words text-muted-foreground">{field}</dt>
                    <dd className="min-w-0">
                      <FieldValue field={field} value={source[field]} />
                    </dd>
                  </div>
                ))}
              </dl>
            )
          ) : null}
        </CollapsibleContent>
      </Collapsible>
    </li>
  );
}

/**
 * The result of a search, drawn as the chosen view: the aggregations and the
 * documents as a list or a table, the answer as JSON, or the trace of how the
 * search was run.
 */
export function SearchResultViews({
  table,
  result,
  view,
  searchText,
}: {
  table: string;
  result: SearchResult;
  view: SearchView;
  /** The query the result answers, for the passage a result is cut to. */
  searchText: string;
}) {
  const hits = searchHits(result);
  const fields = useMemo(() => resultFields(result), [result]);
  const [visible, setVisible] = useState(fields);
  const [order, setOrder] = useState<ResultOrder>("returned");
  const [open, setOpen] = useState<Set<string>>(new Set());
  // Another result shows all of its own fields, with every document closed.
  useEffect(() => {
    setVisible(fields);
    setOpen(new Set());
  }, [fields]);
  const fieldsId = useId();
  const orderId = useId();
  const ordered = useMemo(() => orderHits(hits, order), [hits, order]);
  const shownFields = fields.filter((field) => visible.includes(field));
  const keys = ordered.map(hitKey);
  const allOpen = keys.length > 0 && keys.every((key) => open.has(key));

  if (view === "json")
    return <CodeValue value={resultJson(result)} label="Result" copyName="JSON" />;
  if (view === "trace") {
    const trace = traceJson(result);
    return trace ? (
      <CodeValue value={trace} label="Trace" copyName="trace" />
    ) : (
      <p className="max-w-2xl text-sm text-muted-foreground">{NO_TRACE}</p>
    );
  }

  const columns: Column<{ hit: SearchHit; index: number }>[] = [
    {
      header: "Document",
      cell: ({ hit, index }) => <span className="font-mono text-xs">{hitKey(hit, index)}</span>,
    },
    { header: "Score", align: "end", cell: ({ hit }) => formatScore(hit._score) ?? "" },
    ...shownFields.map((field) => ({
      header: field,
      cell: ({ hit }: { hit: SearchHit }) =>
        hit._source && field in hit._source ? (
          <div className="max-w-xs min-w-24">
            <FieldValue field={field} value={hit._source[field]} compact />
          </div>
        ) : (
          ""
        ),
    })),
  ];

  return (
    <div className="flex min-w-0 flex-col gap-6">
      <SourceStatusWarnings table={table} />
      <Aggregations outcomes={aggregationOutcomes(result)} />
      {hits.length === 0 ? (
        <p className="text-sm text-muted-foreground">{SEARCH_EMPTY}</p>
      ) : (
        <>
          <div className="flex flex-wrap items-end gap-3" data-slot="search-result-controls">
            <FormField label="Visible fields" htmlFor={fieldsId} className="w-64 max-w-full">
              <MultiSelect value={visible} onValueChange={setVisible}>
                <MultiSelectTrigger id={fieldsId} placeholder="No fields">
                  {`${shownFields.length} of ${fields.length} fields`}
                </MultiSelectTrigger>
                <MultiSelectContent searchPlaceholder="Find a field">
                  {fields.map((field) => (
                    <MultiSelectItem key={field} value={field}>
                      {field}
                    </MultiSelectItem>
                  ))}
                </MultiSelectContent>
              </MultiSelect>
            </FormField>
            <FormField label="Sort results by" htmlFor={orderId} className="w-44">
              <Select value={order} onValueChange={(value) => setOrder(value as ResultOrder)}>
                <SelectTrigger id={orderId} className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {RESULT_ORDERS.map((entry) => (
                    <SelectItem key={entry.value} value={entry.value}>
                      {entry.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </FormField>
            {view === "list" ? (
              <Button
                type="button"
                variant="outline"
                onClick={() => setOpen(allOpen ? new Set() : new Set(keys))}
              >
                {allOpen ? "Close all results" : "Open all results"}
              </Button>
            ) : null}
            <Button
              type="button"
              variant="outline"
              onClick={() =>
                saveFile(`search-results-${Date.now()}.csv`, resultsCsv(result), "text/csv")
              }
            >
              Export results as CSV
            </Button>
            <Button
              type="button"
              variant="outline"
              onClick={() =>
                saveFile(
                  `search-results-${Date.now()}.json`,
                  resultJson(result),
                  "application/json"
                )
              }
            >
              Export results as JSON
            </Button>
          </div>
          {view === "table" ? (
            <RecordsTable
              label="Results"
              rows={ordered.map((hit, index) => ({ hit, index }))}
              rowKey={({ hit, index }) => hitKey(hit, index)}
              columns={columns}
            />
          ) : (
            <>
              <p className="text-xs text-muted-foreground">
                A score ranks a document within this search. A higher score is a better match.
              </p>
              <ul aria-label="Results" className="flex flex-col divide-y divide-border border-y">
                {ordered.map((hit, index) => {
                  const key = hitKey(hit, index);
                  return (
                    <HitRow
                      key={key}
                      hit={hit}
                      index={index}
                      fields={shownFields}
                      searchText={searchText}
                      open={open.has(key)}
                      onToggle={(isOpen) =>
                        setOpen((held) => {
                          if (held.has(key) === isOpen) return held;
                          const next = new Set(held);
                          if (isOpen) next.add(key);
                          else next.delete(key);
                          return next;
                        })
                      }
                    />
                  );
                })}
              </ul>
            </>
          )}
        </>
      )}
    </div>
  );
}
