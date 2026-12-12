import { Checkbox, Input, Label } from "@antfly/design-system";
import {
  FormField,
  formatDateTimeSeconds,
  RepeatingGroup,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useTimeSeries } from "@/hooks/use-time-series";
import { formatSearchTime } from "@/lib/search";
import type { Table } from "@/lib/tables";
import {
  defaultTimeSeriesForm,
  mostBuckets,
  newDimensionFilter,
  REFRESH_HOW,
  readTimeSeriesForm,
  readTimeSeriesView,
  requestOfForm,
  requestTexts,
  SQL_NOTE,
  seriesSummary,
  TIME_SERIES_BEFORE,
  TIME_SERIES_DESCRIPTION,
  TIME_SERIES_EMPTY,
  TIME_SERIES_VIEWS,
  type TimeSeriesForm,
  timeSeriesErrorMessage,
  timeSeriesFailureData,
  timeSeriesHref,
  timeSeriesParams,
  timeSeriesRequestKey,
} from "@/lib/time-series";
import { tableCrumb, useTablePage } from "../tables/use-table-page";
import { SeriesChart } from "./series-chart";

const RUN = "Run query";

function Field({
  label,
  help,
  value,
  onChange,
}: {
  label: string;
  help?: string;
  value: string;
  onChange: (value: string) => void;
}) {
  const id = useId();
  const helpId = useId();
  return (
    <FormField label={label} htmlFor={id}>
      <Input
        id={id}
        autoComplete="off"
        autoCapitalize="none"
        spellCheck={false}
        aria-describedby={help ? helpId : undefined}
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
      {help ? (
        <p id={helpId} className="text-xs text-muted-foreground">
          {help}
        </p>
      ) : null}
    </FormField>
  );
}

function Check({
  label,
  checked,
  onChange,
}: {
  label: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
}) {
  const id = useId();
  return (
    <div className="flex items-center gap-2">
      <Checkbox id={id} checked={checked} onCheckedChange={(value) => onChange(value === true)} />
      <Label htmlFor={id} className="font-normal">
        {label}
      </Label>
    </div>
  );
}

function TimeSeries({ table }: { table: Table }) {
  const name = table.name;
  const [params] = useSearchParams();
  const navigate = useNavigate();

  // The address holds the request that was run. It runs only once the person
  // runs it in this visit: arriving from a link, a reload or the history fills
  // the form in and sends nothing.
  const addressKey = timeSeriesRequestKey(params);
  const [submitted, setSubmitted] = useState<string | null>(null);
  const live = submitted === addressKey;
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address changes
  const held = useMemo(() => readTimeSeriesForm(params), [addressKey]);
  const ran = live ? held : null;
  const ranRequest = useMemo(() => (ran ? requestOfForm(name, ran).request : null), [ran, name]);

  const [form, setForm] = useState<TimeSeriesForm>(() => held ?? defaultTimeSeriesForm());
  const [refresh, setRefresh] = useState(false);
  // Arriving at another request, by a link or the back button, shows that
  // request. The address this page wrote itself holds what is already shown.
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setSubmitted(null);
    setForm(held ?? defaultTimeSeriesForm());
  }, [addressKey]);

  const query = useTimeSeries(name, ranRequest, refresh);
  const current = requestOfForm(name, form);
  const view = readTimeSeriesView(params);
  // A run a person started shows as running. One the refresh started keeps the result in place.
  const [started, setStarted] = useState(false);
  useEffect(() => {
    if (!query.isFetching) setStarted(false);
  }, [query.isFetching]);
  const running = query.isFetching && (started || query.isLoading);

  const run = () => {
    if (current.needs || !current.request) return;
    setStarted(true);
    const key = timeSeriesParams(form).toString();
    if (ran && key === addressKey) {
      query.refetch();
      return;
    }
    setSubmitted(key);
    if (key === addressKey) return;
    written.current = key;
    // A run the page starts as the person types replaces the address, so the
    // history holds the requests a person ran and not each pause in typing.
    navigate(timeSeriesHref(name, key, view), { preventScrollReset: true, replace: refresh });
  };

  const set = (patch: Partial<TimeSeriesForm>) => setForm((held) => ({ ...held, ...patch }));
  const result = query.result;
  const failed = query.isError && !query.isFetching;
  const nothing = !failed && result !== undefined && result.series.length === 0;
  // Raw shows the request the form holds, so it can be read before it is sent.
  const texts = current.request ? requestTexts(current.request) : null;
  const failureData = failed ? timeSeriesFailureData(query.error) : null;

  return (
    <WorkbenchPage
      title="Time series"
      description={TIME_SERIES_DESCRIPTION}
      parents={[tableCrumb(name)]}
      run={
        refresh
          ? {
              on: "typing",
              how: REFRESH_HOW,
              request: timeSeriesParams(form).toString(),
              running,
              needs: current.needs,
            }
          : { label: RUN, running, needs: current.needs }
      }
      onRun={run}
      onCancel={query.cancel}
    >
      <WorkbenchRequest
        options={
          <Field
            label="Alignment origin"
            help="Where buckets of a fixed length are counted from, as a time with a time zone. Optional."
            value={form.origin}
            onChange={(origin) => set({ origin })}
          />
        }
      >
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <Field
            label="Timestamp field"
            value={form.timestamp}
            onChange={(timestamp) => set({ timestamp })}
          />
          <Field
            label="Measurement"
            value={form.measurement}
            onChange={(measurement) => set({ measurement })}
          />
          <Field
            label="Group by"
            help="Keyword fields, separated by commas. Each value is one series."
            value={form.groupBy}
            onChange={(groupBy) => set({ groupBy })}
          />
          <Field
            label="Interval"
            help="A length such as 30s, 5m or 1h, or a calendar unit: minute, hour, day, week, month, quarter, year."
            value={form.interval}
            onChange={(interval) => set({ interval })}
          />
          <Field
            label="Start"
            help="A time with a time zone: 2026-01-09T16:00:00Z."
            value={form.start}
            onChange={(start) => set({ start })}
          />
          <Field
            label="End"
            help="The range stops before this time."
            value={form.end}
            onChange={(end) => set({ end })}
          />
        </div>
        <fieldset className="flex min-w-0 flex-col">
          <legend className="text-sm font-medium text-foreground">Dimension filters</legend>
          <div className="flex flex-col gap-3 pt-2">
            <p className="text-xs text-muted-foreground">
              Keeps the measurements whose keyword field holds exactly this value.
            </p>
            <RepeatingGroup
              label="Dimension filters"
              noun="dimension filter"
              items={form.filters}
              itemKey={(filter) => filter.id}
              itemName={(filter, at) => filter.field.trim() || `dimension filter ${at + 1}`}
              onAdd={() => set({ filters: [...form.filters, newDimensionFilter()] })}
              onRemove={(at) => set({ filters: form.filters.filter((_, index) => index !== at) })}
              empty="No dimension filters."
            >
              {(filter, at) => {
                const change = (patch: { field?: string; value?: string }) =>
                  set({
                    filters: form.filters.map((held, index) =>
                      index === at ? { ...held, ...patch } : held
                    ),
                  });
                return (
                  <div className="flex flex-wrap gap-3">
                    <div className="w-44">
                      <Field
                        label="Field"
                        value={filter.field}
                        onChange={(field) => change({ field })}
                      />
                    </div>
                    <div className="w-44">
                      <Field
                        label="Value"
                        value={filter.value}
                        onChange={(value) => change({ value })}
                      />
                    </div>
                  </div>
                );
              }}
            </RepeatingGroup>
          </div>
        </fieldset>
        <div className="flex flex-col gap-3">
          <Check
            label="Show a missing measurement as zero"
            checked={form.fillZero}
            onChange={(fillZero) => set({ fillZero })}
          />
          <Check label="Refresh every 10 seconds" checked={refresh} onChange={setRefresh} />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Series"
        before={TIME_SERIES_BEFORE}
        summary={result ? seriesSummary(result) : undefined}
        ran={
          result
            ? {
                count: { label: "Series", value: result.series.length.toLocaleString("en-US") },
                time: result.took === null ? undefined : formatSearchTime(result.took),
                more: [
                  { label: "Buckets", value: mostBuckets(result).toLocaleString("en-US") },
                  ...(refresh && query.answeredAt
                    ? [{ label: "Updated", value: formatDateTimeSeconds(query.answeredAt) }]
                    : []),
                ],
              }
            : undefined
        }
        empty={nothing ? TIME_SERIES_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to run this query",
                message: timeSeriesErrorMessage(query.error),
                data: failureData ? { label: "Server response", value: failureData } : undefined,
              }
            : null
        }
        views={{
          value: view,
          options: TIME_SERIES_VIEWS,
          hrefFor: (next) => timeSeriesHref(name, addressKey, next),
        }}
        raw={{
          request: texts?.json ?? null,
          equivalents: texts ? [{ label: "SQL", value: texts.sql, note: SQL_NOTE }] : undefined,
          response: result?.json ?? null,
        }}
        copy={
          result && !nothing
            ? { label: "Copy series", value: JSON.stringify(result.series, null, 2) }
            : undefined
        }
      >
        {result && !nothing ? (
          <div className="flex flex-col gap-6">
            {result.series.map((series) => (
              <SeriesChart
                key={series.key}
                series={series}
                measurement={ran?.measurement.trim() ?? ""}
              />
            ))}
          </div>
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Time series: measurements of one table over time, as charts and tables. */
export function TimeSeriesPage() {
  const page = useTablePage("workbench");
  if (page.state === "notice") {
    return (
      <WorkbenchPage
        title="Time series"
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
  return <TimeSeries key={page.table.name} table={page.table} />;
}
