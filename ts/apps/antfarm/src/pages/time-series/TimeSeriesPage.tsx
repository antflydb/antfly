import { Checkbox, Input, Label } from "@antfly/design-system";
import {
  CodeValue,
  RepeatingGroup,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { type ReactNode, useEffect, useId, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useTimeSeries } from "@/hooks/use-time-series";
import type { Table } from "@/lib/tables";
import {
  defaultTimeSeriesForm,
  newDimensionFilter,
  readTimeSeriesForm,
  requestOfForm,
  requestTexts,
  seriesSummary,
  TIME_SERIES_BEFORE,
  TIME_SERIES_DESCRIPTION,
  TIME_SERIES_EMPTY,
  type TimeSeriesForm,
  timeSeriesErrorMessage,
  timeSeriesParams,
  timeSeriesPath,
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
    <div className="flex min-w-0 flex-col gap-1.5">
      <Label htmlFor={id}>{label}</Label>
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
    </div>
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

function Block({ title, children }: { title: string; children: ReactNode }) {
  const titleId = useId();
  return (
    <section aria-labelledby={titleId} className="flex min-w-0 flex-col gap-2">
      <h3 id={titleId} className="text-sm font-medium text-foreground">
        {title}
      </h3>
      {children}
    </section>
  );
}

function TimeSeries({ table }: { table: Table }) {
  const name = table.name;
  const [params] = useSearchParams();
  const navigate = useNavigate();

  // The request in the address is the request that was run.
  const addressKey = timeSeriesRequestKey(params);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address changes
  const ran = useMemo(() => readTimeSeriesForm(params), [addressKey]);
  const ranRequest = useMemo(() => (ran ? requestOfForm(name, ran).request : null), [ran, name]);

  const [form, setForm] = useState<TimeSeriesForm>(() => ran ?? defaultTimeSeriesForm());
  const [refresh, setRefresh] = useState(false);
  // Arriving at another request, by a link or the back button, shows that
  // request. The address this page wrote itself holds what is already shown.
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setForm(ran ?? defaultTimeSeriesForm());
  }, [addressKey]);

  const query = useTimeSeries(name, ranRequest, refresh);
  const current = requestOfForm(name, form);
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
    written.current = key;
    navigate(`${timeSeriesPath(name)}?${key}`, { preventScrollReset: true });
  };

  const set = (patch: Partial<TimeSeriesForm>) => setForm((held) => ({ ...held, ...patch }));
  const result = query.result;
  const failed = query.isError && !query.isFetching;
  const nothing = !failed && result !== undefined && result.series.length === 0;
  const texts = useMemo(() => (ranRequest ? requestTexts(ranRequest) : null), [ranRequest]);
  const refreshId = useId();

  return (
    <WorkbenchPage
      title="Time series"
      description={TIME_SERIES_DESCRIPTION}
      parents={[tableCrumb(name)]}
      run={{ label: RUN, running, needs: current.needs }}
      onRun={run}
      onCancel={query.cancel}
    >
      <WorkbenchRequest
        options={
          <>
            <Field
              label="Alignment origin"
              help="Where buckets of a fixed length are counted from, as a time with a time zone. Optional."
              value={form.origin}
              onChange={(origin) => set({ origin })}
            />
            <Check
              label="Show a missing measurement as zero"
              checked={form.fillZero}
              onChange={(fillZero) => set({ fillZero })}
            />
            <div className="flex items-center gap-2">
              <Checkbox
                id={refreshId}
                checked={refresh}
                onCheckedChange={(value) => setRefresh(value === true)}
              />
              <Label htmlFor={refreshId} className="font-normal">
                Run the query again every 10 seconds
              </Label>
            </div>
          </>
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
      </WorkbenchRequest>
      <WorkbenchResult
        title="Series"
        before={TIME_SERIES_BEFORE}
        summary={result ? seriesSummary(result) : undefined}
        empty={nothing ? TIME_SERIES_EMPTY : null}
        error={
          failed
            ? { title: "Unable to run this query", message: timeSeriesErrorMessage(query.error) }
            : null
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
            {texts ? (
              <>
                <Block title="JSON request">
                  <p className="text-xs text-muted-foreground">
                    The query as the API takes it. It returns every bucket of the range, also the
                    ones with no measurement.
                  </p>
                  <CodeValue value={texts.json} label="JSON request" copyName="JSON request" />
                </Block>
                <Block title="SQL request">
                  <p className="text-xs text-muted-foreground">
                    The same query as SQL. It returns the buckets that hold a measurement.
                  </p>
                  <CodeValue value={texts.sql} label="SQL request" copyName="SQL request" />
                </Block>
              </>
            ) : null}
            {result.profile ? (
              <Block title="Query profile">
                <CodeValue
                  value={JSON.stringify(result.profile, null, 2)}
                  label="Query profile"
                  copyName="query profile"
                />
              </Block>
            ) : null}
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
