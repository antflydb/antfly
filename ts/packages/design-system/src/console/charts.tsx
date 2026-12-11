"use client";

import { type ReactNode, useId, useState } from "react";
import { Bar, BarChart, CartesianGrid, Line, LineChart, XAxis, YAxis } from "recharts";
import {
  type ChartConfig,
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  chartSeries,
} from "@/charts/index";
import { Button } from "@/components/ui/button";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { Skeleton } from "@/components/ui/skeleton";
import { Spinner } from "@/components/ui/spinner";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { type DateInput, formatDateTimeSeconds } from "./format";
import {
  orderSections,
  readSections,
  type SectionElement,
  SectionHeading,
  type SectionName,
} from "./page-parts";

/** The one sentence a chart shows when it has no value in its time range. */
export const CHART_EMPTY = "No data in this time range";

export interface ChartSeries {
  /** What the line or the bars stand for. Each series of a chart has its own name. */
  name: string;
  /** One value per point, in the order of `labels`. Null where nothing was measured. */
  values: Array<number | null>;
}

export interface ChartProps {
  /** What the chart measures. */
  title: string;
  /** What its values are, in words: "Queries per second". */
  unit: string;
  /** Lines for a measurement over time, bars for an amount per period. */
  kind?: "line" | "bar";
  /** One label per point, oldest first: the marks of the horizontal axis. */
  labels: string[];
  /** What the labels are, as the first column of the table of values: "Time", "Day". */
  labelHeader?: string;
  series: ChartSeries[];
  /** Writes a value as the axis and the table show it. */
  formatValue: (value: number) => string;
  /** True for a count of things: the axis then has whole numbers only. */
  whole?: boolean;
  /** What the chart shows, in a sentence, for a person who cannot see it. */
  summary: string;
  loading?: boolean;
  /**
   * Set when the values could not be loaded and there are none to show. The
   * chart is replaced by the reason and a retry.
   */
  error?: { message: string; onRetry: () => void; retrying?: boolean } | null;
  /**
   * Set when the chart is drawn from values that could not be loaded again.
   * The chart stays, under one line that says so and when it was last loaded.
   */
  refreshFailed?: { updatedAt: DateInput } | null;
}

function seriesKey(index: number): string {
  return `series${index}`;
}

function seriesColor(index: number): string {
  return chartSeries[index % chartSeries.length] ?? "var(--chart-1)";
}

/**
 * The line patterns. A series has a color and a pattern, and the two change at
 * different rates, so thirty series are each drawn their own way and none is
 * told apart by color alone.
 */
const LINE_DASHES = [undefined, "6 3", "2 3", "10 3 2 3", "1 5"] as const;

function seriesDash(index: number): string | undefined {
  return LINE_DASHES[index % LINE_DASHES.length];
}

/**
 * The fill patterns of bars, for the same reason as the line patterns: a
 * series of bars has a color and a pattern, so neighbours that look alike in
 * color are still told apart. The first series is solid.
 */
const BAR_MARKS = ["solid", "stripes", "dots", "lines", "grid"] as const;
type BarMark = (typeof BAR_MARKS)[number];

function seriesMark(index: number): BarMark {
  return BAR_MARKS[index % BAR_MARKS.length] ?? "solid";
}

/** The marks a pattern draws over the series' color, in a tile of 6 by 6. */
function markPath(mark: BarMark): string | null {
  switch (mark) {
    case "stripes":
      return "M-1,1 l2,-2 M0,6 l6,-6 M5,7 l2,-2";
    case "lines":
      return "M0,3 h6";
    case "grid":
      return "M3,0 v6 M0,3 h6";
    default:
      return null;
  }
}

/** One series' fill: its color, with its pattern drawn over it in the page's background. */
function BarPattern({ id, index }: { id: string; index: number }): React.JSX.Element {
  const mark = seriesMark(index);
  const path = markPath(mark);
  return (
    <pattern id={id} patternUnits="userSpaceOnUse" width="6" height="6" data-mark={mark}>
      <rect width="6" height="6" fill={seriesColor(index)} />
      {mark === "dots" ? <circle cx="3" cy="3" r="1.25" fill="var(--background)" /> : null}
      {path ? <path d={path} stroke="var(--background)" strokeWidth="1.5" /> : null}
    </pattern>
  );
}

/** A name for a pattern, from an id React made, that can stand in `url(#…)`. */
function patternId(base: string, index: number): string {
  return `${base.replace(/[^a-zA-Z0-9_-]/g, "")}-bar-${index}`;
}

function ChartValues({
  title,
  labels,
  labelHeader,
  series,
  formatValue,
}: Pick<ChartProps, "title" | "labels" | "series" | "formatValue"> & {
  labelHeader: string;
}): React.JSX.Element {
  const [open, setOpen] = useState(false);
  const name = `Values of ${title}`;
  return (
    <Collapsible open={open} onOpenChange={setOpen} className="flex flex-col items-start gap-3">
      <CollapsibleTrigger asChild>
        <Button
          type="button"
          variant="outline"
          size="sm"
          aria-label={`${open ? "Hide values" : "Show values"} of ${title}`}
        >
          {open ? "Hide values" : "Show values"}
        </Button>
      </CollapsibleTrigger>
      <CollapsibleContent className="w-full min-w-0">
        {/* The rows are drawn only while the table is open: a week of points is long. */}
        {open ? (
          <div
            role="group"
            aria-label={name}
            // biome-ignore lint/a11y/noNoninteractiveTabindex: a long table scrolls, so it must be reachable by keyboard
            tabIndex={0}
            className="max-h-64 w-full overflow-auto"
          >
            <Table aria-label={name}>
              <TableHeader>
                <TableRow>
                  <TableHead scope="col">{labelHeader}</TableHead>
                  {series.map((item) => (
                    <TableHead key={item.name} scope="col" className="text-right">
                      {item.name}
                    </TableHead>
                  ))}
                </TableRow>
              </TableHeader>
              <TableBody>
                {labels.map((label, index) => (
                  // A chart's points keep their order, and two can share a label,
                  // so a point is told apart by its place.
                  // biome-ignore lint/suspicious/noArrayIndexKey: points are positional
                  <TableRow key={index} className="hover:bg-transparent">
                    <TableHead scope="row" className="font-normal whitespace-nowrap">
                      {label}
                    </TableHead>
                    {series.map((item) => {
                      const value = item.values[index];
                      return (
                        <TableCell key={item.name} className="text-right">
                          {value === null || value === undefined ? "No value" : formatValue(value)}
                        </TableCell>
                      );
                    })}
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        ) : null}
      </CollapsibleContent>
    </Collapsible>
  );
}

/**
 * One chart: its title, its unit, the drawing, and the same values as a
 * sentence and as a table, so nothing it shows needs sight. A chart is one of
 * the few things on a page that has a border.
 */
export function Chart({
  title,
  unit,
  kind = "line",
  labels,
  labelHeader = "Time",
  series,
  formatValue,
  summary,
  whole = false,
  loading = false,
  error,
  refreshFailed,
}: ChartProps): React.JSX.Element {
  const titleId = useId();
  const summaryId = useId();
  const patternBase = useId();
  const drawn = series.filter((item) => item.values.some((value) => value !== null));
  const config: ChartConfig = Object.fromEntries(
    drawn.map((item, index) => [seriesKey(index), { label: item.name, color: seriesColor(index) }])
  );
  const data = labels.map((label, point) => {
    const row: Record<string, string | number | null> = { label };
    drawn.forEach((item, index) => {
      row[seriesKey(index)] = item.values[point] ?? null;
    });
    return row;
  });
  const tooltip = (
    <ChartTooltip
      content={
        <ChartTooltipContent
          formatter={(value, name) => (
            <span className="flex w-full justify-between gap-3">
              <span className="text-muted-foreground">{config[name]?.label ?? name}</span>
              <span className="font-mono">{formatValue(Number(value))}</span>
            </span>
          )}
        />
      }
    />
  );
  const axes = (
    <>
      <CartesianGrid vertical={false} />
      <XAxis dataKey="label" tickLine={false} axisLine={false} tickMargin={8} minTickGap={32} />
      <YAxis
        tickLine={false}
        axisLine={false}
        width={64}
        allowDecimals={!whole}
        tickFormatter={(value: number) => formatValue(value)}
      />
    </>
  );

  let body: ReactNode;
  if (error) {
    body = (
      <div className="flex min-h-56 flex-col items-start justify-center gap-3">
        {/* Not a live region: the page announces its charts once, together. */}
        <p className="text-sm text-destructive" data-slot="chart-error">
          {error.message}
        </p>
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={error.onRetry}
          disabled={error.retrying}
          aria-label={`Retry ${title}`}
        >
          {error.retrying ? <Spinner aria-hidden="true" /> : null}
          Retry
        </Button>
      </div>
    );
  } else if (loading) {
    body = (
      <div data-slot="chart-loading">
        <span className="sr-only">Loading</span>
        <Skeleton className="h-56 w-full" />
      </div>
    );
  } else if (drawn.length === 0) {
    body = (
      <p className="flex min-h-56 items-center justify-center text-sm text-muted-foreground">
        {CHART_EMPTY}
      </p>
    );
  } else {
    body = (
      <>
        <p id={summaryId} className="sr-only">
          {summary}
        </p>
        {/* The drawing is for the eye. The sentence above and the table below say the same. */}
        <div aria-hidden="true">
          <ChartContainer config={config} className="aspect-auto h-56 w-full">
            {kind === "bar" ? (
              <BarChart data={data} accessibilityLayer={false}>
                <defs>
                  {drawn.map((item, index) => (
                    <BarPattern key={item.name} id={patternId(patternBase, index)} index={index} />
                  ))}
                </defs>
                {axes}
                {tooltip}
                {drawn.map((item, index) => (
                  <Bar
                    key={item.name}
                    dataKey={seriesKey(index)}
                    fill={`url(#${patternId(patternBase, index)})`}
                    radius={2}
                    isAnimationActive={false}
                  />
                ))}
              </BarChart>
            ) : (
              <LineChart data={data} accessibilityLayer={false}>
                {axes}
                {tooltip}
                {drawn.map((item, index) => (
                  <Line
                    key={item.name}
                    dataKey={seriesKey(index)}
                    type="linear"
                    stroke={`var(--color-${seriesKey(index)})`}
                    strokeWidth={2}
                    strokeDasharray={seriesDash(index)}
                    dot={false}
                    isAnimationActive={false}
                  />
                ))}
              </LineChart>
            )}
          </ChartContainer>
        </div>
        {drawn.length > 1 ? (
          <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-muted-foreground">
            {drawn.map((item, index) => (
              <li key={item.name} className="inline-flex items-center gap-1.5">
                {kind === "bar" ? (
                  // The same color and pattern as the series' bars.
                  <svg aria-hidden="true" width="12" height="12" viewBox="0 0 12 12">
                    <defs>
                      <BarPattern id={patternId(`${patternBase}-key`, index)} index={index} />
                    </defs>
                    <rect
                      width="12"
                      height="12"
                      rx="2"
                      fill={`url(#${patternId(`${patternBase}-key`, index)})`}
                    />
                  </svg>
                ) : (
                  // The same color and pattern as the series' line.
                  <svg aria-hidden="true" width="24" height="8" viewBox="0 0 24 8">
                    <line
                      x1="0"
                      y1="4"
                      x2="24"
                      y2="4"
                      stroke={seriesColor(index)}
                      strokeWidth="2"
                      strokeDasharray={seriesDash(index)}
                    />
                  </svg>
                )}
                {item.name}
              </li>
            ))}
          </ul>
        ) : null}
        {refreshFailed ? (
          <p className="text-xs text-muted-foreground" data-slot="chart-stale">
            This chart could not be refreshed. Last updated{" "}
            {formatDateTimeSeconds(refreshFailed.updatedAt)}.
          </p>
        ) : null}
        <ChartValues
          title={title}
          labels={labels}
          labelHeader={labelHeader}
          series={drawn}
          formatValue={formatValue}
        />
      </>
    );
  }

  return (
    <figure
      aria-labelledby={titleId}
      aria-describedby={error || loading || drawn.length === 0 ? undefined : summaryId}
      data-slot="console-chart"
      className="m-0 flex min-w-0 flex-1 basis-[26rem] flex-col gap-3 rounded-md border p-4"
    >
      <figcaption className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1">
        <h3 id={titleId} className="text-sm font-medium text-foreground">
          {title}
        </h3>
        <span className="text-xs text-muted-foreground">{unit}</span>
      </figcaption>
      {body}
    </figure>
  );
}
Chart.consoleSection = "chart" as SectionName;

export interface ChartsProps {
  /** Names the group: "Throughput". */
  title: string;
  /** One line under the title. */
  description?: string;
  /** Chart only. */
  children: ReactNode;
}

/**
 * What the charts of a page are doing, in one sentence, for the page's one
 * status: loading, or how many could not be loaded. Empty when every chart is
 * settled. `groups` are the Charts sections of the page.
 */
export function chartsAnnouncement(groups: SectionElement[]): string {
  let loading = 0;
  let failed = 0;
  for (const group of groups) {
    for (const chart of readSections(group.element.props.children as ReactNode, "Charts", [
      "chart",
    ])) {
      if (chart.element.props.error) failed += 1;
      else if (chart.element.props.loading === true) loading += 1;
    }
  }
  if (loading > 0) return "Loading charts.";
  if (failed > 0) {
    return failed === 1 ? "1 chart could not be loaded." : `${failed} charts could not be loaded.`;
  }
  return "";
}

/**
 * A titled row of charts. The row wraps when the page is narrow, and a chart
 * alone takes the whole row. Renders nothing when it has no charts.
 */
export function Charts({ title, description, children }: ChartsProps): React.JSX.Element | null {
  const headingId = useId();
  const charts = readSections(children, "Charts", ["chart"]);
  if (charts.length === 0) return null;
  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-3" data-slot="detail-charts">
      <SectionHeading id={headingId} title={title} description={description} />
      <div className="flex flex-wrap gap-4">{orderSections(charts, ["chart"])}</div>
    </section>
  );
}
Charts.consoleSection = "charts" as SectionName;
