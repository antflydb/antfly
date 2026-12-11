/**
 * How a time-series query reads on its page: the form its request is filled
 * in with, the request it sends, its address, how a series is drawn and what
 * to say when it fails.
 *
 * The request goes through `@antfly/sdk`, which builds the query and the
 * equivalent SQL, and whose refusals carry their HTTP status.
 */

import {
  fixedDurationNanoseconds,
  type SeriesQueryOptions,
  seriesQuery,
  seriesSQL,
  seriesTimestampNanoseconds,
  type TimeSeries,
} from "@antfly/sdk";
import { sharedRequestError, statusOfError } from "@/lib/api-request";
import { tablePagePath } from "@/lib/routes";
import type { TablesApi } from "@/lib/tables";

export type Series = TimeSeries;
export type SeriesRequest = SeriesQueryOptions;

// The form.

/** One dimension a series must hold: an exact value of a keyword field. */
export interface DimensionFilter {
  id: string;
  field: string;
  value: string;
}

export interface TimeSeriesForm {
  timestamp: string;
  measurement: string;
  /** The fields to group by, separated by commas. */
  groupBy: string;
  /** A fixed length such as "5m", or a calendar unit such as "hour". */
  interval: string;
  /** Where fixed-length buckets are aligned from, as a time. Optional. */
  origin: string;
  start: string;
  end: string;
  filters: DimensionFilter[];
  /** Shows a missing measurement as zero. */
  fillZero: boolean;
}

export const CALENDAR_UNITS = [
  "minute",
  "hour",
  "day",
  "week",
  "month",
  "quarter",
  "year",
] as const;
type CalendarUnit = (typeof CALENDAR_UNITS)[number];

/** The most series a query returns. */
export const MOST_SERIES = 20;

/** How often a query is run again while "refresh" is on, in milliseconds. */
export const REFRESH_EVERY = 10_000;

let nextFilter = 0;
export function newDimensionFilter(field = "", value = ""): DimensionFilter {
  nextFilter += 1;
  return { id: `filter-${nextFilter}`, field, value };
}

/** The form as a page opens: the last hour, in buckets of five minutes. */
export function defaultTimeSeriesForm(now: Date = new Date()): TimeSeriesForm {
  const end = Math.floor(now.getTime() / 300_000) * 300_000;
  return {
    timestamp: "observed_at",
    measurement: "temperature",
    groupBy: "device_id",
    interval: "5m",
    origin: "",
    start: new Date(end - 3_600_000).toISOString(),
    end: new Date(end).toISOString(),
    filters: [],
    fillZero: false,
  };
}

function isTime(text: string): boolean {
  try {
    seriesTimestampNanoseconds(text);
    return true;
  } catch {
    return false;
  }
}

function isFixedLength(text: string): boolean {
  try {
    return fixedDurationNanoseconds(text) > 0n;
  } catch {
    return false;
  }
}

/**
 * The request a form sends, and what it still needs before it can be sent,
 * as one sentence.
 */
export function requestOfForm(
  table: string,
  form: TimeSeriesForm
): { request: SeriesRequest | null; needs: string | null } {
  const timestamp = form.timestamp.trim();
  const measurement = form.measurement.trim();
  const interval = form.interval.trim();
  const origin = form.origin.trim();
  const start = form.start.trim();
  const end = form.end.trim();
  const needs = (sentence: string) => ({ request: null, needs: sentence });

  if (!timestamp) return needs("Enter the timestamp field.");
  if (!measurement) return needs("Enter the measurement field.");
  const calendar = (CALENDAR_UNITS as readonly string[]).includes(interval);
  if (!calendar && !isFixedLength(interval)) {
    return needs(
      "Enter an interval: a length such as 30s, 5m or 1h, or minute, hour, day, week, month, quarter or year."
    );
  }
  if (origin && calendar) return needs("A calendar interval has no alignment origin. Clear it.");
  if (origin && !isTime(origin)) {
    return needs("Enter the alignment origin as a time with a time zone, or clear it.");
  }
  if (!isTime(start) || !isTime(end)) {
    return needs("Enter the start and the end as times with a time zone: 2026-01-09T16:00:00Z.");
  }
  if (seriesTimestampNanoseconds(end) <= seriesTimestampNanoseconds(start)) {
    return needs("Enter an end that is after the start.");
  }
  const dimensions: Record<string, string> = {};
  for (const filter of form.filters) {
    const field = filter.field.trim();
    if (!field || !filter.value)
      return needs("Enter a field and a value for every dimension filter.");
    if (field in dimensions) return needs("Name each field of the dimension filters once.");
    dimensions[field] = filter.value;
  }
  const request: SeriesRequest = {
    table,
    timestamp,
    start,
    end,
    dimensions,
    groupBy: form.groupBy
      .split(",")
      .map((field) => field.trim())
      .filter(Boolean),
    bucket: calendar
      ? { calendar: interval as CalendarUnit }
      : { every: interval, ...(origin ? { origin } : {}) },
    fill: form.fillZero ? 0 : null,
    measures: {
      average: { op: "avg", field: measurement },
      minimum: { op: "min", field: measurement },
      maximum: { op: "max", field: measurement },
    },
    maxSeries: MOST_SERIES,
    profile: true,
  };
  try {
    // The SDK checks what the server would refuse: too many buckets, a bad field name.
    seriesQuery(request);
    seriesSQL(request);
  } catch {
    return needs(
      "This range holds too many buckets for its interval, or names a field the query cannot use. Shorten the range, lengthen the interval, or check the field names."
    );
  }
  return { request, needs: null };
}

/** What the SQL request is, beside the JSON request, as Raw says it. */
export const SQL_NOTE =
  "The same query as SQL. It returns the buckets that hold a measurement, where the JSON request returns every bucket of the range.";

/** The same query as the JSON and the SQL the API takes, as text. */
export function requestTexts(request: SeriesRequest): { json: string; sql: string } {
  return {
    json: JSON.stringify(seriesQuery(request), null, 2),
    sql: JSON.stringify(seriesSQL(request), null, 2),
  };
}

// Addresses.

export function timeSeriesPath(table: string): string {
  return tablePagePath(table, "timeSeries");
}

const TEXT_PARAMS = {
  timestamp: "timestamp",
  measurement: "measurement",
  groupBy: "group",
  interval: "interval",
  origin: "origin",
  start: "start",
  end: "end",
} as const;

/** The request a form holds, as the address keeps it. */
export function timeSeriesParams(form: TimeSeriesForm): URLSearchParams {
  const params = new URLSearchParams();
  for (const [key, name] of Object.entries(TEXT_PARAMS)) {
    const value = form[key as keyof typeof TEXT_PARAMS].trim();
    if (value) params.set(name, value);
  }
  for (const filter of form.filters) {
    if (filter.field.trim()) params.append("filter", `${filter.field.trim()}:${filter.value}`);
  }
  if (form.fillZero) params.set("fill", "zero");
  return params;
}

/** The form an address holds, or null for an address that holds no request. */
export function readTimeSeriesForm(params: URLSearchParams): TimeSeriesForm | null {
  if (!params.has("start") || !params.has("end")) return null;
  return {
    timestamp: params.get("timestamp") ?? "",
    measurement: params.get("measurement") ?? "",
    groupBy: params.get("group") ?? "",
    interval: params.get("interval") ?? "",
    origin: params.get("origin") ?? "",
    start: params.get("start") ?? "",
    end: params.get("end") ?? "",
    filters: params.getAll("filter").map((entry) => {
      const at = entry.indexOf(":");
      return at === -1
        ? newDimensionFilter(entry)
        : newDimensionFilter(entry.slice(0, at), entry.slice(at + 1));
    }),
    fillZero: params.get("fill") === "zero",
  };
}

export const TIME_SERIES_VIEWS = [{ value: "charts", label: "Charts" }];

/** The view the address names: "charts", the first, or "raw". */
export function readTimeSeriesView(params: URLSearchParams): string {
  return params.get("view") === "raw" ? "raw" : "charts";
}

/** This page's address with a request and a view. */
export function timeSeriesHref(table: string, request: string, view: string): string {
  const params = new URLSearchParams(request);
  if (view !== "charts") params.set("view", view);
  const query = params.toString();
  return query ? `${timeSeriesPath(table)}?${query}` : timeSeriesPath(table);
}

/** The request part of an address, as one string. */
export function timeSeriesRequestKey(params: URLSearchParams): string {
  const held = readTimeSeriesForm(params);
  return held ? timeSeriesParams(held).toString() : "";
}

// Requests.

export function timeSeriesQueryKey(apiUrl: string, table: string, request: string) {
  return [apiUrl, "tables", table, "time-series", request] as const;
}

export interface SeriesResult {
  series: Series[];
  /** How the server ran the query, when it says. */
  profile: unknown;
  /** How long the query took, in milliseconds, when the server says. */
  took: number | null;
  /** The answer as it arrived, as indented JSON. */
  json: string;
}

/** Runs one time-series query. */
export async function runSeries(
  api: TablesApi,
  request: SeriesRequest,
  signal?: AbortSignal
): Promise<SeriesResult> {
  const answer = await api.client.series(request, { signal });
  return {
    series: answer.series,
    profile: answer.result.profile ?? null,
    took: typeof answer.result.took === "number" ? answer.result.took : null,
    json: JSON.stringify(answer.result, null, 2),
  };
}

// How a series is drawn.

/** The drawing is 800 by 200, with 20 left free on every side. */
const DRAWING = { left: 20, width: 760, top: 20, height: 150 };

export interface SeriesDrawing {
  /** The line, as the `d` of a path. A missing measurement breaks it. */
  path: string;
  /** The samples with no neighbour to draw a line to. */
  dots: Array<{ at: string; x: number; y: number }>;
  min: number;
  max: number;
  /** How many buckets hold a measurement. */
  count: number;
}

/**
 * The average of a series as a line. It draws at most four samples for each
 * step across, keeps the lowest and the highest of each, and never joins two
 * samples across a missing measurement.
 */
export function drawSeries(series: Series): SeriesDrawing {
  const { points } = series;
  const first = points[0];
  const last = points.at(-1);
  if (!first || !last) return { path: "", dots: [], min: 0, max: 0, count: 0 };
  const start = seriesTimestampNanoseconds(first.at);
  const span = seriesTimestampNanoseconds(last.at) - start;
  const valueAt = (index: number) => points[index]?.measures.average ?? null;
  const x = (index: number) =>
    DRAWING.left +
    (span === 0n
      ? 0
      : (DRAWING.width *
          Number(seriesTimestampNanoseconds(points[index]?.at ?? first.at) - start)) /
        Number(span));
  // How many measurements are missing before each point.
  const gaps = new Uint32Array(points.length + 1);
  const bins = new Map<number, { first: number; last: number; min: number; max: number }>();
  let min = Number.POSITIVE_INFINITY;
  let max = Number.NEGATIVE_INFINITY;
  let count = 0;
  points.forEach((_point, index) => {
    const value = valueAt(index);
    gaps[index + 1] = (gaps[index] ?? 0) + (value === null ? 1 : 0);
    if (value === null) return;
    min = Math.min(min, value);
    max = Math.max(max, value);
    count += 1;
    const bin = Math.floor(x(index));
    const held = bins.get(bin);
    if (!held) bins.set(bin, { first: index, last: index, min: index, max: index });
    else {
      held.last = index;
      if (value < (valueAt(held.min) ?? Number.POSITIVE_INFINITY)) held.min = index;
      if (value > (valueAt(held.max) ?? Number.NEGATIVE_INFINITY)) held.max = index;
    }
  });
  if (count === 0) return { path: "", dots: [], min: 0, max: 0, count: 0 };
  const chosen = [
    ...new Set([...bins.values()].flatMap((bin) => [bin.first, bin.min, bin.max, bin.last])),
  ].sort((a, b) => a - b);
  const y = (value: number) =>
    DRAWING.top + DRAWING.height - (DRAWING.height * (value - min)) / Math.max(1e-12, max - min);
  const samples = chosen.map((index, at) => {
    const before = chosen[at - 1];
    return {
      at: points[index]?.at ?? "",
      x: x(index),
      y: y(valueAt(index) ?? 0),
      // A sample begins a line when a measurement is missing since the one before it.
      begins: before === undefined || (gaps[index] ?? 0) > (gaps[before + 1] ?? 0),
    };
  });
  return {
    min,
    max,
    count,
    path: samples.map((sample) => `${sample.begins ? "M" : "L"}${sample.x},${sample.y}`).join(" "),
    dots: samples
      .filter((sample, at) => sample.begins && (samples[at + 1]?.begins ?? true))
      .map(({ at, x: cx, y: cy }) => ({ at, x: cx, y: cy })),
  };
}

/** How many buckets one page of a series' table holds. */
export const BUCKETS_PER_PAGE = 100;

export function formatMeasurement(value: number | null | undefined): string {
  if (value === null || value === undefined) return "No value";
  return value.toLocaleString("en-US", { maximumFractionDigits: 6 });
}

/** The most buckets a series of a result holds. */
export function mostBuckets(result: SeriesResult): number {
  return result.series.reduce((most, series) => Math.max(most, series.points.length), 0);
}

/** One line about a result: "2 series, 24 buckets each." */
export function seriesSummary(result: SeriesResult): string {
  const count = result.series.length;
  const buckets = mostBuckets(result);
  const series = count === 1 ? "1 series" : `${count} series`;
  const each = count === 1 ? "" : " each";
  return `${series}, ${buckets === 1 ? "1 bucket" : `${buckets} buckets`}${each}.`;
}

// Sentences.

export const TIME_SERIES_DESCRIPTION = `Measurements of this table over time, in buckets, as up to ${MOST_SERIES} series. The range holds its start and not its end, and calendar intervals follow UTC.`;

export const TIME_SERIES_BEFORE = "Run the query to see each series as a chart and as a table.";

export const TIME_SERIES_EMPTY = "No measurements match this query.";

/** How the status line says the page runs while the refresh is on. */
export const REFRESH_HOW = "This page runs as you type, and again every 10 seconds.";

/**
 * What the server answered a refused query with, as text to show as data
 * under the alert, or null when it said nothing a person can act on. A query
 * the server took and then refused carries the server's words in its error.
 */
export function timeSeriesFailureData(error: unknown): string | null {
  if (error instanceof Error && error.name === "AntflyResponseError") return error.message;
  const status = statusOfError(error);
  if (status === null || status < 400 || status >= 500 || status === 401 || status === 403) {
    return null;
  }
  const body = (error as { body?: unknown }).body;
  if (body === undefined || body === null || body === "") return null;
  return typeof body === "string" ? body : JSON.stringify(body, null, 2);
}

/** What to say when a time-series query fails. The sentence never holds text from the server. */
export function timeSeriesErrorMessage(error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (status === 400 || status === 422) {
    return "The server did not accept this query. Check the field names, the interval and the range.";
  }
  if (status === 404) return "This table no longer exists.";
  if (status === 408 || status === 504) {
    return "The query took too long. Shorten the range or lengthen the interval, then retry.";
  }
  if (status === 503) return "The server is busy. Try again in a moment.";
  if (status === null) {
    return "The server could not run this query. Check that the timestamp field is a date and that the measurement is a number.";
  }
  return "The query could not be run. Retry in a moment.";
}
