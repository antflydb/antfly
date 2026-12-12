import { describe, expect, it } from "vitest";
import { ApiRequestError } from "@/lib/api-request";
import {
  defaultTimeSeriesForm,
  drawSeries,
  formatMeasurement,
  newDimensionFilter,
  readTimeSeriesForm,
  requestOfForm,
  requestTexts,
  seriesSummary,
  type TimeSeriesForm,
  timeSeriesErrorMessage,
  timeSeriesFailureData,
  timeSeriesParams,
  timeSeriesRequestKey,
} from "./time-series";

const FORM: TimeSeriesForm = {
  ...defaultTimeSeriesForm(new Date("2026-11-06T12:03:20Z")),
};

function points(values: Array<number | null>) {
  return values.map((value, at) => ({
    at: `2026-01-01T00:00:0${at}Z`,
    count: value === null ? 0 : 1,
    measures: { average: value },
  }));
}

describe("the form of a time-series query", () => {
  it("opens on the last hour, in buckets of five minutes that end on a round time", () => {
    expect(FORM).toMatchObject({
      timestamp: "observed_at",
      measurement: "temperature",
      groupBy: "device_id",
      interval: "5m",
      start: "2026-11-06T11:00:00.000Z",
      end: "2026-11-06T12:00:00.000Z",
      fillZero: false,
    });
  });

  it("sends the average, the lowest and the highest of the measurement for each group", () => {
    const { request, needs } = requestOfForm("readings", FORM);
    expect(needs).toBeNull();
    expect(request).toEqual({
      table: "readings",
      timestamp: "observed_at",
      start: "2026-11-06T11:00:00.000Z",
      end: "2026-11-06T12:00:00.000Z",
      dimensions: {},
      groupBy: ["device_id"],
      bucket: { every: "5m" },
      fill: null,
      measures: {
        average: { op: "avg", field: "temperature" },
        minimum: { op: "min", field: "temperature" },
        maximum: { op: "max", field: "temperature" },
      },
      maxSeries: 20,
      profile: true,
    });
  });

  it("sends an alignment origin, zero fill, several groups and dimension filters", () => {
    const { request } = requestOfForm("readings", {
      ...FORM,
      groupBy: "device_id, site ,",
      origin: "1970-01-01T00:02:00Z",
      fillZero: true,
      filters: [newDimensionFilter("site", "north")],
    });
    expect(request).toMatchObject({
      bucket: { every: "5m", origin: "1970-01-01T00:02:00Z" },
      fill: 0,
      groupBy: ["device_id", "site"],
      dimensions: { site: "north" },
    });
  });

  it("takes a calendar unit as the interval", () => {
    expect(requestOfForm("readings", { ...FORM, interval: "hour" }).request?.bucket).toEqual({
      calendar: "hour",
    });
  });

  it("says what is still needed, one thing at a time", () => {
    const needs = (patch: Partial<TimeSeriesForm>) =>
      requestOfForm("readings", { ...FORM, ...patch }).needs;
    expect(needs({ timestamp: " " })).toBe("Enter the timestamp field.");
    expect(needs({ measurement: "" })).toBe("Enter the measurement field.");
    expect(needs({ interval: "fortnight" })).toMatch(/^Enter an interval/);
    expect(needs({ interval: "hour", origin: "1970-01-01T00:00:00Z" })).toBe(
      "A calendar interval has no alignment origin. Clear it."
    );
    expect(needs({ origin: "yesterday" })).toMatch(/alignment origin/);
    expect(needs({ start: "2026-11-06" })).toMatch(/^Enter the start and the end as times/);
    expect(needs({ end: FORM.start })).toBe("Enter an end that is after the start.");
    expect(needs({ filters: [newDimensionFilter("site", "")] })).toBe(
      "Enter a field and a value for every dimension filter."
    );
    expect(
      needs({ filters: [newDimensionFilter("site", "a"), newDimensionFilter("site", "b")] })
    ).toBe("Name each field of the dimension filters once.");
    // A range with far too many buckets is refused before it is sent.
    expect(needs({ interval: "1ms", start: "2020-01-01T00:00:00Z" })).toMatch(/too many buckets/);
  });

  it("writes the same query as JSON and as SQL", () => {
    const { request } = requestOfForm("readings", FORM);
    if (!request) throw new Error("the form holds a request");
    const texts = requestTexts(request);
    expect(JSON.parse(texts.json)).toMatchObject({ table: "readings" });
    expect(texts.sql).toContain("temperature");
    expect(texts.sql).toContain("observed_at");
  });
});

describe("the address of a time-series query", () => {
  it("holds the request, and is read back as the same form", () => {
    const form: TimeSeriesForm = {
      ...FORM,
      origin: "1970-01-01T00:02:00Z",
      fillZero: true,
      filters: [newDimensionFilter("site", "north:east")],
    };
    const params = timeSeriesParams(form);
    expect(params.toString()).toBe(
      "timestamp=observed_at&measurement=temperature&group=device_id&interval=5m&origin=1970-01-01T00%3A02%3A00Z&start=2026-11-06T11%3A00%3A00.000Z&end=2026-11-06T12%3A00%3A00.000Z&filter=site%3Anorth%3Aeast&fill=zero"
    );
    const read = readTimeSeriesForm(params);
    expect(read).toMatchObject({ ...form, filters: [{ field: "site", value: "north:east" }] });
    expect(timeSeriesRequestKey(params)).toBe(params.toString());
  });

  it("holds no request without a start and an end", () => {
    expect(readTimeSeriesForm(new URLSearchParams("view=table"))).toBeNull();
    expect(timeSeriesRequestKey(new URLSearchParams("interval=5m"))).toBe("");
  });
});

describe("how a series is drawn", () => {
  it("draws a sample with no neighbour as a dot, and breaks the line at a missing measurement", () => {
    const drawing = drawSeries({ key: "sparse", points: points([null, 23, null, 27, null]) });
    expect(drawing.dots).toHaveLength(2);
    expect(drawing.path.match(/M/g)).toHaveLength(2);
    expect(drawing).toMatchObject({ min: 23, max: 27, count: 2 });
  });

  it("joins neighbours with a line and no dots", () => {
    const drawing = drawSeries({ key: "whole", points: points([1, 2, 3]) });
    expect(drawing.dots).toHaveLength(0);
    expect(drawing.path.match(/[ML]/g)).toEqual(["M", "L", "L"]);
  });

  it("draws at most four samples for each step across, however long the series", () => {
    const long = Array.from({ length: 10000 }, (_, at) => ({
      at: new Date(Date.UTC(2026, 0, 1) + at * 1000).toISOString(),
      count: 1,
      measures: { average: Math.sin(at) },
    }));
    const commands = drawSeries({ key: "large", points: long }).path.match(/[ML]/g) ?? [];
    expect(commands.length).toBeLessThanOrEqual(3044);
    expect(commands.length).toBeGreaterThan(700);
  });

  it("draws nothing for a series with no measurement", () => {
    expect(drawSeries({ key: "none", points: points([null, null]) })).toMatchObject({
      path: "",
      count: 0,
    });
    expect(drawSeries({ key: "empty", points: [] }).count).toBe(0);
  });

  it("writes a measurement and a missing one", () => {
    expect(formatMeasurement(19.95)).toBe("19.95");
    expect(formatMeasurement(1234.5)).toBe("1,234.5");
    expect(formatMeasurement(null)).toBe("No value");
  });

  it("says how much a result holds", () => {
    const one = { key: "a", points: points([1, 2]) };
    const result = { profile: null, took: null, json: "{}" };
    expect(seriesSummary({ ...result, series: [one] })).toBe("1 series, 2 buckets.");
    expect(seriesSummary({ ...result, series: [one, one] })).toBe("2 series, 2 buckets each.");
  });
});

describe("what a failed time-series query says", () => {
  it("chooses a sentence by status, and never shows the server's text", () => {
    expect(timeSeriesErrorMessage(new ApiRequestError("HTTP 400", 400, { error: "secret" }))).toBe(
      "The server did not accept this query. Check the field names, the interval and the range."
    );
    expect(timeSeriesErrorMessage(new ApiRequestError("HTTP 403", 403))).toBe(
      "Your account is not allowed to do this. Ask an administrator to review your permissions."
    );
    expect(timeSeriesErrorMessage(new Error("Time-series query failed (500): boom"))).toMatch(
      /^The server could not run this query\./
    );
  });

  it("gives the server's own answer to a refused query as data", () => {
    expect(
      timeSeriesFailureData(new ApiRequestError("HTTP 400", 400, { error: "unknown field" }))
    ).toBe('{\n  "error": "unknown field"\n}');
    const refused = new Error("Time-series query failed (400): no field observed");
    refused.name = "AntflyResponseError";
    expect(timeSeriesFailureData(refused)).toBe(refused.message);
    expect(
      timeSeriesFailureData(new ApiRequestError("HTTP 403", 403, { error: "who" }))
    ).toBeNull();
    expect(
      timeSeriesFailureData(new ApiRequestError("HTTP 500", 500, { error: "boom" }))
    ).toBeNull();
  });
});
