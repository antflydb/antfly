import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";
import { AntflyClient } from "../src/client.js";
import {
  fixedDurationNanoseconds,
  seriesBatch,
  seriesQuery,
  seriesRead,
  seriesResults,
  seriesSQL,
  timeSeriesTable,
} from "../src/time-series.js";

const options = {
  table: "readings",
  timestamp: "observed_at",
  start: "2026-11-06T00:00:00Z",
  end: "2026-11-06T01:00:00Z",
  bucket: { every: "5m" },
  groupBy: ["device_id"],
  measures: { temperature: { op: "avg" as const, field: "temperature" } },
};

describe("time-series query contracts", () => {
  it("builds half-open ranges, composite series and bounded empty buckets", () => {
    const query = seriesQuery({ ...options, dimensions: { device_id: "sensor" } });
    expect(query.query).toEqual({
      bool: {
        filter: [
          {
            field: "observed_at",
            start: options.start,
            end: options.end,
            inclusive_start: true,
            inclusive_end: false,
          },
          { field: "device_id", equals: "sensor" },
        ],
      },
    });
    expect(query.filter_query).toBeUndefined();
    expect(query.aggregations?.series.sub_aggregations?.points).toMatchObject({
      fixed_interval: "5m",
      date_bounds: { start: options.start, end: options.end },
      sub_aggregations: { temperature: { type: "avg", field: "temperature" } },
    });
    expect(query.limit).toBe(0);
  });
  it("rejects excessive bucket ranges and malformed or overflowing durations", () => {
    expect(fixedDurationNanoseconds("1h30m1ns")).toBe(5400000000001n);
    expect(fixedDurationNanoseconds("0001us2ms")).toBe(2_001_000n);
    expect(fixedDurationNanoseconds("18446744073709551615ns")).toBe(18446744073709551615n);
    for (const value of [
      "1",
      "1xs",
      "18446744073709551615ns1ns",
      "0s",
      "-1s",
      "1M",
      "1.5s",
      "18446744073709551615w",
    ])
      expect(() => fixedDurationNanoseconds(value)).toThrow();
    expect(() => seriesQuery({ ...options, bucket: { every: "1ns" } })).toThrow(/10000/);
    expect(() => seriesQuery({ ...options, end: options.start })).toThrow();
  });
  it("compares nanosecond range endpoints without millisecond rounding", () => {
    expect(() =>
      seriesQuery({
        ...options,
        start: "2026-11-06T00:00:00.000000001Z",
        end: "2026-11-06T00:00:00.000000002Z",
      })
    ).not.toThrow();
  });
  it("quotes SQL identifiers and binds values", () => {
    const sql = seriesSQL({ ...options, table: 'a"b', dimensions: { device_id: "x' OR true" } });
    expect(sql.statement).toContain('FROM "a""b"');
    expect(sql.statement).not.toContain("x' OR true");
    expect(sql.parameters).toContain("x' OR true");
    expect(sql.statement).toContain("date_bin($3");
  });
  it("retains snapshot cursors for latest-reading continuations", () => {
    const continuation = {
      remote_snapshot: "snapshot",
      search_after: ["2026-11-06T00:30:00Z", "event-2"],
    };
    expect(seriesRead({ ...options, continuation })).toMatchObject({
      ...continuation,
      order_by: [{ field: "observed_at", desc: true }],
    });
  });
  it("requires explicit unique event IDs and preserves timestamp precision", () => {
    const document = { observed_at: "2026-11-06T00:00:00.000000001Z", temperature: 1 };
    expect(seriesBatch([{ id: "event", document }], "observed_at").inserts?.event).toEqual(
      document
    );
    expect(() =>
      seriesBatch(
        [
          { id: "event", document },
          { id: "event", document },
        ],
        "observed_at"
      )
    ).toThrow();
  });
  it("creates typed, sortable fields, retention and temporal aggregate recipes", () => {
    const table = timeSeriesTable({
      timestamp: "observed_at",
      dimensions: ["device_id"],
      measurements: ["temperature"],
      retention: "7d",
    });
    expect(table.schema?.ttl).toEqual({ field: "observed_at", duration: "7d" });
    expect(table.schema?.index_sort).toEqual([{ field: "observed_at", order: "desc" }]);
    expect(table.indexes?.series_aggregates).toMatchObject({
      type: "algebraic",
      aggregates: expect.arrayContaining([
        expect.objectContaining({ op: "avg", time: "observed_at", bucket: "5m" }),
      ]),
    });
  });
  it("preserves empty measures as null", () => {
    expect(
      seriesResults({
        aggregations: {
          points: {
            buckets: [{ key: options.start, doc_count: 0, sub_aggregations: { temperature: {} } }],
          },
        },
      })[0].points[0].measures.temperature
    ).toBeNull();
  });
  it("normalizes average state and explicitly fills missing values", () => {
    const result = {
      aggregations: {
        points: {
          buckets: [
            {
              key: options.start,
              doc_count: 2,
              sub_aggregations: { temperature: { count: 2, sum: 30, avg: 15 } },
            },
            {
              key: options.end,
              doc_count: 0,
              sub_aggregations: { temperature: { count: 0, sum: 0, avg: 0 } },
            },
          ],
        },
      },
    };
    expect(seriesResults(result)[0].points.map((point) => point.measures.temperature)).toEqual([
      15,
      null,
    ]);
    expect(seriesResults(result, 0)[0].points.map((point) => point.measures.temperature)).toEqual([
      15, 0,
    ]);
  });
  it("imports bounded batches and preserves committed visibility outcomes", async () => {
    const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
    const batch = vi
      .spyOn(client.tables, "batchWithOptions")
      .mockResolvedValue({ status: "committed_pending", inserted: 2 });
    const document = { observed_at: options.start, temperature: 1 };
    const result = await client.writeSeries(
      "readings",
      "observed_at",
      [0, 1, 2].map((id) => ({ id: String(id), document })),
      { batchSize: 2 }
    );
    expect(batch).toHaveBeenCalledTimes(2);
    expect(Object.keys(batch.mock.calls[0][1].inserts ?? {})).toHaveLength(2);
    expect(result.submitted).toBe(3);
    expect(result.committedPendingBatches).toBe(2);
  });
  it("stops on an ambiguous write and exposes acknowledged progress without retry", async () => {
    const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
    const batch = vi
      .spyOn(client.tables, "batchWithOptions")
      .mockResolvedValueOnce({ status: "committed", inserted: 1 })
      .mockRejectedValueOnce(new Error("connection lost"));
    const document = { observed_at: options.start };
    await expect(
      client.writeSeries(
        "readings",
        "observed_at",
        [0, 1, 2].map((id) => ({ id: String(id), document })),
        { batchSize: 1 }
      )
    ).rejects.toMatchObject({ name: "SeriesImportError", committedReadings: 1, pendingIds: ["1"] });
    expect(batch).toHaveBeenCalledTimes(2);
  });
  it("rejects invalid runtime SQL operators rather than interpolating them", () => {
    expect(() =>
      seriesSQL({
        ...options,
        measures: { value: { op: "sum); DROP TABLE readings;--" as "sum", field: "temperature" } },
      })
    ).toThrow("Invalid named measurement");
  });
});

describe("time-series review regressions", () => {
  it("counts aligned and origin-shifted buckets exactly", () => {
    const range = {
      ...options,
      start: "2026-01-01T00:00:00Z",
      end: "2026-01-01T02:46:40Z",
      bucket: { every: "1s" },
    };
    expect(() => seriesQuery(range)).not.toThrow();
    expect(() =>
      seriesQuery({ ...range, bucket: { every: "1s", origin: "1970-01-01T00:00:00.5Z" } })
    ).toThrow(/10000/);
    expect(() =>
      seriesQuery({ ...range, emptyBuckets: false, bucket: { every: "1ns" } })
    ).not.toThrow();
  });
  it("uses measurement presence to distinguish missing sums from measured zero", () => {
    const query = seriesQuery({
      ...options,
      measures: { total: { op: "sum", field: "temperature" } },
    });
    expect(
      query.aggregations?.series.sub_aggregations?.points.sub_aggregations
        ?.__antfly_series_count_total
    ).toEqual({ type: "avg", field: "temperature" });
    const result = {
      aggregations: {
        points: {
          buckets: [
            {
              key: options.start,
              doc_count: 1,
              sub_aggregations: { total: { value: 0 }, __antfly_series_count_total: { count: 0 } },
            },
            {
              key: options.end,
              doc_count: 1,
              sub_aggregations: { total: { value: 0 }, __antfly_series_count_total: { count: 1 } },
            },
          ],
        },
      },
    };
    expect(seriesResults(result)[0].points.map((p) => p.measures)).toEqual([
      { total: null },
      { total: 0 },
    ]);
    expect(seriesResults(result, 0)[0].points[0].measures).toEqual({ total: 0 });
  });
  it("surfaces query errors before normalizing series", async () => {
    const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
    vi.spyOn(client, "query").mockResolvedValue({ status: 422, error: "invalid_aggregation" });
    await expect(client.series(options)).rejects.toThrow(/422.*invalid_aggregation/);
  });
  it("reports committed and buffered readings when the input stream fails", async () => {
    const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
    vi.spyOn(client.tables, "batchWithOptions").mockResolvedValue({ status: "committed_pending" });
    async function* readings() {
      yield { id: "a", document: { observed_at: options.start } };
      yield { id: "b", document: { observed_at: options.start } };
      yield { id: "buffered", document: { observed_at: options.start } };
      throw new Error("source failed");
    }
    await expect(
      client.writeSeries("r", "observed_at", readings(), { batchSize: 2 })
    ).rejects.toMatchObject({
      committedReadings: 2,
      pendingIds: [],
      details: {
        phase: "source",
        bufferedIds: ["buffered"],
        mayHaveCommitted: false,
        committedPendingBatches: 1,
      },
    });
  });
  it("keeps acknowledged callback failures separate from ambiguous submissions", async () => {
    const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
    vi.spyOn(client.tables, "batchWithOptions").mockResolvedValue({
      status: "committed_repair_required",
    });
    await expect(
      client.writeSeries(
        "r",
        "observed_at",
        [{ id: "a", document: { observed_at: options.start } }],
        {
          onBatch: async () => {
            await Promise.resolve();
            throw new Error("callback failed");
          },
        }
      )
    ).rejects.toMatchObject({
      committedReadings: 1,
      pendingIds: [],
      details: {
        phase: "callback",
        bufferedIds: [],
        mayHaveCommitted: false,
        repairRequiredBatches: 1,
      },
    });
  });
  it("retains progress when cancelled between batches", async () => {
    const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
    const controller = new AbortController();
    vi.spyOn(client.tables, "batchWithOptions").mockResolvedValue({ status: "committed" });
    await expect(
      client.writeSeries(
        "r",
        "observed_at",
        ["a", "b"].map((id) => ({ id, document: { observed_at: options.start } })),
        {
          batchSize: 1,
          signal: controller.signal,
          onBatch: () => controller.abort(),
        }
      )
    ).rejects.toMatchObject({
      committedReadings: 1,
      pendingIds: [],
      details: { phase: "aborted", bufferedIds: [], mayHaveCommitted: false },
    });
  });
});

it("aborts a pending source read, closes once, and observes late source and cleanup failures", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const controller = new AbortController();
  const reason = new Error("stop source");
  const batch = vi
    .spyOn(client.tables, "batchWithOptions")
    .mockResolvedValue({ status: "committed" });
  let rejectRead!: (cause: unknown) => void;
  let rejectClose!: (cause: unknown) => void;
  let calls = 0;
  const close = vi.fn(
    () =>
      new Promise<IteratorResult<{ id: string; document: Record<string, unknown> }>>(
        (_resolve, reject) => {
          rejectClose = reject;
        }
      )
  );
  const source = {
    [Symbol.asyncIterator]() {
      return {
        next() {
          calls++;
          if (calls <= 3)
            return Promise.resolve({
              done: false as const,
              value: { id: String(calls), document: { observed_at: options.start } },
            });
          return new Promise<IteratorResult<{ id: string; document: Record<string, unknown> }>>(
            (_resolve, reject) => {
              rejectRead = reject;
            }
          );
        },
        return: close,
      };
    },
  };
  const result = client.writeSeries("r", "observed_at", source, {
    batchSize: 2,
    signal: controller.signal,
  });
  const rejected = expect(result).rejects.toMatchObject({
    cause: reason,
    committedReadings: 2,
    pendingIds: [],
    details: { phase: "aborted", bufferedIds: ["3"], mayHaveCommitted: false },
  });
  await vi.waitFor(() => expect(calls).toBe(4));
  controller.abort(reason);
  await rejected;
  expect(close).toHaveBeenCalledTimes(1);
  expect(batch).toHaveBeenCalledTimes(1);
  rejectRead(new Error("late read"));
  rejectClose(new Error("late cleanup"));
  await new Promise((resolve) => setTimeout(resolve, 0));
  expect(calls).toBe(4);
});

it("aborts an uncooperative callback after acknowledging its batch", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const controller = new AbortController();
  const reason = new Error("stop callback");
  const source = (function* () {
    try {
      yield { id: "a", document: { observed_at: options.start } };
      yield { id: "b", document: { observed_at: options.start } };
    } finally {
      closed();
    }
  })();
  const closed = vi.fn();
  const batch = vi
    .spyOn(client.tables, "batchWithOptions")
    .mockResolvedValue({ status: "committed_pending" });
  let rejectCallback!: (cause: unknown) => void;
  const callback = vi.fn(
    () =>
      new Promise<void>((_resolve, reject) => {
        rejectCallback = reject;
      })
  );
  const result = client.writeSeries("r", "observed_at", source, {
    batchSize: 1,
    signal: controller.signal,
    onBatch: callback,
  });
  const rejected = expect(result).rejects.toMatchObject({
    cause: reason,
    committedReadings: 1,
    pendingIds: [],
    details: {
      phase: "aborted",
      bufferedIds: [],
      mayHaveCommitted: false,
      committedPendingBatches: 1,
    },
  });
  await vi.waitFor(() => expect(callback).toHaveBeenCalledTimes(1));
  controller.abort(reason);
  await rejected;
  expect(closed).toHaveBeenCalledTimes(1);
  expect(batch).toHaveBeenCalledTimes(1);
  rejectCallback(new Error("late callback"));
  await new Promise((resolve) => setTimeout(resolve, 0));
});

it("preserves an ambiguous write failure when iterator cleanup is later aborted", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const controller = new AbortController();
  const failure = new Error("response lost");
  vi.spyOn(client.tables, "batchWithOptions").mockRejectedValue(failure);
  const close = vi.fn(
    () => new Promise<IteratorResult<{ id: string; document: Record<string, unknown> }>>(() => {})
  );
  const source = {
    [Symbol.asyncIterator]: () => ({
      next: async () => ({
        done: false as const,
        value: { id: "a", document: { observed_at: options.start } },
      }),
      return: close,
    }),
  };
  const result = client.writeSeries("r", "observed_at", source, {
    batchSize: 1,
    signal: controller.signal,
  });
  const rejected = expect(result).rejects.toMatchObject({
    cause: failure,
    committedReadings: 0,
    pendingIds: ["a"],
    details: { phase: "submission", bufferedIds: [], mayHaveCommitted: true },
  });
  await vi.waitFor(() => expect(close).toHaveBeenCalledTimes(1));
  controller.abort(new Error("stop cleanup"));
  await rejected;
});

it("removes source wait listeners and closes once after a validation failure", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const controller = new AbortController();
  const added = vi.spyOn(controller.signal, "addEventListener");
  const removed = vi.spyOn(controller.signal, "removeEventListener");
  const close = vi.fn(async () => ({ done: true as const, value: undefined }));
  const source = {
    [Symbol.asyncIterator]: () => ({
      next: async () => ({ done: false as const, value: { id: "bad", document: {} } }),
      return: close,
    }),
  };
  await expect(
    client.writeSeries("r", "observed_at", source, { batchSize: 1, signal: controller.signal })
  ).rejects.toMatchObject({
    committedReadings: 0,
    details: { phase: "validation", bufferedIds: ["bad"], mayHaveCommitted: false },
  });
  expect(close).toHaveBeenCalledTimes(1);
  expect(added.mock.calls.length).toBeGreaterThan(0);
  expect(removed.mock.calls.map((call) => call[1])).toEqual(
    added.mock.calls.map((call) => call[1])
  );
});

describe("shared SDK/server fixture", () => {
  it("keeps the end-to-end fixture equal to the actual preset and query", () => {
    const fixture = JSON.parse(
      readFileSync(
        new URL("../../../../zig/e2e/antfly/fixtures/time-series-sdk.json", import.meta.url),
        "utf8"
      )
    );
    expect(fixture.table).toEqual(
      timeSeriesTable({
        timestamp: "observed_at",
        dimensions: ["device_id", "region"],
        measurements: ["temperature"],
        bucket: "5m",
      })
    );
    expect(fixture.query).toEqual(
      JSON.parse(
        JSON.stringify(
          seriesQuery({
            table: "fixture",
            timestamp: "observed_at",
            start: "2026-11-06T12:00:00Z",
            end: "2026-11-06T12:20:00Z",
            bucket: { every: "300s" },
            groupBy: ["device_id"],
            dimensions: { region: "west" },
            measures: {
              average: { op: "avg", field: "temperature" },
              total: { op: "sum", field: "temperature" },
              minimum: { op: "min", field: "temperature" },
              maximum: { op: "max", field: "temperature" },
            },
            profile: true,
          })
        )
      )
    );
  });
});

it("matches JSON document-count semantics in generated SQL", () => {
  expect(
    seriesSQL({ ...options, measures: { readings: { op: "count", field: "temperature" } } })
      .statement
  ).toContain('COUNT(*) AS "readings"');
});

it("preserves progress when a later record is malformed at runtime", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  vi.spyOn(client.tables, "batchWithOptions").mockResolvedValue({ status: "committed" });
  const readings = [{ id: "a", document: { observed_at: options.start } }, null] as unknown as {
    id: string;
    document: Record<string, unknown>;
  }[];
  await expect(
    client.writeSeries("r", "observed_at", readings, { batchSize: 1 })
  ).rejects.toMatchObject({
    committedReadings: 1,
    pendingIds: [],
    details: { phase: "validation", bufferedIds: [], mayHaveCommitted: false },
  });
});

it("keeps SQL source instants typed and selects complete top series", () => {
  const sql = seriesSQL({ ...options, maxSeries: 1 });
  expect(sql.statement).toContain('"observed_at"::datetime >= $1::datetime');
  expect(sql.statement).toContain("COUNT(*) DESC");
  expect(sql.statement).toContain("IS NOT DISTINCT FROM");
  expect(sql.statement).toContain('WITH "__antfly_series_selected"');
  expect(sql.parameters?.at(-1)).toBe(1);
  expect(sql.statement).not.toMatch(/ORDER BY.*bucket.*LIMIT/);
  expect(() => seriesSQL({ ...options, bucket: { every: "1ns" } })).not.toThrow();
});

it("shares executable SQL fixtures with native API tests", () => {
  const fixture = JSON.parse(
    readFileSync(
      new URL("../../../../zig/e2e/antfly/fixtures/time-series-sdk-sql.json", import.meta.url),
      "utf8"
    )
  );
  for (const item of fixture.cases) {
    expect(JSON.parse(JSON.stringify(seriesQuery(item.options)))).toEqual(item.query);
    expect(seriesSQL(item.options)).toEqual(item.sql);
  }
});

it("applies explicit SQL zero fill after measurement aggregation", () => {
  const sql = seriesSQL({
    ...options,
    fill: 0,
    measures: {
      average: { op: "avg", field: "temperature" },
      total: { op: "sum", field: "temperature" },
      readings: { op: "count", field: "temperature" },
    },
  });
  expect(sql.statement).toContain(
    'COALESCE(AVG("__antfly_series_source"."temperature"), 0) AS "average"'
  );
  expect(sql.statement).toContain(
    'COALESCE(SUM("__antfly_series_source"."temperature"), 0) AS "total"'
  );
  expect(sql.statement).toContain('COUNT(*) AS "readings"');
});

it("excludes null and missing grouping keys from both SQL scans", () => {
  const sql = seriesSQL({ ...options, groupBy: ["device_id", "region"] }).statement;
  const scopes = sql.split(") SELECT ");
  expect(scopes).toHaveLength(2);
  for (const scope of scopes) {
    for (const field of ["device_id", "region"]) {
      const column = `"__antfly_series_source"."${field}"`;
      expect(scope).toContain(`NOT is_missing(${column})`);
      expect(scope).toContain(`${column} IS NOT NULL`);
    }
  }
});

it("stops latest-series admission, cancels siblings, and joins before rejecting", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const failure = new Error("owner unavailable");
  let rejectFirst!: (error: unknown) => void;
  const siblings: (() => void)[] = [];
  const signals: AbortSignal[] = [];
  const query = vi.spyOn(client, "query").mockImplementation((_request, execution) => {
    if (!execution?.signal) throw new Error("Expected a cancellation signal");
    signals.push(execution.signal);
    if (signals.length === 1)
      return new Promise((_resolve, reject) => {
        rejectFirst = reject;
      });
    // Simulate a transport that takes time to finish even after cancellation.
    return new Promise((resolve) => {
      siblings.push(() => resolve({}));
    });
  });
  let settled = false;
  const work = client.latestSeries({
    ...options,
    series: Array.from({ length: 20 }, (_, i) => ({ device_id: String(i) })),
  });
  const outcome = work.then(
    () => {
      settled = true;
      return undefined;
    },
    (cause) => {
      settled = true;
      return cause;
    }
  );
  expect(query).toHaveBeenCalledTimes(4);
  rejectFirst(failure);
  await vi.waitFor(() => expect(signals.every((signal) => signal.aborted)).toBe(true));
  expect(settled).toBe(false);
  expect(query).toHaveBeenCalledTimes(4);
  for (const finish of siblings) finish();
  expect(await outcome).toBe(failure);
  expect(query).toHaveBeenCalledTimes(4);
});

it("honors caller cancellation and validates latest-series selections before submission", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const query = vi.spyOn(client, "query").mockResolvedValue({});
  const abort = new AbortController();
  abort.abort(new Error("cancelled by caller"));
  await expect(
    client.latestSeries({ ...options, series: [{ device_id: "a" }] }, { signal: abort.signal })
  ).rejects.toThrow("cancelled by caller");
  await expect(
    client.latestSeries({ ...options, series: [{ device_id: "a" }], limit: 0 })
  ).rejects.toThrow("limit");
  expect(query).not.toHaveBeenCalled();
});

it("returns latest-series results in selection order with bounded concurrency", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  let active = 0,
    peak = 0;
  vi.spyOn(client, "query").mockImplementation(async (request) => {
    peak = Math.max(peak, ++active);
    await Promise.resolve();
    active--;
    return { table: JSON.stringify(request.query) };
  });
  const series = Array.from({ length: 20 }, (_, i) => ({ device_id: String(i) }));
  const results = await client.latestSeries({ ...options, series });
  expect(peak).toBe(4);
  expect(active).toBe(0);
  for (const [i, result] of results.entries()) {
    expect(result?.table).toBe(
      JSON.stringify(seriesRead({ ...options, dimensions: series[i] }).query)
    );
  }
});

it("shares the retention preset with native lifecycle tests", () => {
  const fixture = JSON.parse(
    readFileSync(
      new URL("../../../../zig/e2e/antfly/fixtures/time-series-sdk.json", import.meta.url),
      "utf8"
    )
  );
  expect(fixture.retentionTable).toEqual(
    timeSeriesTable({
      timestamp: "observed_at",
      dimensions: ["device_id", "region"],
      measurements: ["temperature"],
      bucket: "5m",
      retention: "7d",
    })
  );
});

it("joins outstanding latest-series calls when the caller aborts in flight", async () => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const abort = new AbortController();
  const finishes: (() => void)[] = [];
  const signals: AbortSignal[] = [];
  const query = vi.spyOn(client, "query").mockImplementation((_request, execution) => {
    if (!execution?.signal) throw new Error("Expected a cancellation signal");
    signals.push(execution.signal);
    return new Promise((resolve) => finishes.push(() => resolve({})));
  });
  let settled = false;
  const work = client.latestSeries(
    { ...options, series: Array.from({ length: 20 }, (_, i) => ({ device_id: String(i) })) },
    { signal: abort.signal }
  );
  const outcome = work.catch((cause) => {
    settled = true;
    return cause;
  });
  const reason = new Error("caller stopped the selection");
  abort.abort(reason);
  expect(signals.every((signal) => signal.aborted)).toBe(true);
  expect(settled).toBe(false);
  for (const finish of finishes) finish();
  expect(await outcome).toBe(reason);
  expect(query).toHaveBeenCalledTimes(4);
});

describe("time-series empty results and nested SQL", () => {
  it("normalizes both empty grouped wire representations without inventing a group", () => {
    for (const series of [{}, { buckets: [] }]) {
      expect(seriesResults({ aggregations: { series } })).toEqual([]);
    }
    expect(seriesResults({ aggregations: { points: {} } })).toEqual([{ key: "all", points: [] }]);
  });
  it("resolves nested source paths while retaining literal CTE output identifiers", () => {
    const sql = seriesSQL({
      ...options,
      timestamp: "attrs.observed_at",
      groupBy: ["attrs.device_id"],
      dimensions: { "attrs.region": "west" },
      measures: { temperature: { op: "avg", field: "attrs.temperature" } },
    });
    expect(sql.statement).toContain(
      `jsonb_extract_path_text("__antfly_series_source"."attrs", 'observed_at')::datetime`
    );
    expect(sql.statement).toContain(
      `jsonb_extract_path_text("__antfly_series_source"."attrs", 'device_id') AS "attrs.device_id"`
    );
    expect(sql.statement).toContain(`"__antfly_series_selected"."attrs.device_id"`);
    expect(sql.statement).toContain(`::double precision`);
    expect(sql.parameters).toContain("west");
  });
  it("supports literal dotted columns and safely quotes nested segments", () => {
    const sql = seriesSQL({ ...options, timestamp: "a.b" }, { fieldPaths: { "a.b": ["a.b"] } });
    expect(sql.statement).toContain('"__antfly_series_source"."a.b"::datetime');
    const nested = seriesSQL(
      { ...options, timestamp: "a.b" },
      { fieldPaths: { "a.b": ["a", "b'c"] } }
    );
    expect(nested.statement).toContain(`'b''c'`);
    expect(() => seriesSQL(options, { fieldPaths: { observed_at: [] } })).toThrow(/segments/);
    expect(
      seriesSQL({ ...options, timestamp: "constructor" }, { fieldPaths: {} }).statement
    ).toContain('"__antfly_series_source"."constructor"::datetime');
  });
});

it("shares the executable nested SQL/JSON fixture with native API tests", () => {
  const fixture = JSON.parse(
    readFileSync(
      new URL("../../../../zig/e2e/antfly/fixtures/time-series-sdk-nested.json", import.meta.url),
      "utf8"
    )
  );
  expect(JSON.parse(JSON.stringify(seriesQuery(fixture.options)))).toEqual(fixture.query);
  expect(seriesSQL(fixture.options)).toEqual(fixture.sql);
});

it("ingests nested timestamp paths using only own object properties", () => {
  const document = { attrs: { ts: options.start } };
  expect(seriesBatch([{ id: "event", document }], "attrs.ts").inserts?.event).toBe(document);
  for (const invalid of [
    Object.create(document),
    { attrs: Object.create(document.attrs) },
    { attrs: { ts: 123 } },
    { attrs: [options.start] },
    {},
  ]) {
    expect(() => seriesBatch([{ id: "event", document: invalid }], "attrs.ts")).toThrow();
  }
});

it.each([
  undefined,
  { status: 422 },
  { error: "invalid_aggregation" },
])("rejects latest-series response failures and stops queued requests: %j", async (response) => {
  const client = new AntflyClient({ baseUrl: "http://localhost:8080" });
  const query = vi.spyOn(client, "query").mockResolvedValue(response);
  await expect(
    client.latestSeries({
      ...options,
      series: Array.from({ length: 20 }, (_, i) => ({ device_id: String(i) })),
    })
  ).rejects.toThrow();
  expect(query).toHaveBeenCalledTimes(4);
});

it("keeps SQL bucket output distinct from group and measurement names", () => {
  const grouped = seriesSQL({ ...options, groupBy: ["bucket", "bucket_"] });
  expect(grouped.statement).toContain('AS "bucket__"');
  const measured = seriesSQL({
    ...options,
    measures: { bucket: { op: "avg", field: "temperature" } },
  });
  expect(measured.statement).toContain('AS "bucket_"');
  expect(measured.statement).toContain('AS "bucket"');
  const explicit = seriesSQL(options, { bucketAlias: 'time"bin' });
  expect(explicit.statement).toContain('AS "time""bin"');
  expect(explicit.parameters).toEqual(seriesSQL(options).parameters);
  const scoped = seriesSQL(options, { bucketAlias: "__antfly_series_source" });
  expect(scoped.statement).toContain('AS "__antfly_series_source_"');
  expect(scoped.statement).toContain('AS "__antfly_series_source"');
});

it("rejects ambiguous explicit SQL output names before querying", () => {
  expect(() => seriesSQL(options, { bucketAlias: "" })).toThrow(/nonempty/);
  expect(() => seriesSQL(options, { bucketAlias: "device_id" })).toThrow(/distinct/);
  expect(() => seriesSQL(options, { bucketAlias: "temperature" })).toThrow(/distinct/);
  expect(() => seriesSQL({ ...options, groupBy: ["device_id", "device_id"] })).toThrow(/distinct/);
  expect(() =>
    seriesSQL({ ...options, measures: { device_id: { op: "avg", field: "temperature" } } })
  ).toThrow(/overlaps/);
});

it("shares executable SQL alias fixtures with native API tests", () => {
  const fixture = JSON.parse(
    readFileSync(
      new URL(
        "../../../../zig/e2e/antfly/fixtures/time-series-sdk-sql-aliases.json",
        import.meta.url
      ),
      "utf8"
    )
  );
  for (const item of fixture.cases)
    expect(seriesSQL(item.options, item.sqlOptions)).toEqual(item.sql);
});

it("aliases single-segment remapped groups in the CTE and output", () => {
  const sql = seriesSQL(options, { fieldPaths: { device_id: ["bucket"] } });
  expect(sql.statement).toContain(
    'SELECT "__antfly_series_source"."bucket" AS "device_id", COUNT(*)'
  );
  expect(sql.statement).toContain('"__antfly_series_source"."bucket" AS "device_id"');
  expect(sql.statement).toContain('"__antfly_series_selected"."device_id"');
});

it("keeps top-series ordering bound to remapped source columns", () => {
  const sql = seriesSQL(options, {
    fieldPaths: { device_id: ["__antfly_series_documents"] },
  });
  expect(sql.statement).toContain(
    'ORDER BY COUNT(*) DESC, "__antfly_series_source"."__antfly_series_documents" ASC'
  );
});
