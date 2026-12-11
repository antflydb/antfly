import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { SeriesChart } from "./series-chart";
import { TimeSeriesPage } from "./TimeSeriesPage";

vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({ hasPermission: () => true, credentials: null }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

beforeEach(() => {
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = { "/tables/:tableName/time-series": <TimeSeriesPage /> };
const RANGE = "start=2026-11-06T12%3A00%3A00Z&end=2026-11-06T12%3A10%3A00Z";
const ADDRESS = `/tables/readings/time-series?timestamp=observed_at&measurement=temperature&group=device_id&interval=5m&${RANGE}`;

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

/** A server whose global query answers with two buckets of one series. */
function seriesServer(answer?: () => { status: number; body: unknown }) {
  const server = fakeTablesServer({ readings: {} });
  const asked: Array<Record<string, unknown>> = [];
  server.override(({ method, path, body }) => {
    if (method !== "POST" || !path.endsWith("/db/v1/query")) return undefined;
    asked.push(body as Record<string, unknown>);
    return (
      answer?.() ?? {
        status: 200,
        body: {
          responses: [
            {
              status: 200,
              profile: { shards: 1 },
              aggregations: {
                series: {
                  buckets: [
                    {
                      key: "sensor",
                      doc_count: 2,
                      sub_aggregations: {
                        points: {
                          buckets: [
                            {
                              key: "2026-11-06T12:00:00Z",
                              doc_count: 2,
                              sub_aggregations: {
                                average: { value: 15 },
                                minimum: { value: 10 },
                                maximum: { value: 20 },
                              },
                            },
                            {
                              key: "2026-11-06T12:05:00Z",
                              doc_count: 0,
                              sub_aggregations: {
                                average: { value: null },
                                minimum: { value: null },
                                maximum: { value: null },
                              },
                            },
                          ],
                        },
                      },
                    },
                  ],
                },
              },
            },
          ],
        },
      }
    );
  });
  return { server, asked };
}

async function ready() {
  return (await screen.findByRole("button", { name: "Run query" })) as HTMLButtonElement;
}

describe("Time series", () => {
  it("asks nothing until it is run, then keeps the request in the address", async () => {
    const { asked } = seriesServer();
    renderConsole(ROUTES, "/tables/readings/time-series");
    const run = await ready();
    expect(
      screen.getByText("Run the query to see each series as a chart and as a table.")
    ).toBeTruthy();
    expect(asked).toEqual([]);
    expect((screen.getByLabelText("Interval") as HTMLInputElement).value).toBe("5m");

    fireEvent.change(screen.getByLabelText("Start"), { target: { value: "2026-11-06T12:00:00Z" } });
    fireEvent.change(screen.getByLabelText("End"), { target: { value: "2026-11-06T12:10:00Z" } });
    fireEvent.click(run);
    await screen.findByRole("heading", { name: "sensor" });
    expect(address()).toBe(ADDRESS);
    expect(asked).toHaveLength(1);
    expect(asked[0]).toMatchObject({ table: "readings", profile: true });
  });

  it("runs the request an address holds, and shows each series as a chart and a table", async () => {
    seriesServer();
    renderConsole(ROUTES, ADDRESS);
    const chart = (await screen.findByRole("heading", { name: "sensor" })).closest(
      "section"
    ) as HTMLElement;
    expect(
      within(chart).getByText("Average of temperature in each bucket. Times are UTC.")
    ).toBeTruthy();
    expect(
      within(chart).getByRole("img", { name: "Average of temperature over time for sensor" })
    ).toBeTruthy();
    // The table is drawn only while it is open.
    expect(within(chart).queryByRole("table")).toBeNull();
    fireEvent.click(within(chart).getByRole("button", { name: "Show values of sensor" }));
    const values = within(chart).getByRole("table", { name: "Values of sensor" });
    expect(
      within(values)
        .getAllByRole("columnheader")
        .map((header) => header.textContent)
    ).toEqual(["UTC bucket", "Count", "Average", "Min", "Max"]);
    const empty = within(values).getByRole("rowheader", { name: "2026-11-06T12:05:00Z" });
    expect(within(empty.closest("tr") as HTMLElement).getAllByText("No value")).toHaveLength(3);
    fireEvent.click(within(chart).getByRole("button", { name: "Hide values of sensor" }));
    expect(within(chart).queryByRole("table")).toBeNull();

    expect(screen.getAllByText("1 series, 2 buckets.").length).toBeGreaterThan(0);
    expect(screen.getByRole("group", { name: "JSON request" }).textContent).toContain("readings");
    expect(screen.getByRole("group", { name: "SQL request" }).textContent).toContain("temperature");
    expect(screen.getByRole("group", { name: "Query profile" }).textContent).toContain("shards");
  });

  it("holds the run button and says what the request still needs", async () => {
    const { asked } = seriesServer();
    renderConsole(ROUTES, "/tables/readings/time-series");
    const run = await ready();
    fireEvent.change(screen.getByLabelText("Interval"), { target: { value: "fortnight" } });
    expect(run.disabled).toBe(true);
    expect(screen.getByText(/^Enter an interval/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Interval"), { target: { value: "hour" } });
    expect(run.disabled).toBe(false);
    expect(asked).toEqual([]);
  });

  it("sends an alignment origin, zero fill and dimension filters", async () => {
    const { asked } = seriesServer();
    renderConsole(ROUTES, "/tables/readings/time-series");
    const run = await ready();
    fireEvent.change(screen.getByLabelText("Alignment origin"), {
      target: { value: "1970-01-01T00:02:00Z" },
    });
    fireEvent.click(screen.getByLabelText("Show a missing measurement as zero"));
    fireEvent.click(screen.getByRole("button", { name: "Add dimension filter" }));
    fireEvent.change(screen.getByLabelText("Field"), { target: { value: "site" } });
    fireEvent.change(screen.getByLabelText("Value"), { target: { value: "north" } });
    fireEvent.click(run);
    await waitFor(() => expect(asked).toHaveLength(1));
    expect(address()).toContain("origin=1970-01-01T00%3A02%3A00Z");
    expect(address()).toContain("filter=site%3Anorth");
    expect(address()).toContain("fill=zero");
    expect(JSON.stringify(asked[0])).toContain("north");
  });

  it("aborts the request when it is canceled, and keeps the form", async () => {
    seriesServer();
    const answered = globalThis.fetch;
    let aborted: AbortSignal | undefined;
    vi.stubGlobal("fetch", (input: Request | string | URL, init?: RequestInit) => {
      const request = typeof input === "object" && "signal" in input ? input : null;
      if (!request || !new URL(request.url).pathname.endsWith("/db/v1/query")) {
        return answered(input, init);
      }
      return new Promise<Response>((_resolve, reject) => {
        request.signal.addEventListener("abort", () => {
          aborted = request.signal;
          reject(request.signal.reason);
        });
      });
    });
    renderConsole(ROUTES, ADDRESS);
    fireEvent.click(await screen.findByRole("button", { name: "Cancel request" }));
    await waitFor(() => expect(aborted?.aborted).toBe(true));
    await ready();
    expect((screen.getByLabelText("Measurement") as HTMLInputElement).value).toBe("temperature");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("says no measurements match", async () => {
    seriesServer(() => ({
      status: 200,
      body: { responses: [{ status: 200, aggregations: { series: { buckets: [] } } }] },
    }));
    renderConsole(ROUTES, ADDRESS);
    expect(await screen.findByText("No measurements match this query.")).toBeTruthy();
  });

  it("says the server refused a query, and runs it again on retry", async () => {
    let refuse = true;
    const { asked } = seriesServer(() =>
      refuse ? { status: 400, body: { error: "secret detail" } } : (undefined as never)
    );
    renderConsole(ROUTES, ADDRESS);
    expect(await screen.findByText("Unable to run this query")).toBeTruthy();
    expect(
      screen.getByText(
        "The server did not accept this query. Check the field names, the interval and the range."
      )
    ).toBeTruthy();
    expect(screen.queryByText(/secret detail/)).toBeNull();
    refuse = false;
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    await screen.findByRole("heading", { name: "sensor" });
    expect(asked).toHaveLength(2);
  });

  it("runs the query again every ten seconds while the refresh is on, without hiding the result", async () => {
    const { asked } = seriesServer();
    renderConsole(ROUTES, ADDRESS);
    await screen.findByRole("heading", { name: "sensor" });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      fireEvent.click(screen.getByLabelText("Run the query again every 10 seconds"));
      await vi.advanceTimersByTimeAsync(10_500);
      await waitFor(() => expect(asked.length).toBeGreaterThanOrEqual(2));
      // The result stays, and the run button does not turn into a cancel.
      expect(screen.getByRole("heading", { name: "sensor" })).toBeTruthy();
      expect(screen.getByRole("button", { name: "Run query" })).toBeTruthy();
    } finally {
      vi.useRealTimers();
    }
  });

  it("says a table is not there", async () => {
    fakeTablesServer({});
    renderConsole(ROUTES, "/tables/gone/time-series");
    expect(await screen.findByRole("heading", { name: "Table not found" })).toBeTruthy();
  });
});

describe("a long series", () => {
  it("draws a table of a hundred buckets at a time, only while it is open", () => {
    const points = Array.from({ length: 250 }, (_, at) => ({
      at: new Date(Date.UTC(2026, 0, 1) + at * 1000).toISOString(),
      count: 1,
      measures: { average: at, minimum: at, maximum: at },
    }));
    const { container, rerender } = renderConsole(
      { "/": <SeriesChart series={{ key: "large", points }} measurement="load" /> },
      "/"
    );
    expect(container.querySelectorAll("tbody tr")).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", { name: "Show values of large" }));
    expect(container.querySelectorAll("tbody tr")).toHaveLength(100);
    expect(screen.getByText("Page 1 of 3")).toBeTruthy();
    expect(
      (screen.getByRole("button", { name: "Previous buckets" }) as HTMLButtonElement).disabled
    ).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Next buckets" }));
    expect(screen.getByText(points[100]?.at ?? "")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Next buckets" }));
    expect(container.querySelectorAll("tbody tr")).toHaveLength(50);
    fireEvent.click(screen.getByRole("button", { name: "Hide values of large" }));
    expect(container.querySelectorAll("tbody tr")).toHaveLength(0);
    rerender(<div />);
  });
});
