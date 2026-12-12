import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  Activity,
  Chart,
  type ChartProps,
  Charts,
  DetailPage,
  Fact,
  Facts,
  RecordsTable,
  Related,
  refreshIntervalLabel,
  timeRangeLabel,
} from "./index";
import { navigate, TestConsole } from "./test-support/console";

function stubBrowser(): void {
  vi.stubGlobal(
    "ResizeObserver",
    class ResizeObserver {
      observe() {}
      unobserve() {}
      disconnect() {}
    }
  );
  Element.prototype.scrollIntoView = vi.fn();
  Element.prototype.hasPointerCapture = vi.fn(() => false);
  Element.prototype.releasePointerCapture = vi.fn();
}

function chart(overrides: Partial<ChartProps> = {}) {
  return (
    <Chart
      title="Queries"
      unit="Queries per second"
      labels={["4:00 PM", "4:01 PM", "4:02 PM"]}
      series={[
        { name: "docs", values: [10, null, 30] },
        { name: "products", values: [1, 2, 3] },
      ]}
      formatValue={(value) => `${value} qps`}
      summary="Last hour. docs: latest 30 qps, lowest 10 qps, highest 30 qps."
      {...overrides}
    />
  );
}

describe("Chart", () => {
  beforeEach(() => {
    stubBrowser();
  });

  it("is a figure named by its title, with its unit and a summary a screen reader is given", () => {
    render(chart());

    const figure = screen.getByRole("figure", { name: "Queries" });
    expect(within(figure).getByRole("heading", { level: 3, name: "Queries" })).toBeVisible();
    expect(figure).toHaveTextContent("Queries per second");
    expect(figure).toHaveAccessibleDescription(
      "Last hour. docs: latest 30 qps, lowest 10 qps, highest 30 qps."
    );
    // The drawing itself is kept from assistive technology: the words say what it shows.
    expect(figure.querySelector("[data-chart]")?.closest("[aria-hidden='true']")).not.toBeNull();
  });

  it("names each series beside the drawing when there is more than one", () => {
    render(chart());
    const legend = screen.getByRole("list");
    expect(
      within(legend)
        .getAllByRole("listitem")
        .map((item) => item.textContent)
    ).toEqual(["docs", "products"]);
  });

  it("has no legend for a single series", () => {
    render(chart({ series: [{ name: "Queries", values: [1, 2, 3] }] }));
    expect(screen.queryByRole("list")).toBeNull();
  });

  it("gives every value as a table, opened on request", () => {
    render(chart());

    expect(screen.queryByRole("table")).toBeNull();
    const show = screen.getByRole("button", { name: "Show values of Queries" });
    expect(show).toHaveTextContent("Show values");
    fireEvent.click(show);

    const table = screen.getByRole("table", { name: "Values of Queries" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent)
    ).toEqual(["Time", "docs", "products"]);
    const rows = within(table).getAllByRole("row").slice(1);
    expect(rows.map((row) => row.textContent)).toEqual([
      "4:00 PM10 qps1 qps",
      "4:01 PMNo value2 qps",
      "4:02 PM30 qps3 qps",
    ]);
    expect(within(rows[0] as HTMLElement).getByRole("rowheader")).toHaveTextContent("4:00 PM");

    fireEvent.click(screen.getByRole("button", { name: "Hide values of Queries" }));
    expect(screen.queryByRole("table")).toBeNull();
  });

  it("names the first column of the table as the page asks", () => {
    render(chart({ labelHeader: "Day" }));
    fireEvent.click(screen.getByRole("button", { name: "Show values of Queries" }));
    expect(screen.getAllByRole("columnheader")[0]).toHaveTextContent("Day");
  });

  it("says there is no data when nothing was measured", () => {
    render(chart({ series: [] }));
    const figure = screen.getByRole("figure", { name: "Queries" });
    expect(figure).toHaveTextContent("No data in this time range");
    expect(figure.querySelector("[data-chart]")).toBeNull();
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("says there is no data when every value is missing", () => {
    render(chart({ series: [{ name: "docs", values: [null, null, null] }] }));
    expect(screen.getByRole("figure")).toHaveTextContent("No data in this time range");
  });

  it("leaves a series with no value out of the drawing and the table", () => {
    render(
      chart({
        series: [
          { name: "docs", values: [1, 2, 3] },
          { name: "empty", values: [null, null, null] },
        ],
      })
    );
    fireEvent.click(screen.getByRole("button", { name: "Show values of Queries" }));
    expect(screen.getAllByRole("columnheader").map((header) => header.textContent)).toEqual([
      "Time",
      "docs",
    ]);
  });

  it("shows a skeleton in its own frame while it loads", () => {
    render(chart({ loading: true }));
    const figure = screen.getByRole("figure", { name: "Queries" });
    expect(figure.querySelector("[data-slot='chart-loading']")).not.toBeNull();
    expect(figure).not.toHaveTextContent("No data in this time range");
    // A chart is not a live region of its own: the page announces its charts once.
    expect(within(figure).queryByRole("status")).toBeNull();
  });

  it("shows the reason and a retry in place of a chart that failed to load", () => {
    const onRetry = vi.fn();
    render(chart({ error: { message: "This chart could not be loaded. Try again.", onRetry } }));

    expect(document.querySelector("[data-slot='chart-error']")).toHaveTextContent(
      "This chart could not be loaded. Try again."
    );
    expect(screen.queryByRole("alert")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Retry Queries" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("figure").querySelector("[data-chart]")).toBeNull();
  });

  it("blocks a second retry while one is running", () => {
    render(chart({ error: { message: "Failed.", onRetry: vi.fn(), retrying: true } }));
    expect(screen.getByRole("button", { name: "Retry Queries" })).toBeDisabled();
  });
});

describe("Charts", () => {
  beforeEach(() => {
    stubBrowser();
  });

  it("is a titled section holding its charts in a row that wraps", () => {
    render(
      <DetailPage title="Metrics">
        <Charts title="Throughput" description="Per second.">
          {chart()}
          {chart({ title: "Writes" })}
        </Charts>
      </DetailPage>
    );

    const section = screen.getByRole("region", { name: "Throughput" });
    expect(section).toHaveTextContent("Per second.");
    expect(within(section).getAllByRole("figure")).toHaveLength(2);
    const row = within(section).getAllByRole("figure")[0]?.parentElement;
    expect(row?.className).toContain("flex-wrap");
    expect(row?.className).not.toContain("grid");
  });

  it("renders nothing when it has no charts", () => {
    render(
      <DetailPage title="Metrics">
        <Charts title="Throughput">{null}</Charts>
      </DetailPage>
    );
    expect(screen.queryByRole("heading", { name: "Throughput" })).toBeNull();
  });

  it("accepts only charts", () => {
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(() =>
      render(
        <Charts title="Throughput">
          <p>Not a chart</p>
        </Charts>
      )
    ).toThrow(/Charts accepts only these sections as children: chart/);
    errors.mockRestore();
  });

  it("is placed after the facts and before the related lists, whatever order the page writes", () => {
    render(
      <DetailPage title="Inference">
        <Related title="Usage by model">
          <RecordsTable
            label="Usage by model"
            rows={[{ id: "a" }]}
            rowKey={(row) => row.id}
            columns={[{ header: "Model", cell: (row) => row.id }]}
          />
        </Related>
        <Charts title="Estimated spend">{chart()}</Charts>
        <Facts>
          <Fact label="Endpoint" value="https://example.test" />
        </Facts>
      </DetailPage>
    );

    const facts = screen.getByText("Endpoint");
    const charts = screen.getByRole("heading", { name: "Estimated spend" });
    const related = screen.getByRole("heading", { name: "Usage by model" });
    expect(facts.compareDocumentPosition(charts) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(charts.compareDocumentPosition(related) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });
});

describe("DetailPage time range", () => {
  beforeEach(() => {
    stubBrowser();
  });

  const range = {
    value: "1h",
    options: [
      { value: "15m", minutes: 15 },
      { value: "1h", minutes: 60 },
      { value: "7d", minutes: 7 * 24 * 60 },
    ],
    hrefFor: (value: string) => (value === "1h" ? "/metrics" : `/metrics?range=${value}`),
  };

  it("is a labelled select in the header that shows the range of the address", () => {
    render(<DetailPage title="Metrics" range={range} />);
    const select = screen.getByRole("combobox", { name: "Time range" });
    expect(select).toHaveTextContent("Last hour");
  });

  it("writes the words of each range itself, from how long it is", () => {
    expect([1, 15, 60, 90, 360, 1440, 2880, 10080].map(timeRangeLabel)).toEqual([
      "Last minute",
      "Last 15 minutes",
      "Last hour",
      "Last 2 hours",
      "Last 6 hours",
      "Last 24 hours",
      "Last 2 days",
      "Last 7 days",
    ]);
  });

  it("puts the chosen range in the address as a new place in the history, without moving the page", () => {
    render(
      <TestConsole initial="/metrics">
        <DetailPage title="Metrics" range={range} />
      </TestConsole>
    );

    fireEvent.click(screen.getByRole("combobox", { name: "Time range" }));
    expect(screen.getAllByRole("option").map((option) => option.textContent)).toEqual([
      "Last 15 minutes",
      "Last hour",
      "Last 7 days",
    ]);
    fireEvent.click(screen.getByRole("option", { name: "Last 7 days" }));
    // Back returns to the range before, so the address is pushed and not replaced.
    expect(navigate).toHaveBeenCalledTimes(1);
    expect(navigate).toHaveBeenCalledWith("/metrics?range=7d");
  });

  it("is absent on a page without one, and on a page the person may not read", () => {
    const { unmount } = render(<DetailPage title="Overview" />);
    expect(screen.queryByRole("combobox")).toBeNull();
    unmount();

    render(<DetailPage title="Metrics" range={range} notice="You may not see this." />);
    expect(screen.queryByRole("combobox")).toBeNull();
  });
});

describe("DetailPage auto refresh", () => {
  beforeEach(() => {
    stubBrowser();
  });

  const refresh = {
    value: "10",
    options: [
      { value: "5", seconds: 5 },
      { value: "10", seconds: 10 },
      { value: "60", seconds: 60 },
      { value: "off", seconds: null },
    ],
    hrefFor: (value: string) => (value === "10" ? "/cluster" : `/cluster?refresh=${value}`),
  };

  it("writes the words of each interval itself", () => {
    expect([5, 10, 60, 120, null].map(refreshIntervalLabel)).toEqual([
      "Every 5 seconds",
      "Every 10 seconds",
      "Every minute",
      "Every 2 minutes",
      "Off",
    ]);
  });

  it("is a labelled select beside the actions that puts the chosen interval in the address", () => {
    render(
      <TestConsole initial="/cluster">
        <DetailPage
          title="Cluster"
          refresh={refresh}
          actions={[{ label: "Refresh cluster", onSelect: () => {} }]}
        />
      </TestConsole>
    );
    const select = screen.getByRole("combobox", { name: "Auto refresh" });
    expect(select).toHaveTextContent("Every 10 seconds");
    fireEvent.click(select);
    expect(screen.getAllByRole("option").map((option) => option.textContent)).toEqual([
      "Every 5 seconds",
      "Every 10 seconds",
      "Every minute",
      "Off",
    ]);
    fireEvent.click(screen.getByRole("option", { name: "Off" }));
    expect(navigate).toHaveBeenCalledWith("/cluster?refresh=off");
  });
});

describe("Facts note", () => {
  it("is one sentence under the rows with a link that opens in a new tab", () => {
    render(
      <Facts
        note={{
          sentence: "Models the cluster runs itself are listed under Models.",
          link: { label: "Open models", href: "https://models.test/x", external: true },
        }}
      >
        <Fact label="Endpoint" value="https://example.test" />
      </Facts>
    );

    expect(
      screen.getByText(/Models the cluster runs itself are listed under Models\./)
    ).toBeVisible();
    const link = screen.getByRole("link", { name: /^Open models\s*\(opens in a new tab\)$/ });
    expect(link).toHaveAttribute("href", "https://models.test/x");
    expect(link).toHaveAttribute("target", "_blank");
    expect(link).toHaveAttribute("rel", "noreferrer");
  });

  it("links inside the console without leaving the tab", () => {
    render(
      <Facts
        note={{ sentence: "Limits are set per key.", link: { label: "All keys", href: "/keys" } }}
      >
        <Fact label="Endpoint" value="https://example.test" />
      </Facts>
    );
    const link = screen.getByRole("link", { name: "All keys" });
    expect(link).toHaveAttribute("href", "/keys");
    expect(link).not.toHaveAttribute("target");
  });

  it("shows the description under a titled group of facts", () => {
    render(
      <Facts title="Resource usage this cycle" description="Jan 1, 2025 to Feb 1, 2025">
        <Fact label="Queries" value="12,500" />
      </Facts>
    );
    expect(screen.getByRole("region", { name: "Resource usage this cycle" })).toHaveTextContent(
      "Jan 1, 2025 to Feb 1, 2025"
    );
  });
});

describe("RecordsTable total", () => {
  const columns = [
    { header: "Model", cell: (row: { model: string; requests: number }) => row.model },
    {
      header: "Requests",
      align: "end" as const,
      cell: (row: { model: string; requests: number }) => String(row.requests),
    },
    { header: "Rate", cell: () => "No rate" },
  ];
  const withTotal = (total: string) =>
    columns.map((column) => (column.header === "Requests" ? { ...column, total } : column));

  it("adds a last row that reads Total, with a value under each column that has one", () => {
    render(
      <RecordsTable
        label="Usage by model"
        rows={[
          { model: "a", requests: 2 },
          { model: "b", requests: 3 },
        ]}
        rowKey={(row) => row.model}
        columns={withTotal("5")}
      />
    );

    const rows = within(screen.getByRole("table", { name: "Usage by model" })).getAllByRole("row");
    const last = rows[rows.length - 1] as HTMLElement;
    expect(within(last).getByRole("rowheader")).toHaveTextContent("Total");
    expect(
      within(last)
        .getAllByRole("cell")
        .map((cell) => cell.textContent)
    ).toEqual(["5", ""]);
  });

  it("has no total row unless a column has a total", () => {
    render(
      <RecordsTable
        label="Usage by model"
        rows={[{ model: "a", requests: 2 }]}
        rowKey={(row) => row.model}
        columns={columns}
      />
    );
    expect(screen.queryByRole("rowheader")).toBeNull();
  });

  it("keeps the total when a detail page cuts the rows to ten", () => {
    const rows = Array.from({ length: 12 }, (_, index) => ({ model: `m${index}`, requests: 1 }));
    render(
      <DetailPage title="Inference">
        <Related title="Usage by model">
          <RecordsTable
            label="Usage by model"
            rows={rows}
            rowKey={(row) => row.model}
            columns={withTotal("12")}
          />
        </Related>
      </DetailPage>
    );
    const all = within(screen.getByRole("table", { name: "Usage by model" })).getAllByRole("row");
    // The header, ten rows, and the total.
    expect(all).toHaveLength(12);
    expect(all[all.length - 1]).toHaveTextContent("Total12");
  });
});

describe("Chart series, told apart without color", () => {
  beforeEach(() => {
    stubBrowser();
  });

  it("gives every series of a line chart its own pattern as well as its own color", () => {
    const names = Array.from({ length: 12 }, (_, index) => `table-${index}`);
    render(chart({ series: names.map((name) => ({ name, values: [1, 2, 3] })) }));

    const samples = [...document.querySelectorAll("li svg line")].map(
      (line) => `${line.getAttribute("stroke")}|${line.getAttribute("stroke-dasharray") ?? "solid"}`
    );
    expect(samples).toHaveLength(12);
    // Twelve series, more than there are colors, and no two drawn the same way.
    expect(new Set(samples).size).toBe(12);
    expect(new Set(samples.map((sample) => sample.split("|")[1])).size).toBeGreaterThan(1);
  });
});

describe("Bar chart series, told apart without color", () => {
  beforeEach(() => {
    stubBrowser();
  });

  it("fills the bars of every series with its own pattern as well as its own color", () => {
    const names = Array.from({ length: 12 }, (_, index) => `model-${index}`);
    render(chart({ kind: "bar", series: names.map((name) => ({ name, values: [1, 2, 3] })) }));

    const samples = [...document.querySelectorAll("li svg pattern")].map((pattern) => {
      const fill = pattern.querySelector("rect")?.getAttribute("fill");
      return `${fill}|${pattern.getAttribute("data-mark")}`;
    });
    expect(samples).toHaveLength(12);
    // Twelve series, more than there are colors, and no two filled the same way.
    expect(new Set(samples).size).toBe(12);
    expect(new Set(samples.map((sample) => sample.split("|")[1])).size).toBeGreaterThan(1);
    // Each swatch is filled by its own pattern, which draws marks over the color.
    for (const item of document.querySelectorAll("li")) {
      const pattern = item.querySelector("pattern") as SVGPatternElement;
      expect(item.querySelector("svg > rect")).toHaveAttribute("fill", `url(#${pattern.id})`);
    }
    expect(document.querySelectorAll("li svg pattern :is(path, circle)").length).toBeGreaterThan(0);
  });
});

describe("Chart that could not be refreshed", () => {
  beforeEach(() => {
    stubBrowser();
  });

  it("keeps what it shows, under one line that says so and when it was last loaded", () => {
    render(chart({ refreshFailed: { updatedAt: "2025-01-15T12:00:07Z" } }));

    const figure = screen.getByRole("figure", { name: "Queries" });
    expect(figure.querySelector("[data-chart]")).not.toBeNull();
    expect(figure.querySelector("[data-slot='chart-stale']")).toHaveTextContent(
      /^This chart could not be refreshed\. Last updated .+:\d\d:07 [AP]M\.$/
    );
    expect(figure.querySelector("[data-slot='chart-error']")).toBeNull();
    expect(screen.getByRole("button", { name: "Show values of Queries" })).toBeVisible();
  });
});

describe("One announcement for the charts of a page", () => {
  beforeEach(() => {
    stubBrowser();
  });

  function page(charts: React.ReactNode[]) {
    return (
      <DetailPage title="Metrics">
        <Charts title="Throughput">{charts.slice(0, 2)}</Charts>
        <Charts title="Latency">{charts.slice(2)}</Charts>
      </DetailPage>
    );
  }

  it("has one status for the page, and says once that charts are loading", () => {
    render(
      page([
        chart({ title: "A", loading: true }),
        chart({ title: "B", loading: true }),
        chart({ title: "C", loading: true }),
      ])
    );
    expect(screen.getAllByRole("status")).toHaveLength(1);
    expect(screen.getByRole("status")).toHaveTextContent("Loading charts.");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("says how many charts could not be loaded, once", () => {
    const error = { message: "Failed.", onRetry: vi.fn() };
    const { rerender } = render(
      page([chart({ title: "A", error }), chart({ title: "B" }), chart({ title: "C", error })])
    );
    expect(screen.getByRole("status")).toHaveTextContent("2 charts could not be loaded.");
    expect(screen.queryByRole("alert")).toBeNull();

    rerender(page([chart({ title: "A", error }), chart({ title: "B" }), chart({ title: "C" })]));
    expect(screen.getByRole("status")).toHaveTextContent("1 chart could not be loaded.");
  });

  it("says nothing once every chart is settled, and is absent on a page without charts", () => {
    const { unmount } = render(page([chart({ title: "A" }), chart({ title: "B" })]));
    expect(screen.getByRole("status")).toBeEmptyDOMElement();
    unmount();

    render(<DetailPage title="Overview" />);
    expect(screen.queryByRole("status")).toBeNull();
  });
});

describe("A section that is loading, failed or may not be read", () => {
  const table = (
    <RecordsTable
      label="Requests"
      rows={[{ id: "a" }]}
      rowKey={(row) => row.id}
      columns={[{ header: "Model", cell: (row) => row.id }]}
    />
  );

  it("says in one line, in its own place, who can read it", () => {
    render(
      <DetailPage title="Inference">
        <Facts title="Usage this month" state={{ notice: "Viewers can see usage." }}>
          <Fact label="Tokens this month" value="12" />
        </Facts>
        <Related title="Keys" state={{ notice: "Admins can see keys." }}>
          {table}
        </Related>
        <Activity title="Requests" state={{ notice: "Viewers can see requests." }}>
          {table}
        </Activity>
      </DetailPage>
    );

    for (const [title, line] of [
      ["Usage this month", "Viewers can see usage."],
      ["Keys", "Admins can see keys."],
      ["Requests", "Viewers can see requests."],
    ]) {
      const section = screen.getByRole("region", { name: title });
      expect(section).toHaveTextContent(line as string);
      expect(within(section).queryByRole("table")).toBeNull();
    }
    expect(screen.queryByText("Tokens this month")).toBeNull();
  });

  it("shows its own skeleton while it loads, under its title", () => {
    render(
      <DetailPage title="Inference">
        <Facts title="Usage this month" state={{ loading: true }}>
          <Fact label="Tokens this month" value={null} />
        </Facts>
        <Related title="Keys" state={{ loading: true }}>
          <RecordsTable
            label="Keys"
            rows={[]}
            rowKey={(row: { id: string }) => row.id}
            columns={[]}
          />
        </Related>
      </DetailPage>
    );
    for (const title of ["Usage this month", "Keys"]) {
      expect(
        within(screen.getByRole("region", { name: title })).getByRole("status", { name: "Loading" })
      ).toBeInTheDocument();
    }
  });

  it("shows its own error with a retry, and leaves the other sections alone", () => {
    const onRetry = vi.fn();
    render(
      <DetailPage title="Inference">
        <Facts title="Usage this month" state={{ error: { message: "Usage failed.", onRetry } }}>
          <Fact label="Tokens this month" value={null} />
        </Facts>
        <Activity title="Requests">{table}</Activity>
      </DetailPage>
    );

    const usage = screen.getByRole("region", { name: "Usage this month" });
    expect(within(usage).getByRole("alert")).toHaveTextContent("Unable to load usage this month");
    expect(within(usage).getByRole("alert")).toHaveTextContent("Usage failed.");
    fireEvent.click(within(usage).getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("table", { name: "Requests" })).toBeVisible();
  });

  it("shows its content when it has no state", () => {
    render(
      <Facts title="Usage this month" state={undefined}>
        <Fact label="Tokens this month" value="12" />
      </Facts>
    );
    expect(screen.getByText("Tokens this month")).toBeVisible();
  });
});
