import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { usePageBreadcrumb } from "./breadcrumb";
import {
  Activity,
  Danger,
  DangerAction,
  DetailAlert,
  DetailPage,
  Fact,
  Facts,
  LinkTable,
  ListPage,
  ListPagination,
  Log,
  RecordsTable,
  Related,
} from "./index";

interface Row {
  id: string;
  name: string;
}

const rows = (count: number): Row[] =>
  Array.from({ length: count }, (_, index) => ({ id: `r-${index}`, name: `Row ${index}` }));

function table(data: Row[]) {
  return (
    <LinkTable
      label="Runs"
      rows={data}
      rowKey={(row) => row.id}
      href={(row) => `/runs/${row.id}`}
      name={(row) => row.name}
      nameHeader="Started"
    />
  );
}

function Trail() {
  return <output data-testid="trail">{JSON.stringify(usePageBreadcrumb("/"))}</output>;
}

describe("DetailPage: alerts, log and the reason for a status", () => {
  it("keeps the fixed order whatever order the page writes its sections in", () => {
    render(
      <DetailPage title="Run" status={{ kind: "error", label: "Failed" }} statusDetail="It broke.">
        <Danger>
          <DangerAction
            title="Archive job"
            consequence="It stops."
            action={{ label: "Archive job", onSelect: () => undefined }}
          />
        </Danger>
        <Activity title="Runs">{table(rows(1))}</Activity>
        <Log title="Error log" value="a.pdf\n  [error] broke" />
        <Related title="Files">
          <RecordsTable
            label="Files"
            rows={rows(1)}
            rowKey={(row) => row.id}
            columns={[{ header: "File", cell: (row) => row.name }]}
          />
        </Related>
        <Facts>
          <Fact label="Started" value="Jan 9, 2024" />
        </Facts>
        <DetailAlert kind="error" title="This run reported an error">
          The table could not be written.
        </DetailAlert>
      </DetailPage>
    );

    const order = [
      screen.getByRole("alert"),
      screen.getByText("Started", { selector: "dt" }),
      screen.getByRole("heading", { name: "Files" }),
      screen.getByRole("heading", { name: "Error log" }),
      screen.getByRole("heading", { name: "Runs" }),
      screen.getByRole("heading", { name: "Danger zone" }),
    ];
    for (let index = 1; index < order.length; index += 1) {
      expect(
        (order[index - 1] as HTMLElement).compareDocumentPosition(order[index] as HTMLElement) &
          Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    }
    expect(screen.getByText("It broke.")).toBeVisible();
  });

  it("gives an alert a retry only when it stands in for a part that failed to load", () => {
    const onRetry = vi.fn();
    render(
      <DetailPage title="Job">
        <DetailAlert title="This job is archived">It no longer runs.</DetailAlert>
        <DetailAlert kind="error" title="Unable to load the runs" retry={{ onRetry }}>
          Try again.
        </DetailAlert>
      </DetailPage>
    );

    expect(screen.getAllByRole("button")).toHaveLength(1);
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalled();
  });

  it("shows a log as one read-only block with a copy button, and omits an empty one", () => {
    const { rerender } = render(
      <DetailPage title="Run">
        <Log title="Error log" description="Grouped by file." value="a.pdf" />
      </DetailPage>
    );
    expect(screen.getByRole("group", { name: "Error log" })).toHaveTextContent("a.pdf");
    expect(screen.getByText("Grouped by file.")).toBeVisible();
    expect(screen.getByRole("button", { name: "Copy error log" })).toBeVisible();

    rerender(
      <DetailPage title="Run">
        <Log title="Error log" value="" />
      </DetailPage>
    );
    expect(screen.queryByRole("heading", { name: "Error log" })).not.toBeInTheDocument();
  });

  it("rejects anything that is not one of its sections", () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => undefined);
    expect(() =>
      render(
        <DetailPage title="Run">
          <p>Loose text</p>
        </DetailPage>
      )
    ).toThrow(/accepts only these sections/);
    error.mockRestore();
  });

  it("names a child noun under its parent and the parent's list in the breadcrumb", () => {
    render(
      <>
        <DetailPage
          title="Run on Jan 9, 2024"
          parents={[
            { label: "Handbook", href: "/jobs/1" },
            { label: "Runs", href: "/jobs/1/runs" },
          ]}
        />
        <Trail />
      </>
    );
    expect(JSON.parse(screen.getByTestId("trail").textContent ?? "null")).toEqual([
      { label: "Handbook", href: "/jobs/1" },
      { label: "Runs", href: "/jobs/1/runs" },
      { label: "Run on Jan 9, 2024" },
    ]);
  });
});

describe("Activity made of a child noun", () => {
  it("shows ten rows at most, each a link, with the way to all of them", () => {
    render(
      <DetailPage title="Job">
        <Activity title="Runs" all={{ label: "All runs", href: "/runs" }}>
          {table(rows(14))}
        </Activity>
      </DetailPage>
    );
    const shown = within(screen.getByRole("table", { name: "Runs" })).getAllByRole("row");
    expect(shown).toHaveLength(11);
    expect(screen.getByRole("link", { name: "Row 0" })).toHaveAttribute("href", "/runs/r-0");
    expect(screen.getByRole("link", { name: "All runs" })).toHaveAttribute("href", "/runs");
  });

  it("says one sentence when nothing has happened, or is omitted without one", () => {
    const { rerender } = render(
      <DetailPage title="Job">
        <Activity
          title="Runs"
          empty="This job has not run yet."
          all={{ label: "All runs", href: "/s" }}
        >
          {table([])}
        </Activity>
      </DetailPage>
    );
    expect(screen.getByText("This job has not run yet.")).toBeVisible();
    expect(screen.queryByRole("link", { name: "All runs" })).not.toBeInTheDocument();

    rerender(
      <DetailPage title="Job">
        <Activity title="Runs">{table([])}</Activity>
      </DetailPage>
    );
    expect(screen.queryByRole("heading", { name: "Runs" })).not.toBeInTheDocument();
  });
});

describe("LinkTable: a logo before the name and a reason under the status", () => {
  it("keeps the name as the one link of the row", () => {
    render(
      <LinkTable
        label="Jobs"
        rows={rows(1)}
        rowKey={(row) => row.id}
        href={(row) => `/jobs/${row.id}`}
        name={(row) => row.name}
        nameIcon={() => <span data-testid="name-icon" />}
        status={() => ({ kind: "warn", label: "Not updating" })}
        statusDetail={() => "The last run failed."}
      />
    );
    const row = screen.getAllByRole("row")[1] as HTMLElement;
    expect(within(row).getAllByRole("link")).toHaveLength(1);
    expect(within(row).getByRole("link")).toHaveAccessibleName("Row 0");
    expect(row).toHaveTextContent("Not updating");
    expect(row).toHaveTextContent("The last run failed.");
    expect(within(row).getByTestId("name-icon").closest("[aria-hidden=true]")).not.toBeNull();
  });
});

describe("paging a list whose length the API does not give", () => {
  const hrefForPage = (page: number) => `/runs?page=${page}`;

  it("names the page without a total and offers the next one only when one follows", () => {
    const { rerender } = render(
      <ListPagination page={2} pageCount={null} hasNext hrefForPage={hrefForPage} />
    );
    expect(screen.getByText("Page 2")).toBeVisible();
    expect(screen.getByRole("link", { name: "Next page" })).toHaveAttribute("href", "/runs?page=3");

    rerender(<ListPagination page={2} pageCount={null} hrefForPage={hrefForPage} />);
    expect(screen.getByRole("button", { name: "Next page" })).toBeDisabled();
    expect(screen.getByRole("link", { name: "Previous page" })).toBeVisible();
  });

  it("renders nothing when the first page is the only one", () => {
    const { container } = render(
      <ListPagination page={1} pageCount={null} hrefForPage={hrefForPage} />
    );
    expect(container).toBeEmptyDOMElement();
  });
});

describe("ListPage that shows none of its objects without a filter being on", () => {
  it("says why in a sentence, keeps the filter in reach, and is not the empty state", () => {
    render(
      <ListPage
        title="Jobs"
        empty="No jobs yet."
        create={{ label: "Create job", href: "/new" }}
        noneShown="Every job of this table is archived."
        filters={<button type="button">Show archived</button>}
      >
        {table([])}
      </ListPage>
    );
    expect(screen.getByText("Every job of this table is archived.")).toBeVisible();
    expect(screen.queryByText("Nothing matches these filters.")).not.toBeInTheDocument();
    expect(screen.queryByText("No jobs yet.")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Show archived" })).toBeVisible();
    expect(screen.getByRole("link", { name: "Create job" })).toBeVisible();
  });
});

describe("ListPage for a child noun", () => {
  it("names its parent and itself in the breadcrumb, and a sidebar list names nothing", () => {
    const { rerender } = render(
      <>
        <ListPage
          title="Runs"
          empty="This job has not run yet."
          parents={[{ label: "Handbook", href: "/jobs/1" }]}
        >
          {table(rows(1))}
        </ListPage>
        <Trail />
      </>
    );
    expect(JSON.parse(screen.getByTestId("trail").textContent ?? "null")).toEqual([
      { label: "Handbook", href: "/jobs/1" },
      { label: "Runs" },
    ]);

    rerender(
      <>
        <ListPage title="Jobs" empty="No jobs yet.">
          {table(rows(1))}
        </ListPage>
        <Trail />
      </>
    );
    expect(screen.getByTestId("trail")).toHaveTextContent("null");
  });
});
