import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import {
  Activity,
  Danger,
  DangerAction,
  DetailPage,
  Fact,
  Facts,
  Log,
  RecordsTable,
  Related,
} from "./index";

function jobsTable(count: number) {
  const rows = Array.from({ length: count }, (_, index) => ({ id: `s${index}` }));
  return (
    <RecordsTable
      label="Jobs"
      rows={rows}
      rowKey={(row) => row.id}
      columns={[{ header: "Name", cell: (row) => row.id }]}
    />
  );
}

describe("DetailPage", () => {
  it("renders the sections in the fixed order whatever order the page lists them in", () => {
    render(
      <DetailPage title="Production">
        <Danger>
          <DangerAction
            title="Revoke key"
            consequence="Applications using this key lose access immediately."
            action={{ label: "Revoke key", onSelect: vi.fn() }}
          />
        </Danger>
        <Activity events={[{ id: "e1", time: "2024-01-09T16:00:00Z", event: "Key created" }]} />
        <Related title="Jobs" all={{ label: "All jobs", href: "/jobs" }}>
          {jobsTable(2)}
        </Related>
        <Facts>
          <Fact label="Access level" value="Read-only" />
        </Facts>
      </DetailPage>
    );

    const regions = screen
      .getAllByRole("region")
      .map(
        (region) => region.getAttribute("aria-label") ?? region.querySelector("h2")?.textContent
      );
    expect(regions).toEqual(["Details", "Jobs", "Activity", "Danger zone"]);
  });

  it("omits sections that have nothing to show", () => {
    render(
      <DetailPage title="Production">
        <Facts>
          <Fact label="Expires" value={null} />
          <Fact label="Row filter" value="" />
        </Facts>
        <Related title="Jobs">{jobsTable(0)}</Related>
        <Activity events={[]} />
        <Danger>{null}</Danger>
      </DetailPage>
    );

    expect(screen.queryAllByRole("region")).toHaveLength(0);
    expect(screen.queryByText("Expires")).not.toBeInTheDocument();
    expect(screen.queryByText("Jobs")).not.toBeInTheDocument();
    expect(screen.queryByText("Activity")).not.toBeInTheDocument();
    expect(screen.queryByText("Danger zone")).not.toBeInTheDocument();
  });

  it("omits a fact without a value and keeps the rest", () => {
    render(
      <DetailPage title="Production">
        <Facts>
          <Fact label="Access level" value="Read-only" />
          <Fact label="Expires" value={undefined} />
          <Fact label="Key ID" value="key_123" copy />
        </Facts>
      </DetailPage>
    );

    expect(screen.getByText("Access level")).toBeInTheDocument();
    expect(screen.queryByText("Expires")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy Key ID" })).toBeInTheDocument();
  });

  it("renders at most one solid button, with other actions outline and the rest in a menu", () => {
    render(
      <DetailPage
        title="Production"
        status={{ kind: "ok", label: "Active" }}
        identity={[
          { label: "Prefix", value: "af_live_1", copy: true },
          { label: "Kind", value: "Server" },
        ]}
        primaryAction={{ label: "Rotate key", onSelect: vi.fn() }}
        actions={[{ label: "Settings", href: "/keys/k1/settings" }]}
        menu={[{ label: "Restart table", onSelect: vi.fn() }]}
      >
        <Danger>
          <DangerAction
            title="Revoke key"
            consequence="Applications using this key lose access immediately."
            action={{ label: "Revoke key", onSelect: vi.fn() }}
          />
        </Danger>
      </DetailPage>
    );

    expect(screen.getByRole("heading", { level: 1, name: "Production" })).toBeInTheDocument();
    expect(screen.getByText("Active")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy Prefix" })).toBeInTheDocument();

    const solid = document.querySelectorAll('[data-variant="default"]');
    expect(solid).toHaveLength(1);
    expect(solid[0]).toHaveTextContent("Rotate key");
    expect(screen.getByRole("link", { name: "Settings" })).toHaveAttribute(
      "data-variant",
      "outline"
    );
    // One action left over is not worth a menu: it is a plain button with its own name.
    expect(screen.getByRole("button", { name: "Restart table" })).toHaveAttribute(
      "data-variant",
      "outline"
    );
    expect(screen.queryByRole("button", { name: "More actions" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Revoke key" })).toHaveAttribute(
      "data-variant",
      "outline"
    );
  });

  it("shows at most ten rows of a related list, with a link to all of them", () => {
    render(
      <DetailPage title="Production">
        <Related title="Jobs" all={{ label: "All jobs", href: "/jobs" }}>
          {jobsTable(14)}
        </Related>
      </DetailPage>
    );

    const table = screen.getByRole("table", { name: "Jobs" });
    expect(within(table).getAllByRole("row")).toHaveLength(11);
    expect(screen.getByRole("link", { name: "All jobs" })).toHaveAttribute("href", "/jobs");
  });

  it("links to all of a related list only when there are more than it shows", () => {
    const all = { label: "All jobs", href: "/jobs" };
    const { rerender } = render(
      <DetailPage title="Production">
        <Related title="Jobs" all={all}>
          {jobsTable(10)}
        </Related>
      </DetailPage>
    );
    // Every row is shown, so there is nothing more to open.
    expect(screen.queryByRole("link", { name: "All jobs" })).not.toBeInTheDocument();

    // The rows are one page of a list the server pages, and it has another.
    rerender(
      <DetailPage title="Production">
        <Related title="Jobs" all={{ ...all, more: true }}>
          {jobsTable(3)}
        </Related>
      </DetailPage>
    );
    expect(screen.getByRole("link", { name: "All jobs" })).toHaveAttribute("href", "/jobs");

    rerender(
      <DetailPage title="Production">
        <Related title="Jobs" all={{ ...all, more: false }}>
          {jobsTable(3)}
        </Related>
      </DetailPage>
    );
    expect(screen.queryByRole("link", { name: "All jobs" })).not.toBeInTheDocument();
  });

  it("links to all of the activity only when there is more than it shows", () => {
    const events = [{ id: "e1", time: "2024-01-09T16:00:07Z", event: "Restarted" }];
    const all = { label: "All activity", href: "/activity" };
    const { rerender } = render(
      <DetailPage title="Production">
        <Activity events={events} all={all} />
      </DetailPage>
    );
    expect(screen.queryByRole("link", { name: "All activity" })).not.toBeInTheDocument();
    rerender(
      <DetailPage title="Production">
        <Activity events={events} all={{ ...all, more: true }} />
      </DetailPage>
    );
    expect(screen.getByRole("link", { name: "All activity" })).toBeInTheDocument();

    rerender(
      <DetailPage title="Production">
        <Activity title="Runs" all={{ label: "All runs", href: "/runs" }}>
          {jobsTable(2)}
        </Activity>
      </DetailPage>
    );
    expect(screen.queryByRole("link", { name: "All runs" })).not.toBeInTheDocument();
    rerender(
      <DetailPage title="Production">
        <Activity title="Runs" all={{ label: "All runs", href: "/runs", more: true }}>
          {jobsTable(2)}
        </Activity>
      </DetailPage>
    );
    expect(screen.getByRole("link", { name: "All runs" })).toBeInTheDocument();
  });

  it("shows the time of an activity event to the second", () => {
    const time = new Date(2024, 0, 9, 16, 0, 7);
    render(
      <DetailPage title="Production">
        <Activity events={[{ id: "e1", time, event: "Restarted" }]} />
      </DetailPage>
    );
    expect(screen.getByText("Jan 9, 2024, 4:00:07 PM")).toBeInTheDocument();
  });

  it("names a section that failed as its title is written, acronym and all", () => {
    const state = { error: { message: "Try again.", onRetry: vi.fn() } };
    render(
      <DetailPage title="Access">
        <Related title="API tokens" state={state}>
          {jobsTable(0)}
        </Related>
        <Related title="Group mappings" state={state}>
          {jobsTable(0)}
        </Related>
      </DetailPage>
    );
    expect(screen.getByText("Unable to load API tokens")).toBeInTheDocument();
    expect(screen.getByText("Unable to load group mappings")).toBeInTheDocument();
    // Two buttons with the same name, each told apart by what failed.
    const retries = screen.getAllByRole("button", { name: "Retry" });
    expect(retries[0]).toHaveAccessibleDescription("Unable to load API tokens");
    expect(retries[1]).toHaveAccessibleDescription("Unable to load group mappings");
  });

  it("keeps an acronym in the button that shows a closed log", () => {
    render(
      <DetailPage title="Domain">
        <Log title="DNS record" value="TXT antfly-verify=abc" closed />
      </DetailPage>
    );
    expect(screen.getByRole("button", { name: "Show DNS record" })).toBeInTheDocument();
  });

  it("shows at most ten activity events", () => {
    const events = Array.from({ length: 12 }, (_, index) => ({
      id: `e${index}`,
      time: "2024-01-09T16:00:00Z",
      event: `Event ${index}`,
    }));
    render(
      <DetailPage title="Production">
        <Activity events={events} all={{ label: "All activity", href: "/activity" }} />
      </DetailPage>
    );

    expect(screen.getByText("Event 9")).toBeInTheDocument();
    expect(screen.queryByText("Event 10")).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: "All activity" })).toBeInTheDocument();
  });

  it("rejects children that are not one of its sections", () => {
    const quiet = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(() =>
      render(
        <DetailPage title="Production">
          <div>Tabs</div>
        </DetailPage>
      )
    ).toThrow(/DetailPage accepts only/);
    quiet.mockRestore();
  });

  it("shows one notice in place of everything below the title when the object may not be read", () => {
    render(
      <DetailPage
        title="Key"
        status={{ kind: "ok", label: "Active" }}
        identity={[{ label: "Prefix", value: "af_live_1", copy: true }]}
        primaryAction={{ label: "Rotate key", onSelect: vi.fn() }}
        notice="You do not have permission to see the keys of this table."
      >
        <Facts>
          <Fact label="Access level" value="Read-only" />
        </Facts>
      </DetailPage>
    );

    expect(screen.getByRole("heading", { level: 1, name: "Key" })).toBeVisible();
    expect(
      screen.getByText("You do not have permission to see the keys of this table.")
    ).toBeVisible();
    expect(screen.queryByText("Access level")).not.toBeInTheDocument();
    expect(screen.queryByText("af_live_1")).not.toBeInTheDocument();
    expect(screen.queryByText("Active")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Rotate key" })).not.toBeInTheDocument();
  });

  it("shows a long value whole in a wrapped block with a labelled copy button", () => {
    const filter = JSON.stringify({ term: { team: "support" } }, null, 2);
    render(
      <DetailPage title="Production">
        <Facts>
          <Fact label="Row filter" value={filter} code />
          <Fact label="Empty filter" value={null} code />
        </Facts>
      </DetailPage>
    );

    const block = screen.getByRole("group", { name: "Row filter" });
    expect(block.textContent).toBe(filter);
    expect(block.className).toContain("whitespace-pre-wrap");
    expect(screen.getByRole("button", { name: "Copy row filter" })).toHaveTextContent(
      "Copy row filter"
    );
    expect(screen.queryByText("Empty filter")).not.toBeInTheDocument();
  });

  it("puts two or more leftover actions behind a three-dot button, which comes last", async () => {
    const onRestart = vi.fn();
    render(
      <DetailPage
        title="Production"
        primaryAction={{ label: "Rotate key", onSelect: vi.fn() }}
        actions={[{ label: "Settings", href: "/keys/k1/settings" }]}
        menu={[
          { label: "Restart table", onSelect: onRestart },
          { label: "Open query", href: "/query" },
        ]}
      />
    );

    // The dots are an icon, so the button is named for assistive technology.
    const trigger = screen.getByRole("button", { name: "More actions" });
    expect(trigger).toHaveAttribute("title", "More actions");
    expect(trigger).toHaveTextContent("");
    expect(screen.queryByRole("button", { name: "Restart table" })).not.toBeInTheDocument();
    for (const name of ["Rotate key"]) {
      expect(
        screen.getByRole("button", { name }).compareDocumentPosition(trigger) &
          Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    }
    expect(
      screen.getByRole("link", { name: "Settings" }).compareDocumentPosition(trigger) &
        Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();

    fireEvent.keyDown(trigger, { key: "Enter" });
    const menu = await screen.findByRole("menu");
    expect(within(menu).getByRole("menuitem", { name: "Open query" })).toHaveAttribute(
      "href",
      "/query"
    );
    fireEvent.click(within(menu).getByRole("menuitem", { name: "Restart table" }));
    expect(onRestart).toHaveBeenCalledOnce();
  });

  it("shows a single leftover action that goes somewhere as a link", () => {
    render(<DetailPage title="Production" menu={[{ label: "Open query", href: "/query" }]} />);
    expect(screen.getByRole("link", { name: "Open query" })).toHaveAttribute("href", "/query");
    expect(screen.queryByRole("button", { name: "More actions" })).not.toBeInTheDocument();
  });

  it("opens an action that goes to another site in a new tab, as a link that says so", async () => {
    render(
      <DetailPage
        title="Production"
        actions={[{ label: "Manage usage", href: "https://example.com/usage", external: true }]}
        menu={[
          { label: "Restart table", onSelect: vi.fn() },
          { label: "View source", href: "https://example.com/source", external: true },
        ]}
      />
    );
    const usage = screen.getByRole("link", { name: /^Manage usage ?\(opens in a new tab\)$/ });
    expect(usage).toHaveAttribute("href", "https://example.com/usage");
    expect(usage).toHaveAttribute("target", "_blank");
    expect(usage).toHaveAttribute("rel", "noreferrer");

    fireEvent.keyDown(screen.getByRole("button", { name: "More actions" }), { key: "Enter" });
    const menu = await screen.findByRole("menu");
    const source = within(menu).getByRole("menuitem", {
      name: /^View source ?\(opens in a new tab\)$/,
    });
    expect(source).toHaveAttribute("href", "https://example.com/source");
    expect(source).toHaveAttribute("target", "_blank");
  });
});

describe("Log", () => {
  const snapshot = JSON.stringify({ table: { name: "Production" } }, null, 2);

  it("shows a log whole, with a copy button named after its title", () => {
    render(
      <DetailPage title="Run on Jan 15, 2024">
        <Log title="Error log" description="What was recorded." value="line one" />
      </DetailPage>
    );

    expect(screen.getByRole("heading", { level: 2, name: "Error log" })).toBeVisible();
    expect(screen.getByText("What was recorded.")).toBeVisible();
    expect(screen.getByRole("group", { name: "Error log" })).toHaveTextContent("line one");
    expect(screen.getByRole("button", { name: "Copy error log" })).toBeVisible();
    // An open log has nothing to show or hide.
    expect(screen.queryByRole("button", { name: /^(Show|Hide) / })).not.toBeInTheDocument();
  });

  it("keeps a closed block out of the page until the person opens it", () => {
    render(
      <DetailPage title="Production">
        <Log
          title="Configuration"
          description="Secret values are never included."
          value={snapshot}
          closed
          copyName="JSON"
        />
      </DetailPage>
    );

    expect(screen.getByRole("heading", { level: 2, name: "Configuration" })).toBeVisible();
    expect(screen.getByText("Secret values are never included.")).toBeVisible();
    expect(screen.queryByRole("group", { name: "Configuration" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Copy JSON" })).not.toBeInTheDocument();
    expect(document.body).not.toHaveTextContent('Production"');

    const show = screen.getByRole("button", { name: "Show configuration" });
    expect(show).toHaveAttribute("aria-expanded", "false");
    fireEvent.click(show);

    const block = screen.getByRole("group", { name: "Configuration" });
    expect(block.textContent).toBe(snapshot);
    const hide = screen.getByRole("button", { name: "Hide configuration" });
    expect(hide).toHaveAttribute("aria-expanded", "true");
    expect(screen.queryByRole("button", { name: "Show configuration" })).not.toBeInTheDocument();
    // The button names what is copied in its own case, not the title in lower case.
    expect(screen.getByRole("button", { name: "Copy JSON" })).toHaveTextContent("Copy JSON");
    expect(screen.queryByRole("button", { name: "Copy configuration" })).not.toBeInTheDocument();

    fireEvent.click(hide);
    expect(screen.queryByRole("group", { name: "Configuration" })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Show configuration" })).toBeVisible();
  });

  it("copies the whole text of a closed block once it is open", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText } });
    render(
      <DetailPage title="Production">
        <Log title="Configuration" value={snapshot} closed copyName="JSON" />
      </DetailPage>
    );

    fireEvent.click(screen.getByRole("button", { name: "Show configuration" }));
    fireEvent.click(screen.getByRole("button", { name: "Copy JSON" }));
    expect(writeText).toHaveBeenCalledWith(snapshot);
    expect(await screen.findByRole("button", { name: "Copied" })).toBeVisible();
    expect(screen.getByText("Copied JSON")).toBeInTheDocument();
    vi.unstubAllGlobals();
  });

  it("renders nothing without a value, closed or not", () => {
    render(
      <DetailPage title="Production">
        <Log title="Configuration" value={null} closed copyName="JSON" />
        <Log title="Error log" value="" />
      </DetailPage>
    );

    expect(screen.queryByRole("heading", { level: 2 })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Show configuration" })).not.toBeInTheDocument();
  });

  it("stays between the related lists and the activity, where every log goes", () => {
    render(
      <DetailPage title="Production">
        <Activity events={[{ id: "e1", time: "2024-01-10T00:00:00Z", event: "Created" }]} />
        <Log title="Configuration" value={snapshot} closed copyName="JSON" />
        <Related title="Jobs">{jobsTable(1)}</Related>
        <Facts>
          <Fact label="Size" value="Small" />
        </Facts>
      </DetailPage>
    );

    expect(
      screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
    ).toEqual(["Jobs", "Configuration", "Activity"]);
  });

  it("shows a line under the identity that is read with the status", () => {
    render(
      <DetailPage
        title="Field notes"
        status={{ kind: "ok", label: "Ready" }}
        statusDetail="Paused until Jan 9, 2025. Queries are refused while it is paused."
      />
    );
    expect(
      screen.getByText("Paused until Jan 9, 2025. Queries are refused while it is paused.")
    ).toBeVisible();
  });
});
