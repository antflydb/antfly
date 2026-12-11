import type { QueryHit, QueryResult } from "@antfly/sdk";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { useState } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { type ResultOrder, resultFields } from "@/lib/search";
import { FieldValue } from "./field-value";
import { ResultRefine, SearchResultBody } from "./search-results";
import nativeResponse from "./testdata/microsoft-page-fifteen.json";

// The warnings about a source are asked for only where the server offers them.
vi.mock("@/hooks/use-api-config", () => ({ useApi: () => ({}) }));

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function resultOf(hits: QueryHit[], more: Partial<QueryResult> = {}): QueryResult {
  return {
    hits: { total: { value: hits.length, relation: "exact" }, hits },
    took: 3,
    ...more,
  } as QueryResult;
}

function draw(
  result: QueryResult,
  view: "list" | "table" = "list",
  text = "",
  more: { order?: ResultOrder; traceAsked?: boolean } = {}
) {
  return render(
    <SearchResultBody
      table="docs"
      result={result}
      view={view}
      searchText={text}
      fields={resultFields(result)}
      order={more.order ?? "returned"}
      traceAsked={more.traceAsked ?? false}
    />
  );
}

const ARTICLES: QueryHit[] = [
  { _id: "b-2", _score: 0.5, _source: { title: "Second", words: 12, tags: ["a", "b"] } },
  { _id: "a-1", _score: 0.0164, _source: { title: "First", words: 7 } },
];

describe("a result from a Microsoft source", () => {
  const original = nativeResponse.responses[0].hits.hits[0];
  const withUri = (uri: string, path?: string) =>
    ({
      ...original,
      _source: {
        ...original._source,
        source: { ...original._source.source, uri, ...(path ? { path } : {}) },
      },
    }) as QueryHit;

  it("shows the passage that matched and the link that opens the document", () => {
    draw(resultOf([original as QueryHit]), "list", "orbitalquartz fifteenthpage");
    expect(screen.getByText("page-fifteen.pdf (PDF)")).toBeTruthy();
    expect(screen.getByText(/orbitalquartz fifteenthpage/)).toBeTruthy();
    expect(screen.getByText("team › Documents › page-fifteen.pdf")).toBeTruthy();
    const link = screen.getByRole("link", { name: "Open in SharePoint" });
    expect(link.getAttribute("href")).toBe(
      "https://contoso.sharepoint.com/sites/team/Documents/page-fifteen.pdf"
    );
  });

  it("names a OneDrive document and where it is", () => {
    const uri = "https://contoso-my.sharepoint.com/personal/jamie/Documents/page-fifteen.pdf";
    draw(resultOf([withUri(uri)]), "list", "orbitalquartz");
    expect(screen.getByRole("link", { name: "Open in OneDrive" }).getAttribute("href")).toBe(uri);
    expect(screen.getByText("OneDrive › Documents › page-fifteen.pdf")).toBeTruthy();
  });

  it("opens the Office viewer at the document and shows the indexed path", () => {
    const uri =
      "https://contoso.sharepoint.com/sites/team/_layouts/15/Doc.aspx?sourcedoc=%7B11111111-1111-4111-8111-111111111111%7D";
    draw(resultOf([withUri(uri, "Folder/Plan.docx")]));
    expect(screen.getByRole("link", { name: "Open in SharePoint" }).getAttribute("href")).toBe(uri);
    expect(screen.getByText("team › Folder › Plan.docx")).toBeTruthy();
  });

  it.each([
    "https://contoso.sharepoint.com/sites/team/_layouts/15/Doc.aspx",
    "javascript:alert(1)",
    "https://contoso.sharepoint.com.evil.test/report.pdf",
    "https://contoso.sharepoint.com/_layouts/15/download.aspx?secret=capability",
    "https://contoso.sharepoint.com/report.pdf?access_token=secret",
    "https://user:secret@contoso.sharepoint.com/report.pdf",
  ])("offers no link for %s", (uri) => {
    draw(resultOf([withUri(uri)]));
    expect(screen.queryByRole("link", { name: "Open in SharePoint" })).toBeNull();
  });
});

describe("the list view", () => {
  it("shows each document's key, score and first text, in the order returned", () => {
    draw(resultOf(ARTICLES));
    const rows = within(screen.getByRole("list", { name: "Results" })).getAllByRole("listitem");
    expect(rows).toHaveLength(2);
    expect(within(rows[0] as HTMLElement).getByText("b-2")).toBeTruthy();
    expect(within(rows[0] as HTMLElement).getByText("Score 0.5000")).toBeTruthy();
    expect(within(rows[0] as HTMLElement).getByText("Second")).toBeTruthy();
    expect(within(rows[1] as HTMLElement).getByText("Score 0.0164")).toBeTruthy();
  });

  it("shows a score of zero", () => {
    draw(resultOf([{ _id: "z", _score: 0, _source: { title: "Zero" } }]));
    expect(screen.getByText("Score 0.0000")).toBeTruthy();
  });

  it("opens and closes the fields of every document", () => {
    draw(resultOf(ARTICLES));
    expect(screen.queryByText("words")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Open all results" }));
    expect(screen.getAllByText("words")).toHaveLength(2);
    expect(screen.getByText("12")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Close all results" }));
    expect(screen.queryByText("words")).toBeNull();
  });
});

describe("the table view", () => {
  it("has a column for the key, the score and every field", () => {
    draw(resultOf(ARTICLES), "table");
    const table = screen.getByRole("table", { name: "Results" });
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent)
    ).toEqual(["Document", "Score", "tags", "title", "words"]);
    expect(within(table).getByText("First")).toBeTruthy();
  });
});

describe("the trace", () => {
  it("is shown under the documents, or said to be missing when it was asked for", () => {
    draw(resultOf(ARTICLES, { profile: { shards: { total: 1 } } } as Partial<QueryResult>));
    expect(screen.getByRole("list", { name: "Results" })).toBeTruthy();
    expect(screen.getByRole("group", { name: "Trace" }).textContent).toContain('"total": 1');
    cleanup();
    draw(resultOf(ARTICLES), "list", "", { traceAsked: true });
    expect(screen.getByText("The server returned no trace for this search.")).toBeTruthy();
    cleanup();
    draw(resultOf(ARTICLES));
    expect(screen.queryByRole("heading", { name: "Trace" })).toBeNull();
  });
});

describe("the order", () => {
  it("shows the best match first by relevance", () => {
    draw(resultOf([...ARTICLES].reverse()), "list", "", { order: "relevance" });
    const rows = within(screen.getByRole("list", { name: "Results" })).getAllByRole("listitem");
    expect(within(rows[0] as HTMLElement).getByText("b-2")).toBeTruthy();
  });
});

describe("visible fields", () => {
  function Refine({ fields }: { fields: string[] }) {
    const [hidden, setHidden] = useState<Set<string>>(new Set());
    const [order, setOrder] = useState<ResultOrder>("relevance");
    return (
      <>
        <ResultRefine
          fields={fields}
          hidden={hidden}
          onHiddenChange={setHidden}
          order={order}
          onOrderChange={setOrder}
        />
        <p>{`Hidden: ${[...hidden].join(", ")}`}</p>
      </>
    );
  }

  it("counts the fields shown, and a field a later result adds is shown", () => {
    const { rerender } = render(<Refine fields={["tags", "title"]} />);
    expect(screen.getByRole("combobox", { name: "Visible fields" }).textContent).toContain(
      "2 of 2 fields"
    );
    rerender(<Refine fields={["tags", "title", "words"]} />);
    expect(screen.getByRole("combobox", { name: "Visible fields" }).textContent).toContain(
      "3 of 3 fields"
    );
  });
});

describe("a field's value", () => {
  it("shows a short list as badges", () => {
    render(<FieldValue field="tags" value={["a", "b"]} />);
    const list = screen.getByRole("list", { name: "tags" });
    expect(
      within(list)
        .getAllByRole("listitem")
        .map((item) => item.textContent)
    ).toEqual(["a", "b"]);
  });

  it("opens a large object as highlighted JSON", () => {
    const value = Object.fromEntries(
      Array.from({ length: 6 }, (_value, index) => [`key${index}`, `value ${index}`])
    );
    render(<FieldValue field="meta" value={value} />);
    expect(screen.queryByText(/"key0"/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Object with 6 fields in meta" }));
    expect(screen.getByText(/"key0"/)).toBeTruthy();
  });

  it("makes every control of a value at least 24 pixels tall", () => {
    const meta = Object.fromEntries(
      Array.from({ length: 6 }, (_value, index) => [`key${index}`, `value ${index}`])
    );
    render(
      <>
        <FieldValue field="meta" value={meta} />
        <FieldValue field="body" value={"word ".repeat(60)} />
        <FieldValue field="url" value="https://example.com/page" />
      </>
    );
    const tall = (element: HTMLElement) =>
      element.className.split(/\s+/).some((name) => name === "min-h-6" || name === "leading-6");
    expect(tall(screen.getByRole("button", { name: "Object with 6 fields in meta" }))).toBe(true);
    expect(tall(screen.getByRole("button", { name: "Show more of body" }))).toBe(true);
    expect(tall(screen.getByRole("link", { name: "https://example.com/page" }))).toBe(true);
  });

  it("shows a small object inline", () => {
    render(<FieldValue field="author" value={{ name: "Ada", year: 1843 }} />);
    expect(screen.getByText("name")).toBeTruthy();
    expect(screen.getByText("Ada")).toBeTruthy();
  });
});

describe("aggregations", () => {
  it("draws buckets as a chart and lists measures", () => {
    draw(
      resultOf(ARTICLES, {
        aggregations: {
          by_tag: { buckets: [{ key: "a", doc_count: 2 }] },
          length: { count: 2, min: 7, max: 12, sum: 19, avg: 9.5 },
        },
      } as Partial<QueryResult>)
    );
    expect(screen.getByText("by_tag")).toBeTruthy();
    expect(screen.getByText("Documents in each bucket")).toBeTruthy();
    const measures = screen.getByRole("table", { name: "Measures" });
    expect(within(measures).getByText("Average")).toBeTruthy();
    expect(within(measures).getByText("9.5")).toBeTruthy();
  });
});
