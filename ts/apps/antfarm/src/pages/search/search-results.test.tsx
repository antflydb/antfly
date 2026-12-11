import type { QueryHit, QueryResult } from "@antfly/sdk";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { SearchResultViews } from "./search-results";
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

function draw(result: QueryResult, view: "list" | "table" | "json" | "trace" = "list", text = "") {
  return render(<SearchResultViews table="docs" result={result} view={view} searchText={text} />);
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

describe("the JSON and trace views", () => {
  it("shows the answer as JSON", () => {
    draw(resultOf(ARTICLES), "json");
    expect(screen.getByRole("group", { name: "Result" }).textContent).toContain('"_id": "b-2"');
    expect(screen.getByRole("button", { name: "Copy JSON" })).toBeTruthy();
  });

  it("shows the trace, or says the search was run without one", () => {
    draw(
      resultOf(ARTICLES, { profile: { shards: { total: 1 } } } as Partial<QueryResult>),
      "trace"
    );
    expect(screen.getByRole("group", { name: "Trace" }).textContent).toContain('"total": 1');
    cleanup();
    draw(resultOf(ARTICLES), "trace");
    expect(screen.getByText(/This search was run without a trace/)).toBeTruthy();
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

describe("export", () => {
  it("hands the browser the results as CSV and as JSON", async () => {
    const blobs: Blob[] = [];
    vi.stubGlobal("URL", {
      ...URL,
      createObjectURL: (blob: Blob) => {
        blobs.push(blob);
        return "blob:results";
      },
      revokeObjectURL: () => {},
    });
    const click = vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(() => {});
    draw(resultOf(ARTICLES));
    fireEvent.click(screen.getByRole("button", { name: "Export results as CSV" }));
    fireEvent.click(screen.getByRole("button", { name: "Export results as JSON" }));
    expect(click).toHaveBeenCalledTimes(2);
    expect(await (blobs[0] as Blob).text()).toBe(
      '_id,_score,tags,title,words\n"b-2",0.5,"[""a"",""b""]","Second","12"\n"a-1",0.0164,,"First","7"'
    );
    expect(JSON.parse(await (blobs[1] as Blob).text()).hits.hits).toHaveLength(2);
    vi.unstubAllGlobals();
  });
});
