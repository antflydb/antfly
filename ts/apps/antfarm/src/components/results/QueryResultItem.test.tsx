/**
 * Unit tests for QueryResultItem component
 *
 * Tests verify that:
 * - Score is displayed without star ratings
 * - Score label "Score:" is shown instead of star icon
 * - Tooltip indicator (cursor-help) is present for score explanation
 */

import type { QueryHit } from "@antfly/sdk";
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import QueryResultItem from "./QueryResultItem";
import nativeResponse from "./testdata/microsoft-page-fifteen.json";

afterEach(cleanup);

describe("QueryResultItem", () => {
  it("shows the real native page-15 match and its SharePoint browser link", () => {
    const hit = nativeResponse.responses[0].hits.hits[0] as QueryHit;
    render(
      <QueryResultItem
        hit={hit}
        index={0}
        isExpanded={false}
        onToggle={() => undefined}
        searchText="orbitalquartz fifteenthpage"
      />
    );
    expect(screen.getAllByText("page-fifteen.pdf").length).toBeGreaterThan(0);
    expect(screen.getByText(/orbitalquartz fifteenthpage/)).toBeTruthy();
    expect(screen.queryByText("No preview available")).toBeNull();
    expect(screen.getByText("PDF")).toBeTruthy();
    expect(screen.getByText("team › Documents › page-fifteen.pdf")).toBeTruthy();
    const link = screen.getByRole("link", { name: "Open in SharePoint" });
    expect(link.getAttribute("href")).toBe(
      "https://contoso.sharepoint.com/sites/team/Documents/page-fifteen.pdf"
    );
    expect(link.closest("button")).toBeNull();
  });

  it("labels a business OneDrive browser link and its document location", () => {
    const original = nativeResponse.responses[0].hits.hits[0];
    const uri = "https://contoso-my.sharepoint.com/personal/jamie/Documents/page-fifteen.pdf";
    const hit = {
      ...original,
      _source: { ...original._source, source: { ...original._source.source, uri } },
    } as QueryHit;
    render(
      <QueryResultItem
        hit={hit}
        index={0}
        isExpanded={false}
        onToggle={() => undefined}
        searchText="orbitalquartz"
      />
    );
    expect(screen.getByRole("link", { name: "Open in OneDrive" }).getAttribute("href")).toBe(uri);
    expect(screen.getByText("OneDrive › Documents › page-fifteen.pdf")).toBeTruthy();
  });

  it("opens the Office viewer at the document and displays the indexed path", () => {
    const original = nativeResponse.responses[0].hits.hits[0];
    const uri =
      "https://contoso.sharepoint.com/sites/team/_layouts/15/Doc.aspx?sourcedoc=%7B11111111-1111-4111-8111-111111111111%7D";
    const hit = {
      ...original,
      _source: {
        ...original._source,
        source: { ...original._source.source, uri, path: "Folder/Plan.docx" },
      },
    } as QueryHit;
    render(<QueryResultItem hit={hit} index={0} isExpanded={false} onToggle={() => undefined} />);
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
  ])("does not offer a browser Open action for %s", (uri) => {
    const original = nativeResponse.responses[0].hits.hits[0];
    const hit = {
      ...original,
      _source: { ...original._source, source: { ...original._source.source, uri } },
    } as QueryHit;
    render(<QueryResultItem hit={hit} index={0} isExpanded={false} onToggle={() => undefined} />);
    expect(screen.queryByRole("link", { name: "Open in SharePoint" })).toBeNull();
  });
  const mockHit = {
    _id: "test-doc-1",
    _source: {
      title: "Test Document",
      content: "This is test content",
    },
    _score: 0.0164,
  };

  it("should display score value without stars", () => {
    render(
      <QueryResultItem hit={mockHit} index={0} isExpanded={false} onToggle={() => undefined} />
    );

    // Score should be displayed
    const scoreElement = screen.getByText("0.0164");
    expect(scoreElement).toBeTruthy();

    // Stars should NOT be present (we removed them)
    // The old implementation had 5 stars with fill-yellow-400 class
    const stars = document.querySelectorAll('[class*="fill-yellow"]');
    expect(stars.length).toBe(0);
  });

  it("should display score label instead of star icon", () => {
    render(
      <QueryResultItem hit={mockHit} index={0} isExpanded={false} onToggle={() => undefined} />
    );

    // Should have "Score:" labels (in badge and expanded view)
    const scoreLabels = screen.getAllByText("Score:");
    expect(scoreLabels.length).toBeGreaterThan(0);
  });

  it("should have tooltip container with cursor-help for score", () => {
    render(
      <QueryResultItem hit={mockHit} index={0} isExpanded={false} onToggle={() => undefined} />
    );

    // The badge should have cursor-help class indicating tooltip presence
    const tooltipElements = document.querySelectorAll('[class*="cursor-help"]');
    expect(tooltipElements.length).toBeGreaterThan(0);
  });

  it("should display score section even when score is zero", () => {
    const hitWithZeroScore = {
      _id: "test-doc-2",
      _score: 0,
      _source: { title: "Zero Score" },
    };

    render(
      <QueryResultItem
        hit={hitWithZeroScore}
        index={0}
        isExpanded={false}
        onToggle={() => undefined}
      />
    );

    // Score 0 should still be displayed
    const scoreElement = screen.getByText("0.0000");
    expect(scoreElement).toBeTruthy();
  });
});
