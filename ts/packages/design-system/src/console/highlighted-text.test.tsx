import "@testing-library/jest-dom/vitest";
import { render, screen, within } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { HighlightedText } from "./index";

const text = "Ada wrote to Grace from London.";
const spans = () => document.querySelectorAll('[data-slot="highlighted-span"]');

describe("HighlightedText", () => {
  it("marks each span with its number, and leaves the text whole", () => {
    render(
      <HighlightedText
        text={text}
        noun="chunk"
        spans={[
          { start: 0, end: 13 },
          { start: 13, end: 31 },
        ]}
      />
    );
    expect(spans()).toHaveLength(2);
    expect(spans()[0]).toHaveTextContent("chunk 1Ada wrote to");
    expect(spans()[1]).toHaveTextContent("chunk 2Grace from London.");
    const figure = document.querySelector('[data-slot="highlighted-text"]') as HTMLElement;
    expect(figure.querySelector("p")?.textContent?.replace(/chunk \d/g, "")).toBe(text);
  });

  it("tells neighbors apart by two tints from the chart colors, and says so in words", () => {
    render(
      <HighlightedText
        text={text}
        noun="chunk"
        spans={[
          { start: 0, end: 4 },
          { start: 4, end: 13 },
          { start: 13, end: 31 },
        ]}
      />
    );
    const tints = [...spans()].map((span) => span.className.match(/bg-chart-\d\/\d+/)?.[0]);
    expect(tints[0]).not.toBe(tints[1]);
    expect(tints[2]).toBe(tints[0]);
    expect(screen.getByText("Each band is one chunk, numbered in order.")).toBeVisible();
    // No color is written on the element: the tints are the theme's, in light and in dark.
    expect(document.querySelector("[style]")).toBeNull();
  });

  it("colors labelled spans by kind, and lists each kind with the numbers of its spans", () => {
    render(
      <HighlightedText
        text={text}
        noun="entity"
        spans={[
          { start: 0, end: 3, label: "Person" },
          { start: 13, end: 18, label: "Person" },
          { start: 24, end: 30, label: "Place" },
        ]}
      />
    );
    const [ada, grace, london] = [...spans()] as [Element, Element, Element];
    expect(ada).toHaveTextContent("Person, entity 1Ada");
    const tint = (span: Element) => span.className.match(/bg-chart-\d/)?.[0];
    expect(tint(grace)).toBe(tint(ada));
    expect(tint(london)).not.toBe(tint(ada));
    const legend = within(screen.getByRole("list", { name: "Legend" })).getAllByRole("listitem");
    expect(legend.map((item) => item.textContent)).toEqual(["Person1, 2", "Place3"]);
    // The text between the spans is still there.
    expect(document.querySelector("p")).toHaveTextContent("wrote to");
  });

  it("orders the spans, cuts one that starts inside an earlier one, and drops an empty one", () => {
    render(
      <HighlightedText
        text="abcdefghij"
        noun="chunk"
        spans={[
          { start: 4, end: 8 },
          { start: 0, end: 6 },
          { start: 8, end: 8 },
          { start: 9, end: 40 },
        ]}
      />
    );
    expect([...spans()].map((span) => span.textContent)).toEqual([
      "chunk 1abcdef",
      "chunk 2gh",
      "chunk 3j",
    ]);
  });

  it("keeps the text between spans apart from the spans when React tells children apart", () => {
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    render(
      <HighlightedText
        text={text}
        noun="entity"
        spans={[
          { start: 0, end: 3, label: "person" },
          { start: 13, end: 18, label: "person" },
          { start: 24, end: 30, label: "place" },
        ]}
      />
    );
    expect(spans()).toHaveLength(3);
    expect(error).not.toHaveBeenCalled();
    error.mockRestore();
  });
});
