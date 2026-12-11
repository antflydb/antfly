import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";

const css = readFileSync(resolve(__dirname, "dashboard.css"), "utf8");

/** The body of each `@media (prefers-reduced-motion: reduce)` block in the file. */
function reducedMotionBlocks(source: string): string[] {
  const blocks: string[] = [];
  const marker = "@media (prefers-reduced-motion: reduce)";
  let at = source.indexOf(marker);
  while (at !== -1) {
    const open = source.indexOf("{", at);
    let depth = 0;
    let end = open;
    for (; end < source.length; end += 1) {
      if (source[end] === "{") depth += 1;
      if (source[end] === "}") depth -= 1;
      if (depth === 0) break;
    }
    blocks.push(source.slice(open + 1, end));
    at = source.indexOf(marker, end);
  }
  return blocks;
}

describe("dashboard.css", () => {
  it("stops motion on a console page, and in what it opens outside its own element, for a person who asks for less", () => {
    const blocks = reducedMotionBlocks(css);
    expect(blocks).toHaveLength(1);
    const block = blocks[0] ?? "";
    for (const selector of [
      "html:has(.af-dashboard)",
      "body:has(.af-dashboard) *",
      "body:has(.af-dashboard) *::before",
      "body:has(.af-dashboard) *::after",
    ]) {
      expect(block).toContain(selector);
    }
    expect(block).toMatch(/animation-duration:\s*0\.01ms/);
    expect(block).toMatch(/animation-iteration-count:\s*1/);
    expect(block).toMatch(/transition-duration:\s*0\.01ms/);
    expect(block).toMatch(/scroll-behavior:\s*auto/);
    // Outside the layers, so a utility in a layer does not win over it.
    const before = css.slice(0, css.indexOf("@media (prefers-reduced-motion: reduce)"));
    const opened = (before.match(/\{/g) ?? []).length;
    const closed = (before.match(/\}/g) ?? []).length;
    expect(opened).toBe(closed);
  });
});
