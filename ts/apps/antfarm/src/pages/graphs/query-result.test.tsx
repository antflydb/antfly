import type { GraphValue } from "@antfly/sdk";
import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import type { GraphQueryAnswer } from "@/lib/graph-query";
import { QueryRows } from "./query-result";

afterEach(cleanup);

it("makes a value that opens at least 24 pixels tall", () => {
  const list = { type: "list", value: [] } as unknown as GraphValue;
  const result = { columns: ["items"], rows: [[list]] } as unknown as GraphQueryAnswer;
  render(<QueryRows result={result} onOpen={vi.fn()} />);
  const open = screen.getByRole("button", { name: "[]" });
  expect(open.className.split(/\s+/)).toContain("min-h-6");
});
