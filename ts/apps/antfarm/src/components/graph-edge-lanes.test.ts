import { expect, it } from "vitest";
import { edgeLanes } from "./graph-edge-lanes";

it("assigns encounter-order lanes across reverse edges, loops and unusual identities", () => {
  const edges = [
    ["a", "b"],
    ["b", "a"],
    ["a", "a"],
    ["a", "b"],
    ["a", "a"],
    ["a|b", 'c"'],
  ].map(([source, target]) => ({ source: source as string, target: target as string }));
  const lanes = edgeLanes(edges);
  expect(lanes.map(({ lane, count }) => [lane, count])).toEqual([
    [0, 3],
    [1, 3],
    [0, 2],
    [2, 3],
    [1, 2],
    [0, 1],
  ]);
  expect(lanes[0].direction).toBe(-lanes[1].direction);
  expect(edgeLanes([])).toEqual([]);
});
