import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { type DrawingChoice, edgePaths, GraphDrawing, nodePositions } from "./graph-drawing";

afterEach(cleanup);
beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

const tones = {
  person: { label: "person", fill: "fill-chart-1", swatch: "bg-chart-1" },
  place: { label: "place", fill: "fill-chart-3", swatch: "bg-chart-3" },
  unnamed: { label: "", fill: "fill-chart-2", swatch: "bg-chart-2" },
};
const nodes = [
  {
    id: "a",
    name: "Ada Lovelace",
    note: "person",
    tone: "person",
    title: "Ada",
    action: "Choose Ada",
  },
  { id: "b", name: "London", tone: "place", title: "London", action: "Choose London" },
];
const edges = [
  {
    id: "e1",
    source: "a",
    target: "b",
    name: "lived_in",
    title: "lived_in",
    action: "Choose lived_in",
  },
  { id: "e2", source: "a", target: "a", name: "self", title: "self", action: "Choose self" },
];

function draw(chosen: DrawingChoice = null, nameEdges = false) {
  const onChoose = vi.fn();
  const view = render(
    <GraphDrawing
      label="Graph"
      nodes={nodes}
      edges={edges}
      tones={tones}
      chosen={chosen}
      onChoose={onChoose}
      nameEdges={nameEdges}
    />
  );
  return { onChoose, view };
}

describe("GraphDrawing", () => {
  it("chooses nodes and edges by pointer and keyboard", () => {
    const { onChoose } = draw();
    fireEvent.click(screen.getByRole("button", { name: "Choose London" }));
    fireEvent.keyDown(screen.getByRole("button", { name: "Choose lived_in" }), { key: "Enter" });
    expect(onChoose.mock.calls).toEqual([
      [{ kind: "node", id: "b" }],
      [{ kind: "edge", id: "e1" }],
    ]);
  });

  it("marks the chosen node or edge as pressed", () => {
    draw({ kind: "edge", id: "e1" });
    expect(
      screen.getByRole("button", { name: "Choose lived_in" }).getAttribute("aria-pressed")
    ).toBe("true");
    expect(screen.getByRole("button", { name: "Choose Ada" }).getAttribute("aria-pressed")).toBe(
      "false"
    );
  });

  it("names edges and notes nodes only when asked, and lists the tones drawn", () => {
    const { view } = draw(null, true);
    expect(screen.getByText("lived_in", { selector: "text" })).toBeTruthy();
    expect(screen.getByText("person", { selector: "text" })).toBeTruthy();
    const legend = screen.getByRole("list", { name: "Legend" });
    expect(legend.textContent).toContain("person");
    expect(legend.textContent).toContain("place");
    view.unmount();
    draw(null, false);
    expect(screen.queryByText("lived_in", { selector: "text" })).toBeNull();
  });

  it("keeps its zoom and where it was moved to when nodes change, until it is reset", () => {
    const { view } = draw();
    const svg = () => screen.getByRole("img", { name: "Graph" });
    const start = svg().getAttribute("viewBox");
    fireEvent.click(screen.getByRole("button", { name: "Move right" }));
    const moved = svg().getAttribute("viewBox");
    expect(moved).not.toBe(start);
    view.rerender(
      <GraphDrawing
        label="Graph"
        nodes={[
          ...nodes,
          { id: "c", name: "Paris", tone: "place", title: "Paris", action: "Choose Paris" },
        ]}
        edges={edges}
        tones={tones}
        chosen={{ kind: "node", id: "c" }}
        onChoose={() => {}}
      />
    );
    expect(svg().getAttribute("viewBox")).toBe(moved);
    fireEvent.click(screen.getByRole("button", { name: "Reset drawing" }));
    expect(svg().getAttribute("viewBox")).toBe(start);
  });
});

describe("drawing geometry", () => {
  it("puts one node in the middle and several on a circle", () => {
    expect(nodePositions(["a"]).get("a")).toEqual({ x: 400, y: 210 });
    const two = nodePositions(["a", "b"]);
    expect(two.get("a")?.x).toBeCloseTo(710);
    expect(two.get("b")?.x).toBeCloseTo(90);
  });

  it("curves parallel edges apart, loops an edge to itself and skips undrawn ends", () => {
    const positions = nodePositions(["a", "b"]);
    const paths = edgePaths(
      [
        { source: "a", target: "b" },
        { source: "a", target: "b" },
        { source: "a", target: "a" },
        { source: "a", target: "z" },
      ],
      positions
    );
    expect(paths[0]?.path).not.toBe(paths[1]?.path);
    expect(paths[2]?.path.startsWith("M 720")).toBe(true);
    expect(paths[2]?.middle.y).toBeLessThan(210);
    expect(paths[3]).toBeNull();
  });
});
