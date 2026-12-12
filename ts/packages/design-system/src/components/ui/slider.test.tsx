import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { beforeAll, describe, expect, it } from "vitest";
import { Slider } from "./slider";

beforeAll(() => {
  // The slider measures its thumb, and jsdom has nothing to measure with.
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

describe("Slider", () => {
  it("gives the name of a slider with one thumb to the thumb", () => {
    render(
      <>
        <span id="size">Chunk size</span>
        <Slider aria-labelledby="size" value={[80]} min={20} max={200} />
        <Slider aria-label="Zoom" value={[1]} min={0.5} max={4} />
      </>
    );
    expect(screen.getByRole("slider", { name: "Chunk size" })).toHaveAttribute(
      "aria-valuenow",
      "80"
    );
    expect(screen.getByRole("slider", { name: "Zoom" })).toBeInTheDocument();
  });

  it("keeps the name of a range on the slider, since neither thumb is the whole of it", () => {
    render(<Slider aria-label="Score" value={[1, 5]} min={0} max={10} />);
    expect(document.querySelector('[data-slot="slider"]')).toHaveAttribute("aria-label", "Score");
    for (const thumb of screen.getAllByRole("slider")) {
      expect(thumb).not.toHaveAttribute("aria-label", "Score");
    }
  });
});
