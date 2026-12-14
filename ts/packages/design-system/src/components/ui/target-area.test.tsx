import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { TARGET_AREA } from "@/lib/target-area";
import { Checkbox } from "./checkbox";
import { RadioGroup, RadioGroupItem } from "./radio-group";
import { Slider } from "./slider";
import { Switch } from "./switch";

beforeAll(() => {
  vi.stubGlobal(
    "ResizeObserver",
    class ResizeObserver {
      observe() {}
      unobserve() {}
      disconnect() {}
    }
  );
});

describe("controls drawn smaller than the least target size", () => {
  it("names an area of 24 by 24 pixels centered on the control", () => {
    expect(TARGET_AREA.split(" ")).toEqual(
      expect.arrayContaining([
        "relative",
        "after:absolute",
        "after:size-6",
        "after:top-1/2",
        "after:left-1/2",
        "after:-translate-x-1/2",
        "after:-translate-y-1/2",
      ])
    );
  });

  it("gives a checkbox, a radio item, a switch and a slider's thumb that area", () => {
    render(
      <>
        <Checkbox aria-label="Keep" />
        <RadioGroup aria-label="Size">
          <RadioGroupItem value="small" aria-label="Small" />
        </RadioGroup>
        <Switch aria-label="Enabled" />
        <Slider aria-label="Limit" defaultValue={[5]} max={10} />
      </>
    );
    for (const control of [
      screen.getByRole("checkbox", { name: "Keep" }),
      screen.getByRole("radio", { name: "Small" }),
      screen.getByRole("switch", { name: "Enabled" }),
      screen.getByRole("slider", { name: "Limit" }),
    ]) {
      expect(control).toHaveClass("relative", "after:absolute", "after:size-6");
    }
  });
});
