import { act, cleanup, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { DENSITIES, setDensity, useApplyDensity, useDensity } from "./use-density";

beforeEach(() => {
  localStorage.clear();
  setDensity("default");
});
afterEach(cleanup);

describe("density", () => {
  it("offers the default first, then compact and comfortable", () => {
    expect(DENSITIES.map((entry) => entry.label)).toEqual(["Default", "Compact", "Comfortable"]);
  });

  it("is applied to the page and kept in this browser when it is set", () => {
    const { result } = renderHook(() => useDensity());
    expect(result.current.density).toBe("default");
    act(() => result.current.setDensity("compact"));
    expect(result.current.density).toBe("compact");
    expect(document.documentElement.getAttribute("data-density")).toBe("compact");
    expect(localStorage.getItem("antfarm-data-density")).toBe("compact");
    act(() => result.current.setDensity("default"));
    expect(document.documentElement.hasAttribute("data-density")).toBe(false);
  });

  it("is one value for the page that sets it and the shell that applies it", () => {
    const page = renderHook(() => useDensity());
    const shell = renderHook(() => {
      useApplyDensity();
      return useDensity();
    });
    act(() => page.result.current.setDensity("comfortable"));
    expect(shell.result.current.density).toBe("comfortable");
    expect(document.documentElement.getAttribute("data-density")).toBe("comfortable");
  });
});
