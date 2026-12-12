import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { formatGeneratorSummary, GeneratorSelector } from "./GeneratorSelector";

vi.mock("@/hooks/use-connections", () => ({
  useConnectedModels: () => ({ providers: [] }),
  liveModelSuggestions: () => ({}),
}));

afterEach(cleanup);

it("shows Apple options without a model selector", () => {
  render(
    <GeneratorSelector
      value={{ provider: "apple", max_tokens: 256 }}
      defaultConfig={{ provider: "apple", max_tokens: 256 }}
      onChange={vi.fn()}
    />
  );
  expect(screen.queryByText("Model")).toBeNull();
  expect(screen.getByText("Temperature")).toBeDefined();
  expect(formatGeneratorSummary({ provider: "apple" })).toBe("Apple (On Device)");
});

it("names every control by a label", () => {
  render(
    <GeneratorSelector
      value={{ provider: "openai", model: "gpt-4o", temperature: 0.2 }}
      defaultConfig={{ provider: "openai", model: "gpt-4o" }}
      onChange={vi.fn()}
    />
  );
  expect(screen.getByLabelText("Provider")).toBeDefined();
  expect(screen.getByLabelText("Model")).toBeDefined();
  expect(screen.getByLabelText("Temperature")).toBeDefined();
  expect(document.body.textContent).not.toMatch(/playground/i);
});

it("names the Cloudflare fields by a label", () => {
  render(
    <GeneratorSelector
      value={{ provider: "cloudflare", model: "m", account_id: "" } as never}
      defaultConfig={{ provider: "cloudflare", model: "m" } as never}
      onChange={vi.fn()}
    />
  );
  expect(screen.getByLabelText("Cloudflare account ID")).toBeDefined();
  expect(screen.getByLabelText(/AI Gateway ID/)).toBeDefined();
});
