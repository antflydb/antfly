import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import {
  CatalogPageSkeleton,
  CodeValue,
  CopyValue,
  CreatePageSkeleton,
  DetailPageSkeleton,
  ListPageSkeleton,
  PageError,
  PageSkeleton,
  SettingsPageSkeleton,
  StatusLabel,
  StepError,
  Unavailable,
} from "./index";

describe("console small pieces", () => {
  it("renders a status as a dot and one word", () => {
    render(<StatusLabel kind="warn" label="Degraded" />);

    const label = screen.getByText("Degraded");
    expect(label).toHaveAttribute("data-status", "warn");
    expect(label.querySelector('[data-slot="status-dot"]')).toHaveAttribute("data-kind", "warn");
  });

  it("shows a value whole in the design system's code block, with a labelled copy button", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    render(<CodeValue value={'{"limit": 10}'} label="Filter" copyName="JSON" />);

    const block = screen.getByRole("group", { name: "Filter" });
    expect(block).toHaveAttribute("data-slot", "code-block-content");
    expect(block.closest('[data-slot="code-block"]')).not.toBeNull();
    expect(block).toHaveTextContent('{"limit": 10}');
    // A long value scrolls, so the block can be reached by keyboard.
    expect(block).toHaveAttribute("tabindex", "0");
    // The one copy control is the button with its words. The block's icon is left out.
    expect(document.querySelector('[data-slot="code-block-copy-button"]')).toBeNull();
    await user.click(screen.getByRole("button", { name: "Copy JSON" }));
    expect(writeText).toHaveBeenCalledWith('{"limit": 10}');
    expect(screen.getByRole("button", { name: "Copied" })).toBeVisible();
  });

  it("copies a value with a control that has a text label", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true });
    render(<CopyValue value="tbl_123" label="Table ID" />);

    expect(screen.getByText("tbl_123").tagName).toBe("CODE");
    await user.click(screen.getByRole("button", { name: "Copy Table ID" }));
    expect(writeText).toHaveBeenCalledWith("tbl_123");
    await waitFor(() => expect(screen.getByRole("status")).toHaveTextContent("Copied Table ID"));
  });

  it("shows an unavailable control disabled and described by its reason", () => {
    render(
      <Unavailable reason="Only administrators can delete an table.">
        <button type="button">Delete table</button>
      </Unavailable>
    );

    const button = screen.getByRole("button", { name: "Delete table" });
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription("Only administrators can delete an table.");
    expect(screen.getByText("Only administrators can delete an table.")).toBeVisible();
  });

  it("shows an error in place with retry and a way back", async () => {
    const user = userEvent.setup();
    const onRetry = vi.fn();
    render(
      <PageError
        title="Unable to load this table"
        message="Request failed"
        onRetry={onRetry}
        back={{ label: "Back to tables", href: "/tables" }}
      />
    );

    expect(screen.getByRole("alert")).toHaveTextContent("Unable to load this table");
    // The button keeps its name, and says which failure it retries.
    expect(screen.getByRole("button", { name: "Retry" })).toHaveAccessibleDescription(
      "Unable to load this table"
    );
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("link", { name: "Back to tables" })).toHaveAttribute("href", "/tables");
  });

  it("has a skeleton for each page type", () => {
    for (const Skeleton of [
      ListPageSkeleton,
      DetailPageSkeleton,
      CreatePageSkeleton,
      SettingsPageSkeleton,
      CatalogPageSkeleton,
      PageSkeleton,
    ]) {
      const { unmount } = render(<Skeleton />);
      expect(screen.getAllByRole("status", { name: "Loading" }).length).toBeGreaterThan(0);
      unmount();
    }
  });

  it("draws only a header before the type of page is known", () => {
    const { container } = render(<PageSkeleton />);
    expect(screen.getAllByRole("status", { name: "Loading" })).toHaveLength(1);
    // No rows of facts or of a table: the page that follows draws its own body.
    expect(container.querySelectorAll(".border-b")).toHaveLength(0);
  });

  it("says what a step could not load, with a retry in place", async () => {
    const user = userEvent.setup();
    const onRetry = vi.fn();
    const { rerender } = render(
      <StepError message="The regions could not be loaded. Try again." onRetry={onRetry} />
    );
    expect(screen.getByRole("alert")).toHaveTextContent(
      "The regions could not be loaded. Try again."
    );
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledTimes(1);
    rerender(<StepError message="Try again." onRetry={onRetry} retrying />);
    expect(screen.getByRole("button", { name: "Retry" })).toBeDisabled();
  });
});
