import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { EntryShell } from "./index";

describe("EntryShell", () => {
  it("shows the product name and the page, and nothing about an account without one", () => {
    render(
      <EntryShell product="Antfarm">
        <h1>Sign in to Antfly</h1>
      </EntryShell>
    );

    expect(screen.getByRole("banner")).toHaveTextContent("Antfarm");
    expect(screen.getByRole("main")).toContainElement(
      screen.getByRole("heading", { name: "Sign in to Antfly" })
    );
    expect(screen.queryByRole("button")).toBeNull();
    expect(screen.queryByRole("navigation")).toBeNull();
  });

  it("hides the mark from assistive technology", () => {
    render(
      <EntryShell product="Antfarm" mark={<svg data-testid="mark" />}>
        {null}
      </EntryShell>
    );

    expect(screen.getByTestId("mark").parentElement).toHaveAttribute("aria-hidden", "true");
  });

  it("names the signed-in account and offers Sign out", async () => {
    const user = userEvent.setup();
    const onSignOut = vi.fn();
    render(
      <EntryShell product="Antfly Cloud" account="ada@example.com" onSignOut={onSignOut}>
        {null}
      </EntryShell>
    );

    expect(screen.getByRole("banner")).toHaveTextContent("ada@example.com");
    await user.click(screen.getByRole("button", { name: "Sign out" }));
    expect(onSignOut).toHaveBeenCalledTimes(1);
  });
});
