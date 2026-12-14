import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { SidebarProvider } from "./sidebar";
import { SidebarSwitcher, SidebarSwitcherTrigger } from "./sidebar-switcher";

function trigger(props: Partial<React.ComponentProps<typeof SidebarSwitcherTrigger>> = {}) {
  render(
    <SidebarProvider>
      <SidebarSwitcher>
        <SidebarSwitcherTrigger label="orders" icon={<span data-testid="dot" />} {...props} />
      </SidebarSwitcher>
    </SidebarProvider>
  );
  const button = screen.getByRole("button", { name: "orders" });
  const box = screen.getByTestId("dot").parentElement as HTMLElement;
  return { button, box };
}

describe("SidebarSwitcherTrigger", () => {
  it("is the tall row with a square icon box unless told otherwise", () => {
    const { button, box } = trigger();
    expect(button).toHaveAttribute("data-size", "lg");
    expect(button).toHaveClass("h-12");
    expect(box).toHaveClass("min-w-8", "h-8");
  });

  it("is the height of a sidebar item at the default size, with the icon at its own size", () => {
    const { button, box } = trigger({ size: "default" });
    expect(button).toHaveAttribute("data-size", "default");
    expect(button).toHaveClass("h-8");
    expect(button).not.toHaveClass("h-12");
    // A status dot sits beside the label and is given no box.
    expect(box).not.toHaveClass("min-w-8");
    expect(box).not.toHaveClass("h-8");
  });

  it("lets either size choose its icon box", () => {
    expect(trigger({ size: "lg", iconBox: "content" }).box).not.toHaveClass("min-w-8");
  });

  it("keeps the square box at the default size when asked", () => {
    expect(trigger({ size: "default", iconBox: "fixed" }).box).toHaveClass("min-w-8", "h-8");
  });

  it("has no icon box without an icon", () => {
    render(
      <SidebarProvider>
        <SidebarSwitcher>
          <SidebarSwitcherTrigger label="orders" />
        </SidebarSwitcher>
      </SidebarProvider>
    );
    expect(document.querySelector("[data-slot=sidebar-switcher-icon]")).toBeNull();
  });
});
