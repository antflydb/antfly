import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type ConsoleLinkProps, ConsoleProvider } from "@/console/provider";
import { Sidebar, SidebarContent, SidebarProvider, SidebarTrigger } from "./sidebar";

function Anchor({ href, ...props }: ConsoleLinkProps) {
  return <a href={href} {...props} />;
}

function Shell({ pathname }: { pathname: string }) {
  return (
    <ConsoleProvider Link={Anchor} navigate={() => {}} pathname={pathname}>
      <SidebarProvider>
        <Sidebar>
          <SidebarContent>
            <a href="/secrets" onClick={(event) => event.preventDefault()}>
              Secrets
            </a>
            <button type="button">Switch table</button>
          </SidebarContent>
        </Sidebar>
        <SidebarTrigger />
      </SidebarProvider>
    </ConsoleProvider>
  );
}

function open() {
  fireEvent.click(screen.getByRole("button", { name: "Toggle Sidebar" }));
  expect(screen.getByRole("dialog")).toBeInTheDocument();
}

describe("Sidebar at phone width", () => {
  const width = window.innerWidth;
  beforeEach(() => {
    window.innerWidth = 390;
    vi.stubGlobal("matchMedia", () => ({
      matches: true,
      addEventListener: () => {},
      removeEventListener: () => {},
    }));
  });
  afterEach(() => {
    window.innerWidth = width;
    vi.unstubAllGlobals();
  });

  it("closes the sheet when a link in it is followed", () => {
    render(<Shell pathname="/" />);
    open();
    fireEvent.click(screen.getByRole("link", { name: "Secrets" }));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });

  it("keeps the sheet open for a press that opens the link in another tab", () => {
    render(<Shell pathname="/" />);
    open();
    fireEvent.click(screen.getByRole("link", { name: "Secrets" }), { metaKey: true });
    expect(screen.getByRole("dialog")).toBeInTheDocument();
  });

  it("keeps the sheet open for a press on a control that is not a link", () => {
    render(<Shell pathname="/" />);
    open();
    fireEvent.click(screen.getByRole("button", { name: "Switch table" }));
    expect(screen.getByRole("dialog")).toBeInTheDocument();
  });

  it("closes the sheet when the page changes from code", () => {
    const view = render(<Shell pathname="/tables/orders" />);
    open();
    act(() => view.rerender(<Shell pathname="/tables/invoices" />));
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });
});
