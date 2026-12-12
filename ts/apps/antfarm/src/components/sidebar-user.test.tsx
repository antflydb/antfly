import { SidebarProvider } from "@antfly/design-system";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { SidebarUser } from "./sidebar-user";

const auth = vi.hoisted(() => ({
  authEnabled: true as boolean | null,
  user: null as null | { username: string; permissions: unknown[] },
  logout: vi.fn(),
}));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => auth }));

beforeAll(() => {
  window.matchMedia ??= ((query: string) => ({
    matches: false,
    media: query,
    addEventListener: () => {},
    removeEventListener: () => {},
    addListener: () => {},
    removeListener: () => {},
    dispatchEvent: () => false,
    onchange: null,
  })) as typeof window.matchMedia;
});

beforeEach(() => {
  auth.authEnabled = true;
  auth.user = {
    username: "admin",
    permissions: [{ resource: "*", resource_type: "*", type: "admin" }],
  };
  auth.logout.mockClear();
});

afterEach(cleanup);

function Address() {
  return <output data-testid="address">{useLocation().pathname}</output>;
}

function footer() {
  return render(
    <MemoryRouter initialEntries={["/secrets"]}>
      <SidebarProvider>
        <SidebarUser />
        <Address />
      </SidebarProvider>
    </MemoryRouter>
  );
}

/** Radix opens its menu on pointer down, and on Enter from the keyboard. */
function openMenu() {
  const trigger = screen.getByRole("button", { name: "Account menu for admin" });
  fireEvent.keyDown(trigger, { key: "Enter" });
}

describe("the account menu", () => {
  it("names the signed-in person and what they may do", () => {
    footer();
    const trigger = screen.getByRole("button", { name: "Account menu for admin" });
    expect(trigger.textContent).toContain("admin");
    expect(trigger.textContent).toContain("Administrator");
  });

  it("counts the permissions of a person who is not an administrator", () => {
    auth.user = {
      username: "reader",
      permissions: [{ resource: "*", resource_type: "table", type: "read" }],
    };
    footer();
    expect(screen.getByRole("button", { name: "Account menu for reader" }).textContent).toContain(
      "1 permission"
    );
  });

  it("holds Preferences and Sign out, in that order", () => {
    footer();
    openMenu();
    expect(screen.getAllByRole("menuitem").map((item) => item.textContent)).toEqual([
      "Preferences",
      "Sign out",
    ]);
    expect(screen.getByRole("menuitem", { name: "Preferences" }).getAttribute("href")).toBe(
      "/preferences"
    );
  });

  it("signs out and goes to Sign in", () => {
    footer();
    openMenu();
    fireEvent.click(screen.getByRole("menuitem", { name: "Sign out" }));
    expect(auth.logout).toHaveBeenCalled();
    expect(screen.getByTestId("address").textContent).toBe("/login");
  });

  it("is Preferences alone, with no Sign out, when sign-in is off", () => {
    auth.authEnabled = false;
    auth.user = null;
    footer();
    expect(screen.getByRole("link", { name: "Preferences" }).getAttribute("href")).toBe(
      "/preferences"
    );
    expect(screen.queryByRole("button", { name: /Account menu/ })).toBeNull();
    expect(screen.queryByText("Sign out")).toBeNull();
  });
});
