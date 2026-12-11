import { SidebarProvider } from "@antfly/design-system";
import { DetailPage, SettingsPage } from "@antfly/design-system/console";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { AppHeader } from "./app-header";
import { AppSidebar } from "./app-sidebar";
import { Console } from "./console";

const config = vi.hoisted(() => ({
  runtime: {} as { instanceName?: string; cloudInstanceUrl?: string; authMode?: string },
}));

vi.mock("@/runtime-config", async (original) => ({
  ...(await original<typeof import("@/runtime-config")>()),
  getAntfarmRuntimeConfig: () => config.runtime,
  isExternalAuthMode: () => config.runtime.authMode === "external",
  getCloudInstance: () =>
    config.runtime.instanceName && config.runtime.cloudInstanceUrl
      ? { name: config.runtime.instanceName, url: config.runtime.cloudInstanceUrl }
      : null,
}));
vi.mock("@/hooks/use-tables", () => ({
  useTables: () => ({ tables: [{ name: "docs" }, { name: "orders" }] }),
  useTable: (name: string) => ({
    table:
      name === "docs"
        ? { name: "docs", indexes: { by_title: { type: "full_text" } }, storage_status: {} }
        : null,
  }),
  useDocumentCount: () => 12,
}));
vi.mock("@/components/sidebar-user", () => ({ SidebarUser: () => null }));
vi.mock("@/components/command-palette-provider", () => ({
  useCommandPalette: () => ({ toggle: vi.fn() }),
}));
vi.mock("@/hooks/use-theme", () => ({ useTheme: () => ({ theme: "light", setTheme: vi.fn() }) }));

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

afterEach(() => {
  cleanup();
  config.runtime = {};
});

function Address() {
  const { pathname } = useLocation();
  return <output data-testid="address">{pathname}</output>;
}

function shell(address: string, page: React.ReactNode = null) {
  return render(
    <MemoryRouter initialEntries={[address]}>
      <Console>
        <SidebarProvider>
          <AppSidebar />
          <div>
            <AppHeader />
            <Routes>
              <Route path="*" element={page} />
            </Routes>
            <Address />
          </div>
        </SidebarProvider>
      </Console>
    </MemoryRouter>
  );
}

/** The highlighted sidebar item. The breadcrumb marks its last crumb as the current page too. */
function currentItem(): Element {
  const items = document.querySelectorAll('[data-sidebar="menu-button"][aria-current="page"]');
  expect(items).toHaveLength(1);
  return items[0] as Element;
}

function sidebarLinks(): string[] {
  return Array.from(document.querySelectorAll('[data-sidebar="menu-button"]'))
    .map((element) => element.textContent?.trim() ?? "")
    .filter(Boolean);
}

describe("the sidebar", () => {
  it("closes its sheet at phone width when a link in it is followed", () => {
    const width = window.innerWidth;
    window.innerWidth = 390;
    try {
      shell("/");
      fireEvent.click(screen.getByRole("button", { name: "Toggle Sidebar" }));
      const sheet = screen.getByRole("dialog");
      fireEvent.click(within(sheet).getByRole("link", { name: "Secrets" }));
      expect(screen.getByTestId("address").textContent).toBe("/secrets");
      expect(screen.queryByRole("dialog")).toBeNull();
    } finally {
      window.innerWidth = width;
    }
  });

  it("lists the instance's pages outside a table, and highlights the current one", () => {
    shell("/secrets/new");
    expect(sidebarLinks()).toEqual(
      expect.arrayContaining(["Tables", "Graph query", "SQL", "Runtime profile", "Secrets"])
    );
    expect(sidebarLinks()).not.toContain("Overview");
    const current = currentItem();
    expect(current.textContent).toBe("Secrets");
    expect(current.getAttribute("href")).toBe("/secrets");
  });

  it("is scoped to the table inside one, with the way back out", () => {
    shell("/tables/docs/search");
    expect(sidebarLinks()).toEqual(
      expect.arrayContaining(["All tables", "Overview", "Search", "Eval sets", "Chunking"])
    );
    expect(sidebarLinks()).not.toContain("Secrets");
    expect(screen.getByRole("link", { name: "All tables" }).getAttribute("href")).toBe("/");
    expect(screen.getByRole("link", { name: "Ask" }).getAttribute("href")).toBe("/tables/docs/ask");
    expect(currentItem().textContent).toBe("Search");
    expect(screen.getByRole("combobox").textContent).toContain("docs");
  });

  it("shows the status of the table it is inside, once the table has loaded", () => {
    shell("/tables/docs/search");
    const header = document.querySelector('[data-sidebar="header"]') as HTMLElement;
    expect(within(header).getByText("Ready")).toBeTruthy();
    cleanup();

    shell("/tables/orders/search");
    const other = document.querySelector('[data-sidebar="header"]') as HTMLElement;
    expect(within(other).queryByText("Ready")).toBeNull();
    expect(within(other).queryByText("Empty")).toBeNull();
  });

  it("goes to another page by its link", () => {
    shell("/tables/docs/search");
    fireEvent.click(screen.getByRole("link", { name: "Indexes" }));
    expect(screen.getByTestId("address").textContent).toBe("/tables/docs/indexes");
  });

  it('shows "Antfarm" alone when the console was not opened from Antfly Cloud', () => {
    shell("/");
    expect(screen.getByText("Antfarm")).toBeTruthy();
    expect(screen.queryByText("Back to Antfly Cloud")).toBeNull();
  });

  it("shows the instance name and the way back when it was opened from Antfly Cloud", () => {
    config.runtime = {
      instanceName: "orders-prod",
      cloudInstanceUrl: "https://cloud.example.com/instances/1",
    };
    shell("/");
    expect(screen.getByText("orders-prod")).toBeTruthy();
    expect(screen.queryByText("Antfarm")).toBeNull();
    expect(screen.getByRole("link", { name: "Back to Antfly Cloud" }).getAttribute("href")).toBe(
      "https://cloud.example.com/instances/1"
    );
  });

  it("has no Users or Secrets when sign-in is handled outside Antfarm", () => {
    config.runtime = { authMode: "external" };
    shell("/");
    expect(sidebarLinks()).toContain("Cluster");
    expect(sidebarLinks()).not.toContain("Users");
    expect(sidebarLinks()).not.toContain("Secrets");
  });
});

describe("the breadcrumb", () => {
  function crumbs(): string[] {
    const nav = screen.getByRole("navigation", { name: "breadcrumb" });
    return within(nav)
      .getAllByRole("listitem")
      .map((item) => item.textContent ?? "");
  }

  it("names the sidebar item", () => {
    shell("/secrets");
    expect(crumbs()).toEqual(["Secrets"]);
  });

  it("names a page of the account menu, which no sidebar item owns", () => {
    shell("/preferences", <SettingsPage title="Preferences" />);
    expect(crumbs()).toEqual(["Preferences"]);
    expect(
      document.querySelectorAll('[data-sidebar="menu-button"][aria-current="page"]')
    ).toHaveLength(0);
  });

  it("names the table and the page inside a table", () => {
    shell("/tables/docs/evals");
    expect(crumbs()).toEqual(["Tables", "docs", "Eval sets"]);
  });

  it("names the table by the page on a table's own pages, and the page after it", () => {
    shell("/tables/docs", <DetailPage title="docs" />);
    expect(crumbs()).toEqual(["Tables", "docs"]);
    cleanup();

    shell(
      "/tables/docs/settings",
      <SettingsPage title="Settings" back={{ label: "docs", href: "/tables/docs" }} />
    );
    expect(crumbs()).toEqual(["Tables", "docs", "Settings"]);
  });

  it("names the object a detail page is about, by the name the page gives", () => {
    shell("/secrets/openai.api_key", <DetailPage title="openai.api_key" />);
    expect(crumbs()).toEqual(["Secrets", "openai.api_key"]);
    const nav = screen.getByRole("navigation", { name: "breadcrumb" });
    expect(within(nav).getByRole("link", { name: "Secrets" }).getAttribute("href")).toBe(
      "/secrets"
    );
  });

  it("names the object and then its settings page", () => {
    shell(
      "/secrets/openai.api_key/settings",
      <SettingsPage
        title="Settings"
        back={{ label: "openai.api_key", href: "/secrets/openai.api_key" }}
      />
    );
    expect(crumbs()).toEqual(["Secrets", "openai.api_key", "Settings"]);
  });
});

describe("the header", () => {
  it("holds the breadcrumb, the command palette button and the theme control, and nothing else", () => {
    shell("/secrets");
    const header = document.querySelector("header") as HTMLElement;
    expect(
      within(header)
        .getAllByRole("button")
        .map((button) => button.getAttribute("aria-label") ?? button.textContent)
    ).toEqual(["Toggle Sidebar", "Open the command palette", "Switch to dark theme"]);
    expect(within(header).getByRole("navigation", { name: "breadcrumb" })).toBeTruthy();
  });
});
