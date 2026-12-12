import "@testing-library/jest-dom/vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { DetailPage, Facts, HeaderBreadcrumb } from "./index";
import { TestConsole } from "./test-support/console";

describe("HeaderBreadcrumb", () => {
  function Page({ title }: { title: string }) {
    return (
      <DetailPage title={title}>
        <Facts>{null}</Facts>
      </DetailPage>
    );
  }

  it("joins the navigation's crumbs to the name the page published", async () => {
    render(
      <TestConsole initial="/secrets/openai.api_key">
        <HeaderBreadcrumb base={[{ label: "Secrets", href: "/secrets" }]} />
        <Page title="openai.api_key" />
      </TestConsole>
    );

    const nav = screen.getByRole("navigation", { name: "breadcrumb" });
    await waitFor(() => expect(within(nav).getByText("openai.api_key")).toBeInTheDocument());
    expect(within(nav).getByRole("link", { name: "Secrets" })).toHaveAttribute("href", "/secrets");
    // A crumb is at least 24 pixels tall, the least target size.
    expect(within(nav).getByRole("link", { name: "Secrets" })).toHaveClass("min-h-6");
    const current = within(nav).getByText("openai.api_key");
    expect(current).toHaveAttribute("aria-current", "page");
    expect(current.closest("a")).toBeNull();
  });

  it("shows the last crumb as the current page even when the navigation gave it an address", () => {
    render(
      <TestConsole initial="/secrets">
        <HeaderBreadcrumb base={[{ label: "Secrets", href: "/secrets" }]} />
      </TestConsole>
    );
    const nav = screen.getByRole("navigation", { name: "breadcrumb" });
    expect(nav.querySelector("a")).toBeNull();
    expect(within(nav).getByText("Secrets")).toHaveAttribute("aria-current", "page");
  });

  it("shows only the current page at phone width, cut short when it does not fit", async () => {
    render(
      <TestConsole initial="/tables/orders/indexes/by_date">
        <HeaderBreadcrumb
          base={[
            { label: "Tables", href: "/" },
            { label: "orders", href: "/tables/orders" },
            { label: "Indexes", href: "/tables/orders/indexes" },
          ]}
        />
        <Page title="by_date" />
      </TestConsole>
    );
    const nav = screen.getByRole("navigation", { name: "breadcrumb" });
    await waitFor(() => expect(within(nav).getByText("by_date")).toBeInTheDocument());

    const items = within(nav).getAllByRole("listitem");
    expect(items).toHaveLength(4);
    for (const item of items.slice(0, 3)) expect(item).toHaveClass("hidden", "md:inline-flex");
    expect(items[3]).not.toHaveClass("hidden");
    expect(items[3]).toHaveClass("min-w-0");
    expect(within(nav).getByText("by_date")).toHaveClass("truncate");
    // The separators are decoration, and go with the crumbs they divide.
    for (const separator of nav.querySelectorAll('[data-slot="breadcrumb-separator"]')) {
      expect(separator).toHaveClass("hidden", "md:block");
    }
  });

  it("marks only the last crumb as current when a crumb above it has no address", async () => {
    function Child() {
      return (
        <DetailPage title="by_date" parents={[{ label: "Indexes" }]}>
          <Facts>{null}</Facts>
        </DetailPage>
      );
    }
    render(
      <TestConsole initial="/tables/orders/indexes/by_date">
        <HeaderBreadcrumb base={[{ label: "orders", href: "/tables/orders" }]} />
        <Child />
      </TestConsole>
    );
    const nav = screen.getByRole("navigation", { name: "breadcrumb" });
    await waitFor(() => expect(within(nav).getByText("by_date")).toBeInTheDocument());
    expect(within(nav).getByText("Indexes")).not.toHaveAttribute("aria-current");
    expect(within(nav).getByText("by_date")).toHaveAttribute("aria-current", "page");
  });

  it("renders nothing when there is nothing to name", () => {
    const { container } = render(
      <TestConsole initial="/">
        <HeaderBreadcrumb base={[]} />
      </TestConsole>
    );
    expect(container.querySelector("nav")).toBeNull();
  });
});
