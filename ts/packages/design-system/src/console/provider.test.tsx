import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { createRef } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ConsoleLink,
  type ConsoleLinkProps,
  ConsoleProvider,
  DetailPageNotFound,
  PageInRange,
  useConsole,
  usePageBreadcrumb,
  usePublishPageBreadcrumb,
} from "./index";

function Where() {
  return <output data-testid="where">{useConsole().pathname}</output>;
}

describe("a console with no provider", () => {
  afterEach(() => {
    window.history.replaceState(null, "", "/");
  });

  it("draws links as plain anchors", () => {
    const ref = createRef<HTMLAnchorElement>();
    render(
      <ConsoleLink ref={ref} href="/tables/orders" rel="next" className="row">
        Orders
      </ConsoleLink>
    );
    const link = screen.getByRole("link", { name: "Orders" });
    expect(link).toHaveAttribute("href", "/tables/orders");
    expect(link).toHaveAttribute("rel", "next");
    expect(link).toHaveClass("row");
    expect(ref.current).toBe(link);
  });

  it("reads the path from the browser and follows the history", () => {
    window.history.replaceState(null, "", "/tables?page=2");
    render(<Where />);
    expect(screen.getByTestId("where")).toHaveTextContent("/tables");

    act(() => {
      window.history.pushState(null, "", "/keys");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    expect(screen.getByTestId("where")).toHaveTextContent("/keys");
  });

  it("changes the address through the history, in place when asked to replace", () => {
    window.history.replaceState(null, "", "/tables?page=9");
    const before = window.history.length;
    render(
      <>
        <PageInRange outOfRange href="/tables?page=3" />
        <Where />
      </>
    );
    expect(window.location.search).toBe("?page=3");
    expect(window.history.length).toBe(before);

    function Go() {
      const { navigate } = useConsole();
      return (
        <button type="button" onClick={() => navigate("/keys")}>
          Go
        </button>
      );
    }
    render(<Go />);
    fireEvent.click(screen.getByRole("button", { name: "Go" }));
    expect(window.location.pathname).toBe("/keys");
    expect(window.history.length).toBe(before + 1);
    // Every reader of the path hears of a change made from code.
    expect(screen.getByTestId("where")).toHaveTextContent("/keys");
  });
});

describe("ConsoleProvider", () => {
  const seen: ConsoleLinkProps[] = [];
  function RouterLink({ href, ...props }: ConsoleLinkProps) {
    seen.push({ href, ...props });
    return <a data-router="yes" href={`/base${href}`} {...props} />;
  }

  it("draws every template link with the app's link", () => {
    const ref = createRef<HTMLAnchorElement>();
    render(
      <ConsoleProvider Link={RouterLink} navigate={vi.fn()} pathname="/keys/k1">
        <DetailPageNotFound
          title="Key not found"
          message="It may have been revoked."
          back={{ label: "Back to keys", href: "/keys" }}
        />
        <ConsoleLink ref={ref} href="/tables" aria-label="All tables" onClick={vi.fn()}>
          Tables
        </ConsoleLink>
      </ConsoleProvider>
    );
    const back = screen.getByRole("link", { name: "Back to keys" });
    // The template passes the app's own path. The app's link adds what its router adds.
    expect(back).toHaveAttribute("href", "/base/keys");
    expect(back).toHaveAttribute("data-router", "yes");
    const tables = screen.getByRole("link", { name: "All tables" });
    expect(ref.current).toBe(tables);
    expect(seen.map((props) => props.href)).toEqual(expect.arrayContaining(["/keys", "/tables"]));
  });

  it("supplies the path a page publishes its breadcrumb under", () => {
    function Page() {
      usePublishPageBreadcrumb("orders", { label: "Tables", href: "/tables" });
      return null;
    }
    function Trail({ at }: { at: string }) {
      return <output data-testid={at}>{JSON.stringify(usePageBreadcrumb(at))}</output>;
    }
    render(
      <ConsoleProvider Link={RouterLink} navigate={vi.fn()} pathname="/tables/t1">
        <Page />
        <Trail at="/tables/t1" />
        <Trail at="/elsewhere" />
      </ConsoleProvider>
    );
    expect(screen.getByTestId("/tables/t1")).toHaveTextContent(
      JSON.stringify([{ label: "Tables", href: "/tables" }, { label: "orders" }])
    );
    expect(screen.getByTestId("/elsewhere")).toHaveTextContent("null");
  });

  it("does not listen to the browser's history, which the app's router follows", () => {
    const listen = vi.spyOn(window, "addEventListener");
    render(
      <ConsoleProvider Link={RouterLink} navigate={vi.fn()} pathname="/tables">
        <Where />
        <ConsoleLink href="/keys">Keys</ConsoleLink>
      </ConsoleProvider>
    );
    expect(listen.mock.calls.filter(([type]) => type === "popstate")).toEqual([]);
    // The path is the app's, whatever the browser's history says.
    act(() => {
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    expect(screen.getByTestId("where")).toHaveTextContent("/tables");
    listen.mockRestore();
  });

  it("sends address changes to the app's navigate", () => {
    const navigate = vi.fn();
    render(
      <ConsoleProvider Link={RouterLink} navigate={navigate} pathname="/tables">
        <PageInRange outOfRange href="/tables?page=3" />
      </ConsoleProvider>
    );
    expect(navigate).toHaveBeenCalledWith("/tables?page=3", { replace: true });
    expect(window.location.search).toBe("");
  });
});
