import "@testing-library/jest-dom/vitest";
import { act, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { type ReactNode, useEffect, useRef } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ConsoleContent,
  type ConsoleLinkProps,
  ConsoleProvider,
  documentTitle,
  SkipToContent,
  usePublishPageBreadcrumb,
} from "./index";

function Link({ href, ...props }: ConsoleLinkProps) {
  return <a href={href} {...props} />;
}

function Shell({ pathname, children }: { pathname: string; children: ReactNode }) {
  return (
    <ConsoleProvider Link={Link} navigate={vi.fn()} pathname={pathname} product="Antfarm">
      <SkipToContent />
      <nav>
        <a href="/tables">Tables</a>
      </nav>
      <main>
        <ConsoleContent>{children}</ConsoleContent>
      </main>
    </ConsoleProvider>
  );
}

function Indexes() {
  usePublishPageBreadcrumb("Indexes", { label: "books", href: "/tables/books" });
  return <h1>Indexes</h1>;
}

afterEach(() => {
  document.title = "";
});

describe("arriving on a page", () => {
  it("names the page in the browser's title, and moves nothing on the first page", () => {
    render(
      <Shell pathname="/tables">
        <h1>Tables</h1>
      </Shell>
    );
    expect(document.title).toBe("Tables · Antfarm");
    expect(document.body).toHaveFocus();
    expect(document.querySelector('[data-slot="page-arrival"]')).toBeEmptyDOMElement();
  });

  it("moves the focus to the new page's heading and announces it once", async () => {
    const { rerender } = render(
      <Shell pathname="/tables">
        <h1>Tables</h1>
      </Shell>
    );
    screen.getByRole("link", { name: "Tables" }).focus();
    rerender(
      <Shell pathname="/tables/books/indexes">
        <Indexes />
      </Shell>
    );
    const heading = screen.getByRole("heading", { name: "Indexes" });
    await waitFor(() => expect(heading).toHaveFocus());
    expect(document.querySelector('[data-slot="page-arrival"]')).toHaveTextContent("Indexes");
    await waitFor(() => expect(document.title).toBe("Indexes · books · Antfarm"));
  });

  it("waits for a heading that is drawn after the page's data arrives", async () => {
    vi.useFakeTimers();
    function Later() {
      const ref = useRef<HTMLDivElement>(null);
      useEffect(() => {
        const timer = setTimeout(() => {
          if (ref.current) ref.current.innerHTML = "<h1>books</h1>";
        }, 500);
        return () => clearTimeout(timer);
      }, []);
      return <div ref={ref} />;
    }
    const { rerender } = render(
      <Shell pathname="/tables">
        <h1>Tables</h1>
      </Shell>
    );
    rerender(
      <Shell pathname="/tables/books">
        <Later />
      </Shell>
    );
    expect(document.body).toHaveFocus();
    await act(async () => {
      vi.advanceTimersByTime(600);
    });
    expect(screen.getByRole("heading", { name: "books" })).toHaveFocus();
    vi.useRealTimers();
  });

  it("leaves the focus where the page put it", async () => {
    function Focused() {
      const ref = useRef<HTMLInputElement>(null);
      useEffect(() => ref.current?.focus(), []);
      return (
        <>
          <h1>Search</h1>
          <input ref={ref} aria-label="Query" />
        </>
      );
    }
    const { rerender } = render(
      <Shell pathname="/tables">
        <h1>Tables</h1>
      </Shell>
    );
    rerender(
      <Shell pathname="/tables/books/search">
        <Focused />
      </Shell>
    );
    await waitFor(() =>
      expect(document.querySelector('[data-slot="page-arrival"]')).toHaveTextContent("Search")
    );
    expect(screen.getByRole("textbox", { name: "Query" })).toHaveFocus();
  });

  it("does not move the focus when only the query string changes", () => {
    const { rerender } = render(
      <Shell pathname="/tables">
        <h1>Tables</h1>
        <button type="button">Sort by name</button>
      </Shell>
    );
    const sort = screen.getByRole("button", { name: "Sort by name" });
    sort.focus();
    rerender(
      <Shell pathname="/tables">
        <h1>Tables</h1>
        <button type="button">Sort by name</button>
      </Shell>
    );
    expect(sort).toHaveFocus();
  });
});

describe("Skip to content", () => {
  it("moves the focus past the navigation to the page", () => {
    render(
      <Shell pathname="/tables">
        <h1>Tables</h1>
      </Shell>
    );
    const skip = screen.getByRole("link", { name: "Skip to content" });
    expect(document.body.querySelector("a")).toBe(skip);
    fireEvent.click(skip);
    expect(document.getElementById("console-content")).toHaveFocus();
  });
});

describe("documentTitle", () => {
  it("leaves the object out when the page is the object", () => {
    expect(documentTitle("books", "books", "Antfarm")).toBe("books · Antfarm");
    expect(documentTitle("Settings", "books", "Antfarm")).toBe("Settings · books · Antfarm");
    expect(documentTitle("Tables", null, "Antfarm")).toBe("Tables · Antfarm");
  });
});
