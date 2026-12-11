"use client";

/**
 * What happens when a person arrives on another page of a console: the
 * browser's title names the page, the focus moves to the page's heading, and
 * the page's name is announced once. Nothing moves on the first page loaded,
 * or when only the query string changes, so a sort order or a page number
 * leaves the focus where it was.
 */

import { type ReactNode, useEffect, useRef, useState } from "react";
import { usePageBreadcrumb } from "./breadcrumb";

/** The id of the region that holds the page, which "Skip to content" leads to. */
export const CONSOLE_CONTENT_ID = "console-content";

/** How long a page may take to draw its heading before the focus goes to the content instead. */
const HEADING_WAIT_MS = 3000;

function contentRegion(): HTMLElement | null {
  return document.getElementById(CONSOLE_CONTENT_ID) ?? document.querySelector("main");
}

function pageHeading(): HTMLElement | null {
  const region = contentRegion();
  return (region ?? document).querySelector<HTMLElement>("h1");
}

/**
 * Moves the focus to the page's heading, or to the region that holds the page
 * when it has none. It is where the focus goes when the control that had it
 * is gone. False when the page has neither.
 */
export function focusPageStart(): boolean {
  if (typeof document === "undefined") return false;
  const target = pageHeading() ?? contentRegion();
  if (!target) return false;
  if (!target.hasAttribute("tabindex")) target.setAttribute("tabindex", "-1");
  target.focus({ preventScroll: true });
  return true;
}

function headingText(heading: HTMLElement | null): string {
  return heading?.textContent?.replace(/\s+/g, " ").trim() ?? "";
}

/**
 * The browser's title: "{page} · {object} · {product}". The object is the
 * one the page belongs to, the first crumb its template published with a
 * link, and is left out when the page is the object itself.
 */
export function documentTitle(page: string, object: string | null, product: string): string {
  return [page, object && object !== page ? object : null, product].filter(Boolean).join(" · ");
}

export function PageArrival({
  pathname,
  product,
}: {
  pathname: string;
  /** The product's name, last in the browser's title. Without it the title is left alone. */
  product?: string;
}): ReactNode {
  const trail = usePageBreadcrumb(pathname);
  const object = trail?.find((crumb) => crumb.href)?.label ?? null;
  const [announcement, setAnnouncement] = useState("");
  const arrived = useRef<string | null>(null);

  // The title follows the heading, which a page may fill in once its data arrives.
  useEffect(() => {
    if (!product || typeof document === "undefined") return;
    const update = () => {
      const page = headingText(pageHeading());
      const next = page ? documentTitle(page, object, product) : product;
      if (document.title !== next) document.title = next;
    };
    update();
    const observer = new MutationObserver(update);
    observer.observe(document.body, { childList: true, subtree: true, characterData: true });
    return () => observer.disconnect();
  }, [product, object]);

  useEffect(() => {
    if (typeof document === "undefined") return;
    const first = arrived.current === null;
    if (arrived.current === pathname) return;
    arrived.current = pathname;
    if (first) return;

    let done = false;
    const land = (heading: HTMLElement | null) => {
      done = true;
      observer.disconnect();
      clearTimeout(timer);
      const region = contentRegion();
      // A page that put the focus in its content itself keeps it there.
      const active = document.activeElement;
      const pageFocused =
        active instanceof HTMLElement && active !== document.body && region?.contains(active);
      const target = heading ?? region;
      if (!pageFocused && target) {
        if (!target.hasAttribute("tabindex")) target.setAttribute("tabindex", "-1");
        target.focus({ preventScroll: true });
      }
      const name = headingText(heading);
      if (name) setAnnouncement((current) => (current === name ? `${name} ` : name));
    };
    const look = () => {
      if (done) return;
      const heading = pageHeading();
      if (heading && headingText(heading)) land(heading);
    };
    const observer = new MutationObserver(look);
    observer.observe(document.body, { childList: true, subtree: true, characterData: true });
    const timer = setTimeout(() => {
      if (!done) land(null);
    }, HEADING_WAIT_MS);
    look();
    return () => {
      done = true;
      observer.disconnect();
      clearTimeout(timer);
    };
  }, [pathname]);

  return (
    <div role="status" aria-live="polite" className="sr-only" data-slot="page-arrival">
      {announcement}
    </div>
  );
}

/**
 * The first thing a keyboard reaches on every page of a console: a link,
 * shown when it has the focus, that moves past the sidebar and the header to
 * the page.
 */
export function SkipToContent(): React.JSX.Element {
  return (
    <a
      href={`#${CONSOLE_CONTENT_ID}`}
      onClick={(event) => {
        const region = document.getElementById(CONSOLE_CONTENT_ID);
        if (!region) return;
        event.preventDefault();
        if (!region.hasAttribute("tabindex")) region.setAttribute("tabindex", "-1");
        region.focus();
      }}
      className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded-md focus:bg-background focus:px-3 focus:py-2 focus:text-sm focus:font-medium focus:text-foreground focus:shadow-md focus:outline-none focus:ring-2 focus:ring-ring"
    >
      Skip to content
    </a>
  );
}

/** The region that holds the page, where "Skip to content" and a new page's focus land. */
export function ConsoleContent({
  className,
  children,
}: {
  className?: string;
  children: ReactNode;
}): React.JSX.Element {
  return (
    <div id={CONSOLE_CONTENT_ID} tabIndex={-1} className={className} data-slot="console-content">
      {children}
    </div>
  );
}
