"use client";

/**
 * The page of a list, as its address asks for it. Every list reads `?page=`
 * through this module, so the same address means the same page on each: a
 * value that is not a page number is not a page, and a page the list does not
 * have is rewritten to one it has. Page links are built with `listHref`.
 */

import { useEffect } from "react";
import { useConsole } from "./provider";

/** The furthest page a list is ever asked for. Past the end, the list goes to its last page. */
const MAX_PAGE = 1_000_000;

/**
 * The page an address asks for, or null when the value is not a page number:
 * "3abc", "0", "-1", "1e3" and a number too large to be a page are not.
 */
export function pageParam(value: string | null): number | null {
  if (value === null || !/^[1-9]\d*$/.test(value)) return null;
  const page = Number(value);
  return page <= MAX_PAGE ? page : null;
}

/**
 * The page a list shows for its address: the page it names, or the first. When
 * `invalid` is true the address names something that is not a page, and is
 * rewritten without it.
 */
export function readPage(searchParams: { get: (name: string) => string | null }): {
  page: number;
  invalid: boolean;
} {
  const value = searchParams.get("page");
  const page = pageParam(value);
  return { page: page ?? 1, invalid: value !== null && page === null };
}

/**
 * Where to go from a page of a list that turned out to be past its end: the
 * last page when the API said how long the list is, or else one page back.
 */
export function pageBeforeEnd(page: number, total: number | null, pageSize: number): number {
  if (total === null) return Math.max(1, page - 1);
  return Math.min(Math.max(1, page - 1), Math.max(1, Math.ceil(total / pageSize)));
}

/** How many pages a list has, or null when the API did not say how long it is. */
export function pageCountOf(total: number | null, pageSize: number): number | null {
  return total === null ? null : Math.max(1, Math.ceil(total / pageSize));
}

/**
 * The page of a list that loads whole. A page the list does not have is shown
 * as the nearest one it has, and `outOfRange` says the address should be
 * rewritten to match. A value that is not a page number is page 1 and is out
 * of range too. A list with no rows is not known to be loaded, so a page past
 * its end is left in the address until it has rows.
 */
export function wholeListPage(
  searchParams: { get: (name: string) => string | null },
  rowCount: number,
  pageSize: number
): { page: number; pageCount: number; outOfRange: boolean } {
  const pageCount = Math.max(1, Math.ceil(rowCount / pageSize));
  const { page: asked, invalid } = readPage(searchParams);
  const page = Math.min(asked, pageCount);
  return { page, pageCount, outOfRange: invalid || (rowCount > 0 && asked !== page) };
}

/**
 * Rewrites the address of a list that was asked for a page it does not have,
 * so the address names the page that is shown. It renders nothing.
 */
export function PageInRange({
  outOfRange,
  href,
}: {
  outOfRange: boolean;
  /** The address of the page that is shown. */
  href: string;
}): null {
  const { navigate } = useConsole();
  useEffect(() => {
    if (outOfRange) navigate(href, { replace: true });
  }, [outOfRange, href, navigate]);
  return null;
}
