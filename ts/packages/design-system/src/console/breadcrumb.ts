"use client";

/**
 * The end of the breadcrumb, as the current page names it.
 *
 * The header draws the breadcrumb from the URL, and a URL holds an object's ID,
 * not its name. A page built from DetailPage, CreatePage or SettingsPage knows
 * the name, so the template publishes it here and the header reads it. Pages do
 * not call this themselves.
 */

import { useEffect, useSyncExternalStore } from "react";
import { useConsole } from "./provider";

export interface PageCrumb {
  label: string;
  /** Absent on the current page. */
  href?: string;
}

interface Published {
  pathname: string;
  /** The crumbs below the sidebar item, ending with the current page. */
  trail: PageCrumb[];
}

let published: Published | null = null;
const listeners = new Set<() => void>();

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function publish(next: Published | null): void {
  published = next;
  for (const listener of listeners) listener();
}

function sameTrail(a: PageCrumb[], b: PageCrumb[]): boolean {
  return (
    a.length === b.length &&
    a.every((crumb, index) => crumb.label === b[index]?.label && crumb.href === b[index]?.href)
  );
}

/**
 * Publishes the current page's name for the breadcrumb. `parent` is what sits
 * between the list and the page: the object a settings page belongs to, or,
 * for a child noun, the parent object and then the child's own list.
 */
export function usePublishPageBreadcrumb(label: string, parent?: PageCrumb | PageCrumb[]): void {
  const { pathname } = useConsole();
  const parents = parent === undefined ? [] : Array.isArray(parent) ? parent : [parent];
  // A stable value to depend on: the crumbs are rebuilt on every render.
  const parentsKey = JSON.stringify(parents.map((crumb) => [crumb.label, crumb.href ?? null]));

  useEffect(() => {
    if (!pathname || !label) return;
    const above = (JSON.parse(parentsKey) as Array<[string, string | null]>)
      .filter(([parentLabel]) => parentLabel)
      .map(([parentLabel, href]): PageCrumb => ({ label: parentLabel, href: href ?? undefined }));
    const trail: PageCrumb[] = [...above, { label }];
    if (!published || published.pathname !== pathname || !sameTrail(published.trail, trail)) {
      publish({ pathname, trail });
    }
    return () => {
      if (published?.pathname === pathname) publish(null);
    };
  }, [pathname, label, parentsKey]);
}

const getPublished = (): Published | null => published;
const getServerPublished = (): Published | null => null;

/** The crumbs the page at this path published, or null when it has published none. */
export function usePageBreadcrumb(pathname: string | null | undefined): PageCrumb[] | null {
  const current = useSyncExternalStore(subscribe, getPublished, getServerPublished);
  return current && current.pathname === pathname ? current.trail : null;
}
