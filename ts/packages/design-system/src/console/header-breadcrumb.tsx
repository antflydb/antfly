"use client";

import { Fragment } from "react";
import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from "@/components/ui/breadcrumb";
import { cn } from "@/lib/utils";
import { type PageCrumb, usePageBreadcrumb } from "./breadcrumb";
import { ConsoleLink as Link, useConsole } from "./provider";

export interface HeaderBreadcrumbProps {
  /**
   * The crumbs the navigation knows for the current address, outermost first:
   * the sidebar item, with the scope before it when the sidebar is inside one.
   * The crumbs the page published follow them.
   */
  base: PageCrumb[];
  className?: string;
}

/**
 * The breadcrumb in a console's header. It joins what the navigation knows
 * (`base`) to what the current page published through its template, so an
 * object is named by its name and never by its ID. The last crumb is the
 * current page and is not a link. At phone width only the current page is
 * shown, and it is cut short when it does not fit.
 */
export function HeaderBreadcrumb({
  base,
  className,
}: HeaderBreadcrumbProps): React.JSX.Element | null {
  const { pathname } = useConsole();
  const trail = usePageBreadcrumb(pathname);
  const crumbs = [...base, ...(trail ?? [])];
  if (crumbs.length === 0) return null;
  return (
    <Breadcrumb className={cn("min-w-0", className)} data-slot="header-breadcrumb">
      <BreadcrumbList className="flex-nowrap">
        {crumbs.map((crumb, index) => {
          const isLast = index === crumbs.length - 1;
          return (
            // biome-ignore lint/suspicious/noArrayIndexKey: two crumbs can read alike, and the trail never reorders
            <Fragment key={`${index}:${crumb.href ?? "current"}`}>
              {index > 0 ? <BreadcrumbSeparator className="hidden md:block" /> : null}
              <BreadcrumbItem className={isLast ? "min-w-0" : "hidden md:inline-flex"}>
                {isLast || !crumb.href ? (
                  <BreadcrumbPage
                    className="truncate"
                    // Only the page the person is on is the current one.
                    aria-current={isLast ? "page" : undefined}
                  >
                    {crumb.label}
                  </BreadcrumbPage>
                ) : (
                  // A crumb is at least 24 pixels tall, the least target size.
                  <BreadcrumbLink asChild className="inline-flex min-h-6 items-center">
                    <Link href={crumb.href}>{crumb.label}</Link>
                  </BreadcrumbLink>
                )}
              </BreadcrumbItem>
            </Fragment>
          );
        })}
      </BreadcrumbList>
    </Breadcrumb>
  );
}
