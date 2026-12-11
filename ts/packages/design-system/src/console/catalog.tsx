"use client";

import { Fragment, type ReactNode, useId } from "react";
import {
  DashboardPageActions,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
} from "@/components/compound/dashboard-page";
import { Button } from "@/components/ui/button";
import { Item, ItemContent, ItemDescription, ItemMedia, ItemTitle } from "@/components/ui/item";
import { cn } from "@/lib/utils";
import { usePublishPageBreadcrumb } from "./breadcrumb";
import { PageError } from "./page-error";
import {
  PageColumn,
  PageNotice,
  readSections,
  SectionHeading,
  type SectionName,
} from "./page-parts";
import { ConsoleLink as Link } from "./provider";
import { CatalogSkeleton } from "./skeletons";

export interface CatalogEntryProps {
  /** The product's logo. It is decoration: the name is written beside it. */
  logo: ReactNode;
  /** The product's name, as it is written everywhere. */
  name: string;
  /** One line saying what adding it gives you. */
  line: string;
  /** How many the person already has: "2 connected". Left out when there are none. */
  count?: string;
  /** Where adding this kind starts. The whole tile is this one link. */
  href: string;
  /**
   * Set when the entry cannot be added right now. The tile stays in place and
   * in the order of the keyboard, cannot be followed, and shows this one line,
   * which describes it.
   */
  unavailableReason?: string;
}

/**
 * One kind that can be added, as a tile. The tile is one link and takes no
 * children, so it cannot hold a button, a menu or a form.
 */
export function CatalogEntry({
  logo,
  name,
  line,
  count,
  href,
  unavailableReason,
}: CatalogEntryProps): React.JSX.Element {
  const reasonId = useId();
  const content = (
    <>
      <ItemMedia aria-hidden="true" className="size-8 text-foreground [&_svg]:size-6">
        {logo}
      </ItemMedia>
      <ItemContent className="gap-1">
        <ItemTitle>{name}</ItemTitle>
        <ItemDescription className="line-clamp-none">{line}</ItemDescription>
        {unavailableReason ? (
          <span id={reasonId} className="text-xs text-muted-foreground">
            {unavailableReason}
          </span>
        ) : count ? (
          <span className="text-xs font-medium text-foreground">{count}</span>
        ) : null}
      </ItemContent>
    </>
  );
  const tile = "h-full flex-col flex-nowrap items-start";

  return (
    <li className="min-w-0" data-slot="catalog-entry">
      {unavailableReason ? (
        <Item
          asChild
          variant="outline"
          className={cn(tile, "bg-muted/30 [&_[data-slot=item-title]]:text-muted-foreground")}
        >
          {/*
            A link that cannot be followed: it keeps its place and says why. It
            stays in the order of the keyboard, so the reason is reached and read
            with the name, as the reason of a disabled control is.
          */}
          {/* biome-ignore lint/a11y/useValidAnchor: an unavailable entry is a disabled link, which has no href */}
          <a role="link" tabIndex={0} aria-disabled="true" aria-describedby={reasonId}>
            {content}
          </a>
        </Item>
      ) : (
        <Item asChild variant="outline" className={tile}>
          <Link href={href}>{content}</Link>
        </Item>
      )}
    </li>
  );
}
CatalogEntry.consoleSection = "catalog-entry" as SectionName;

export interface CatalogGroupProps {
  /** The category, as a heading. */
  title: string;
  /** CatalogEntry tiles only. A category is as long as it is. */
  children: ReactNode;
}

/**
 * One category of a catalog: its heading and its tiles. Tiles are equal in
 * width, and a short last row is left short. Renders nothing when it has no
 * entries to show.
 */
export function CatalogGroup({ title, children }: CatalogGroupProps): React.JSX.Element | null {
  const headingId = useId();
  const entries = readSections(children, "CatalogGroup", ["catalog-entry"]);
  if (entries.length === 0) return null;
  return (
    <div className="flex flex-col gap-3" data-slot="catalog-group">
      <h3 id={headingId} className="font-sans text-sm font-medium text-muted-foreground">
        {title}
      </h3>
      <ul
        aria-labelledby={headingId}
        className="grid grid-cols-[repeat(auto-fill,minmax(min(100%,15rem),1fr))] gap-3"
      >
        {entries.map((entry, index) => (
          // biome-ignore lint/suspicious/noArrayIndexKey: tiles are told apart by their place in the group
          <Fragment key={index}>{entry.element}</Fragment>
        ))}
      </ul>
    </div>
  );
}
CatalogGroup.consoleSection = "catalog-group" as SectionName;

export interface CatalogProps {
  /** Names the catalog on the page: "Add a connection". */
  title: string;
  description?: string;
  /** CatalogGroup sections only. */
  children: ReactNode;
}

/**
 * The kinds of a noun that can be added, as tiles grouped under category
 * headings. This is the only grid of tiles in a console.
 */
export function Catalog({ title, description, children }: CatalogProps): React.JSX.Element {
  const headingId = useId();
  const groups = readSections(children, "Catalog", ["catalog-group"]);
  const anyEntry = groups.some(
    (group) =>
      readSections(group.element.props.children as ReactNode, "CatalogGroup", ["catalog-entry"])
        .length > 0
  );

  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-5" data-slot="catalog">
      <SectionHeading id={headingId} title={title} description={description} />
      {anyEntry ? (
        <div className="flex flex-col gap-6">{groups.map((group) => group.element)}</div>
      ) : (
        <p role="status" className="text-sm text-muted-foreground">
          Nothing can be added here.
        </p>
      )}
    </section>
  );
}
Catalog.consoleSection = "catalog" as SectionName;

export interface CatalogPageProps {
  /** Names the action and the noun: "Add connection". */
  title: string;
  description?: string;
  /** Cancel returns to the list, or to where the flow started. */
  cancelHref: string;
  /**
   * Set when the person may not open this page. The one sentence is shown in
   * place of the catalog.
   */
  notice?: string;
  loading?: boolean;
  error?: { message?: string; onRetry: () => void; retrying?: boolean } | null;
  /** Exactly one Catalog. */
  children: ReactNode;
}

/**
 * A catalog on its own page, as the start of a create flow. Choosing a tile
 * opens the create page for that kind.
 */
export function CatalogPage({
  title,
  description,
  cancelHref,
  notice,
  loading = false,
  error,
  children,
}: CatalogPageProps): React.JSX.Element {
  usePublishPageBreadcrumb(title);
  const catalogs = readSections(children, "CatalogPage", ["catalog"]);
  const catalog = catalogs[0];
  if (!catalog || catalogs.length !== 1) {
    throw new Error("CatalogPage shows exactly one catalog. See DESIGN.md.");
  }
  return (
    <PageColumn>
      <DashboardPageHeader className="md:items-start">
        <div className="flex min-w-0 flex-col gap-1.5">
          <DashboardPageTitle>{title}</DashboardPageTitle>
          {description && !notice ? (
            <DashboardPageDescription>{description}</DashboardPageDescription>
          ) : null}
        </div>
        <DashboardPageActions>
          <Button asChild variant="outline">
            <Link href={cancelHref}>Cancel</Link>
          </Button>
        </DashboardPageActions>
      </DashboardPageHeader>
      {notice ? (
        <PageNotice>{notice}</PageNotice>
      ) : error ? (
        <PageError
          title="Unable to load what can be added"
          message={error.message}
          onRetry={error.onRetry}
          retrying={error.retrying}
        />
      ) : loading ? (
        <CatalogSkeleton />
      ) : (
        catalog.element
      )}
    </PageColumn>
  );
}
