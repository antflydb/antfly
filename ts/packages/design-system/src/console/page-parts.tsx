"use client";

/**
 * Pieces the templates share. Pages do not import from this file: they import
 * the templates from the package index, and the templates own the layout.
 */

import { ArrowLeft, MoreHorizontal } from "lucide-react";
import { Children, Fragment, isValidElement, type ReactElement, type ReactNode } from "react";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Spinner } from "@/components/ui/spinner";
import { ConsoleLink as Link } from "./provider";
import { Unavailable } from "./unavailable";

/**
 * An action either goes somewhere or does something, never both. One that goes
 * to another site is marked `external`: it opens in a new tab, and says so to
 * assistive technology, so the console stays open where it was.
 */
type ActionTarget =
  | { href: string; external?: boolean; onSelect?: never }
  | { onSelect: () => void; href?: never; external?: never };

/** A link to another site: a new tab, named as one for assistive technology. */
function ExternalLink({
  href,
  children,
  ...props
}: { href: string; children: string } & Omit<React.ComponentProps<"a">, "href" | "children">) {
  return (
    <a href={href} target="_blank" rel="noreferrer" {...props}>
      {children}
      <span className="sr-only"> (opens in a new tab)</span>
    </a>
  );
}

/** A button in a page header or section. The label names the action and the noun. */
export type PageAction = ActionTarget & {
  label: string;
  /** Shows the button disabled with this one line beside it. */
  unavailableReason?: string;
  /** Shows a spinner and blocks a second press while the action runs. */
  pending?: boolean;
  /**
   * Blocks the button for a moment, with nothing added beside it, while
   * another action of the same page runs. A button that cannot be used for a
   * reason the person can act on says so with `unavailableReason` instead.
   */
  blocked?: boolean;
};

/** An entry in the menu behind the three-dot button. */
export type MenuAction = ActionTarget & {
  label: string;
  unavailableReason?: string;
};

/** What a list's create button asks before it creates a noun that has nothing to fill in. */
export interface CreateConfirmation {
  /** Names the action and what it acts on: "Create a backup of orders?". */
  title: string;
  /** What creating costs, stated before the button that incurs it. */
  consequence: string;
  /** Names the action and the noun. Defaults to the button's own label. */
  confirmLabel?: string;
  /**
   * Creates the object. Resolves to true once it is created, which closes the
   * dialog, and to false when it was not, which leaves the dialog open.
   */
  onConfirm: () => Promise<boolean>;
  pending?: boolean;
}

/**
 * The one button on a list page. It creates the noun, in one of two ways and
 * no other. Creating is a page with its own URL, so the button is a link. A
 * noun with nothing to fill in (a backup) has no create page: its button opens
 * the confirmation, which the list renders, and the new object appears in the
 * list.
 */
export type CreateAction = {
  label: string;
  unavailableReason?: string;
} & ({ href: string; confirm?: never } | { confirm: CreateConfirmation; href?: never });

/** A link to the full list from a short table on a detail page: "All jobs". */
export interface AllLink {
  label: string;
  href: string;
  /**
   * True when there are more than the rows the section was given: the rows are
   * the first page of a list the server pages, and it has a next page. Left
   * out when the section is given every row, since it then counts them itself.
   */
  more?: boolean;
}

/**
 * The one content column. Every template renders inside it and nothing sits
 * beside it. It starts at the left edge of the content area on every page, so
 * a title does not move from one page to the next. A workbench is the one page
 * that may take the full width of the content area: `full` lifts the maximum
 * width, and makes the column the container its two regions measure
 * themselves against.
 */
export function PageColumn({
  full = false,
  children,
}: {
  full?: boolean;
  children: ReactNode;
}): React.JSX.Element {
  return (
    <div
      data-slot="console-page"
      className={
        full
          ? "@container flex w-full min-w-0 flex-col gap-8"
          : "flex w-full max-w-5xl min-w-0 flex-col gap-8"
      }
    >
      {children}
    </div>
  );
}

/**
 * The one notice a page shows in place of its content when the person may not
 * read it. The page keeps its title, so the person knows where they are.
 */
export function PageNotice({ children }: { children: string }): React.JSX.Element {
  return (
    <Alert data-slot="console-page-notice">
      <AlertDescription>{children}</AlertDescription>
    </Alert>
  );
}

export function ActionButton({
  action,
  variant,
  align = "end",
  size = "default",
}: {
  action: PageAction;
  /** "default" is the solid button. A page renders at most one. */
  variant: "default" | "outline" | "danger";
  align?: "start" | "end";
  /** "sm" is the size of a control in a result bar. */
  size?: "default" | "sm";
}): React.JSX.Element {
  const buttonVariant = variant === "default" ? "default" : "outline";
  const className =
    variant === "danger" ? "border-destructive/40 text-destructive hover:text-destructive" : "";

  if (action.unavailableReason) {
    return (
      <Unavailable reason={action.unavailableReason} align={align}>
        <Button type="button" variant={buttonVariant} size={size} className={className}>
          {action.label}
        </Button>
      </Unavailable>
    );
  }

  if (action.href !== undefined && action.external) {
    return (
      <Button asChild variant={buttonVariant} size={size} className={className}>
        <ExternalLink href={action.href}>{action.label}</ExternalLink>
      </Button>
    );
  }

  if (action.href !== undefined) {
    return (
      <Button asChild variant={buttonVariant} size={size} className={className}>
        <Link href={action.href}>
          <BackLabel>{action.label}</BackLabel>
        </Link>
      </Button>
    );
  }

  const pending = "pending" in action && action.pending === true;
  return (
    <Button
      type="button"
      variant={buttonVariant}
      size={size}
      className={className}
      onClick={action.onSelect}
      disabled={pending || action.blocked === true}
      aria-busy={pending || undefined}
    >
      {pending ? <Spinner aria-hidden="true" /> : null}
      {action.label}
    </Button>
  );
}

/**
 * The actions that have no button of their own, behind a three-dot button. A
 * single such action is not worth a menu: in a page header it is shown as a
 * plain button with its own name.
 */
export function MoreMenu({
  items,
  accessibleLabel = "More actions",
  size = "default",
}: {
  items: MenuAction[] | undefined;
  /** What the three dots stand for, for example "More actions for orders". */
  accessibleLabel?: string;
  /** "sm" is the row size. A row always gets the menu, so rows line up. */
  size?: "default" | "sm";
}): React.JSX.Element | null {
  if (!items || items.length === 0) return null;
  const [only] = items;
  if (items.length === 1 && only && size === "default") {
    return <ActionButton action={only} variant="outline" />;
  }
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          type="button"
          variant={size === "sm" ? "ghost" : "outline"}
          size={size === "sm" ? "icon-sm" : "icon"}
          aria-label={accessibleLabel}
          title={accessibleLabel}
        >
          <MoreHorizontal aria-hidden="true" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        {items.map((item) => {
          if (item.unavailableReason) {
            return (
              <DropdownMenuItem key={item.label} disabled className="flex-col items-start gap-0.5">
                <span>{item.label}</span>
                <span className="text-xs">{item.unavailableReason}</span>
              </DropdownMenuItem>
            );
          }
          if (item.href !== undefined) {
            return (
              <DropdownMenuItem key={item.label} asChild>
                {item.external ? (
                  <ExternalLink href={item.href}>{item.label}</ExternalLink>
                ) : (
                  <Link href={item.href}>{item.label}</Link>
                )}
              </DropdownMenuItem>
            );
          }
          return (
            <DropdownMenuItem key={item.label} onSelect={item.onSelect}>
              {item.label}
            </DropdownMenuItem>
          );
        })}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/**
 * The words of a way back, with the arrow that marks it. Every "Back to ..."
 * link and button in the templates is written through this, so they look alike.
 */
export function BackLabel({ children }: { children: string }): React.JSX.Element {
  if (!children.startsWith("Back to")) return <>{children}</>;
  return (
    <>
      <ArrowLeft aria-hidden="true" className="size-4 shrink-0" />
      {children}
    </>
  );
}

/** A section title inside a page. Pages have one h1, and sections are h2. */
export function SectionHeading({
  id,
  title,
  description,
  aside,
}: {
  id: string;
  title: string;
  description?: string;
  aside?: ReactNode;
}): React.JSX.Element {
  return (
    <div className="flex flex-wrap items-end justify-between gap-x-4 gap-y-2">
      <div className="flex min-w-0 flex-col gap-1">
        <h2 id={id} className="font-sans text-base font-medium text-foreground">
          {title}
        </h2>
        {description ? (
          <p className="max-w-2xl text-sm text-muted-foreground">{description}</p>
        ) : null}
      </div>
      {aside}
    </div>
  );
}

/**
 * Templates accept only their own section components as children. Each section
 * component carries a `consoleSection` name, and the template reads it to place
 * the section, so a page cannot add an element DESIGN.md does not have or
 * change the order of the ones it does.
 */
export type SectionName =
  | "table"
  | "alert"
  | "log"
  | "facts"
  | "fact"
  | "charts"
  | "chart"
  | "related"
  | "activity"
  | "danger"
  | "danger-action"
  | "step"
  | "operation"
  | "settings-section"
  | "catalog"
  | "catalog-group"
  | "catalog-entry"
  | "workbench-request"
  | "workbench-result";

export interface SectionElement {
  name: SectionName;
  element: ReactElement<Record<string, unknown>>;
}

function nameOf(element: ReactElement): SectionName | undefined {
  const type = element.type as { consoleSection?: SectionName };
  return typeof type === "function" || typeof type === "object" ? type.consoleSection : undefined;
}

/**
 * Flattens fragments, drops nothing-values, and rejects anything that is not
 * one of the allowed sections.
 */
export function readSections(
  children: ReactNode,
  template: string,
  allowed: readonly SectionName[]
): SectionElement[] {
  const sections: SectionElement[] = [];
  Children.forEach(children, (child) => {
    if (child === null || child === undefined || typeof child === "boolean") return;
    if (isValidElement<{ children?: ReactNode }>(child) && child.type === Fragment) {
      sections.push(...readSections(child.props.children, template, allowed));
      return;
    }
    const name = isValidElement(child) ? nameOf(child) : undefined;
    if (!name || !allowed.includes(name)) {
      throw new Error(
        `${template} accepts only these sections as children: ${allowed.join(", ")}. See DESIGN.md.`
      );
    }
    sections.push({ name, element: child as ReactElement<Record<string, unknown>> });
  });
  return sections;
}

/** Orders sections by the template's fixed anatomy, keeping same-named ones in page order. */
export function orderSections(
  sections: SectionElement[],
  order: readonly SectionName[]
): ReactElement[] {
  return order.flatMap((name) =>
    sections
      .filter((section) => section.name === name)
      .map((section, index) => (
        // biome-ignore lint/suspicious/noArrayIndexKey: sections of one name keep their page order
        <Fragment key={`${name}-${index}`}>{section.element}</Fragment>
      ))
  );
}
