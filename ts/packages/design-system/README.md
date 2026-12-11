# @antfly/design-system

The official Antfly component library. shadcn/ui primitives (radix-vega style, on the `radix-ui` package), compound components, and brand blocks, built on Tailwind v4 with the Aeonik typeface and OKLch design tokens.

## Install

```bash
pnpm add @antfly/design-system
```

Peer deps (install in your app): `react ^19`, `react-dom ^19`, `tailwindcss ^4`.

## Wire up Tailwind (Next.js / Tailwind v4)

```css
/* app/globals.css */
@import "@antfly/design-system/styles.css";

/* scan library classes so they survive production purge */
@source "../../node_modules/@antfly/design-system/dist/**/*.js";
```

No PostCSS config needed beyond Tailwind v4 defaults. Dark mode is class-based (`<html class="dark">`).

`theme` also defines the state variants the shadcn components use (`data-open:`,
`data-checked:`, `data-disabled:`, and the rest) and the `scroll-fade-*` and
`shimmer` utilities, so an app that imports it can use them too.

If your app CSS uses `@apply`, import the raw Tailwind contract instead of the
compiled stylesheet:

```css
@import "tailwindcss";
@import "@antfly/design-system/tokens";
@import "@antfly/design-system/theme";
@import "@antfly/design-system/charts.css";
@import "@antfly/design-system/dashboard.css";

@custom-variant dark (&:is(.dark *));
```

## Use

```tsx
import { Button, Card, CardContent } from "@antfly/design-system";

export function SignInCard() {
  return (
    <Card>
      <CardContent className="flex items-center justify-between p-6">
        <p className="font-display text-xl">Welcome back</p>
        <Button>Sign in</Button>
      </CardContent>
    </Card>
  );
}
```

## Exports

- `.` — all components, `cn()`, and the code highlighting helpers
  (`useHighlightedCode`, `highlightCode`)
- `./styles.css` — tokens, fonts, Tailwind theme
- `./tokens` — raw CSS variables only (no Tailwind directives)
- `./theme` — Tailwind v4 theme mappings for canonical tokens
- `./primitives` — shadcn/ui-style low-level React primitives
- `./brand` — Antfly/SearchAF brand primitives and lightweight brand blocks
- `./components` — compound product components built from primitives
- `./charts` — chart helpers and Recharts wrappers
- `./charts.css` — chart CSS variables for custom renderers
- `./dashboard.css` — light dashboard/status CSS contract for shared layout hooks
- `./console`: the console page templates, their router provider, and the list sorting
  and paging helpers (see [Console pages](#console-pages))
- `./templates` — reserved for documented composition templates
- `./examples` — reserved for non-canonical examples
- `./fonts/*` — raw Aeonik TTFs if you need to serve them yourself

## Borders

Every component chassis routes its border width through `--border-width`
(default `1px`, declared in `tokens/borders.css`), referenced in classes as
`border-(length:--border-width)`. Color follows one doctrine:

- **In-flow surfaces** (Card, table rails, Tabs rail, toolbar, Sidebar) use
  `--border` — quiet separators that recede into the page.
- **Floating surfaces** (Dialog, Popover, menus, Sheet, Select content) use
  `--border-strong` plus one soft shadow, the only shadows in the system.
  Everything in the page flow stays flat.
- **Interactive controls** (Input, Textarea, Select trigger, Checkbox,
  outline Buttons) use `--input`, a step firmer than `--border`, so controls
  read as affordances while chrome melts away.

## Corners

The page is square; the things you hold are rounded. Page structure
(sections, rules, rails, full-bleed bands, in-flow callouts) stays square.
Controls use `rounded-sm`/`rounded-md` (4px/6px), cards and floating
surfaces `rounded-lg` (10px), dialogs and the product frame `rounded-xl`
(12px). Radii live in `tokens/radii.css`.

## Buttons and badges

The default Button is an ink fill that contrasts the theme (dark on light,
light on dark) — the everyday primary. The amber fill lives on
`variant="brand"` (Button and Badge alike) and is reserved for special,
infrequent actions — creating a table, not applying a filter — at most once
per screen. The default Badge is a quiet hairline chip.

## Building blocks

Reach for these before hand-rolling the same thing in an app.

- **Spinner** for anything loading. It carries `role="status"` and a label,
  so screen readers announce it. Put it inside a disabled Button while an
  action runs.
- **Kbd** and **KbdGroup** for keyboard shortcuts. Keys are data, so they
  render in mono.
- **Item** for lists of things: tables, models, connections. Stack Items in
  an `ItemGroup` as border-separated rows instead of laying records out as
  card grids. Pass `asChild` with a link to make a whole row clickable.
- **Field** for forms. `Field`, `FieldLabel`, `FieldDescription`, and
  `FieldError` line up label, help text, and error the same way everywhere.
  Set `data-invalid` on the Field and `aria-invalid` on the control when a
  value is wrong. `FieldSet` and `FieldLegend` group related fields, and a
  `FieldLabel` wrapping a horizontal `Field` makes a selectable choice card.
  Field works with any form library. The `Form*` components remain for
  existing react-hook-form screens.
- **Empty** for empty states built from parts. `EmptyState` and
  `AntyEmptyState` are the ready-made versions and are built on it.
- **CodeBlock** for code, JSON, logs, and diffs, with optional line
  numbers, highlighted lines, `added`/`removed` diff lines, wrapping, and a
  copy button. `useHighlightedCode(code, language)` returns highlighted
  lines and tokenizes only the new lines while a response streams.
  `highlightCode` does the same on the server. Each language's grammar
  loads the first time it is used.
- **Message**, **MessageScroller**, and **Trace** for AI conversations.
  Message lays out one turn. MessageScroller keeps the newest turn in view
  while it streams and offers a jump-to-latest button. Trace lists an
  agent's steps (searches, tool calls, reasoning) with a status per line
  (`running` shimmers, `error` turns red, `pending` dims), and a step can
  expand to show its details.

Selection is shown with a check mark in foreground ink, never an amber
dot: Select, Switcher, MultiSelect, and radio items in menus all follow this.

## Layout

`Stack`, `Inline`, and `Section` encode the system's whitespace rhythm so
pages don't hand-roll margins: `Stack`/`Inline` take `gap="sm" | "md" | "lg"`
(0.75rem / 1.5rem / 2.5rem), and `Section` is a page band (`py-10 md:py-12`;
`size="lg"` gives the `py-16 md:py-24` marketing scale).

## Typography

The library ships three type registers: **Aeonik** (display / brand moments), **Inter** (all interface text: controls, labels, headings, body), and **Mono** (data: IDs, values, code). The decision rule:

> *Is this text data, or is it interface? Mono if it's data. Inter for everything else. Aeonik only when it's a brand moment.*

See [`TYPOGRAPHY.md`](TYPOGRAPHY.md) for the full register breakdown, when to use each, tracking and weight conventions, and a per-component reference table.

## Dashboard Shell

Dashboards should import the raw Tailwind contract plus `dashboard.css`, then
scope product UI under `.af-dashboard`.

The dashboard contract should stay quiet. Components like `DashboardPage`,
`DashboardToolbar`, `AuthShell`, `StatusScreen`, and `StatusCard` exist to
standardize structure, spacing, and composition points; they should not create a
new dashboard-only visual language. Prefer the existing primitives (`Card`,
`Button`, `Badge`, form controls, table primitives) for visible surfaces, and
let app/product context decide any stronger composition.

When a shared dashboard component starts adding custom gradients, shadows,
typography scales, sidebar/table/input overrides, or status-card styling, treat
that as a signal to pause and validate the aesthetic with a user before making it
canonical. Keep global dashboard CSS minimal and avoid broad descendant styling
that changes existing primitives by virtue of living under `.af-dashboard`.

```tsx
import {
  DashboardPage,
  DashboardPageActions,
  DashboardPageDescription,
  DashboardPageHeader,
  DashboardPageTitle,
  DashboardToolbar,
} from "@antfly/design-system/components";

export function TablesPage() {
  return (
    <div className="af-dashboard">
      <DashboardPage>
        <DashboardPageHeader>
          <div>
            <DashboardPageTitle>Tables</DashboardPageTitle>
            <DashboardPageDescription>Manage table schemas and indexes.</DashboardPageDescription>
          </div>
          <DashboardPageActions>{/* buttons */}</DashboardPageActions>
        </DashboardPageHeader>

        <DashboardToolbar>{/* filters or status chips */}</DashboardToolbar>
      </DashboardPage>
    </div>
  );
}
```

Use `AuthShell`, `StatusScreen`, and `StatusCard` for login, loading, access
denied, and app-error states that live outside the sidebar/dashboard route.

```tsx
import { StatusCard, StatusScreen } from "@antfly/design-system/components";
import { Card, CardDescription, CardHeader, CardTitle } from "@antfly/design-system";

export function AccessDenied() {
  return (
    <StatusScreen>
      <StatusCard>
        <Card>
          <CardHeader className="text-center">
            <CardTitle>Access Denied</CardTitle>
            <CardDescription>
              You do not have permission to access this page.
            </CardDescription>
          </CardHeader>
        </Card>
      </StatusCard>
    </StatusScreen>
  );
}
```

## Console pages

[`DESIGN.md`](DESIGN.md) is the grammar for Antfly's consoles: the seven page types and
the rules for actions, confirmations, permissions, errors, empty and loading states,
tables and wording. Read it before building a console page. It ships in the package.

`@antfly/design-system/console` holds one template for each page type. A page is built
from its template and does not compose its own layout.

| Page type | Template | Its sections |
|-----------|----------|--------------|
| List | `ListPage` | `LinkTable` or `RecordsTable`, and optionally a `Catalog` |
| Detail | `DetailPage` | `DetailAlert`, `Facts`, `Charts`, `Related`, `Log`, `Activity`, `Danger` |
| Create | `CreatePage` | `Step`, `Operation` |
| Settings | `SettingsPage` | `SettingsSection`, `Danger` |
| Catalog | `CatalogPage` | `Catalog`, `CatalogGroup`, `CatalogEntry` |
| Entry | `EntryPage` | none: it takes its rows, actions and its one short form as props |
| Workbench | `WorkbenchPage` | `WorkbenchRequest`, `WorkbenchResult` |

A template throws when a page gives it a child that is not one of its sections, or breaks
a rule it can check. Each page type has a skeleton (`ListPageSkeleton` and the rest) for
loading. `ConfirmDialog`, `SecretRevealDialog`, `CopyValue`, `StatusLabel`, `Unavailable`,
`RepeatingGroup`, `JsonEditable` and the formatters (`formatDate`, `formatBytes`,
`humanize`) are the shared parts.

Parts a page or a shell uses beside its template:

- **`HiddenValueField`** is the field a secret or a password is typed into. The value is
  hidden as it is typed, and a labelled checkbox under the field shows it. `showLabel`
  sets the checkbox's words ("Show password"), and `autoComplete` says what a browser may
  fill in. It has no icon button.
- **`ListFilter`** is a text filter for the `filters` slot of `ListPage`: a visible label
  and a field. `readTextFilter` reads the text from the address, and the field writes it
  back with `sorted.hrefForFilters`, so a change of text keeps the order and starts at
  page 1. See the example below.
- **`HeaderBreadcrumb`** draws the breadcrumb of a console's header. Give it the crumbs
  the navigation knows for the current address (`base`), and it adds the crumbs the
  page published through its template. At phone width it shows the current page alone.
- **`DetailPage`'s `titleCopy`** puts the copy control beside the title, for an object
  whose name is its identifier. Such a page passes no identity line for the name.
- **`SettingsPageAbsent`** stands at the settings address of an object that has no
  settings: "No settings for this {noun}", one sentence saying why, and the way back to
  the object.
- **`ConfirmDialog`** hands the focus back to the control that opened it when it closes,
  when that control is still on the page.
- **`RecordsTable`'s `rowAction`** gives each row one plain button, for a list of things
  added to a parent whose rows have no page of their own ("Remove permission"). The
  button is named for its row with `rowName`. The action's column stays at the right
  edge of the table while the other columns scroll under it, so the action is in reach
  at phone width.
- **`SettingsSection`'s `saveDeniedReason`** is for a person who may not save a section.
  The form stays readable: its values are shown, its controls are disabled, and the one
  line saying who can save is beside Save without the form having changed. `unavailable`
  is for a section nobody can change right now.
- **`SettingsSection`'s preview** may be worked out only when asked. `preview.run` is the
  plain button that works it out ("Scan sample"), and `preview.fields` holds what it is
  worked out on, such as a field for a few document keys.
- **`SettingsPage`'s `parents`** names what the object in the back link sits under, for
  an object the sidebar does not name by itself (a table's privacy). The breadcrumb then
  reads parent, object, page.
- **`WorkbenchResult`'s `error.data`** shows the server's own message for a refused
  request as data, in a code block under the alert, with a copy button. Give it only
  when the request was written as JSON or as a statement. `PageError` takes the same
  `data`.
- **`WorkbenchResult`'s `error.unconfirmed`** leaves the retry out of the alert, for a
  failed request that may have been applied. `PageError` takes `noRetry` for the same.
- **`Sidebar`** is a sheet over the page at phone width. It closes when a link in it is
  followed and when the path `ConsoleProvider` gives changes, so every console gets it.
- **`EntryShell`** is the plain shell around an entry page shown before the person is
  inside a scope. `product` is the product's name and `mark` its logo. `account` names
  the signed-in account, and `onSignOut` adds "Sign out".

### Connect your router

The templates draw links and change the address through `ConsoleProvider`. Give it your
router's link, a `navigate` function and the current path, once, at the root of the app.
`navigate` is called for changes that stay on the page (a sort order, a time range, a
result view), so it must keep the scroll position.

Next.js:

```tsx
"use client";

import { ConsoleProvider } from "@antfly/design-system/console";
import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { type ReactNode, useCallback } from "react";

export function Console({ children }: { children: ReactNode }) {
  const router = useRouter();
  const navigate = useCallback(
    (href: string, options?: { replace?: boolean }) =>
      options?.replace
        ? router.replace(href, { scroll: false })
        : router.push(href, { scroll: false }),
    [router]
  );
  return (
    <ConsoleProvider Link={Link} navigate={navigate} pathname={usePathname()}>
      {children}
    </ConsoleProvider>
  );
}
```

React Router, whose link takes `to`:

```tsx
import { type ConsoleLinkProps, ConsoleProvider } from "@antfly/design-system/console";
import { type ReactNode, useCallback } from "react";
import { Link, useLocation, useNavigate } from "react-router-dom";

function RouterLink({ href, ...props }: ConsoleLinkProps) {
  return <Link to={href} {...props} />;
}

export function Console({ children }: { children: ReactNode }) {
  const go = useNavigate();
  const navigate = useCallback(
    (href: string, options?: { replace?: boolean }) =>
      go(href, { replace: options?.replace, preventScrollReset: true }),
    [go]
  );
  return (
    <ConsoleProvider Link={RouterLink} navigate={navigate} pathname={useLocation().pathname}>
      {children}
    </ConsoleProvider>
  );
}
```

Addresses given to the templates are paths inside the app. A router that serves the app
under a base path adds it in its own link and `navigate`.

#### Without a provider

The templates work without a `ConsoleProvider`, for a page that has no router:

- A link is a plain `<a href>`. Following it loads the page it leads to.
- A change that stays on the page (a sort order, a page number, a result view, a page
  rewritten by `PageInRange`) changes the address with `history.pushState` or
  `history.replaceState` and then dispatches a `popstate` event. Nothing is loaded.
- The current path is read from `window.location.pathname`, and read again on `popstate`.
  The breadcrumb a template publishes is kept under that path.

The templates read only the path. A page that reads its own search parameters (`sort`,
`dir`, `page`, a result view) must read `window.location.search` again on `popstate`, or
it keeps drawing the order and page it started with:

```tsx
import { useMemo, useSyncExternalStore } from "react";

const subscribe = (listener: () => void) => {
  window.addEventListener("popstate", listener);
  return () => window.removeEventListener("popstate", listener);
};

function useSearch(): URLSearchParams {
  const search = useSyncExternalStore(subscribe, () => window.location.search, () => "");
  return useMemo(() => new URLSearchParams(search), [search]);
}
```

With a provider the path comes from the provider, and `useConsole` does not listen to
`popstate`.

### A list that sorts and pages in the address

```tsx
import {
  formatDate,
  LinkTable,
  ListPage,
  ListPagination,
  PageInRange,
  sortDate,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";

const PAGE_SIZE = 20;

export function TablesPage({ tables, searchParams }: Props) {
  const sorted = sortList(
    tables,
    { name: (table) => table.name, created: (table) => sortDate(table.createdAt) },
    searchParams,
    "/tables"
  );
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, tables.length, PAGE_SIZE);
  return (
    <ListPage
      title="Tables"
      create={{ label: "Create table", href: "/tables/new" }}
      empty="No tables yet. A table holds the documents you search."
      pagination={{ page, pageCount, hrefForPage: sorted.hrefForPage }}
    >
      <LinkTable
        label="Tables"
        rows={sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE)}
        rowKey={(table) => table.name}
        href={(table) => `/tables/${table.name}`}
        name={(table) => table.name}
        columns={[{ header: "Created", sortKey: "created", cell: (table) => formatDate(table.createdAt) }]}
        sort={sorted.sort}
      />
    </ListPage>
  );
}
```

A list long enough to need it takes a text filter. The text is kept in the address as
`?q=`, beside the order and the page:

```tsx
const filter = readTextFilter(searchParams);
const matching = tables.filter((table) => filter.matches(table.name));
const sorted = sortList(matching, sorters, searchParams, "/tables", filter.params);

<ListPage
  title="Tables"
  filtered={filter.active}
  filters={
    <ListFilter
      label="Name"
      value={filter.text}
      hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
    />
  }
  ...
>
```

Render `<PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />` beside the
page to rewrite an address that names a page the list does not have. `searchParams` is
anything with a `get(name)` method: `useSearchParams()` in Next.js, `useSearchParams()[0]`
in React Router. The helpers that read the page and the order (`readPage`, `wholeListPage`,
`pageCountOf`, `pageBeforeEnd`, `sortList`, `listHref`) are plain functions, so a server
component can call them. `PageInRange` is a client component.

### DataTable

`DataTable` in the main entry is the general table: rows held in the browser, with
sorting, paging and one text filter.

```tsx
import { type ColumnDef, DataTable } from "@antfly/design-system";

const columns: ColumnDef<Index>[] = [
  { accessorKey: "name", header: "Name", enableSorting: true },
  { accessorKey: "documents", header: "Documents", enableSorting: true },
];

<DataTable label="Indexes" columns={columns} data={indexes} filterColumn="name" />;
```

What it does:

- **`label`** names the table for assistive technology, usually with the plural noun. It
  is optional in the type, and every table is expected to pass one.
- **`bordered`** defaults to `true`. Pass `bordered={false}` for a flat table.
- **Sort buttons.** A column with `enableSorting: true` and a text `header` gets a sort
  button without writing one. A column whose header is a function renders
  `DataTableSortButton` itself. The button's accessible name is the column's label, its
  `title` says what the next press does, and the header cell carries `aria-sort`.
- **Sort cycle.** A header goes ascending, descending, then back to the order the rows
  came in. One column sorts at a time.
- **Default order.** Unless a column names its own `sortingFn`, text is compared without
  regard to case and with numbers in order ("item 9" before "item 10"), missing values
  (`null`, `undefined`, `NaN`) come last in both directions, and rows that
  compare equal stay in the order they came.
- **Pager.** The table keeps its own page of `pageSize` rows (10 by default). The pager
  is drawn only when there is more than one page, and its buttons read "Previous page"
  and "Next page". `paginate={false}` shows every row it is given.
- **Controlled order and page.** Give `sorting` with `onSortingChange`, or `pagination`
  with `onPaginationChange`, to keep either in your own state, for example in the
  address. With a controlled page the table cuts the rows and draws no pager: you draw
  your own.
- **Filter with a controlled page.** The filter of `filterColumn` is the table's own.
  When it changes, the table calls `onPaginationChange` with page index 0. A page past
  the end of the rows the filter leaves is drawn as the last page that has rows.
  `onFilteredRowCountChange` is called with the number of rows the filter leaves, when
  the table is first drawn and whenever that number changes, so you can count your
  pages from it.
- **Row links.** `rowHref` makes each row one link: the cell of `rowLinkColumn` (the
  first column by default) holds a link that covers the row, drawn with the app's link
  from `ConsoleProvider`. Links, buttons and fields in the other cells stay above it and
  take their own clicks.

```tsx
const [pagination, setPagination] = useState({ pageIndex: 0, pageSize: 20 });
const [rowCount, setRowCount] = useState(indexes.length);
const pageCount = Math.max(1, Math.ceil(rowCount / pagination.pageSize));

<DataTable
  label="Indexes"
  columns={columns}
  data={indexes}
  filterColumn="name"
  pagination={pagination}
  onPaginationChange={setPagination}
  onFilteredRowCountChange={setRowCount}
/>;
```

### Tests

The package is tested with Vitest and Testing Library: `pnpm --filter
@antfly/design-system test`. Tests sit beside the code as `*.test.tsx`.

## Migration Guidance

`@antfly/design-system` is the canonical source for Antfly and SearchAF visual
decisions. Shared marketing and dashboard work should start here when it defines
tokens, typography, primitive UI, brand assets, chart styling, or repeated layout
patterns.

Keep app-specific page composition in the app until a pattern is reused across
multiple product surfaces. Prefer examples/templates for marketing sections
before promoting them to stable component exports.

For dashboard and status surfaces, preserve the same bias: centralize the parts
that remove duplicated layout decisions, but keep aesthetics conservative until
they have been reviewed in a real app. The shared package should make the
obvious composition easy without making every consumer inherit a new look.

## Density

Set `data-density="compact"` or `data-density="comfortable"` on any ancestor (html, body, or a container) to rescale every spacing utility underneath it:

```html
<html data-density="comfortable">
  ...
</html>
```

Tailwind v4 compiles `h-*`, `p-*`, `m-*`, `gap-*`, etc. to `calc(var(--spacing) * N)`. The library overrides `--spacing` inside the `[data-density]` scope, so Button heights, Card padding, Hero/CTA section padding, and every other spacing utility scale together. No prop drilling, no component forks.

- **compact** — 0.22rem (~12% tighter), for dense dashboards
- **default** — 0.25rem (Tailwind's baseline), attribute unset
- **comfortable** — 0.3rem (~20% airier), for marketing pages with breathing room

Scope it globally (on `<html>`) or locally (on a container for a single section). Fine-grained one-offs can still use `className` overrides on individual components.

## License

Apache-2.0. See `LICENSE`. Third-party material, including the shadcn/ui-derived
components and the Aeonik font files, keeps its own terms; see
`THIRD_PARTY_NOTICES.md`.
