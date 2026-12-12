# Changelog

## Unreleased

### Console entry

- A new entry, `@antfly/design-system/console`, holds the templates for the console's
  page types (`ListPage`, `DetailPage`, `CreatePage`, `SettingsPage`, `Catalog`,
  `EntryPage` with `EntryShell`, and `WorkbenchPage`) and the parts they are built from:
  `ConfirmDialog`, `SecretRevealDialog`, `Danger` and `DangerAction`, `RecordsTable` and
  `LinkTable`, `FormField`, `RepeatingGroup`, `StepChecklist`, `HiddenValueField`,
  `CodeValue`, `CopyValue`, `StatusLabel`, `Facts`, `Log`, `Chart` and `Charts`,
  `ListFilter`, `HighlightedText`, `HeaderBreadcrumb`, `PageError`, skeletons for each
  page type, and helpers for dates, sorting and paging kept in the address.
- `ConsoleProvider` gives the templates the app's link component, its navigation and the
  current path. Without a provider, links are plain anchors and the path is read from the
  browser's address.
- Every console page's column starts at the left edge of the content area, so a title
  stands in the same place from one page to the next. A workbench uses the full width of
  the content area. `EntryShell`, which has no sidebar, centers its page.
- `CreatePage` keeps its button pressable while the form is incomplete. Pressing it calls
  `onIncomplete`, moves the focus to the first field marked invalid and announces how many
  fields need a change. The button is disabled only while the request is pending or what
  the page depends on could not load. The form no longer runs the browser's own
  validation.
- `WorkbenchPage` leaves Cmd+Enter and Ctrl+Enter to a link or a button with the focus,
  to an open dialog, menu or list of options, and to a form that is not the request. The
  key is not taken when the request cannot run, or on a workbench with no run button. The
  second click of a double click on the run button is ignored, so a double click starts
  one run and does not cancel it.
- A `WorkbenchPage` that runs without the button (`run.on: "change"` or `"typing"`) does
  not run the request it opens with. It starts running once the person has changed
  something on the page: a field of the request, a sample or the reset. A change the page
  makes by itself, such as a field a loaded list fills in, does not start a run. A page
  whose request only reads the server's own tables and indexes says so with
  `run.onlyReadsServer`, and then runs the request it opens with and every change to it.
- `DESIGN.md`: a workbench field that can hold a credential is never kept in the
  browser's storage. It lasts in memory for as long as the page is open.
- A `WorkbenchPage` that runs as the person types (`run.on: "typing"`) announces a run
  only once it has settled. Its status line is not a live region, and a run that is still
  out is not announced.
- `ConsoleProvider` moves the focus to the new page's heading and announces the page when
  the path changes. It moves nothing on the first page, when only the query string
  changes, or when the page put the focus in its content itself. Given `product`, it sets
  the browser's title to "{page} · {object} · {product}".
- `ListFilter`, the name field of `ConfirmDialog` and the search field of `StepChecklist`
  are drawn by `FormField`, so their labels look like every other field's label. The JSON
  editor of a field is named with `aria-label` in place of a hidden label.
- `Chart` with `kind="bar"` fills each series' bars with a pattern over its color (solid,
  stripes, dots, lines, grid), and its legend draws each swatch the same way, so no two
  series are told apart by color alone.
- A `CatalogEntry` with `unavailableReason` stays in the order of the keyboard, marked
  `aria-disabled` and described by its reason, and cannot be followed.
- `dashboard.css` honours `prefers-reduced-motion: reduce` on a page that holds
  `.af-dashboard`: transitions and animations end at once and scrolling jumps, in the page
  and in the menus, dialogs and popovers it opens.
- The links of `HeaderBreadcrumb` are at least 24 pixels tall.
- `SkipToContent` and `ConsoleContent` are new: a "Skip to content" link, shown when it
  has the focus, and the region it leads to.
- `ConfirmDialog` hands the focus back to the control that opened it. When that control
  is gone, at once or soon after the dialog closes (a deleted row's action), the focus
  moves to the page's heading, or to `ConsoleContent` when the page has none, and is not
  left on the body.
- A page action or menu entry with `href` may be marked `external`. It is then a link that
  opens in a new tab, and its name says so to assistive technology.
- The Save button of a `SettingsSection` reads "Save" when no `saveLabel` is given.

### Alert

- `Alert` has `role="alert"` only for the destructive variant. Every other variant has
  `role="status"`. A caller's own `role` still wins.

### Command

- `CommandDialog` takes an optional `filter` that scores each item for the typed text.
  Without one, matching is unchanged. `commandScore` is the default scorer and
  `CommandFilter` is the type of a `filter`.

### DataTable

- The pager is shown only when there is more than one page. Its buttons are named
  "Previous page" and "Next page", and their icons are hidden from assistive technology.
- Columns sort by one default comparator unless a column names its own `sortingFn`: text
  without regard to case and with the numbers in it in numeric order ("item 9" before
  "item 10"), numbers and dates by amount, missing values (`null`, `undefined`, `NaN`)
  last in both directions, and equal rows in the order they came.
- One column sorts at a time. Shift-click no longer adds a second sorted column.
- A sort button goes ascending, descending, then back to the order the rows came in. Its
  arrow shows the current direction, its `title` says what the next click does, and its
  accessible name is the column's label alone.
- A column whose definition sets `enableSorting: true` and whose `header` is text gets a
  sort button in its header without rendering `DataTableSortButton`.
- Every header cell has `scope="col"`. A sorted column's header has `aria-sort` with its
  direction, and a column marked `enableSorting: true` that is not sorted has
  `aria-sort="none"`.
- New props: `label` names the table for assistive technology; `sorting` with
  `onSortingChange`, and `pagination` with `onPaginationChange`, let the caller keep the
  order and the page (a table whose page is kept by the caller draws no pager);
  `onFilteredRowCountChange` reports the number of rows the filter leaves; `paginate`
  set to false shows every row given; `bordered` set to false draws no border;
  `rowHref` and `rowLinkColumn` make one cell a link that covers its row, with the
  controls in other cells kept above it.
- The filter input is named by its placeholder for assistive technology.
- `SortingState`, `PaginationState` and `OnChangeFn` are exported beside `ColumnDef`.
- `DataTableSortButton` takes any column with `getIsSorted` and `toggleSorting`;
  `clearSorting` is optional. A column without it goes from descending back to
  ascending. The type it accepts is exported as `DataTableSortableColumn`, so a column
  built by hand can be typed against it.

### Sidebar

- At phone width, the sidebar sheet closes when the page changes and when a link inside
  it is followed, including a link to the page already shown. A press with a modifier
  key, which opens the link elsewhere, leaves it open.
- `SidebarSwitcherTrigger` takes `size` (`"lg"`, the default, or `"default"`, the height
  of a sidebar item) and `iconBox` (`"fixed"`, a square the width of a sidebar icon, or
  `"content"`, the icon's own size). `iconBox` defaults to `"fixed"` for `"lg"` and
  `"content"` for `"default"`. The icon's wrapper has `data-slot="sidebar-switcher-icon"`.

### Primitives

- `Progress` passes its `value` to its root, so the bar reports its value to assistive
  technology and its `data-state` follows it.
- `Slider` with one thumb gives the thumb the `aria-label` or `aria-labelledby` it was
  given, so a screen reader names the control it lands on. A slider with several thumbs
  keeps the name on its root.
- `Checkbox`, `RadioGroupItem`, `Switch` and the thumb of `Slider` take presses on an
  area of at least 24 by 24 pixels centered on them, the least target size. They look as
  they did.

### Design-system check

- The package ships `DESIGN.md`, the grammar for console pages, and `PRIMITIVES.md` with
  `primitives.json`, the table from what a page needs to the component that meets it and
  its import path.
- The repository's design-system check (`scripts/lint-design-system.mjs`) reads
  `primitives.json` and fails a raw control, a field built by hand, an inline color or
  pixel size, a color written in a class name, and a clicked `div`. Its messages name the
  component from the same table. An exception is a comment of the form
  `// design-system: allow <rule> because <reason>`.
