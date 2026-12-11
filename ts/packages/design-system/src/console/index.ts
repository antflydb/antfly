/**
 * Console page templates.
 *
 * This entry holds what the templates share: the provider that supplies an
 * app's router, the breadcrumb a page publishes, and the helpers that read a
 * list's order and page from its address. DESIGN.md is the grammar the
 * templates follow, and it ships at the root of this package.
 */

export { type PageCrumb, usePageBreadcrumb, usePublishPageBreadcrumb } from "./breadcrumb";
export {
  type DateInput,
  formatBytes,
  formatCalendarDate,
  formatCalendarMonth,
  formatCount,
  formatDate,
  formatDateTime,
  formatDateTimeSeconds,
  formatRelative,
  formatTime,
  humanize,
  midSentence,
} from "./format";
export {
  PageInRange,
  pageBeforeEnd,
  pageCountOf,
  pageParam,
  readPage,
  wholeListPage,
} from "./paging";
export {
  ConsoleLink,
  type ConsoleLinkProps,
  type ConsoleNavigateOptions,
  ConsoleProvider,
  type ConsoleProviderProps,
  type ConsoleRouter,
  useConsole,
} from "./provider";
export {
  type ListSort,
  listHref,
  nextSort,
  readSort,
  type SortedList,
  type Sorters,
  type SortValue,
  sortDate,
  sortList,
  sortRows,
  type TableSort,
} from "./sorting";
