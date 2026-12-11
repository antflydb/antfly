/**
 * Console templates.
 *
 * Every page is one of ListPage, DetailPage, CreatePage, SettingsPage,
 * CatalogPage, EntryPage or WorkbenchPage, built from the template for its
 * type. The templates own the layout and accept only their own sections, so a
 * page cannot compose a layout DESIGN.md does not have. DESIGN.md is the
 * grammar, and it ships at the root of this package.
 */

export { type PageCrumb, usePageBreadcrumb, usePublishPageBreadcrumb } from "./breadcrumb";
export {
  Catalog,
  CatalogEntry,
  type CatalogEntryProps,
  CatalogGroup,
  type CatalogGroupProps,
  CatalogPage,
  type CatalogPageProps,
  type CatalogProps,
} from "./catalog";
export {
  CHART_EMPTY,
  Chart,
  type ChartProps,
  type ChartSeries,
  Charts,
  type ChartsProps,
} from "./charts";
export { ConfirmDialog, type ConfirmDialogProps, type IdentityProof } from "./confirm-dialog";
export { CodeValue, type CodeValueProps, CopyValue, type CopyValueProps } from "./copy-value";
export {
  CreatePage,
  type CreatePageProps,
  Operation,
  type OperationProps,
  type OperationValue,
  Step,
  StepChecklist,
  type StepChecklistGroupedOption,
  type StepChecklistOption,
  type StepChecklistProps,
  StepError,
  type StepErrorProps,
  StepOperation,
  type StepOperationProps,
  type StepProps,
} from "./create-page";
export { Danger, DangerAction, type DangerActionProps, type DangerProps } from "./danger";
export {
  Activity,
  type ActivityEvent,
  type ActivityProps,
  DETAIL_ROW_LIMIT,
  DetailAlert,
  type DetailAlertProps,
  DetailPage,
  DetailPageError,
  DetailPageNotFound,
  type DetailPageNotFoundProps,
  type DetailPageProps,
  Fact,
  type FactProps,
  Facts,
  type FactsNote,
  type FactsProps,
  type IdentityPart,
  Log,
  type LogProps,
  type PageRange,
  type PageRefresh,
  Related,
  type RelatedProps,
  refreshIntervalLabel,
  type SectionState,
  SettingsPageAbsent,
  type SettingsPageAbsentProps,
  timeRangeLabel,
} from "./detail-page";
export {
  type EntryChoice,
  type EntryForm,
  EntryPage,
  type EntryPageProps,
  type EntryRow,
} from "./entry-page";
export { EntryShell, type EntryShellProps } from "./entry-shell";
export { readTextFilter, type TextFilter } from "./filtering";
export {
  FormField,
  type FormFieldControl,
  type FormFieldProps,
  JsonEditable,
  type JsonEditableProps,
  RepeatingGroup,
  type RepeatingGroupProps,
} from "./form-parts";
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
export { HeaderBreadcrumb, type HeaderBreadcrumbProps } from "./header-breadcrumb";
export { HiddenValueField, type HiddenValueFieldProps } from "./hidden-value-field";
export {
  type HighlightedSpan,
  HighlightedText,
  type HighlightedTextProps,
} from "./highlighted-text";
export { ListFilter, type ListFilterProps } from "./list-filter";
export { ListPage, type ListPageProps } from "./list-page";
export {
  CONSOLE_CONTENT_ID,
  ConsoleContent,
  documentTitle,
  SkipToContent,
} from "./page-arrival";
export { PageError, type PageErrorProps } from "./page-error";
export { PageInRange } from "./page-in-range";
export type {
  AllLink,
  CreateAction,
  CreateConfirmation,
  MenuAction,
  PageAction,
} from "./page-parts";
export { BackLabel } from "./page-parts";
export {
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
export { SecretRevealDialog, type SecretRevealDialogProps } from "./secret-reveal-dialog";
export {
  type SettingsLeavingAction,
  SettingsPage,
  type SettingsPageProps,
  type SettingsPreview,
  SettingsSection,
  type SettingsSectionProps,
} from "./settings-page";
export {
  CatalogPageSkeleton,
  CreatePageSkeleton,
  DetailPageSkeleton,
  ListPageSkeleton,
  PageSkeleton,
  SettingsPageSkeleton,
  TableSkeleton,
  WorkbenchPageSkeleton,
} from "./skeletons";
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
export { type StatusKind, StatusLabel, type StatusValue } from "./status-label";
export {
  type Column,
  LinkTable,
  type LinkTableProps,
  ListEmpty,
  type ListEmptyProps,
  ListPagination,
  type ListPaginationProps,
  type RecordAction,
  RecordsTable,
  type RecordsTableProps,
} from "./tables";
export { Unavailable, type UnavailableProps } from "./unavailable";
export {
  type WorkbenchFact,
  type WorkbenchKeep,
  type WorkbenchLayout,
  WorkbenchPage,
  type WorkbenchPageProps,
  type WorkbenchParts,
  type WorkbenchRan,
  WorkbenchRequest,
  type WorkbenchRequestProps,
  WorkbenchResult,
  type WorkbenchResultProps,
  type WorkbenchRun,
  type WorkbenchSample,
  type WorkbenchStep,
  type WorkbenchTurn,
  type WorkbenchViews,
} from "./workbench-page";
