import { Progress } from "@antfly/design-system";
import {
  WorkbenchPage,
  WorkbenchPageSkeleton,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { type ReactNode, useMemo } from "react";
import { ChoiceField } from "@/components/fields";
import { useIndexes } from "@/hooks/use-indexes";
import {
  type DocumentPreview,
  type ExplorerIndex,
  explorerErrorMessage,
  explorerIndexes,
  FULL_TEXT,
  FULL_TEXT_LABEL,
  movedLabel,
} from "@/lib/explorers";
import type { SearchIndex } from "@/lib/search";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

/** The value the index select gives the choice that names no vector index. */
const FULL_TEXT_VALUE = "__full_text__";

/** The index a search of an explorer reads: a vector index, or a full-text search where one is allowed. */
export function IndexField({
  value,
  indexes,
  fullText = false,
  help,
  onChange,
}: {
  value: string;
  indexes: SearchIndex[];
  /** True when the search may be a full-text search, which names no vector index. */
  fullText?: boolean;
  help?: string;
  onChange: (index: string) => void;
}) {
  const options = [
    ...indexes.map((index) => ({ value: index.name, label: index.label })),
    ...(fullText ? [{ value: FULL_TEXT_VALUE, label: FULL_TEXT_LABEL }] : []),
  ];
  return (
    <ChoiceField
      label="Index"
      help={help}
      value={value === FULL_TEXT ? FULL_TEXT_VALUE : value}
      options={options}
      onChange={(chosen) => onChange(chosen === FULL_TEXT_VALUE ? FULL_TEXT : chosen)}
    />
  );
}

/** A score: a bar that shows it as a share of the highest score of the result, and the number beside it. */
export function ScoreCell({
  score,
  share,
  label = "Score",
}: {
  score: string;
  share: number;
  /** What the score is, for the bar's name: "Rerank score". */
  label?: string;
}) {
  const percent = Math.round(share * 100);
  return (
    <div className="flex items-center justify-end gap-2" data-slot="explorer-score">
      <Progress
        value={percent}
        aria-label={`${label}, ${percent}% of the highest`}
        className="h-2 w-20 sm:w-28"
      />
      <span className="w-14 text-right font-mono text-xs tabular-nums">{score}</span>
    </div>
  );
}

/**
 * How far a ranking moved a document, as plain text: the words say the
 * direction and the distance, and the glyph before them shows the direction
 * to the eye. Nothing is colored.
 */
export function RankChange({ moved }: { moved: number }) {
  const { glyph, words } = movedLabel(moved);
  return (
    <span
      className="inline-flex items-center gap-1 whitespace-nowrap text-sm"
      data-slot="rank-change"
    >
      {glyph ? <span aria-hidden="true">{glyph}</span> : null}
      {words}
    </span>
  );
}

/**
 * A document in a row of a result: its key, the text that says what it is,
 * and two more of its fields beneath.
 */
export function DocumentCell({
  documentKey,
  preview,
  children,
}: {
  documentKey: string;
  preview: DocumentPreview;
  /** What the row adds under the document, such as its raw scores. */
  children?: ReactNode;
}) {
  return (
    <div className="flex max-w-xl min-w-48 flex-col gap-0.5 whitespace-normal">
      <span className="break-all font-mono text-xs leading-5 text-muted-foreground">
        {documentKey}
      </span>
      {preview.title ? (
        <span className="line-clamp-2 text-sm text-foreground">{preview.title}</span>
      ) : null}
      {preview.fields.map((field) => (
        <span key={field.name} className="line-clamp-1 text-xs text-muted-foreground">
          <span className="font-medium">{field.name}:</span> {field.value}
        </span>
      ))}
      {children}
    </div>
  );
}

/**
 * What the three explorers share around their workbench: the table of the
 * address, its vector indexes, and what stands in while they load, when they
 * fail to load and when this person may not read the table.
 */
export function ExplorerPage({
  title,
  description,
  run,
  missing,
  children,
}: {
  title: string;
  description: string;
  /** The label of the run button. */
  run: string;
  /** What to show in place of the request for a table whose indexes do not allow it, or null. */
  missing?: (
    table: Table,
    indexes: ExplorerIndex[]
  ) => { sentence: string; action: { label: string; href: string } } | null;
  children: (table: Table, indexes: ExplorerIndex[]) => ReactNode;
}) {
  const page = useTablePage("workbench");
  const stand = (
    props: Partial<Pick<Parameters<typeof WorkbenchPage>[0], "notice" | "loadError" | "missing">>,
    name: string
  ) => (
    <WorkbenchPage
      title={title}
      description={props.notice ? undefined : description}
      parents={[tableCrumb(name)]}
      run={{ label: run }}
      onRun={() => {}}
      onCancel={() => {}}
      {...props}
    >
      <WorkbenchRequest>{null}</WorkbenchRequest>
      <WorkbenchResult before="" />
    </WorkbenchPage>
  );
  if (page.state === "notice") return stand({ notice: page.notice }, page.name);
  if (page.state === "standing") return page.stand;
  return (
    <ExplorerOf key={page.table.name} table={page.table} stand={stand} missing={missing}>
      {children}
    </ExplorerOf>
  );
}

function ExplorerOf({
  table,
  stand,
  missing,
  children,
}: {
  table: Table;
  stand: (
    props: Partial<Pick<Parameters<typeof WorkbenchPage>[0], "loadError" | "missing">>,
    name: string
  ) => ReactNode;
  missing?: (
    table: Table,
    indexes: ExplorerIndex[]
  ) => { sentence: string; action: { label: string; href: string } } | null;
  children: (table: Table, indexes: ExplorerIndex[]) => ReactNode;
}) {
  const loaded = useIndexes(table.name);
  const indexes = useMemo(() => explorerIndexes(loaded.indexes), [loaded.indexes]);
  if (loaded.isLoading) return <WorkbenchPageSkeleton />;
  if (loaded.isError || loaded.denied) {
    return stand(
      {
        loadError: {
          title: "Unable to load this table's indexes",
          message: explorerErrorMessage("load", loaded.error),
          onRetry: loaded.refetch,
          retrying: loaded.isFetching,
        },
      },
      table.name
    );
  }
  const absent = missing?.(table, indexes) ?? null;
  if (absent) return stand({ missing: absent }, table.name);
  return children(table, indexes);
}
