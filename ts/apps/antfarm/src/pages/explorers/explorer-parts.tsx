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
import { explorerErrorMessage, FULL_TEXT, FULL_TEXT_LABEL } from "@/lib/explorers";
import { type SearchIndex, vectorIndexes } from "@/lib/search";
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

/** A score, with a bar that shows it as a share of the highest score of the result. */
export function ScoreCell({ score, share }: { score: string; share: number }) {
  return (
    <div className="flex min-w-24 flex-col items-end gap-1">
      <span className="font-mono text-xs tabular-nums">{score}</span>
      <Progress value={Math.round(share * 100)} aria-hidden="true" className="h-1 w-24" />
    </div>
  );
}

/** A document in a row of a result: its key, with the first text it holds beneath. */
export function DocumentCell({
  documentKey,
  preview,
}: {
  documentKey: string;
  preview: string | null;
}) {
  return (
    <div className="flex max-w-xl min-w-48 flex-col gap-0.5 whitespace-normal">
      <span className="break-all font-mono text-xs leading-5">{documentKey}</span>
      {preview ? (
        <span className="line-clamp-2 text-xs text-muted-foreground">{preview}</span>
      ) : null}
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
    indexes: SearchIndex[]
  ) => { sentence: string; action: { label: string; href: string } } | null;
  children: (table: Table, indexes: SearchIndex[]) => ReactNode;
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
    indexes: SearchIndex[]
  ) => { sentence: string; action: { label: string; href: string } } | null;
  children: (table: Table, indexes: SearchIndex[]) => ReactNode;
}) {
  const loaded = useIndexes(table.name);
  const indexes = useMemo(() => vectorIndexes(loaded.indexes), [loaded.indexes]);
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
