import {
  type Column,
  ListFilter,
  ListPage,
  PageInRange,
  RecordsTable,
} from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { usePrivacyFindings } from "@/hooks/use-privacy";
import {
  categoryLabel,
  FINDINGS_PAGE_SIZE,
  type FindingFilters,
  findingConfidence,
  findingKey,
  findingSpan,
  type PrivacyFinding,
  privacyErrorMessage,
  privacyFindingsPath,
  readFindingFilters,
  readFindingsPage,
} from "@/lib/privacy";
import { privacyCrumbs, usePrivacyPage } from "./use-privacy-page";

const EMPTY =
  "No findings yet. A finding is a piece of sensitive information the policy found in a document.";

const columns: Column<PrivacyFinding>[] = [
  {
    header: "Document",
    cell: (finding) => <span className="break-all font-mono text-xs">{finding.document}</span>,
  },
  {
    header: "Field",
    cell: (finding) => <span className="font-mono text-xs">{finding.field}</span>,
  },
  { header: "Category", cell: (finding) => categoryLabel(finding.category) },
  { header: "Span", cell: findingSpan },
  {
    header: "Confidence",
    align: "end",
    cell: (finding) => findingConfidence(finding) ?? "Not given",
  },
];

const NO_ROWS = <RecordsTable label="Findings" rows={[]} rowKey={() => ""} columns={columns} />;

function PrivacyFindings({ table, configured }: { table: string; configured: boolean }) {
  const [params] = useSearchParams();
  const filters = readFindingFilters(params);
  const page = readFindingsPage(params);
  const filtered = Object.values(filters).some(Boolean);
  const loaded = usePrivacyFindings(table, filters, FINDINGS_PAGE_SIZE, page, {
    enabled: configured,
  });
  const found = loaded.findings;
  const rows = found?.findings ?? [];
  const pending = found?.pending_documents ?? 0;
  const narrow = (change: Partial<FindingFilters>) =>
    privacyFindingsPath(table, { ...filters, ...change });

  return (
    <>
      <ListPage
        title="Privacy findings"
        description={
          pending > 0
            ? `What the policy found in this table's documents. ${pending === 1 ? "1 document is" : `${pending.toLocaleString("en-US")} documents are`} still waiting to be inspected.`
            : "What the policy found in this table's documents, one finding to a row."
        }
        parents={privacyCrumbs(table)}
        empty={
          configured
            ? EMPTY
            : "This table has no privacy policy, so it has no findings. Save a policy in Privacy settings."
        }
        // The filters are sent to the server, which matches each one exactly.
        filters={
          configured ? (
            <div className="flex flex-wrap items-end gap-3">
              <ListFilter
                label="Document"
                value={filters.document}
                hrefFor={(document) => narrow({ document })}
              />
              <ListFilter
                label="Field"
                value={filters.field}
                hrefFor={(field) => narrow({ field })}
              />
              <ListFilter
                label="Category"
                value={filters.category}
                hrefFor={(category) => narrow({ category })}
              />
            </div>
          ) : undefined
        }
        filtered={filtered}
        loading={configured && loaded.isLoading}
        error={
          loaded.isError || loaded.denied
            ? {
                message: privacyErrorMessage("findings", loaded.error),
                onRetry: loaded.refetch,
                retrying: loaded.isFetching,
              }
            : null
        }
        pagination={
          page > 1 || found?.next_cursor
            ? {
                page,
                pageCount: null,
                hasNext: !!found?.next_cursor,
                hrefForPage: (next) => privacyFindingsPath(table, filters, next),
              }
            : undefined
        }
      >
        <RecordsTable label="Findings" rows={rows} rowKey={findingKey} columns={columns} />
      </ListPage>
      {/* An address that names a page the list does not have goes back to the first. */}
      <PageInRange outOfRange={loaded.outOfRange} href={privacyFindingsPath(table, filters)} />
    </>
  );
}

/** Privacy findings: every finding of one table's policy. */
export function PrivacyFindingsPage() {
  const page = usePrivacyPage("list");
  if (page.state === "notice") {
    return (
      <ListPage
        title="Privacy findings"
        parents={privacyCrumbs(page.table)}
        notice={page.notice}
        empty={EMPTY}
      >
        {NO_ROWS}
      </ListPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <PrivacyFindings table={page.table} configured={page.privacy.status.configured} />;
}
