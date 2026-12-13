import { toast } from "@antfly/design-system";
import {
  type Column,
  DetailAlert,
  DetailPage,
  Fact,
  Facts,
  Log,
  RecordsTable,
  Related,
} from "@antfly/design-system/console";
import { usePrivacyFindings, usePrivacyScan, useStartPrivacyScan } from "@/hooks/use-privacy";
import {
  categoryLabel,
  coverageSentence,
  FINDINGS_SHOWN,
  findingConfidence,
  findingKey,
  findingsSentence,
  modeLabel,
  NO_FINDING_FILTERS,
  PRIVACY_DESCRIPTION,
  type Privacy,
  type PrivacyFinding,
  privacyErrorMessage,
  privacyFindingsPath,
  privacySettingsPath,
  privacyStatus,
  protectedSentence,
  replacementLabel,
  scanFailures,
  scanSentence,
  sensitivityLabel,
} from "@/lib/privacy";
import { tableCrumb } from "../tables/use-table-page";
import { usePrivacyPage } from "./use-privacy-page";

const findingColumns: Column<PrivacyFinding>[] = [
  {
    header: "Document",
    cell: (finding) => <span className="break-all font-mono text-xs">{finding.document}</span>,
  },
  {
    header: "Field",
    cell: (finding) => <span className="font-mono text-xs">{finding.field}</span>,
  },
  { header: "Category", cell: (finding) => categoryLabel(finding.category) },
  {
    header: "Confidence",
    align: "end",
    cell: (finding) => findingConfidence(finding) ?? "Not given",
  },
];

function PrivacyDetail({ table, privacy }: { table: string; privacy: Privacy }) {
  const { status } = privacy;
  const configured = status.configured;
  const scanned = usePrivacyScan(table, configured ? status.scan_id : undefined);
  const startScan = useStartPrivacyScan(table);
  // One more than is shown is asked for, so the section knows whether there are more.
  const findings = usePrivacyFindings(table, NO_FINDING_FILTERS, FINDINGS_SHOWN + 1, 1, {
    enabled: configured,
  });
  const rows = findings.findings?.findings ?? [];
  const policy = status.policy;

  const scan = async () => {
    try {
      await startScan.mutateAsync();
      toast.success("Scan started");
    } catch (cause) {
      toast.error(privacyErrorMessage("scan", cause));
    }
  };

  return (
    <DetailPage
      title="Privacy"
      parents={[tableCrumb(table)]}
      status={privacyStatus(status, scanned.scan)}
      primaryAction={{
        label: "Scan table",
        onSelect: () => void scan(),
        pending: startScan.isPending,
        unavailableReason: configured
          ? undefined
          : "Save a policy in Settings before scanning the table.",
      }}
      actions={[{ label: "Settings", href: privacySettingsPath(table) }]}
    >
      {configured ? null : (
        <DetailAlert kind="info" title="Privacy is off">
          {`This table has no privacy policy. ${PRIVACY_DESCRIPTION}`}
        </DetailAlert>
      )}
      {status.external_processing ? (
        <DetailAlert kind="info" title="Inspected outside this server">
          The policy's producer sends the text of the fields it covers to a provider outside this
          server.
        </DetailAlert>
      ) : null}
      {scanned.isError ? (
        <DetailAlert kind="error" title="Scan progress unavailable">
          {privacyErrorMessage("load-scan", scanned.error)}
        </DetailAlert>
      ) : null}
      <Facts>
        <Fact label="Mode" value={modeLabel(policy?.mode)} />
        <Fact label="Sensitivity" value={sensitivityLabel(policy?.sensitivity)} />
        <Fact label="Replacement" value={replacementLabel(policy?.replacement)} />
        <Fact label="Fields covered" value={policy?.fields.join(", ") || null} />
        <Fact label="Documents" value={coverageSentence(status)} />
        <Fact label="Protected search and AI" value={protectedSentence(status)} />
        <Fact label="Last scan" value={scanSentence(scanned.scan)} />
        <Fact label="Findings" value={findingsSentence(status)} />
        <Fact label="Policy version" value={status.policy_version} copy />
      </Facts>
      <Related
        title="Findings"
        description="The sensitive information found in this table's documents."
        all={{
          label: "All findings",
          href: privacyFindingsPath(table),
          more: rows.length > FINDINGS_SHOWN || !!findings.findings?.next_cursor,
        }}
        state={{
          loading: configured && findings.isLoading,
          error:
            findings.isError || findings.denied
              ? {
                  message: privacyErrorMessage("findings", findings.error),
                  onRetry: findings.refetch,
                  retrying: findings.isFetching,
                }
              : null,
        }}
      >
        <RecordsTable
          label="Findings"
          rows={rows.slice(0, FINDINGS_SHOWN)}
          rowKey={findingKey}
          columns={findingColumns}
        />
      </Related>
      <Log
        title="Scan failures"
        description="What the server reported for the documents the last scan could not inspect."
        value={scanFailures(scanned.scan)}
      />
    </DetailPage>
  );
}

/** Privacy: one table's privacy policy, how much of the table is inspected, and what was found. */
export function PrivacyPage() {
  const page = usePrivacyPage("detail", { watch: true });
  if (page.state === "notice") {
    return <DetailPage title="Privacy" parents={[tableCrumb(page.table)]} notice={page.notice} />;
  }
  if (page.state === "standing") return page.stand;
  return <PrivacyDetail table={page.table} privacy={page.privacy} />;
}
