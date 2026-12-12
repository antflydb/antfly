import { Input } from "@antfly/design-system";
import {
  FormField,
  LinkTable,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useEffect, useId, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { useArtifacts } from "@/hooks/use-artifacts";
import {
  artifactErrorMessage,
  artifactFailureData,
  artifactPath,
  artifactStatus,
  artifactsPath,
  artifactsRequestLine,
  reprocessTablePath,
} from "@/lib/artifacts";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

const ARTIFACT_VIEWS = [{ value: "table", label: "Table" }];

const DESCRIPTION =
  "An artifact is what this table builds from one document, such as its extracted text, its chunks or its embeddings.";

function Artifacts({ table }: { table: string }) {
  const [params, setParams] = useSearchParams();
  // The key in the address is the request that was run. It is looked up only
  // once the person runs it in this visit: arriving from a link, a reload or
  // the history fills the field in and sends nothing.
  const key = params.get("key") ?? "";
  const view = params.get("view") === "raw" ? "raw" : "table";
  const [draft, setDraft] = useState(key);
  const [asked, setAsked] = useState<string | null>(null);
  // Arriving at another key, by a link or the back button, shows that key in the field.
  useEffect(() => setDraft(key), [key]);
  const keyId = useId();
  const looked = useArtifacts(table, asked === key ? key : "");
  const typed = draft.trim();

  const run = () => {
    if (!typed) return;
    if (typed === key && asked === key) {
      looked.refetch();
      return;
    }
    setAsked(typed);
    if (typed === key) return;
    setParams(
      (held) => {
        const next = new URLSearchParams(held);
        next.set("key", typed);
        return next;
      },
      { preventScrollReset: true }
    );
  };

  const artifacts = looked.found?.artifacts;
  const failed = looked.isError || looked.denied;
  const failureData = failed ? artifactFailureData(looked.error) : null;
  const count = (value: number | null | undefined) =>
    value === null || value === undefined ? "" : value.toLocaleString("en-US");

  return (
    <WorkbenchPage
      title="Artifacts"
      description={DESCRIPTION}
      parents={[tableCrumb(table)]}
      actions={[{ label: "Reprocess table", href: reprocessTablePath(table) }]}
      run={{
        label: "Look up artifacts",
        running: looked.isFetching,
        needs: typed ? null : "Enter a document key.",
      }}
      onRun={run}
      onCancel={looked.cancel}
    >
      <WorkbenchRequest>
        <FormField label="Document key" htmlFor={keyId} className="max-w-md">
          <Input
            id={keyId}
            className="font-mono"
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
          />
        </FormField>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Artifacts"
        before="Enter a document key to see the artifacts built from that document."
        summary={
          artifacts && artifacts.length > 0
            ? `${artifacts.length === 1 ? "1 artifact" : `${artifacts.length} artifacts`} of the document ${key}.`
            : undefined
        }
        ran={
          artifacts
            ? {
                count: { label: "Artifacts", value: artifacts.length.toLocaleString("en-US") },
                more: [{ label: "Document", value: key }],
              }
            : undefined
        }
        empty={
          !failed && artifacts && artifacts.length === 0
            ? `No artifacts were found for ${key}. The table may hold no document with this key, or may build nothing from it.`
            : null
        }
        error={
          failed
            ? {
                title: "Unable to look up artifacts",
                message: artifactErrorMessage("list", looked.error),
                data: failureData ? { label: "Server response", value: failureData } : undefined,
              }
            : null
        }
        views={{
          value: view,
          options: ARTIFACT_VIEWS,
          hrefFor: (next) => artifactsPath(table, key || undefined, next),
        }}
        raw={{
          request: typed ? artifactsRequestLine(table, typed) : null,
          response: looked.found?.json ?? null,
        }}
        copy={
          artifacts && artifacts.length > 0
            ? { label: "Copy artifacts", value: JSON.stringify(artifacts, null, 2) }
            : undefined
        }
      >
        {artifacts && artifacts.length > 0 ? (
          <LinkTable
            label="Artifacts"
            rows={artifacts}
            rowKey={(artifact) => artifact.artifact_name}
            href={(artifact) => artifactPath(table, key, artifact.artifact_name)}
            name={(artifact) => artifact.artifact_name}
            status={artifactStatus}
            columns={[
              { header: "Units", align: "end", cell: (artifact) => count(artifact.unit_count) },
              { header: "Chunks", align: "end", cell: (artifact) => count(artifact.chunk_count) },
              {
                header: "Generation",
                align: "end",
                cell: (artifact) => count(artifact.generation),
              },
            ]}
          />
        ) : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

/** Artifacts: what the table built from one document, looked up by the document's key. */
export function ArtifactsPage() {
  const page = useTablePage("workbench");
  if (page.state === "notice") {
    return (
      <WorkbenchPage
        title="Artifacts"
        parents={[tableCrumb(page.name)]}
        notice={page.notice}
        run={{ label: "Look up artifacts" }}
        onRun={() => {}}
        onCancel={() => {}}
      >
        <WorkbenchRequest>{null}</WorkbenchRequest>
        <WorkbenchResult before="" />
      </WorkbenchPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <Artifacts key={page.table.name} table={page.table.name} />;
}
