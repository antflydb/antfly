import { Input, Label } from "@antfly/design-system";
import {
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
  artifactPath,
  artifactStatus,
  reprocessTablePath,
} from "@/lib/artifacts";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

const DESCRIPTION =
  "An artifact is what this table builds from one document, such as its extracted text, its chunks or its embeddings.";

function Artifacts({ table }: { table: string }) {
  const [params, setParams] = useSearchParams();
  // The key in the address is the request that was run.
  const key = params.get("key") ?? "";
  const [draft, setDraft] = useState(key);
  // Arriving at another key, by a link or the back button, shows that key in the field.
  useEffect(() => setDraft(key), [key]);
  const keyId = useId();
  const looked = useArtifacts(table, key);
  const typed = draft.trim();

  const run = () => {
    if (!typed) return;
    if (typed === key) {
      looked.refetch();
      return;
    }
    setParams(
      (held) => {
        const next = new URLSearchParams(held);
        next.set("key", typed);
        return next;
      },
      { preventScrollReset: true }
    );
  };

  const artifacts = looked.artifacts;
  const failed = looked.isError || looked.denied;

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
        <div className="flex max-w-md flex-col gap-1.5">
          <Label htmlFor={keyId}>Document key</Label>
          <Input
            id={keyId}
            className="font-mono"
            autoComplete="off"
            autoCapitalize="none"
            spellCheck={false}
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
          />
        </div>
      </WorkbenchRequest>
      <WorkbenchResult
        title="Artifacts"
        before="Enter a document key to see the artifacts built from that document."
        summary={
          artifacts && artifacts.length > 0
            ? `${artifacts.length === 1 ? "1 artifact" : `${artifacts.length} artifacts`} of the document ${key}.`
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
              }
            : null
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
