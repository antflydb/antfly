import { toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  DetailPage,
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  Fact,
  Facts,
  formatCount,
  Log,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useParams } from "react-router-dom";
import { useArtifact, useReprocessArtifact } from "@/hooks/use-artifacts";
import { useAuth } from "@/hooks/use-auth";
import {
  type Artifact,
  artifactErrorMessage,
  artifactManifestJson,
  artifactProblem,
  artifactStatus,
  artifactsPath,
  artifactWord,
  REPROCESS_ARTIFACT_CONSEQUENCE,
  readsRawManifest,
  reprocessUnavailable,
} from "@/lib/artifacts";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

function artifactCrumbs(table: string, key: string) {
  return [
    tableCrumb(table),
    { label: "Artifacts", href: artifactsPath(table) },
    { label: key, href: artifactsPath(table, key) },
  ];
}

function ArtifactDetail({
  table,
  documentKey,
  artifact,
}: {
  table: string;
  documentKey: string;
  artifact: Artifact;
}) {
  const { hasPermission } = useAuth();
  const name = artifact.artifact_name;
  const reprocess = useReprocessArtifact(table, documentKey, name);
  const [confirming, setConfirming] = useState(false);

  const confirm = async () => {
    try {
      await reprocess.mutateAsync();
      setConfirming(false);
      toast.success("Reprocessing started");
    } catch (cause) {
      toast.error(artifactErrorMessage("reprocess", cause));
    }
  };

  return (
    <>
      <DetailPage
        title={name}
        parents={artifactCrumbs(table, documentKey)}
        status={artifactStatus(artifact)}
        identity={[{ label: "Document key", value: documentKey, copy: true }]}
        actions={[
          {
            label: "Reprocess artifact",
            onSelect: () => setConfirming(true),
            unavailableReason: reprocessUnavailable(hasPermission, table),
          },
        ]}
      >
        <Facts>
          <Fact label="Content type" value={artifact.content_type || null} />
          <Fact label="Route" value={artifactWord(artifact.route_type)} />
          <Fact
            label="Ranges"
            value={
              typeof artifact.child_range_count === "number"
                ? formatCount(artifact.child_range_count)
                : null
            }
          />
          <Fact label="Merge" value={artifactWord(artifact.merge_status)} />
        </Facts>
        <Log
          title="Error log"
          description="What the server reported when this artifact could not be built."
          value={artifactProblem(artifact)}
        />
        <Log
          title="Manifest"
          description="The artifact as the API holds it."
          value={artifactManifestJson(artifact)}
          copyName="JSON"
        />
      </DetailPage>

      <ConfirmDialog
        open={confirming}
        onOpenChange={setConfirming}
        title={`Reprocess artifact ${name}?`}
        consequence={REPROCESS_ARTIFACT_CONSEQUENCE}
        confirmLabel="Reprocess artifact"
        onConfirm={confirm}
        pending={reprocess.isPending}
      />
    </>
  );
}

function ArtifactOfTable({ table }: { table: string }) {
  const params = useParams<{ documentKey: string; artifactName: string }>();
  const documentKey = params.documentKey ?? "";
  const name = params.artifactName ?? "";
  const { hasPermission } = useAuth();
  const loaded = useArtifact(table, documentKey, name, readsRawManifest(hasPermission, table));
  const back = { label: "Back to artifacts", href: artifactsPath(table, documentKey) };

  if (loaded.denied) {
    return (
      <DetailPage title="Artifact" notice="Your account may not read this table's artifacts." />
    );
  }
  if (loaded.isLoading) return <DetailPageSkeleton />;
  if (loaded.isError) {
    return (
      <DetailPageError
        title="Unable to load this artifact"
        message={artifactErrorMessage("load", loaded.error)}
        onRetry={loaded.refetch}
        retrying={loaded.isFetching}
        back={back}
      />
    );
  }
  if (!loaded.artifact) {
    return (
      <DetailPageNotFound
        title="Artifact not found"
        message="This document has no artifact with this name. The document may have been removed."
        back={back}
      />
    );
  }
  return <ArtifactDetail table={table} documentKey={documentKey} artifact={loaded.artifact} />;
}

/** Artifact: one thing the table built from one document. */
export function ArtifactPage() {
  const page = useTablePage("detail");
  if (page.state === "notice") return <DetailPage title="Artifact" notice={page.notice} />;
  if (page.state === "standing") return page.stand;
  return <ArtifactOfTable table={page.table.name} />;
}
