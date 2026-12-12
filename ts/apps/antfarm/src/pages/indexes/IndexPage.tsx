import { toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  Danger,
  DangerAction,
  DetailPage,
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  Fact,
  Facts,
  formatBytes,
  formatCount,
  Log,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useNavigate, useParams } from "react-router-dom";
import { useDropIndex, useIndex, useRecheckIndex } from "@/hooks/use-indexes";
import { isOutcomeUnknown } from "@/lib/api-request";
import {
  DROP_INDEX_CONSEQUENCE,
  DROP_INDEX_OUTCOME_UNKNOWN,
  type Index,
  indexConfigurationJson,
  indexDimension,
  indexError,
  indexErrorMessage,
  indexedCount,
  indexesPath,
  indexModel,
  indexName,
  indexProvider,
  indexReadinessState,
  indexSize,
  indexStatus,
  indexType,
  indexVersion,
  isBuiltInIndex,
} from "@/lib/indexes";
import type { Table } from "@/lib/tables";
import { tableCrumb, useTablePage } from "../tables/use-table-page";

function indexCrumbs(table: string) {
  return [tableCrumb(table), { label: "Indexes", href: indexesPath(table) }];
}

function IndexDetail({
  table,
  index,
  changeUnavailable,
}: {
  table: string;
  index: Index;
  changeUnavailable: string | undefined;
}) {
  const navigate = useNavigate();
  const dropIndex = useDropIndex(table);
  const [confirmingDrop, setConfirmingDrop] = useState(false);
  // When it is not known whether the drop was applied, it is not offered
  // again until the index has been read again.
  const [unknownDrop, setUnknownDrop] = useState(false);
  const [checking, setChecking] = useState(false);
  const name = indexName(index);
  const recheck = useRecheckIndex(table, name);
  const indexed = indexedCount(index);
  const size = indexSize(index);
  const dimension = indexDimension(index);
  const version = indexVersion(index);

  const drop = async () => {
    try {
      await dropIndex.mutateAsync(name);
      setConfirmingDrop(false);
      toast.success("Index dropped");
      navigate(indexesPath(table));
    } catch (cause) {
      if (isOutcomeUnknown(cause)) {
        setConfirmingDrop(false);
        setUnknownDrop(true);
      } else {
        toast.error(indexErrorMessage("drop", cause));
      }
    }
  };

  // An index that is gone is shown as not found by the page.
  const checkDrop = async () => {
    setChecking(true);
    try {
      await recheck();
      setUnknownDrop(false);
    } finally {
      setChecking(false);
    }
  };

  if (unknownDrop) {
    return (
      <DetailPageError
        title={DROP_INDEX_OUTCOME_UNKNOWN.title}
        message={DROP_INDEX_OUTCOME_UNKNOWN.message}
        onRetry={() => void checkDrop()}
        retrying={checking}
        back={{ label: "Back to indexes", href: indexesPath(table) }}
      />
    );
  }

  return (
    <>
      <DetailPage
        title={name}
        // The name is the index's identifier, so it is copied from the title.
        titleCopy={{ label: "index name" }}
        parents={indexCrumbs(table)}
        status={indexStatus(index)}
        identity={[{ label: "Type", value: `${indexType(index)} index` }]}
      >
        <Facts>
          <Fact label="Type" value={indexType(index)} />
          <Fact label="Provider" value={indexProvider(index)} />
          <Fact label="Model" value={indexModel(index)} copy />
          <Fact label="Dimension" value={dimension === null ? null : formatCount(dimension)} />
          <Fact label="Indexed" value={indexed === null ? null : formatCount(indexed)} />
          <Fact label="Size" value={size === null ? null : formatBytes(size)} />
          <Fact label="Version" value={version === null ? null : String(version)} />
          <Fact label="Readiness state" value={indexReadinessState(index)} copy />
        </Facts>
        <Log
          title="Error log"
          description="What the server reported when this index failed."
          value={indexError(index)}
        />
        <Log
          title="Configuration"
          description="The index as the API holds it."
          value={indexConfigurationJson(index)}
          copyName="JSON"
        />
        {isBuiltInIndex(index) ? null : (
          <Danger>
            <DangerAction
              title="Drop index"
              consequence={DROP_INDEX_CONSEQUENCE}
              action={{
                label: "Drop index",
                onSelect: () => setConfirmingDrop(true),
                unavailableReason: changeUnavailable,
              }}
            />
          </Danger>
        )}
      </DetailPage>

      <ConfirmDialog
        open={confirmingDrop}
        onOpenChange={setConfirmingDrop}
        title={`Drop index ${name}?`}
        consequence={DROP_INDEX_CONSEQUENCE}
        confirmName={name}
        confirmLabel="Drop index"
        onConfirm={drop}
        pending={dropIndex.isPending}
      />
    </>
  );
}

function IndexOfTable({
  table,
  changeUnavailable,
}: {
  table: Table;
  changeUnavailable: string | undefined;
}) {
  const name = useParams<{ indexName: string }>().indexName ?? "";
  const loaded = useIndex(table.name, name);
  const back = { label: "Back to indexes", href: indexesPath(table.name) };

  if (loaded.denied) {
    return <DetailPage title="Index" notice="Your account may not read this table's indexes." />;
  }
  if (loaded.isLoading) return <DetailPageSkeleton />;
  if (loaded.isError) {
    return (
      <DetailPageError
        title="Unable to load this index"
        message={indexErrorMessage("load", loaded.error)}
        onRetry={loaded.refetch}
        retrying={loaded.isFetching}
        back={back}
      />
    );
  }
  if (!loaded.index) {
    return (
      <DetailPageNotFound
        title="Index not found"
        message="This table has no index with this name. It may have been dropped."
        back={back}
      />
    );
  }
  return (
    <IndexDetail table={table.name} index={loaded.index} changeUnavailable={changeUnavailable} />
  );
}

/** Index: one index of a table, what it is built from and how far it has come. */
export function IndexPage() {
  const page = useTablePage("detail");
  if (page.state === "notice") return <DetailPage title="Index" notice={page.notice} />;
  if (page.state === "standing") return page.stand;
  return <IndexOfTable table={page.table} changeUnavailable={page.changeUnavailable} />;
}
