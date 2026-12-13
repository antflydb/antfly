import { toast } from "@antfly/design-system";
import {
  ConfirmDialog,
  Danger,
  DangerAction,
  DetailPage,
  Fact,
  Facts,
  formatCount,
  formatDate,
  Related,
} from "@antfly/design-system/console";
import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { useDeleteEvalSet } from "@/hooks/use-eval-sets";
import {
  addEvalItemPath,
  DELETE_EVAL_SET_CONSEQUENCE,
  EVAL_ITEMS_EMPTY,
  type EvalSet,
  evalItemsPath,
  evalSetErrorMessage,
  evalSetFileJson,
  evalSetFileName,
  evalSetsPath,
  evaluatePath,
} from "@/lib/eval-sets";
import { useEvalItemsTable } from "./eval-items";
import { evalSetCrumbs, useEvalSetPage } from "./use-eval-page";

/** Saves the set as a file that Import eval set reads. */
function exportEvalSet(set: EvalSet) {
  const url = URL.createObjectURL(new Blob([evalSetFileJson(set)], { type: "application/json" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = evalSetFileName(set);
  link.click();
  URL.revokeObjectURL(url);
}

function EvalSetDetail({ table, set }: { table: string; set: EvalSet }) {
  const navigate = useNavigate();
  const deleteEvalSet = useDeleteEvalSet();
  const [confirmingDelete, setConfirmingDelete] = useState(false);
  const { table: items, dialog } = useEvalItemsTable(set);

  const remove = async () => {
    try {
      await deleteEvalSet.mutateAsync(set.name);
      setConfirmingDelete(false);
      toast.success("Eval set deleted");
      navigate(evalSetsPath(table));
    } catch (cause) {
      toast.error(evalSetErrorMessage(cause));
    }
  };

  return (
    <>
      <DetailPage
        title={set.name}
        parents={evalSetCrumbs(table)}
        primaryAction={{
          label: "Run evaluation",
          href: evaluatePath(table, set.name),
          unavailableReason:
            set.items.length === 0 ? "Add an item before running an evaluation." : undefined,
        }}
        actions={[{ label: "Export eval set", onSelect: () => exportEvalSet(set) }]}
      >
        <Facts>
          <Fact label="Items" value={formatCount(set.items.length)} />
          <Fact label="Created" value={set.createdAt ? formatDate(set.createdAt) : null} />
          <Fact label="Kept in" value="This browser" />
        </Facts>
        <Related
          title="Items"
          description="Each item is a question with the answer you expect."
          add={{ label: "Add item", href: addEvalItemPath(table, set.name) }}
          all={{ label: "All items", href: evalItemsPath(table, set.name) }}
          empty={EVAL_ITEMS_EMPTY}
        >
          {items}
        </Related>
        <Danger>
          <DangerAction
            title="Delete eval set"
            consequence={DELETE_EVAL_SET_CONSEQUENCE}
            action={{ label: "Delete eval set", onSelect: () => setConfirmingDelete(true) }}
          />
        </Danger>
      </DetailPage>
      {dialog}
      <ConfirmDialog
        open={confirmingDelete}
        onOpenChange={setConfirmingDelete}
        title={`Delete eval set ${set.name}?`}
        consequence={DELETE_EVAL_SET_CONSEQUENCE}
        confirmLabel="Delete eval set"
        onConfirm={remove}
        pending={deleteEvalSet.isPending}
      />
    </>
  );
}

/** Eval set: one list of questions with the answers that are expected. */
export function EvalSetPage() {
  const page = useEvalSetPage("detail");
  if (page.state === "notice") return <DetailPage title="Eval set" notice={page.notice} />;
  if (page.state === "standing") return page.stand;
  return <EvalSetDetail table={page.table.name} set={page.set} />;
}
