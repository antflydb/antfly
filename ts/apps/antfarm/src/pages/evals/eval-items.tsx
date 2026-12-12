import { toast } from "@antfly/design-system";
import { type Column, ConfirmDialog, RecordsTable } from "@antfly/design-system/console";
import { useState } from "react";
import { useRemoveEvalItem } from "@/hooks/use-eval-sets";
import { type EvalItem, type EvalSet, evalSetErrorMessage } from "@/lib/eval-sets";

function Wrapped({ text }: { text: string }) {
  return <span className="line-clamp-3 max-w-md min-w-40 whitespace-normal">{text}</span>;
}

const columns: Column<EvalItem>[] = [
  { header: "Question", cell: (item) => <Wrapped text={item.question} /> },
  { header: "Expected answer", cell: (item) => <Wrapped text={item.referenceAnswer} /> },
];

/** A question cut to name its row. */
function itemName(item: EvalItem): string {
  return item.question.length > 60 ? `${item.question.slice(0, 60)}…` : item.question;
}

/**
 * The items of one eval set as a table, each row with "Remove item", and the
 * confirmation that removing opens. The table is the first element returned,
 * for the section that holds it, and the dialog the second.
 */
export function useEvalItemsTable(set: EvalSet): {
  table: React.JSX.Element;
  dialog: React.JSX.Element;
} {
  const removeItem = useRemoveEvalItem(set.name);
  const [removing, setRemoving] = useState<EvalItem | null>(null);

  const remove = async () => {
    if (!removing) return;
    try {
      await removeItem.mutateAsync(removing.id);
      setRemoving(null);
      toast.success("Item removed");
    } catch (cause) {
      toast.error(evalSetErrorMessage(cause));
    }
  };

  return {
    table: (
      <RecordsTable
        label="Items"
        rows={set.items}
        rowKey={(item) => item.id}
        columns={columns}
        rowAction={(item) => ({
          label: "Remove item",
          rowName: itemName(item),
          onSelect: () => setRemoving(item),
        })}
      />
    ),
    dialog: (
      <ConfirmDialog
        open={removing !== null}
        onOpenChange={(open) => {
          if (!open) setRemoving(null);
        }}
        title={`Remove this item from ${set.name}?`}
        consequence={
          removing
            ? `The question "${itemName(removing)}" and its expected answer are removed from this eval set. This cannot be undone.`
            : ""
        }
        confirmLabel="Remove item"
        onConfirm={remove}
        pending={removeItem.isPending}
      />
    ),
  };
}
