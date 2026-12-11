import { ListPage, RecordsTable } from "@antfly/design-system/console";
import { addEvalItemPath, EVAL_ITEMS_EMPTY, type EvalSet } from "@/lib/eval-sets";
import { useEvalItemsTable } from "./eval-items";
import { evalSetPageCrumbs, useEvalSetPage } from "./use-eval-page";

function EvalItems({ table, set }: { table: string; set: EvalSet }) {
  const { table: items, dialog } = useEvalItemsTable(set);
  return (
    <>
      <ListPage
        title="Items"
        description={`Every question of ${set.name}, with the answer you expect.`}
        parents={evalSetPageCrumbs(table, set.name)}
        create={{ label: "Add item", href: addEvalItemPath(table, set.name) }}
        empty={EVAL_ITEMS_EMPTY}
      >
        {items}
      </ListPage>
      {dialog}
    </>
  );
}

/** Items: every item of one eval set, for a set with more than its page shows. */
export function EvalItemsPage() {
  const page = useEvalSetPage("list");
  if (page.state === "notice") {
    return (
      <ListPage
        title="Items"
        parents={evalSetPageCrumbs(page.table, page.set)}
        notice={page.notice}
        empty={EVAL_ITEMS_EMPTY}
      >
        <RecordsTable label="Items" rows={[]} rowKey={() => ""} columns={[]} />
      </ListPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <EvalItems table={page.table.name} set={page.set} />;
}
