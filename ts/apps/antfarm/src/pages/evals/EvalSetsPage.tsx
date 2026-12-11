import { toast } from "@antfly/design-system";
import {
  type Column,
  formatCount,
  formatDate,
  LinkTable,
  ListFilter,
  ListPage,
  PageInRange,
  readTextFilter,
  type Sorters,
  sortDate,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";
import { useNavigate, useSearchParams } from "react-router-dom";
import { useCreateEvalSet, useEvalSets } from "@/hooks/use-eval-sets";
import {
  createEvalSetPath,
  EVAL_SETS_DESCRIPTION,
  EVAL_SETS_EMPTY,
  type EvalSet,
  evalSetErrorMessage,
  evalSetPath,
  evalSetsPath,
  importEvalSetPath,
  SAMPLE_EVAL_SET,
} from "@/lib/eval-sets";
import { useTablePage } from "../tables/use-table-page";
import { evalSetsCrumbs } from "./use-eval-page";

/** The list is paged, and can be filtered, only when it is longer than this. */
const PAGE_SIZE = 20;

const sorters: Sorters<EvalSet> = {
  name: (set) => set.name,
  items: (set) => set.items.length,
  created: (set) => sortDate(set.createdAt),
};

const columns: Column<EvalSet>[] = [
  { header: "Items", sortKey: "items", align: "end", cell: (set) => formatCount(set.items.length) },
  { header: "Created", sortKey: "created", cell: (set) => formatDate(set.createdAt) },
];

function EvalSetsList({ table }: { table: string }) {
  const [searchParams] = useSearchParams();
  const navigate = useNavigate();
  const { sets } = useEvalSets();
  const createEvalSet = useCreateEvalSet();
  const path = evalSetsPath(table);

  const filter = readTextFilter(searchParams);
  const matching = sets.filter((set) => filter.matches(set.name));
  const sorted = sortList(matching, sorters, searchParams, path, filter.params);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  // The sample is one set: adding it again opens the one this browser has.
  const addSample = async () => {
    if (!sets.some((set) => set.name === SAMPLE_EVAL_SET.name)) {
      try {
        await createEvalSet.mutateAsync(SAMPLE_EVAL_SET);
        toast.success("Sample eval set added");
      } catch (cause) {
        toast.error(evalSetErrorMessage(cause));
        return;
      }
    }
    navigate(evalSetPath(table, SAMPLE_EVAL_SET.name));
  };

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Eval sets"
        description={EVAL_SETS_DESCRIPTION}
        parents={evalSetsCrumbs(table)}
        create={{ label: "Create eval set", href: createEvalSetPath(table) }}
        more={[
          { label: "Import eval set", href: importEvalSetPath(table) },
          { label: "Add sample eval set", onSelect: () => void addSample() },
        ]}
        empty={EVAL_SETS_EMPTY}
        filters={
          sets.length > PAGE_SIZE || filter.active ? (
            <ListFilter
              label="Name"
              value={filter.text}
              hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
            />
          ) : undefined
        }
        filtered={filter.active}
        pagination={
          pageCount > 1 ? { page, pageCount, hrefForPage: sorted.hrefForPage } : undefined
        }
      >
        <LinkTable
          label="Eval sets"
          rows={rows}
          rowKey={(set) => set.name}
          href={(set) => evalSetPath(table, set.name)}
          name={(set) => set.name}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}

/** Eval sets: the eval sets this browser keeps, as a list. */
export function EvalSetsPage() {
  const page = useTablePage("list");
  if (page.state === "notice") {
    return (
      <ListPage
        title="Eval sets"
        parents={evalSetsCrumbs(page.name)}
        notice={page.notice}
        empty={EVAL_SETS_EMPTY}
      >
        <LinkTable<EvalSet>
          label="Eval sets"
          rows={[]}
          rowKey={(set) => set.name}
          href={() => ""}
          name={(set) => set.name}
        />
      </ListPage>
    );
  }
  if (page.state === "standing") return page.stand;
  return <EvalSetsList table={page.table.name} />;
}
