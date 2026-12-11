import {
  type Column,
  LinkTable,
  ListFilter,
  ListPage,
  PageInRange,
  readTextFilter,
  type Sorters,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { SelectFilter } from "@/components/select-filter";
import { useModels } from "@/hooks/use-models";
import {
  MODEL_TYPES,
  MODELS_DESCRIPTION,
  MODELS_EMPTY,
  MODELS_PATH,
  type Model,
  modelErrorMessage,
  modelPath,
  modelPublisher,
  modelStatus,
  modelStatusOrder,
  modelTypeDescription,
  modelTypeName,
} from "@/lib/models";

const PAGE_SIZE = 20;

const sorters: Sorters<Model> = {
  name: (model) => model.name,
  status: modelStatusOrder,
  type: (model) => modelTypeName(model.type),
  connection: (model) => model.connectionName,
};

const columns: Column<Model>[] = [
  { header: "Type", sortKey: "type", cell: (model) => modelTypeName(model.type) },
  {
    header: "Connection",
    sortKey: "connection",
    cell: (model) => <span className="whitespace-nowrap">{model.connectionName}</span>,
  },
];

/** Models: every model this instance can run, as a list. */
export function ModelsPage() {
  const [searchParams] = useSearchParams();
  const loaded = useModels();
  const type = searchParams.get("type") ?? "";
  const connection = searchParams.get("connection") ?? "";
  const provider = searchParams.get("provider") ?? "";

  const others = new URLSearchParams();
  if (type) others.set("type", type);
  if (connection) others.set("connection", connection);
  if (provider) others.set("provider", provider);
  const filter = readTextFilter(searchParams, "q", others);
  const matching = loaded.models.filter(
    (model) =>
      (type === "" || model.type === type) &&
      (connection === "" || model.connectionId === connection) &&
      (provider === "" || modelPublisher(model) === provider) &&
      (filter.matches(model.name) || filter.matches(model.source))
  );
  const sorted = sortList(matching, sorters, searchParams, MODELS_PATH, filter.params);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);
  const narrowed = filter.active || type !== "" || connection !== "" || provider !== "";

  const connections = [
    ...new Map(loaded.models.map((model) => [model.connectionId, model.connectionName])),
  ].map(([value, label]) => ({ value, label }));
  const providers = [...new Set(loaded.models.map(modelPublisher))]
    .sort((a, b) => a.localeCompare(b))
    .map((value) => ({ value, label: value }));
  const types = MODEL_TYPES.filter((info) =>
    loaded.models.some((model) => model.type === info.type)
  ).map((info) => ({
    value: info.type,
    // Each type says how many models it holds.
    label: `${info.name} (${loaded.models.filter((model) => model.type === info.type).length})`,
  }));
  // A change of type, connection or provider keeps the text and the order.
  const narrow = (name: "type" | "connection" | "provider", value: string) => {
    const params = new URLSearchParams(filter.params);
    if (value) params.set(name, value);
    else params.delete(name);
    return sorted.hrefForFilters(params);
  };

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Models"
        // With one type chosen, the page says what a model of that type does.
        description={modelTypeDescription(type) ?? MODELS_DESCRIPTION}
        empty={MODELS_EMPTY}
        loading={loaded.isLoading}
        error={
          loaded.isError
            ? { message: modelErrorMessage("load", null), onRetry: loaded.refetch }
            : null
        }
        filters={
          loaded.models.length > 0 ? (
            <div className="flex flex-wrap items-end gap-3">
              <ListFilter
                label="Name"
                value={filter.text}
                hrefFor={(text) => sorted.hrefForFilters(filter.with(text))}
              />
              <SelectFilter
                label="Type"
                every="Every type"
                value={type}
                options={types}
                hrefFor={(next) => narrow("type", next)}
              />
              <SelectFilter
                label="Connection"
                every="Every connection"
                value={connection}
                options={connections}
                hrefFor={(next) => narrow("connection", next)}
              />
              <SelectFilter
                label="Provider"
                every="Every provider"
                value={provider}
                options={providers}
                hrefFor={(next) => narrow("provider", next)}
              />
            </div>
          ) : undefined
        }
        filtered={narrowed}
        pagination={
          pageCount > 1 ? { page, pageCount, hrefForPage: sorted.hrefForPage } : undefined
        }
      >
        <LinkTable
          label="Models"
          rows={rows}
          rowKey={(model) => model.id}
          href={(model) => modelPath(model.id)}
          name={(model) => model.name}
          // The name a connection knows the model by, when the model is shown under another.
          nameDetail={(model) =>
            model.source === model.name ? null : <span className="font-mono">{model.source}</span>
          }
          status={modelStatus}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}
