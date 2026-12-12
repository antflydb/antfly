import {
  type Column,
  LinkTable,
  ListPage,
  PageInRange,
  type Sorters,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";
import { useSearchParams } from "react-router-dom";
import { SelectFilter } from "@/components/select-filter";
import {
  CONNECTION_KINDS,
  CONNECTIONS_DESCRIPTION,
  CONNECTIONS_EMPTY,
  CONNECTIONS_PATH,
  CONNECTIONS_READ_NOTICE,
  CONNECTIONS_UNSUPPORTED,
  type ConnectionEntry,
  connectionKindLabel,
  connectionPath,
  connectionStatusOrder,
  connectionsCounts,
} from "@/lib/connections";
import { useConnectionEntries } from "./use-connection-entries";

const PAGE_SIZE = 20;

const sorters: Sorters<ConnectionEntry> = {
  name: (entry) => entry.name,
  status: connectionStatusOrder,
  kind: (entry) => connectionKindLabel(entry.kind),
  provider: (entry) => entry.provider,
};

const columns: Column<ConnectionEntry>[] = [
  {
    header: "Kind",
    sortKey: "kind",
    cell: (entry) => <span className="whitespace-nowrap">{connectionKindLabel(entry.kind)}</span>,
  },
  {
    header: "Provider",
    sortKey: "provider",
    cell: (entry) => <span className="whitespace-nowrap">{entry.provider}</span>,
  },
  {
    header: "Endpoint",
    cell: (entry) => <span className="font-mono text-xs break-all">{entry.endpoint}</span>,
  },
];

/** Connections: the outside systems this instance is authorized to reach, as a list. */
export function ConnectionsPage() {
  const [searchParams] = useSearchParams();
  const { loaded, entries, accountsError, reloadAccounts } = useConnectionEntries();
  const kind = searchParams.get("kind") ?? "";

  const filters = new URLSearchParams();
  if (kind) filters.set("kind", kind);
  const matching = entries.filter((entry) => kind === "" || entry.kind === kind);
  const sorted = sortList(matching, sorters, searchParams, CONNECTIONS_PATH, filters);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);
  const kinds = CONNECTION_KINDS.filter((option) =>
    entries.some((entry) => entry.kind === option.value)
  );
  // A server that does not list its connections can still hold ChatGPT accounts.
  const unsupported = !loaded.supported && entries.length === 0;

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Connections"
        description={[CONNECTIONS_DESCRIPTION, connectionsCounts(entries)]
          .filter(Boolean)
          .join(" ")}
        more={[{ label: "Refresh connections", onSelect: loaded.retry }]}
        empty={CONNECTIONS_EMPTY}
        notice={
          loaded.denied
            ? CONNECTIONS_READ_NOTICE
            : unsupported
              ? CONNECTIONS_UNSUPPORTED
              : undefined
        }
        loading={loaded.loading}
        error={
          loaded.error
            ? { message: loaded.error, onRetry: loaded.retry, retrying: loaded.isFetching }
            : null
        }
        incomplete={accountsError ? { message: accountsError, onRetry: reloadAccounts } : null}
        filters={
          kinds.length > 1 || kind !== "" ? (
            <SelectFilter
              label="Kind"
              every="Every kind"
              value={kind}
              options={kinds}
              hrefFor={(next) => {
                const params = new URLSearchParams();
                if (next) params.set("kind", next);
                return sorted.hrefForFilters(params);
              }}
            />
          ) : undefined
        }
        filtered={kind !== ""}
        pagination={
          pageCount > 1 ? { page, pageCount, hrefForPage: sorted.hrefForPage } : undefined
        }
      >
        <LinkTable
          label="Connections"
          rows={rows}
          rowKey={(entry) => entry.id}
          href={(entry) => connectionPath(entry.id)}
          name={(entry) => entry.name}
          status={(entry) => entry.status}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}
