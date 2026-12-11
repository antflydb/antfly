import {
  type Column,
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
import { useSearchParams } from "react-router-dom";
import { useSecrets } from "@/hooks/use-secrets";
import {
  ADD_SECRET_PATH,
  NO_SECRET_STORE,
  SECRETS_PATH,
  SECRETS_READ_NOTICE,
  type Secret,
  secretConfiguredIn,
  secretErrorMessage,
  secretPath,
  secretSource,
} from "@/lib/secrets";
import { useCanManageSecrets } from "./use-secret-page";

/** The list is paged, and can be filtered, only when it is longer than this. */
const PAGE_SIZE = 20;

const columns: Column<Secret>[] = [
  { header: "Configured in", sortKey: "configured", cell: secretConfiguredIn },
  { header: "Source", sortKey: "source", cell: secretSource },
  {
    header: "Environment variable",
    cell: (secret) => (secret.env_var ? <span className="font-mono">{secret.env_var}</span> : null),
  },
  { header: "Updated", sortKey: "updated", cell: (secret) => formatDate(secret.updated_at) },
];

const sorters: Sorters<Secret> = {
  name: (secret) => secret.key,
  configured: secretConfiguredIn,
  source: secretSource,
  updated: (secret) => sortDate(secret.updated_at),
};

/** Secrets: the secrets this instance can use, as a list. Values are never shown. */
export function SecretsPage() {
  const admin = useCanManageSecrets();
  const [searchParams] = useSearchParams();
  const secrets = useSecrets({ enabled: admin });

  // The text typed into the filter is kept in the address, beside the order and the page.
  const filter = readTextFilter(searchParams);
  const matching = secrets.secrets.filter((secret) => filter.matches(secret.key));

  const sorted = sortList(matching, sorters, searchParams, SECRETS_PATH, filter.params);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  return (
    <>
      <PageInRange outOfRange={outOfRange} href={sorted.hrefForPage(page)} />
      <ListPage
        title="Secrets"
        description="API keys and credentials available to the server. Values are never shown."
        create={{
          label: "Add secret",
          href: ADD_SECRET_PATH,
          unavailableReason:
            secrets.isLoading || secrets.isError || secrets.writable ? undefined : NO_SECRET_STORE,
        }}
        notice={!admin || secrets.denied ? SECRETS_READ_NOTICE : undefined}
        empty="No secrets yet. A secret holds an API key or credential that models and connections use."
        loading={secrets.isLoading}
        error={
          secrets.isError
            ? {
                message: secretErrorMessage("load", secrets.error),
                onRetry: secrets.refetch,
                retrying: secrets.isFetching,
              }
            : null
        }
        filters={
          secrets.secrets.length > PAGE_SIZE || filter.active ? (
            <ListFilter
              label="Key"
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
          label="Secrets"
          nameHeader="Key"
          rows={rows}
          rowKey={(secret) => secret.key}
          href={(secret) => secretPath(secret.key)}
          name={(secret) => secret.key}
          columns={columns}
          sort={sorted.sort}
        />
      </ListPage>
    </>
  );
}
