import { Input, Label } from "@antfly/design-system";
import {
  type Column,
  formatDate,
  LinkTable,
  ListPage,
  PageInRange,
  type Sorters,
  sortDate,
  sortList,
  wholeListPage,
} from "@antfly/design-system/console";
import { useId } from "react";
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

/** Narrows the list to the keys that contain what is typed. The text is kept in the address. */
function KeyFilter({ value, onChange }: { value: string; onChange: (value: string) => void }) {
  const id = useId();
  return (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor={id}>Key</Label>
      <Input
        id={id}
        type="search"
        className="w-64"
        value={value}
        onChange={(event) => onChange(event.target.value)}
      />
    </div>
  );
}

/** Secrets: the secrets this instance can use, as a list. Values are never shown. */
export function SecretsPage() {
  const admin = useCanManageSecrets();
  const [searchParams, setSearchParams] = useSearchParams();
  const secrets = useSecrets({ enabled: admin });

  const query = (searchParams.get("q") ?? "").trim();
  const filters = new URLSearchParams();
  if (query) filters.set("q", query);
  const matching = query
    ? secrets.secrets.filter((secret) => secret.key.toLowerCase().includes(query.toLowerCase()))
    : secrets.secrets;

  const sorted = sortList(matching, sorters, searchParams, SECRETS_PATH, filters);
  const { page, pageCount, outOfRange } = wholeListPage(searchParams, matching.length, PAGE_SIZE);
  const rows = sorted.rows.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE);

  const setQuery = (value: string) => {
    setSearchParams(
      (current) => {
        const next = new URLSearchParams(current);
        if (value) next.set("q", value);
        else next.delete("q");
        next.delete("page");
        return next;
      },
      { replace: true, preventScrollReset: true }
    );
  };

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
          secrets.secrets.length > PAGE_SIZE || query ? (
            <KeyFilter value={searchParams.get("q") ?? ""} onChange={setQuery} />
          ) : undefined
        }
        filtered={Boolean(query)}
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
