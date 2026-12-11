import {
  type Column,
  DetailAlert,
  DetailPage,
  DetailPageError,
  DetailPageNotFound,
  DetailPageSkeleton,
  Fact,
  Facts,
  formatCount,
  type IdentityPart,
  LinkTable,
  Log,
  Related,
} from "@antfly/design-system/console";
import { useParams } from "react-router-dom";
import { isProductEnabled } from "@/config/products";
import {
  CHATGPT_USAGE_URL,
  CHATGPT_USE,
  type ChatGPTAccount,
  CONNECTIONS_PATH,
  CONNECTIONS_READ_NOTICE,
  type Connection,
  type ConnectionEntry,
  capabilityName,
  connectionKindLabel,
  formatLag,
  planUsage,
} from "@/lib/connections";
import {
  type Model,
  modelPath,
  modelStatus,
  modelStatusOrder,
  modelsOfConnections,
  modelsPath,
  modelTypeName,
} from "@/lib/models";
import { useConnectionEntries } from "./use-connection-entries";

const BACK = { label: "Back to connections", href: CONNECTIONS_PATH };

const list = (values: string[] | null | undefined) =>
  values && values.length > 0 ? values.join(", ") : null;

const yesNo = (value: boolean | null | undefined) =>
  value === undefined || value === null ? null : value ? "Yes" : "No";

const modelColumns: Column<Model>[] = [
  { header: "Type", cell: (model) => modelTypeName(model.type) },
];

/** The facts of a connection of the server, by its kind. A fact the server does not report is left out. */
function connectionFacts(entry: ConnectionEntry, connection: Connection) {
  const { inference, web_search: web, external_io: io, cdc } = connection;
  const capabilities = list((connection.capabilities ?? []).map(capabilityName));
  return (
    <Facts>
      <Fact label="Kind" value={connectionKindLabel(entry.kind)} />
      {entry.provider ? <Fact label="Provider" value={entry.provider} /> : null}
      {inference?.url ? <Fact label="URL" value={inference.url} copy /> : null}
      {inference?.region ? <Fact label="Region" value={inference.region} /> : null}
      {inference?.location ? <Fact label="Location" value={inference.location} /> : null}
      {inference?.project_id ? <Fact label="Project" value={inference.project_id} copy /> : null}
      {list(inference?.names) ? (
        <Fact label="Configured as" value={list(inference?.names) ?? ""} copy />
      ) : null}
      {web?.service ? <Fact label="Service" value={web.service} /> : null}
      {web?.endpoint ? <Fact label="Endpoint" value={web.endpoint} copy /> : null}
      {web?.location ? <Fact label="Location" value={web.location} /> : null}
      {web?.region ? <Fact label="Region" value={web.region} /> : null}
      {web?.language ? <Fact label="Language" value={web.language} /> : null}
      {web?.max_results ? <Fact label="Most results" value={formatCount(web.max_results)} /> : null}
      {yesNo(web?.include_content) ? (
        <Fact label="Returns page content" value={yesNo(web?.include_content)} />
      ) : null}
      {yesNo(web?.include_highlights) ? (
        <Fact label="Returns highlights" value={yesNo(web?.include_highlights)} />
      ) : null}
      {yesNo(web?.safe_search) ? (
        <Fact label="Safe search" value={yesNo(web?.safe_search)} />
      ) : null}
      {web?.data_store ? <Fact label="Data store" value={web.data_store} copy /> : null}
      {list(web?.include_domains) ? (
        <Fact label="Domains searched" value={list(web?.include_domains)} />
      ) : null}
      {list(web?.exclude_domains) ? (
        <Fact label="Domains left out" value={list(web?.exclude_domains)} />
      ) : null}
      {io?.endpoint ? <Fact label="Endpoint" value={io.endpoint} copy /> : null}
      {list(io?.hosts) ? <Fact label="Hosts" value={list(io?.hosts) ?? ""} copy /> : null}
      {list(io?.buckets) ? <Fact label="Buckets" value={list(io?.buckets) ?? ""} copy /> : null}
      {io?.prefix ? <Fact label="Prefix" value={io.prefix} copy /> : null}
      {cdc?.table_name ? <Fact label="Table" value={cdc.table_name} copy /> : null}
      {cdc?.external_table ? <Fact label="External table" value={cdc.external_table} copy /> : null}
      {cdc?.phase ? <Fact label="Phase" value={capabilityName(cdc.phase)} /> : null}
      {typeof cdc?.lag_millis === "number" ? (
        <Fact label="Lag" value={formatLag(cdc.lag_millis)} />
      ) : null}
      {typeof cdc?.lag_records === "number" ? (
        <Fact label="Records behind" value={formatCount(cdc.lag_records)} />
      ) : null}
      {cdc?.slot_name ? <Fact label="Slot" value={cdc.slot_name} copy /> : null}
      {cdc?.publication_name ? (
        <Fact label="Publication" value={cdc.publication_name} copy />
      ) : null}
      {capabilities ? <Fact label="Capabilities" value={capabilities} /> : null}
    </Facts>
  );
}

function ServerConnection({
  entry,
  connection,
}: {
  entry: ConnectionEntry;
  connection: Connection;
}) {
  const models = modelsOfConnections([connection]).sort(
    (a, b) => modelStatusOrder(a) - modelStatusOrder(b)
  );
  const identity: IdentityPart[] = [];
  if (entry.provider) identity.push({ label: "Provider", value: entry.provider });
  if (entry.endpoint) identity.push({ label: "Endpoint", value: entry.endpoint, copy: true });
  // The models open their own pages, which a build without the model pages does not have.
  const linked = isProductEnabled("inference");

  return (
    <DetailPage title={entry.name} status={entry.status} identity={identity}>
      {connectionFacts(entry, connection)}
      {linked ? (
        <Related
          title="Models"
          description="The models this connection lists."
          all={{ label: "All models", href: modelsPath({ connection: connection.id }) }}
        >
          <LinkTable
            label="Models"
            rows={models}
            rowKey={(model) => model.id}
            href={(model) => modelPath(model.id)}
            name={(model) => model.name}
            status={modelStatus}
            columns={modelColumns}
          />
        </Related>
      ) : null}
      <Log
        title="Error log"
        description="What the server reported when it could not reach this connection."
        value={connection.error}
      />
    </DetailPage>
  );
}

function ChatGPTConnection({
  entry,
  account,
}: {
  entry: ConnectionEntry;
  account: ChatGPTAccount;
}) {
  return (
    <DetailPage
      title={entry.name}
      status={entry.status}
      identity={[{ label: "Provider", value: "ChatGPT" }]}
      actions={[
        {
          label: "Manage usage",
          onSelect: () => window.open(CHATGPT_USAGE_URL, "_blank", "noopener,noreferrer"),
        },
      ]}
    >
      <DetailAlert kind="info" title="Sent to OpenAI">
        {CHATGPT_USE}
      </DetailAlert>
      <Facts
        note={{
          sentence:
            "To connect, reconnect or sign out, run `antfly connections login chatgpt` on the machine the server runs on, then load this page again.",
          link: { label: "Manage usage in ChatGPT", href: CHATGPT_USAGE_URL, external: true },
        }}
      >
        <Fact label="Kind" value={connectionKindLabel("chatgpt")} />
        <Fact label="Email" value={account.email || "Not reported"} />
        <Fact label="Label" value={account.label} />
        <Fact label="Plan usage" value={planUsage(account)} />
        <Fact label="Connection ID" value={account.connection_id} copy />
      </Facts>
    </DetailPage>
  );
}

/** Connection: one outside system this instance reaches, and the models it lists. */
export function ConnectionPage() {
  const id = useParams<{ connectionId: string }>().connectionId ?? "";
  const { loaded, entries } = useConnectionEntries();
  if (loaded.denied) return <DetailPage title="Connection" notice={CONNECTIONS_READ_NOTICE} />;
  if (loaded.loading) return <DetailPageSkeleton />;
  if (loaded.error) {
    return (
      <DetailPageError
        title="Unable to load this connection"
        message={loaded.error}
        onRetry={loaded.retry}
        retrying={loaded.isFetching}
        back={BACK}
      />
    );
  }
  const entry = entries.find((candidate) => candidate.id === id);
  if (entry?.connection) return <ServerConnection entry={entry} connection={entry.connection} />;
  if (entry?.account) return <ChatGPTConnection entry={entry} account={entry.account} />;
  return (
    <DetailPageNotFound
      title="Connection not found"
      message="This instance has no connection with this ID. It may have been removed from the server's configuration."
      back={BACK}
    />
  );
}
