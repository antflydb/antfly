import type { QueryHit, SourceDiagnostic } from "@antfly/sdk";
import { useEffect, useMemo, useState } from "react";
import { useApi } from "@/hooks/use-api-config";

function warning(diagnostic: SourceDiagnostic): string | undefined {
  const { status, name } = diagnostic;
  const owner = status.connection_owner || "the connection owner";
  let action: string;
  switch (status.incident_cause) {
    case "reconnect_required":
      action = `${owner} needs to reconnect.`;
      break;
    case "consent_required":
      action = "A Microsoft administrator needs to approve access again.";
      break;
    case "policy_blocked":
      action = "Your organization's policy is blocking access. Ask your administrator for help.";
      break;
    default:
      if (status.state === "searchable" && status.reason === "current_publication")
        return undefined;
      if (status.reason === "paused") action = "Syncing is paused; access checks continue.";
      else if (status.reason === "root_not_found")
        action =
          "The selected folder could not be found. Ask the connection owner to check or reselect it.";
      else if (status.reason === "protected_copy_detected")
        action = "A protected file was found. A fresh safe publication is required.";
      else if (status.state === "setting_up")
        action = "The first sync is still preparing searchable content.";
      else action = "Ask the connection owner to check its connection and sync status.";
  }
  let message = `${name || "This Microsoft source"} ${status.state === "not_searchable" ? "is unavailable for search" : "isn't updating"}. ${action}`;
  if (status.state !== "not_searchable" && status.access_valid_until) {
    message += ` Search will be withdrawn at ${new Date(status.access_valid_until).toLocaleString()} unless access checks succeed.`;
  }
  return message;
}

export default function SourceStatusWarnings({ table, hits }: { table: string; hits: QueryHit[] }) {
  const client = useApi();
  const ids = useMemo(() => {
    const ids = new Set<string>();
    for (const hit of hits) {
      const metadata = hit._source?.metadata;
      if (
        metadata &&
        typeof metadata === "object" &&
        !Array.isArray(metadata) &&
        "provider" in metadata &&
        metadata.provider === "microsoft_365" &&
        "source_id" in metadata &&
        typeof metadata.source_id === "string"
      )
        ids.add(metadata.source_id);
    }
    return [...ids]
      .filter((id) => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id))
      .sort();
  }, [hits]);
  const scope = useMemo(() => ({ client, table, ids }), [client, table, ids]);
  const [observationState, setObservations] = useState<{
    scope: object;
    values: Record<string, SourceDiagnostic | null>;
  }>();
  const observations = observationState?.scope === scope ? observationState.values : {};
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    setObservations(undefined);
    const refresh = async () => {
      const next: Record<string, SourceDiagnostic | null> = {};
      let cursor = 0;
      await Promise.all(
        Array.from({ length: Math.min(4, ids.length) }, async () => {
          while (cursor < ids.length && !controller.signal.aborted) {
            const id = ids[cursor++];
            try {
              next[id] = await client.sourceDiagnostic(table, id, { signal: controller.signal });
            } catch {
              next[id] = null;
            }
          }
        })
      );
      if (!controller.signal.aborted) {
        setObservations({ scope, values: next });
        if (ids.length) timer = setTimeout(refresh, 30_000);
      }
    };
    void refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [client, table, ids, scope]);
  const messages = ids.flatMap((id) => {
    const observation = observations[id];
    if (observation === undefined) return [];
    if (observation === null)
      return [
        "Current Microsoft source status could not be checked. These results do not confirm that the source is still updating.",
      ];
    const message = warning(observation);
    return message ? [message] : [];
  });
  if (!messages.length) return null;
  return (
    <div role="status" className="space-y-2 mb-4">
      {[...new Set(messages)].map((message) => (
        <p
          key={message}
          className="rounded-md border border-amber-500/40 bg-amber-500/10 p-3 text-sm"
        >
          {message}
        </p>
      ))}
    </div>
  );
}
