import { Alert, AlertDescription } from "@antfly/design-system";
import type { SourceDiagnostic } from "@antfly/sdk";
import { useEffect, useMemo, useState } from "react";
import { useApi } from "@/hooks/use-api-config";
import { getAntfarmRuntimeConfig } from "@/runtime-config";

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

export default function SourceStatusWarnings({ table }: { table: string }) {
  const client = useApi();
  const supported = getAntfarmRuntimeConfig().sourceDiagnostics === true;
  const scope = useMemo(() => ({ client, table }), [client, table]);
  const [state, setState] = useState<{
    scope: object;
    values: Record<string, SourceDiagnostic | null>;
  }>();
  const observations = state?.scope === scope ? state.values : {};
  useEffect(() => {
    if (!supported) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    setState(undefined);
    const refresh = async () => {
      const next: Record<string, SourceDiagnostic | null> = {};
      const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]);
      try {
        const ids = await client.sourceDiagnosticIDs(table, { signal });
        for (const id of ids) next[id] = null;
        let cursor = 0;
        await Promise.all(
          Array.from({ length: Math.min(4, ids.length) }, async () => {
            while (cursor < ids.length && !signal.aborted) {
              const id = ids[cursor++];
              try {
                next[id] = await client.sourceDiagnostic(table, id, { signal });
              } catch {
                next[id] = null;
              }
            }
          })
        );
      } catch {
        next.unavailable = null;
      }
      if (!controller.signal.aborted) {
        setState({ scope, values: next });
        timer = setTimeout(refresh, 30_000);
      }
    };
    void refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [client, table, scope, supported]);
  const messages = Object.values(observations).flatMap((observation) => {
    if (observation === null)
      return [
        "Current Microsoft source status could not be checked. These results do not confirm that the source is still updating.",
      ];
    const message = warning(observation);
    return message ? [message] : [];
  });
  if (!supported || !messages.length) return null;
  return (
    <Alert variant="warning" role="status" className="mb-4">
      <AlertDescription>
        {[...new Set(messages)].map((message) => (
          <p key={message}>{message}</p>
        ))}
      </AlertDescription>
    </Alert>
  );
}
