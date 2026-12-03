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
  const description =
    status.state === "not_searchable"
      ? "is unavailable for search"
      : status.state === "setting_up"
        ? "is being set up"
        : status.state === "searchable_not_updating"
          ? "isn't updating"
          : "needs attention";
  let message = `${name || "This Microsoft source"} ${description}. ${action}`;
  if (status.connection_owner && status.incident_cause !== "reconnect_required") {
    message += ` Connection owner: ${status.connection_owner}.`;
  }
  if (
    (status.state === "searchable" || status.state === "searchable_not_updating") &&
    (status.incident_cause || status.reason === "sync_needs_attention") &&
    status.access_valid_until
  ) {
    message += ` Search access requires renewed checks by ${new Date(status.access_valid_until).toLocaleString()}. Access changes can withdraw results sooner.`;
  }
  return message;
}

export default function SourceStatusWarnings({ table }: { table: string }) {
  const client = useApi();
  const supported = getAntfarmRuntimeConfig().sourceDiagnostics === true;
  const scope = useMemo(() => ({ client, table }), [client, table]);
  const [state, setState] = useState<{
    scope: object;
    messages: string[];
  }>();
  const messages = state?.scope === scope ? state.messages : [];
  useEffect(() => {
    if (!supported) return;
    const controller = new AbortController();
    const { signal } = controller;
    const warnings = new Map<string, string>();
    const unavailable =
      "Current Microsoft source status could not be checked. These results do not confirm that the source is still updating.";
    let timer: ReturnType<typeof setTimeout>;
    let update: ReturnType<typeof setTimeout> | undefined;
    const publish = () => {
      clearTimeout(update);
      update = undefined;
      if (!signal.aborted) setState({ scope, messages: [...new Set(warnings.values())] });
    };
    const refresh = async () => {
      try {
        const ids = await client.sourceDiagnosticIDs(table, { signal });
        if (signal.aborted) return;
        const visible = new Set(ids);
        // Remove revoked metadata as soon as discovery completes, even if other reads stall.
        for (const id of warnings.keys()) {
          if (!visible.has(id)) warnings.delete(id);
        }
        publish();
        let cursor = 0;
        await Promise.all(
          Array.from({ length: Math.min(4, ids.length) }, async () => {
            while (!signal.aborted && cursor < ids.length) {
              const id = ids[cursor++];
              let message: string | undefined;
              try {
                message = warning(await client.sourceDiagnostic(table, id, { signal }));
              } catch {
                message = unavailable;
              }
              if (signal.aborted || message === warnings.get(id)) continue;
              if (message) warnings.set(id, message);
              else warnings.delete(id);
              // Coalesce fast responses while showing completed reads during longer refreshes.
              update ??= setTimeout(publish, 100);
            }
          })
        );
      } catch {
        warnings.clear();
        warnings.set("unavailable", unavailable);
      }
      if (!signal.aborted) {
        publish();
        timer = setTimeout(refresh, 30_000);
      }
    };
    void refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
      clearTimeout(update);
    };
  }, [client, table, scope, supported]);
  if (!supported || !messages.length) return null;
  return (
    <Alert variant="warning" role="status" className="mb-4">
      <AlertDescription>
        {messages.map((message) => (
          <p key={message}>{message}</p>
        ))}
      </AlertDescription>
    </Alert>
  );
}
