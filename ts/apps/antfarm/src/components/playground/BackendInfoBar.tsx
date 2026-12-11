import { Button, Skeleton } from "@antfly/design-system";
import { Settings, Wifi, WifiOff } from "lucide-react";
import { useEffect, useMemo } from "react";
import { Link } from "react-router-dom";
import { useApiConfig } from "@/hooks/use-api-config";
import { useConnectedModels } from "@/hooks/use-connections";
import { PREFERENCES_API_ANCHOR, PREFERENCES_PATH } from "@/lib/routes";

type ConnectionState = "connected" | "disconnected" | "checking";

export function BackendInfoBar() {
  const { inferenceConnectionId, setInferenceConnectionId } = useApiConfig();
  const { providers, loading, error, retry } = useConnectedModels();
  const compatible = useMemo(
    () =>
      providers
        .filter((provider) => provider.inference?.provider === "antfly")
        .sort((a, b) => {
          if (a.id === "local-inference") return -1;
          if (b.id === "local-inference") return 1;
          return (a.display_name ?? a.name).localeCompare(b.display_name ?? b.name);
        }),
    [providers]
  );
  const selected = compatible.find((provider) => provider.id === inferenceConnectionId);
  const status: ConnectionState = loading
    ? "checking"
    : selected?.status === "connected"
      ? "connected"
      : "disconnected";

  useEffect(() => {
    if (!loading && compatible.length > 0 && !selected) {
      setInferenceConnectionId(compatible[0].id);
    }
  }, [compatible, loading, selected, setInferenceConnectionId]);

  if (status === "checking") {
    return (
      <div className="af-ai-backend-info flex min-h-8 items-center gap-2" aria-live="polite">
        <Skeleton className="h-4 w-4 rounded-full" />
        <Skeleton className="h-4 w-28" />
      </div>
    );
  }

  if (status === "disconnected") {
    return (
      <div className="af-ai-backend-info flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="flex items-center gap-2 text-sm text-destructive">
          <WifiOff className="h-4 w-4" />
          <span>
            {error ??
              (compatible.length === 0
                ? "No Antfly-compatible inference connection is configured"
                : "Selected inference connection is unavailable")}
          </span>
        </div>
        <div className="flex items-center gap-2">
          <Button asChild variant="outline" size="sm" className="h-7 text-xs">
            <Link to={`${PREFERENCES_PATH}#${PREFERENCES_API_ANCHOR}`}>
              <Settings className="h-3 w-3 mr-1" />
              Configure
            </Link>
          </Button>
          <Button variant="outline" size="sm" onClick={retry} className="h-7 text-xs">
            Retry
          </Button>
        </div>
      </div>
    );
  }

  return (
    <div className="af-ai-backend-info flex flex-wrap items-center gap-3">
      {/* Connection status */}
      <div className="flex items-center gap-1.5">
        <span
          className="inline-flex size-2.5 rounded-full af-status-bar-success"
          aria-hidden="true"
        />
        <Wifi className="h-3.5 w-3.5 text-muted-foreground" />
        <span className="text-xs font-medium af-status-text-success">Connected</span>
      </div>

      <label className="flex items-center gap-2 text-xs">
        <span className="text-muted-foreground">Connection</span>
        <select
          value={inferenceConnectionId}
          onChange={(event) => setInferenceConnectionId(event.target.value)}
          className="h-7 border bg-background px-2"
          aria-label="Inference connection"
        >
          {compatible.map((provider) => (
            <option key={provider.id} value={provider.id}>
              {provider.display_name ?? provider.name}
            </option>
          ))}
        </select>
      </label>
    </div>
  );
}
