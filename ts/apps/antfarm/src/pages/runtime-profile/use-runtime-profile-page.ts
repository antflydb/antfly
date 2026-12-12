import { useMemo } from "react";
import { useSearchParams } from "react-router-dom";
import { useModels } from "@/hooks/use-models";
import { useRuntimeProfile } from "@/hooks/use-runtime-profile";
import type { Model } from "@/lib/models";
import { modelKeyName, modelProfileKey, type RuntimeProfile } from "@/lib/runtime-profile";

export interface ProfileConnection {
  id: string;
  name: string;
}

/**
 * What the two pages of the runtime profile share: the connections that list
 * models, the one the address names (the first when it names none), its
 * models and the profile this browser keeps for it.
 */
export function useRuntimeProfilePage(): {
  isLoading: boolean;
  isError: boolean;
  refetch: () => void;
  connections: ProfileConnection[];
  connection: ProfileConnection | null;
  models: Model[];
  profile: RuntimeProfile;
  /** The name of the model a profile keeps measurements under. */
  nameOf: (modelKey: string) => string;
} {
  const [params] = useSearchParams();
  const loaded = useModels();
  const connections = useMemo(
    () =>
      [...new Map(loaded.models.map((model) => [model.connectionId, model.connectionName]))].map(
        ([id, name]) => ({ id, name })
      ),
    [loaded.models]
  );
  const asked = params.get("connection");
  const connection =
    connections.find((candidate) => candidate.id === asked) ?? connections[0] ?? null;
  const models = useMemo(
    () => loaded.models.filter((model) => model.connectionId === connection?.id),
    [loaded.models, connection?.id]
  );
  const profile = useRuntimeProfile(connection?.id ?? "");
  const names = useMemo(
    () => new Map(models.map((model) => [modelProfileKey(model), model.name])),
    [models]
  );
  return {
    isLoading: loaded.isLoading,
    isError: loaded.isError,
    refetch: loaded.refetch,
    connections,
    connection,
    models,
    profile,
    nameOf: (key) => names.get(key) ?? modelKeyName(key),
  };
}
