import type { AntflyClient } from "@antfly/sdk";
import { createContext } from "react";

export interface ApiConfigContextType {
  apiUrl: string;
  setApiUrl: (url: string) => void;
  /** The client every screen shares. It carries the signed-in person's credentials. */
  client: AntflyClient;
  /** Gives the shared client the signed-in person's credentials, or takes them away. */
  setClientAuth: (auth: { username: string; password: string } | null) => void;
  resetToDefault: () => void;
  inferenceApiUrl: string;
  setInferenceApiUrl: (url: string) => void;
  resetInferenceApiUrl: () => void;
  inferenceConnectionId: string;
  setInferenceConnectionId: (id: string) => void;
  inferenceUrl: (operation: string) => string;
}

export const ApiConfigContext = createContext<ApiConfigContextType | undefined>(undefined);
