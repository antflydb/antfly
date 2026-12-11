import { useMemo } from "react";
import { useChatGPT } from "@/components/chatgpt-provider";
import { type ConnectionsState, useConnectionsWithModels } from "@/hooks/use-connections";
import { type ConnectionEntry, connectionEntries } from "@/lib/connections";

/**
 * What the two Connections pages share: the server's connections with the
 * models they list, and the ChatGPT accounts of the signed-in person, as the
 * rows of one list.
 */
export function useConnectionEntries(): {
  loaded: ConnectionsState;
  entries: ConnectionEntry[];
  /** The sentence for ChatGPT accounts that could not be read, or null. */
  accountsError: string | null;
  reloadAccounts: () => void;
} {
  const loaded = useConnectionsWithModels();
  const chatgpt = useChatGPT();
  const entries = useMemo(
    () => connectionEntries(loaded.connections, chatgpt.supported ? chatgpt.accounts : []),
    [loaded.connections, chatgpt.supported, chatgpt.accounts]
  );
  return { loaded, entries, accountsError: chatgpt.error, reloadAccounts: chatgpt.reload };
}
