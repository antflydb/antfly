/**
 * Connections as their pages read them: the outside systems this instance is
 * authorized to reach, the ChatGPT accounts a person connected, the
 * addresses and the sentences. Antfarm shows connections and does not add or
 * remove them.
 *
 * The list is asked with `apiRequest`, so a refusal carries its HTTP status,
 * which the page's sentence is chosen by.
 */

import type { StatusValue } from "@antfly/design-system/console";
import type { ChatGPTAccount, ConnectedModel, ConnectedModelType, Connection } from "@antfly/sdk";
import {
  type ApiConnection,
  apiRequest,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import {
  INFERENCE_MODEL_GROUP_TYPES,
  INFERENCE_MODEL_GROUPS,
  inferenceModelGroups,
} from "@/lib/inference-model-tasks";
import { LOCAL_CONNECTION } from "@/lib/models";
import { CONNECTIONS_PATH, connectionPath } from "@/lib/routes";

export type { ChatGPTAccount, Connection };

// Addresses.

export { CONNECTIONS_PATH, connectionPath };

/** Connections narrowed to one kind, which the address holds. */
export function connectionsPath(kind?: string): string {
  return kind ? `${CONNECTIONS_PATH}?kind=${encodeURIComponent(kind)}` : CONNECTIONS_PATH;
}

// Requests.

/** How long a list of connections is shown before it is asked again. */
export const CONNECTIONS_STALE_MS = 30_000;
/** A list that asks every provider for its models can take this long. */
const REQUEST_TIMEOUT_MS = 15_000;

export function connectionsQueryKey(apiUrl: string, models: boolean) {
  return [apiUrl, "connections", models ? "with-models" : "plain"] as const;
}

export function directModelsQueryKey(inferenceUrl: string) {
  return [inferenceUrl, "models", "direct"] as const;
}

export interface ConnectionsAnswer {
  connections: Connection[];
  /** False for a server that has no list of connections. */
  supported: boolean;
}

function withTimeout(signal?: AbortSignal): AbortSignal {
  const timeout = AbortSignal.timeout(REQUEST_TIMEOUT_MS);
  return signal ? AbortSignal.any([signal, timeout]) : timeout;
}

/**
 * The connections of this instance. `models` asks each inference provider
 * for the models it lists, and `refresh` has the server ask the providers
 * again in place of answering from what it remembers.
 */
export async function listConnections(
  connection: ApiConnection,
  options: { models?: boolean; refresh?: boolean } = {},
  signal?: AbortSignal
): Promise<ConnectionsAnswer> {
  const params = new URLSearchParams();
  if (options.models) params.set("include", "models");
  if (options.refresh) params.set("refresh", "true");
  const search = params.toString();
  try {
    const answer = await apiRequest<{ connections?: Connection[] } | undefined>(
      connection,
      "GET",
      search ? `/connections?${search}` : "/connections",
      undefined,
      withTimeout(signal)
    );
    return { connections: answer?.connections ?? [], supported: true };
  } catch (error) {
    if (statusOfError(error) === 404) return { connections: [], supported: false };
    throw error;
  }
}

interface DirectModelInfo {
  audio_read?: { forced_language?: boolean };
  capabilities?: string[];
  inputs?: string[];
}

type DirectModels = Partial<
  Record<(typeof INFERENCE_MODEL_GROUPS)[number], Record<string, DirectModelInfo>>
>;

/**
 * The models the inference server of this instance lists by itself, as the
 * one connection that stands for it. It is asked where the server has no
 * list of connections, and in a build that holds the model pages alone.
 */
export async function listDirectModels(
  inference: ApiConnection,
  signal?: AbortSignal
): Promise<Connection[]> {
  const body =
    (await apiRequest<DirectModels | undefined>(
      inference,
      "GET",
      "/models",
      undefined,
      withTimeout(signal)
    )) ?? {};
  const groups = Object.fromEntries(
    INFERENCE_MODEL_GROUPS.map((group) => [
      group,
      Object.entries(body[group] ?? {}).map(
        ([name, info]): ConnectedModel & { audio_read?: DirectModelInfo["audio_read"] } => ({
          name,
          capabilities: info?.capabilities,
          inputs: info?.inputs,
          audio_read: info?.audio_read,
        })
      ),
    ])
  );
  const kinds = [
    ...new Set(
      INFERENCE_MODEL_GROUPS.filter((group) => (groups[group]?.length ?? 0) > 0).map(
        (group) => INFERENCE_MODEL_GROUP_TYPES[group]
      )
    ),
  ];
  return [
    {
      id: LOCAL_CONNECTION,
      name: LOCAL_CONNECTION,
      display_name: "Local inference",
      kind: "inference",
      status: "connected",
      capabilities: kinds.map((kind) => `models.${kind}`),
      inference: { provider: "antfly", configured_model_types: kinds, models: groups },
    } as Connection,
  ];
}

/**
 * The model names each provider type lists for a kind of model. A provider
 * that does not sort its generators by task lists them under "other", so the
 * generator names take that group too. Only connected providers are read.
 */
export function liveModelSuggestions(
  providers: Connection[],
  kind: Exclude<ConnectedModelType, "other">
): Record<string, string[]> {
  const suggestions: Record<string, string[]> = {};
  for (const connection of providers) {
    const provider = connection.inference;
    if (!provider || connection.status !== "connected") continue;
    const models = provider.models;
    if (!models) continue;
    const names = [
      ...inferenceModelGroups(kind).flatMap((group) => models[group] ?? []),
      ...(kind === "generator" ? (models.other ?? []) : []),
    ]
      .map((model) => model.name)
      .filter((name) => name.length > 0);
    if (names.length === 0) continue;
    const existing = suggestions[provider.provider] ?? [];
    suggestions[provider.provider] = [...new Set([...existing, ...names])];
  }
  return suggestions;
}

// What a connection reads as.

export type ConnectionKind = "inference" | "web_search" | "external_io" | "cdc" | "chatgpt";

/** The kinds, in the order the Kind filter lists them. */
export const CONNECTION_KINDS: Array<{ value: ConnectionKind; label: string }> = [
  { value: "inference", label: "Inference provider" },
  { value: "web_search", label: "Web search" },
  { value: "external_io", label: "External IO" },
  { value: "cdc", label: "CDC source" },
  { value: "chatgpt", label: "ChatGPT account" },
];

const KIND_LABELS = new Map<string, string>(
  CONNECTION_KINDS.map((kind) => [kind.value, kind.label])
);

export function connectionKindLabel(kind: string): string {
  return KIND_LABELS.get(kind) ?? kind;
}

const PROVIDER_NAMES: Record<string, string> = {
  antfly: "Antfly",
  ollama: "Ollama",
  gemini: "Google AI (Gemini)",
  openai: "OpenAI",
  anthropic: "Anthropic",
  vertex: "Google Cloud Vertex AI",
  cohere: "Cohere",
  openrouter: "OpenRouter",
  bedrock: "AWS Bedrock",
  mock: "Mock",
  postgres: "PostgreSQL",
  s3: "S3",
  gcs: "Google Cloud Storage",
  filesystem: "File system",
  http: "HTTP",
};

/** A provider's name as a person knows it. A provider this list does not have keeps its own name. */
export function providerName(provider: string | null | undefined): string {
  if (!provider) return "";
  return PROVIDER_NAMES[provider.toLowerCase()] ?? provider;
}

/** The prefix of the address of a ChatGPT account, which keeps it apart from the server's connections. */
const CHATGPT_PREFIX = "chatgpt:";

/** One row of Connections: a connection of the server, or a ChatGPT account. */
export interface ConnectionEntry {
  /** The connection's place in the address. */
  id: string;
  name: string;
  kind: ConnectionKind;
  status: StatusValue;
  provider: string;
  /** Where the connection reaches: a URL, a region, hosts or an outside table. Empty when it has none. */
  endpoint: string;
  /** The connection as the server lists it, or null for a ChatGPT account. */
  connection: Connection | null;
  /** The ChatGPT account, or null for a connection of the server. */
  account: ChatGPTAccount | null;
}

/** The status of a connection: Connected, Configured, Error or Unsupported. */
export function connectionStatus(status: string): StatusValue {
  switch (status) {
    case "connected":
      return { kind: "ok", label: "Connected" };
    case "error":
      return { kind: "error", label: "Error" };
    case "unsupported":
      return { kind: "neutral", label: "Unsupported" };
    default:
      return { kind: "info", label: "Configured" };
  }
}

/**
 * The counts the list's description ends with: how many connections are connected and
 * how many are failing. Empty when there are none to count.
 */
export function connectionsCounts(entries: ConnectionEntry[]): string {
  if (entries.length === 0) return "";
  const connected = entries.filter((entry) => entry.status.label === "Connected").length;
  const failing = entries.filter((entry) => entry.status.kind === "error").length;
  return `${connected} connected, ${failing} failing.`;
}

const STATUS_ORDER = ["Error", "Disconnected", "Configured", "Connected", "Unsupported"];

export function connectionStatusOrder(entry: ConnectionEntry): number {
  return STATUS_ORDER.indexOf(entry.status.label);
}

function providerOf(connection: Connection): string {
  if (connection.inference) return providerName(connection.inference.provider);
  if (connection.cdc) return providerName(connection.cdc.provider);
  if (connection.external_io) return providerName(connection.external_io.protocol);
  return providerName(connection.provider);
}

function endpointOf(connection: Connection): string {
  const { inference, external_io: io, cdc, web_search: web } = connection;
  if (inference) return inference.url || inference.region || inference.location || "";
  if (io) return io.endpoint || io.hosts?.join(", ") || io.buckets?.join(", ") || "";
  if (cdc) return cdc.external_table || "";
  if (web) return web.endpoint || web.service || "";
  return "";
}

export function connectionEntry(connection: Connection): ConnectionEntry {
  return {
    id: connection.id,
    name: connection.display_name ?? connection.name,
    kind: connection.kind,
    status: connectionStatus(connection.status),
    provider: providerOf(connection),
    endpoint: endpointOf(connection),
    connection,
    account: null,
  };
}

export function chatGPTEntry(account: ChatGPTAccount): ConnectionEntry {
  return {
    id: `${CHATGPT_PREFIX}${account.connection_id}`,
    name: account.email || account.label || "ChatGPT account",
    kind: "chatgpt",
    status: account.connected
      ? { kind: "ok", label: "Connected" }
      : { kind: "neutral", label: "Disconnected" },
    provider: "ChatGPT",
    endpoint: "",
    connection: null,
    account,
  };
}

/** Every row of Connections: the server's connections, then the ChatGPT accounts. */
export function connectionEntries(
  connections: Connection[],
  accounts: ChatGPTAccount[]
): ConnectionEntry[] {
  return [...connections.map(connectionEntry), ...accounts.map(chatGPTEntry)];
}

/** Whether an account's use counts toward the person's ChatGPT plan, in words. */
export function planUsage(account: ChatGPTAccount): string {
  if (!account.connected) return "Disconnected";
  return account.plan_enabled ? "Allowed" : "Not allowed";
}

const CAPABILITY_WORDS: Record<string, string> = {
  embedding: "Embedding",
  generation: "Generation",
  reranking: "Reranking",
  chunking: "Chunking",
};

/** A capability as a person reads it: "models.embedder" is "Embedder models". */
export function capabilityName(capability: string): string {
  const known = CAPABILITY_WORDS[capability];
  if (known) return known;
  const models = capability.match(/^models\.(.+)$/);
  const words = (models?.[1] ?? capability).replaceAll(/[_.]/g, " ");
  const named = `${words.charAt(0).toUpperCase()}${words.slice(1)}`;
  return models ? `${named} models` : named;
}

/** A length of time a program measured, in the largest unit that keeps it whole enough to read. */
export function formatLag(millis: number): string {
  if (millis < 1000) return `${Math.round(millis)} ms`;
  const seconds = millis / 1000;
  if (seconds < 60) return `${Math.round(seconds * 10) / 10} seconds`;
  const minutes = seconds / 60;
  if (minutes < 60) return `${Math.round(minutes * 10) / 10} minutes`;
  return `${Math.round((minutes / 60) * 10) / 10} hours`;
}

// Sentences.

export const CONNECTIONS_DESCRIPTION =
  "The outside systems this instance is authorized to reach. Connections come from the server's configuration and secrets. A ChatGPT account is connected with `antfly connections login chatgpt`, run on the machine the server runs on.";
export const CONNECTIONS_EMPTY =
  "No connections yet. A connection is an outside system this instance is authorized to reach, such as a model provider.";
export const CONNECTIONS_UNSUPPORTED =
  "This server does not list its connections. Upgrade the server to see them here.";
export const CONNECTIONS_READ_NOTICE =
  "Your account is not allowed to see the connections of this instance. Ask an administrator to review your permissions.";
export const CHATGPT_USE =
  "Questions asked with this account, and the documents retrieved to answer them, are sent to OpenAI. The use counts toward the limits of the ChatGPT plan.";
export const CHATGPT_USAGE_URL = "https://chatgpt.com/settings/usage";

/** The sentence for a failed request. Text from the server is never shown. */
export function connectionErrorMessage(error: unknown): string {
  return (
    sharedRequestError(error) ??
    "The connections could not be loaded. Check that Antfly is running, then retry."
  );
}
