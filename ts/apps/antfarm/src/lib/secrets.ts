/**
 * How a secret reads on its pages: its addresses, its requests, where its
 * value comes from, the rule a key follows, and what to say when a request
 * fails. Secrets, Add secret, the Secret page and Secret settings all describe
 * a secret with what is here, so the same secret reads the same on each.
 */

import type { components } from "@antfly/sdk";
import {
  type ApiConnection,
  apiRequest,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import { SECRETS_PATH } from "@/lib/routes";

export type Secret = components["schemas"]["SecretEntry"];
export type SecretList = components["schemas"]["SecretList"];

// Addresses.

export { SECRETS_PATH };
export const ADD_SECRET_PATH = `${SECRETS_PATH}/new`;

export function secretPath(key: string): string {
  return `${SECRETS_PATH}/${encodeURIComponent(key)}`;
}

export function secretSettingsPath(key: string): string {
  return `${secretPath(key)}/settings`;
}

// Requests. The API never returns a value, only where one is set.

/** The key the list of secrets is kept under in the query cache. */
export function secretsQueryKey(apiUrl: string) {
  return [apiUrl, "secrets"] as const;
}

export function listSecrets(connection: ApiConnection, signal?: AbortSignal): Promise<SecretList> {
  return apiRequest<SecretList>(connection, "GET", "/secrets", undefined, signal);
}

/** Stores a value in this server's secret store, in place of any it already holds for the key. */
export function putSecret(connection: ApiConnection, key: string, value: string): Promise<Secret> {
  return apiRequest<Secret>(connection, "PUT", `/secrets/${encodeURIComponent(key)}`, { value });
}

/** Removes the value this server's secret store holds for the key. */
export function deleteSecret(connection: ApiConnection, key: string): Promise<void> {
  return apiRequest<void>(connection, "DELETE", `/secrets/${encodeURIComponent(key)}`);
}

// How a secret reads.

/** Where a value for the key is set: a secret store file, the environment, or both. */
export function secretConfiguredIn(secret: Pick<Secret, "status">): string {
  switch (secret.status) {
    case "configured_file":
      return "File";
    case "configured_env":
      return "Environment";
    case "configured_both":
      return "Both";
  }
}

/**
 * The store whose value is in use. This server's own store wins over the
 * outside sources, and those win over the environment. An outside source is
 * named as the server's configuration names it.
 */
export function secretSource(secret: Pick<Secret, "source" | "managed">): string | null {
  if (secret.managed) return "This server";
  if (!secret.source) return null;
  return secret.source === "environment" ? "Environment" : secret.source;
}

/** True for a secret this server stores, which is the only kind that can be changed here. */
export function secretIsStoredHere(secret: Pick<Secret, "managed">): boolean {
  return secret.managed === true;
}

// Adding a secret.

/** The providers whose key has a name Antfly looks for. Any other key is a custom key. */
export const SECRET_PROVIDERS = [
  { key: "openai.api_key", label: "OpenAI" },
  { key: "anthropic.api_key", label: "Anthropic" },
  { key: "gemini.api_key", label: "Gemini" },
  { key: "cohere.api_key", label: "Cohere" },
  { key: "openrouter.api_key", label: "OpenRouter" },
] as const;

/** Add secret with a provider's key chosen, or with nothing chosen. */
export function addSecretPath(provider?: string): string {
  return provider ? `${ADD_SECRET_PATH}?provider=${encodeURIComponent(provider)}` : ADD_SECRET_PATH;
}

/** The provider key an address of Add secret chose, when it is one Antfly knows. */
export function chosenSecretProvider(params: URLSearchParams): string {
  const key = params.get("provider") ?? "";
  return SECRET_PROVIDERS.some((entry) => entry.key === key) ? key : "";
}

/** The rule a key follows, stated under the field. */
export const SECRET_KEY_RULE = "Use letters, numbers, dots, dashes or underscores.";

const SECRET_KEY_PATTERN = /^[a-zA-Z0-9._-]+$/;

/** Why a key cannot be used, or null when it can. */
export function secretKeyError(value: string): string | null {
  const key = value.trim();
  if (!key) return "Enter a key.";
  if (!SECRET_KEY_PATTERN.test(key)) return `This key cannot be used. ${SECRET_KEY_RULE}`;
  // The address of Add secret would be taken for this key's page.
  // The router matches addresses without regard to case, so "New" is taken too.
  if (key.toLowerCase() === "new") return `A key cannot be "${key}".`;
  return null;
}

/**
 * True when a value typed into this page would cross the network in plain
 * text: the page is served over HTTP, from somewhere other than this machine.
 */
export function sendsValueUnencrypted(location: Pick<Location, "protocol" | "hostname">): boolean {
  return (
    location.protocol === "http:" &&
    !["localhost", "127.0.0.1", "[::1]"].includes(location.hostname)
  );
}

// Sentences.

/** Shown in place of every secrets page for a person who is not an administrator. */
export const SECRETS_READ_NOTICE = "Only an administrator can see this instance's secrets.";

/** Why nothing can be added or changed on a server without a secret store of its own. */
export const NO_SECRET_STORE =
  "This server has no writable secret store. Set secrets in its outside sources or its environment.";

export type SecretAction = "load" | "add" | "save" | "delete";

const FALLBACK: Record<SecretAction, string> = {
  load: "Secrets could not be loaded. Retry in a moment.",
  add: "The secret could not be added. Try again in a moment.",
  save: "The value could not be saved. Try again in a moment.",
  delete: "The secret could not be deleted. Try again in a moment.",
};

/** What to say when a request about secrets fails. Text from the server is never shown. */
export function secretErrorMessage(action: SecretAction, error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (status === 400 && (action === "add" || action === "save")) {
    return `The server did not accept this key or value. ${SECRET_KEY_RULE}`;
  }
  if (status === 404 && action === "delete") {
    return "This server no longer stores a value for this secret.";
  }
  if (status === 503) return NO_SECRET_STORE;
  return FALLBACK[action];
}
