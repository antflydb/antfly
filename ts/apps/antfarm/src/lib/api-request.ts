/**
 * The requests the data modules send, and how a refusal reads. A data module
 * (`lib/{noun}.ts`) calls `apiRequest` with the connection its hook gives it.
 * A refusal is thrown as an `ApiRequestError` that carries the HTTP status,
 * which the noun's sentences are chosen by.
 */

import { isExternalAuthMode } from "@/runtime-config";

/** Where requests go and who they are from. `useApiConnection` supplies it. */
export interface ApiConnection {
  /** The base address of the data API, such as `/db/v1`. */
  apiUrl: string;
  /** The `Authorization` header of the signed-in person, when sign-in is on. */
  authorization?: string;
  /**
   * The data API address the credentials were given for, when it is not
   * `apiUrl`. The header goes only where `credentialsMayGoTo` allows.
   */
  credentialScope?: string;
}

export class ApiRequestError extends Error {
  /** The HTTP status, or null when no answer arrived. */
  readonly status: number | null;
  /** The body of the answer, when it had one. Never shown to a person. */
  readonly body: unknown;

  constructor(message: string, status: number | null, body?: unknown) {
    super(message);
    this.name = "ApiRequestError";
    this.status = status;
    this.body = body;
  }
}

/**
 * The address of the server a data API address belongs to: `/db/v1` is the
 * data API of the server at the root, and its sign-in API is at `/auth/v1`.
 */
export function apiRoot(apiUrl: string): string {
  return apiUrl
    .trim()
    .replace(/\/+$/, "")
    .replace(/\/(db|auth|ai)\/v1$/, "");
}

/** The address of the page, which a relative address is read against. */
function pageAddress(): string {
  return typeof window === "undefined" ? "http://localhost/" : window.location.href;
}

function resolveAddress(address: string, base: string): URL | null {
  try {
    return new URL(address, base);
  } catch {
    return null;
  }
}

/**
 * Whether the signed-in person's credentials may go with a request to
 * `target`. They belong to the server the data API at `dataApiUrl` is on, and
 * go only to an address that, read the way the browser reads it against the
 * page, has that server's scheme, host and port, carries no user name or
 * password of its own, and has a path under that server's root. Every place
 * that attaches an `Authorization` header asks this first.
 */
export function credentialsMayGoTo(
  target: string,
  dataApiUrl: string,
  base: string = pageAddress()
): boolean {
  const scope = resolveAddress(`${apiRoot(dataApiUrl)}/`, base);
  const to = resolveAddress(target, base);
  if (!scope || !to) return false;
  if (to.protocol !== "http:" && to.protocol !== "https:") return false;
  if (to.username !== "" || to.password !== "") return false;
  if (to.origin !== scope.origin) return false;
  return to.pathname.startsWith(scope.pathname);
}

/**
 * What the browser adds to a request by itself. Where Antfarm handles
 * sign-in, a request carries the signed-in person's `Authorization` header
 * and nothing else, so a refusal comes back to the page as a 401 and the
 * browser does not ask for a password in a prompt of its own. Where sign-in
 * is handled outside Antfarm, the session that proves it is sent as usual.
 */
function ambientCredentials(): RequestCredentials {
  return isExternalAuthMode() ? "same-origin" : "omit";
}

/**
 * The `fetch` the shared client of `@antfly/sdk` sends with. It gives every
 * request of the client, streamed requests included, the same treatment as
 * `apiRequest`: none of the browser's own credentials where Antfarm handles
 * sign-in.
 */
export const sessionFetch: typeof globalThis.fetch = (input, init) =>
  fetch(input, { ...init, credentials: ambientCredentials() });

function requestAddress(input: Parameters<typeof globalThis.fetch>[0]): string {
  if (typeof input === "string") return input;
  if (input instanceof URL) return input.href;
  return input.url;
}

/**
 * `sessionFetch` for a client of the data API at `dataApiUrl`: a request to
 * an address `credentialsMayGoTo` refuses is sent without its
 * `Authorization` header.
 */
export function sessionFetchFor(dataApiUrl: string): typeof globalThis.fetch {
  return (input, init) => {
    if (credentialsMayGoTo(requestAddress(input), dataApiUrl)) return sessionFetch(input, init);
    const headers = new Headers(input instanceof Request ? input.headers : undefined);
    new Headers(init?.headers).forEach((value, name) => {
      headers.set(name, value);
    });
    headers.delete("Authorization");
    return sessionFetch(input, { ...init, headers });
  };
}

/**
 * Sends one request and returns the answer's JSON, or undefined for an answer
 * with no body. `path` follows the base address: `/secrets`.
 */
export async function apiRequest<T>(
  connection: ApiConnection,
  method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE",
  path: string,
  body?: unknown,
  signal?: AbortSignal,
  /** Reads the answer's text in place of `JSON.parse`, for an answer that holds numbers too large for one. */
  parse: (text: string) => unknown = JSON.parse
): Promise<T> {
  const address = `${connection.apiUrl}${path}`;
  const headers: Record<string, string> = { Accept: "application/json" };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  if (
    connection.authorization &&
    credentialsMayGoTo(address, connection.credentialScope ?? connection.apiUrl)
  ) {
    headers.Authorization = connection.authorization;
  }

  let response: Response;
  try {
    response = await fetch(address, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
      credentials: ambientCredentials(),
      signal,
    });
  } catch (cause) {
    if (cause instanceof DOMException && cause.name === "AbortError") throw cause;
    throw new ApiRequestError("The server could not be reached.", null);
  }

  const text = response.status === 204 ? "" : await response.text();
  let parsed: unknown;
  try {
    parsed = text ? parse(text) : undefined;
  } catch {
    parsed = undefined;
  }
  if (!response.ok) {
    throw new ApiRequestError(`HTTP ${response.status}`, response.status, parsed);
  }
  return parsed as T;
}

/** The HTTP status an error carries, from this module or from `@antfly/sdk`, or null. */
export function statusOfError(error: unknown): number | null {
  if (typeof error !== "object" || error === null) return null;
  const status = (error as { status?: unknown }).status;
  return typeof status === "number" ? status : null;
}

/**
 * True when it is not known whether a failed change was applied: the server
 * admitted it and could not say how it ended. `@antfly/sdk` sets
 * `mutationOutcome` to "unknown" on such an error. The change is never sent
 * again blindly: the page reads the object again first.
 */
export function isOutcomeUnknown(error: unknown): boolean {
  if (typeof error !== "object" || error === null) return false;
  return (error as { mutationOutcome?: unknown }).mutationOutcome === "unknown";
}

/** True when the server refused the request because of who is asking. */
export function isDenied(error: unknown): boolean {
  return statusOfError(error) === 403;
}

/**
 * Whether a query that names no rule of its own is asked again. An answer the
 * API gave with a 4xx status is final: asking again gets the same answer, and
 * the person waits for it behind a skeleton. A request that failed on the way,
 * or that the API failed at (5xx), is asked again, three times at most.
 */
export function retryByDefault(failureCount: number, error: unknown): boolean {
  const status = statusOfError(error);
  if (status !== null && status >= 400 && status < 500) return false;
  return failureCount < 3;
}

/**
 * True for a request that the browser could not send or got no answer to, as
 * the client of `@antfly/sdk` reports it: `fetch` rejects with a TypeError.
 */
function isNetworkFailure(error: unknown): boolean {
  return error instanceof TypeError && /fetch|network|load failed/i.test(error.message);
}

/**
 * The sentence for a failure that reads the same on every page: no answer, a
 * session that ended, a refusal, too many requests. Null for anything else,
 * which the noun's own sentences cover. Text from the server is never shown.
 */
export function sharedRequestError(error: unknown): string | null {
  if ((error instanceof ApiRequestError && error.status === null) || isNetworkFailure(error)) {
    return "The server could not be reached. Check that Antfly is running, then retry.";
  }
  switch (statusOfError(error)) {
    case 401:
      return "Your session has ended. Sign in again, then retry.";
    case 403:
      return "Your account is not allowed to do this. Ask an administrator to review your permissions.";
    case 429:
      return "Too many requests. Wait a moment, then retry.";
    default:
      return null;
  }
}
