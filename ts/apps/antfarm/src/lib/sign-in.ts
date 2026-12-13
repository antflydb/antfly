/**
 * Signing in: whether the server asks for it, who a username and password
 * belong to, and what to say when signing in is refused. The auth provider
 * and the Sign in page use what is here.
 */

import type { components } from "@antfly/sdk";
import {
  type ApiConnection,
  ApiRequestError,
  apiRequest,
  apiRoot,
  statusOfError,
} from "@/lib/api-request";

export type SignedInPermission = components["schemas"]["Permission"];

export interface SignedInUser {
  username: string;
  permissions: SignedInPermission[];
}

/** The `Authorization` header a username and a password are sent as. */
export function basicAuthorization(username: string, password: string): string {
  return `Basic ${btoa(`${username}:${password}`)}`;
}

/**
 * Whether the server asks people to sign in. A server with sign-in on
 * refuses the question itself, and a server that cannot be reached is taken
 * to ask, so nothing is shown that it might have withheld.
 */
export async function serverAsksForSignIn(apiUrl: string, signal?: AbortSignal): Promise<boolean> {
  try {
    const status = await apiRequest<{ auth_enabled?: boolean } | undefined>(
      { apiUrl: `${apiRoot(apiUrl)}/db/v1` },
      "GET",
      "/status",
      undefined,
      signal
    );
    return status?.auth_enabled ?? true;
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") throw error;
    return true;
  }
}

/** The person a username and a password belong to, with what they may do. */
export async function readSignedInUser(
  apiUrl: string,
  username: string,
  password: string
): Promise<SignedInUser> {
  const connection: ApiConnection = {
    apiUrl: `${apiRoot(apiUrl)}/auth/v1`,
    authorization: basicAuthorization(username, password),
  };
  const user = await apiRequest<{ username?: string; permissions?: SignedInPermission[] | null }>(
    connection,
    "GET",
    "/me"
  );
  return { username: user?.username || username, permissions: user?.permissions ?? [] };
}

/**
 * The address to return to after signing in: the page a person asked for, as
 * a path on this console. Anything a browser would read as another site (a
 * path that starts with two slashes or a backslash, a scheme, a host) gives
 * `fallback` instead.
 */
export function returnAddress(
  from: { pathname?: string; search?: string } | null | undefined,
  fallback: string
): string {
  const pathname = from?.pathname ?? "";
  const search = from?.search ?? "";
  if (!pathname.startsWith("/") || /^\/[\\/]/.test(pathname)) return fallback;
  const address = `${pathname}${search.startsWith("?") ? search : ""}`;
  // Control characters and backslashes change how a browser reads an address.
  // biome-ignore lint/suspicious/noControlCharactersInRegex: control characters are what this rejects
  if (/[\u0000-\u001f\u007f\\]/.test(address)) return fallback;
  const base = "http://console.invalid";
  try {
    const url = new URL(address, base);
    return url.origin === base ? address : fallback;
  } catch {
    return fallback;
  }
}

/** What Sign in says when the username or the password was left empty. */
export const SIGN_IN_NEEDS = "Enter your username and your password.";

/**
 * Where sign-in asks, for the sentence that says it could not be reached:
 * the data API address, and in development the server Antfarm forwards a
 * relative address to.
 */
export interface SignInTarget {
  apiUrl: string;
  proxyTarget?: string;
}

/** True when the dev server forwards the address sign-in asks to another server. */
function proxied({ apiUrl, proxyTarget }: SignInTarget): boolean {
  const path = `${apiRoot(apiUrl)}/auth/v1`;
  return Boolean(proxyTarget) && path.startsWith("/") && !path.startsWith("//");
}

/** The address sign-in asked, as a person would type it into a browser. */
export function signInAddress(target: SignInTarget): string {
  const { apiUrl, proxyTarget } = target;
  const path = `${apiRoot(apiUrl)}/auth/v1`;
  if (proxyTarget && proxied(target)) {
    return `${proxyTarget.replace(/\/+$/, "")}${path}`;
  }
  try {
    return new URL(path, typeof window === "undefined" ? "http://localhost/" : window.location.href)
      .href;
  } catch {
    return path;
  }
}

/** What to say when signing in is refused. Text from the server is never shown. */
export function signInErrorMessage(error: unknown, target?: SignInTarget): string {
  // A proxy in front of the server (Antfarm's own, in development) answers 502
  // or 504 when nothing answers behind it, which is the same as no answer.
  const status = statusOfError(error);
  const unanswered =
    (error instanceof ApiRequestError && error.status === null) || status === 502 || status === 504;
  if (unanswered) {
    if (!target) {
      return "The server could not be reached. Check that Antfly is running, then try again.";
    }
    const address = signInAddress(target);
    const start = "Start Antfly with ./antfly standalone, then try again.";
    return proxied(target)
      ? `No Antfly server answered at ${address}. ${start} To use a server at another address, restart Antfarm with ANTFARM_API_PROXY_TARGET set to it.`
      : `No Antfly server answered at ${address}. ${start}`;
  }
  switch (status) {
    case 401:
    case 403:
      return "The username or the password is not right.";
    case 429:
      return "Too many attempts. Wait a moment, then try again.";
    default:
      return "Signing in failed. Try again in a moment.";
  }
}

/**
 * Where the first account comes from, under the form. A server with sign-in on
 * has no password of its own choosing: it starts for the first time only when
 * `ANTFLY_BOOTSTRAP_ADMIN_PASSWORD` is set, and gives that password to `admin`.
 */
export const SIGN_IN_HINT =
  "On a new server the first account is admin, with the password set in ANTFLY_BOOTSTRAP_ADMIN_PASSWORD.";
