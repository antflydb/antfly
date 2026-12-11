/**
 * How a user reads on its pages: its addresses, its requests, how a permission
 * is worded, the rule a username follows, and what to say when a request
 * fails. Users, Create user, the User page, Add permission and User settings
 * all describe a user with what is here, so the same user reads the same on
 * each.
 */

import type { components } from "@antfly/sdk";
import {
  type ApiConnection,
  apiRequest,
  apiRoot,
  sharedRequestError,
  statusOfError,
} from "@/lib/api-request";
import { USERS_PATH } from "@/lib/routes";

export type User = components["schemas"]["User"];
export type Permission = components["schemas"]["Permission"];
export type ResourceType = components["schemas"]["ResourceType"];
export type PermissionType = components["schemas"]["PermissionType"];

// Addresses.

export { USERS_PATH };
export const CREATE_USER_PATH = `${USERS_PATH}/new`;

export function userPath(username: string): string {
  return `${USERS_PATH}/${encodeURIComponent(username)}`;
}

export function userSettingsPath(username: string): string {
  return `${userPath(username)}/settings`;
}

export function addPermissionPath(username: string): string {
  return `${userPath(username)}/permissions/new`;
}

// Requests. Users are kept by the sign-in API, beside the data API.

/** The sign-in API of the server the data API address belongs to. */
function signInApi(connection: ApiConnection): ApiConnection {
  return { ...connection, apiUrl: `${apiRoot(connection.apiUrl)}/auth/v1` };
}

function userAddress(username: string): string {
  return `/users/${encodeURIComponent(username)}`;
}

/** The key the list of users is kept under in the query cache. */
export function usersQueryKey(apiUrl: string) {
  return [apiUrl, "users"] as const;
}

/** The key one user is kept under. It is under the list's key, so a change to users reaches it. */
export function userQueryKey(apiUrl: string, username: string) {
  return [...usersQueryKey(apiUrl), username] as const;
}

/** The key a user's permissions are kept under. */
export function userPermissionsQueryKey(apiUrl: string, username: string) {
  return [...userQueryKey(apiUrl, username), "permissions"] as const;
}

/** Every user of this instance. The list holds usernames and nothing else. */
export async function listUsers(connection: ApiConnection, signal?: AbortSignal): Promise<User[]> {
  const users = await apiRequest<Array<{ username?: string }> | null>(
    signInApi(connection),
    "GET",
    "/users",
    undefined,
    signal
  );
  return (users ?? [])
    .filter((user): user is User => typeof user.username === "string" && user.username !== "")
    .sort((a, b) => a.username.localeCompare(b.username));
}

export function getUser(
  connection: ApiConnection,
  username: string,
  signal?: AbortSignal
): Promise<User> {
  return apiRequest<User>(signInApi(connection), "GET", userAddress(username), undefined, signal);
}

export async function listUserPermissions(
  connection: ApiConnection,
  username: string,
  signal?: AbortSignal
): Promise<Permission[]> {
  const permissions = await apiRequest<Permission[] | null>(
    signInApi(connection),
    "GET",
    `${userAddress(username)}/permissions`,
    undefined,
    signal
  );
  return permissions ?? [];
}

export function createUser(
  connection: ApiConnection,
  username: string,
  password: string
): Promise<User> {
  return apiRequest<User>(signInApi(connection), "POST", userAddress(username), { password });
}

export function deleteUser(connection: ApiConnection, username: string): Promise<void> {
  return apiRequest<void>(signInApi(connection), "DELETE", userAddress(username));
}

export function changeUserPassword(
  connection: ApiConnection,
  username: string,
  password: string
): Promise<unknown> {
  return apiRequest(signInApi(connection), "PUT", `${userAddress(username)}/password`, {
    new_password: password,
  });
}

export function addUserPermission(
  connection: ApiConnection,
  username: string,
  permission: Permission
): Promise<unknown> {
  return apiRequest(
    signInApi(connection),
    "POST",
    `${userAddress(username)}/permissions`,
    permission
  );
}

/**
 * Removes what a user may do with one resource. The API removes by resource
 * and resource type, so every permission the user has on that resource goes.
 */
export function removeUserPermission(
  connection: ApiConnection,
  username: string,
  permission: Permission
): Promise<void> {
  const query = new URLSearchParams();
  const target = permission.table_target;
  if (target) {
    if (target.table) query.set("resource", target.table);
    else query.set("all_tables", "true");
    if (target.database) query.set("database", target.database);
    if (target.namespace) query.set("namespace", target.namespace);
  } else {
    query.set("resource", permission.resource ?? "");
  }
  query.set("resourceType", permission.resource_type);
  return apiRequest<void>(
    signInApi(connection),
    "DELETE",
    `${userAddress(username)}/permissions?${query}`
  );
}

// How a permission reads.

const RESOURCE_TYPE_LABELS: Record<ResourceType, string> = {
  table: "Table",
  database: "Database",
  namespace: "Namespace",
  tablespace: "Tablespace",
  graph: "Graph",
  user: "User",
  inference: "Inference",
  "*": "All",
};

const ALL_OF_TYPE: Record<ResourceType, string> = {
  table: "All tables",
  database: "All databases",
  namespace: "All namespaces",
  tablespace: "All tablespaces",
  graph: "All graphs",
  user: "All users",
  inference: "All inference",
  "*": "Everything",
};

const PERMISSION_TYPE_LABELS: Record<PermissionType, string> = {
  read: "Read",
  write: "Write",
  curator: "Curator",
  admin: "Admin",
  replicate: "Replicate",
};

/** The kinds of resource Add permission offers, in the order they are listed. */
export const RESOURCE_TYPES: ReadonlyArray<{ value: ResourceType; label: string }> = [
  { value: "table", label: "Table" },
  { value: "graph", label: "Graph" },
  { value: "user", label: "User" },
  { value: "*", label: "All" },
];

/** What a permission lets a user do, in the order Add permission lists them. */
export const PERMISSION_TYPES: ReadonlyArray<{ value: PermissionType; label: string }> = [
  { value: "read", label: "Read" },
  { value: "write", label: "Write" },
  { value: "curator", label: "Curator" },
  { value: "admin", label: "Admin" },
  { value: "replicate", label: "Replicate" },
];

/** The resource a permission is for, by name. A permission for every resource says so in words. */
export function permissionResource(permission: Permission): string {
  const target = permission.table_target;
  if (target) {
    const scope = [target.database, target.namespace].filter(Boolean).join(".");
    if (!target.table) return scope ? `All tables in ${scope}` : "All tables";
    return scope ? `${scope}.${target.table}` : target.table;
  }
  const resource = permission.resource ?? "";
  if (resource === "*" || resource === "") return ALL_OF_TYPE[permission.resource_type] ?? "All";
  return resource;
}

export function permissionResourceType(permission: Pick<Permission, "resource_type">): string {
  return RESOURCE_TYPE_LABELS[permission.resource_type] ?? permission.resource_type;
}

export function permissionType(permission: Pick<Permission, "type">): string {
  return PERMISSION_TYPE_LABELS[permission.type] ?? permission.type;
}

/** True for a permission on every resource of its type. */
function isForEveryResource(permission: Permission): boolean {
  if (permission.table_target) return !permission.table_target.table;
  return permission.resource === "*" || !permission.resource;
}

/** The resource as it reads inside a sentence: "orders", "all tables", "everything". */
export function permissionResourceInSentence(permission: Permission): string {
  const resource = permissionResource(permission);
  return isForEveryResource(permission)
    ? resource.charAt(0).toLowerCase() + resource.slice(1)
    : resource;
}

/** One permission in words, to tell its row from the others: "Read on orders". */
export function permissionName(permission: Permission): string {
  return `${permissionType(permission)} on ${permissionResourceInSentence(permission)}`;
}

/** Tells one permission from the others in a list. */
export function permissionKey(permission: Permission): string {
  return JSON.stringify([
    permission.resource_type,
    permission.resource ?? null,
    permission.table_target ?? null,
    permission.type,
  ]);
}

/** True for a permission that makes its holder an administrator of the instance. */
export function isAdministratorPermission(permission: Permission): boolean {
  return (
    permission.resource === "*" && permission.resource_type === "*" && permission.type === "admin"
  );
}

/** How many permissions a user has, for the list: "Administrator", "3 permissions", "None". */
export function permissionSummary(permissions: Permission[]): string {
  if (permissions.some(isAdministratorPermission)) return "Administrator";
  if (permissions.length === 0) return "None";
  return permissions.length === 1 ? "1 permission" : `${permissions.length} permissions`;
}

// Creating a user.

/** The rule a username follows, stated under the field. */
export const USERNAME_RULE = "Use letters, numbers, dots, dashes or underscores.";

const USERNAME_PATTERN = /^[a-zA-Z0-9._-]+$/;

/** Why a username cannot be used, or null when it can. */
export function usernameError(value: string): string | null {
  const username = value.trim();
  if (!username) return "Enter a username.";
  if (!USERNAME_PATTERN.test(username)) return `This username cannot be used. ${USERNAME_RULE}`;
  // The address of Create user would be taken for this user's page.
  // The router matches addresses without regard to case, so "New" is taken too.
  if (username.toLowerCase() === "new") return `A username cannot be "${username}".`;
  return null;
}

// Sentences.

/** Shown in place of every users page for a person who is not an administrator. */
export const USERS_READ_NOTICE = "Only an administrator can see this instance's users.";

/** Shown in place of every users page on a server that runs with sign-in off. */
export const USERS_OFF_NOTICE =
  "Sign-in is off on this server, so it has no users. Start Antfly with sign-in on to manage users.";

/** True when the server answered that it keeps no users, which it does with sign-in off. */
export function isUsersOff(error: unknown): boolean {
  return statusOfError(error) === 503;
}

export type UserAction =
  | "load"
  | "create"
  | "delete"
  | "password"
  | "add-permission"
  | "remove-permission";

const FALLBACK: Record<UserAction, string> = {
  load: "Users could not be loaded. Retry in a moment.",
  create: "The user could not be created. Try again in a moment.",
  delete: "The user could not be deleted. Try again in a moment.",
  password: "The password could not be saved. Try again in a moment.",
  "add-permission": "The permission could not be added. Try again in a moment.",
  "remove-permission": "The permission could not be removed. Try again in a moment.",
};

/** What to say when a request about users fails. Text from the server is never shown. */
export function userErrorMessage(action: UserAction, error: unknown): string {
  const shared = sharedRequestError(error);
  if (shared) return shared;
  const status = statusOfError(error);
  if (status === 503) return USERS_OFF_NOTICE;
  if (status === 409 && action === "create") return "A user with this username already exists.";
  if (status === 400) {
    if (action === "create") return `The server did not accept this user. ${USERNAME_RULE}`;
    if (action === "password") return "The server did not accept this password.";
    if (action === "add-permission") return "The server did not accept this permission.";
  }
  if (status === 404) {
    if (action === "remove-permission") return "This user no longer has this permission.";
    if (action !== "load" && action !== "create") return "This user no longer exists.";
  }
  return FALLBACK[action];
}
