/**
 * Every request the Users, Create user, User, Add permission and User
 * settings pages make. A refusal is thrown as an ApiRequestError, which
 * carries the HTTP status the page's sentence is chosen by.
 */

import { useMutation, useQueries, useQuery, useQueryClient } from "@tanstack/react-query";
import { useApiConnection } from "@/hooks/use-api-connection";
import type { LoadedList } from "@/hooks/use-secrets";
import { isDenied, retryByDefault, statusOfError } from "@/lib/api-request";
import {
  addUserPermission,
  changeUserPassword,
  createUser,
  deleteUser,
  getUser,
  isUsersOff,
  listUserPermissions,
  listUsers,
  type Permission,
  removeUserPermission,
  type User,
  userPermissionsQueryKey,
  userQueryKey,
  usersQueryKey,
} from "@/lib/users";

/**
 * A server with sign-in off answers 503 to every request about users, and
 * answers the same however often it is asked. Anything else follows the
 * default rule.
 */
function retryUnlessOff(failureCount: number, error: unknown): boolean {
  return !isUsersOff(error) && retryByDefault(failureCount, error);
}

/** What a users page needs to know about what it loads. */
export interface LoadedUsers extends LoadedList {
  /** True when the server keeps no users, which it does with sign-in off. */
  off: boolean;
}

function loaded(query: {
  isLoading: boolean;
  isError: boolean;
  error: unknown;
  isFetching: boolean;
  refetch: () => unknown;
}): LoadedUsers {
  const denied = query.isError && isDenied(query.error);
  const off = query.isError && isUsersOff(query.error);
  return {
    isLoading: query.isLoading,
    isError: query.isError && !denied && !off,
    error: query.error,
    denied,
    off,
    isFetching: query.isFetching,
    refetch: () => void query.refetch(),
  };
}

/**
 * The users of this instance. Pass `enabled: false` to load nothing, for a
 * person who may not read users or a server that has none.
 */
export function useUsers(options: { enabled?: boolean } = {}): LoadedUsers & { users: User[] } {
  const connection = useApiConnection();
  const query = useQuery({
    queryKey: usersQueryKey(connection.apiUrl),
    queryFn: ({ signal }) => listUsers(connection, signal),
    enabled: options.enabled ?? true,
    retry: retryUnlessOff,
  });
  return { users: query.data ?? [], ...loaded(query) };
}

/**
 * One user, by username, with its permissions. `user` is null when the
 * instance has no such user.
 */
export function useUser(
  username: string,
  options: { enabled?: boolean } = {}
): LoadedUsers & { user: User | null; permissions: Permission[] } {
  const connection = useApiConnection();
  const enabled = (options.enabled ?? true) && username !== "";
  const user = useQuery({
    queryKey: userQueryKey(connection.apiUrl, username),
    queryFn: ({ signal }) => getUser(connection, username, signal),
    enabled,
    retry: retryUnlessOff,
  });
  const missing = user.isError && statusOfError(user.error) === 404;
  const permissions = useQuery({
    queryKey: userPermissionsQueryKey(connection.apiUrl, username),
    queryFn: ({ signal }) => listUserPermissions(connection, username, signal),
    enabled: enabled && user.isSuccess,
    retry: retryUnlessOff,
  });
  // The page is drawn once both have loaded, and fails when either does.
  const failed = user.isError ? user : permissions;
  const state = loaded({
    isLoading: user.isLoading || permissions.isLoading,
    isError: !missing && (user.isError || permissions.isError),
    error: failed.error,
    isFetching: user.isFetching || permissions.isFetching,
    refetch: () => {
      void user.refetch();
      if (user.isSuccess) void permissions.refetch();
    },
  });
  return {
    user: missing ? null : (user.data ?? null),
    permissions: permissions.data ?? [],
    ...state,
  };
}

/**
 * The permissions of each of the given users, by username. The list of users
 * holds no permissions, so the Users page asks for those of the rows it
 * shows. A user whose permissions have not loaded, or could not be, has no
 * entry.
 */
export function usePermissionsOfUsers(usernames: string[]): Map<string, Permission[]> {
  const connection = useApiConnection();
  const results = useQueries({
    queries: usernames.map((username) => ({
      queryKey: userPermissionsQueryKey(connection.apiUrl, username),
      queryFn: ({ signal }: { signal: AbortSignal }) =>
        listUserPermissions(connection, username, signal),
      retry: retryUnlessOff,
    })),
  });
  const byUser = new Map<string, Permission[]>();
  usernames.forEach((username, index) => {
    const data = results[index]?.data;
    if (data) byUser.set(username, data);
  });
  return byUser;
}

export function useCreateUser() {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (input: { username: string; password: string }) =>
      createUser(connection, input.username, input.password),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: usersQueryKey(connection.apiUrl) }),
  });
}

export function useDeleteUser() {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (username: string) => deleteUser(connection, username),
    // Only the list is asked for again: the deleted user's own page would answer "not found".
    onSuccess: () =>
      queryClient.invalidateQueries({ queryKey: usersQueryKey(connection.apiUrl), exact: true }),
  });
}

export function useChangeUserPassword() {
  const connection = useApiConnection();
  return useMutation({
    mutationFn: (input: { username: string; password: string }) =>
      changeUserPassword(connection, input.username, input.password),
  });
}

export function useAddUserPermission(username: string) {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (permission: Permission) => addUserPermission(connection, username, permission),
    onSuccess: () =>
      queryClient.invalidateQueries({
        queryKey: userPermissionsQueryKey(connection.apiUrl, username),
      }),
  });
}

export function useRemoveUserPermission(username: string) {
  const connection = useApiConnection();
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: (permission: Permission) => removeUserPermission(connection, username, permission),
    onSuccess: () =>
      queryClient.invalidateQueries({
        queryKey: userPermissionsQueryKey(connection.apiUrl, username),
      }),
  });
}
