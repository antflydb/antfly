import { QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { stubApi, testQueryClient } from "@/test-support/console";
import {
  useAddUserPermission,
  useDeleteUser,
  usePermissionsOfUsers,
  useRemoveUserPermission,
  useUser,
  useUsers,
} from "./use-users";

vi.mock("@/hooks/use-api-connection", () => ({
  useApiConnection: () => ({ apiUrl: "/db/v1", authorization: "Basic abc" }),
}));

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

function setup() {
  const client = testQueryClient();
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  return { client, wrapper };
}

const read = { resource: "orders", resource_type: "table", type: "read" };

describe("useUsers", () => {
  it("loads the users of the instance", async () => {
    const api = stubApi(() => ({
      status: 200,
      body: [{ username: "reader" }, { username: "admin" }],
    }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useUsers(), { wrapper });
    expect(result.current.isLoading).toBe(true);
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(result.current.users.map((user) => user.username)).toEqual(["admin", "reader"]);
    expect(api.requests).toEqual([{ method: "GET", path: "/auth/v1/users", body: undefined }]);
  });

  it("says the server refused the list, and asks once", async () => {
    const api = stubApi(() => ({ status: 403, body: { error: "forbidden" } }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useUsers(), { wrapper });
    await waitFor(() => expect(result.current.denied).toBe(true));
    expect(result.current.isError).toBe(false);
    expect(result.current.off).toBe(false);
    expect(api.requests).toHaveLength(1);
  });

  it("says the server keeps no users when sign-in is off, and asks once", async () => {
    const api = stubApi(() => ({ status: 503 }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useUsers(), { wrapper });
    await waitFor(() => expect(result.current.off).toBe(true));
    expect(result.current.isError).toBe(false);
    expect(result.current.denied).toBe(false);
    // Any other failure of the server is asked for again. This one is not.
    expect(api.requests).toHaveLength(1);
  });

  it("asks again after a failure of the server, then reports it", async () => {
    const api = stubApi(() => ({ status: 500 }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useUsers(), { wrapper });
    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(api.requests).toHaveLength(4);
  });

  it("loads nothing when it is not enabled", () => {
    const api = stubApi(() => ({ status: 200, body: [] }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useUsers({ enabled: false }), { wrapper });
    expect(result.current.isLoading).toBe(false);
    expect(api.requests).toHaveLength(0);
  });
});

describe("useUser", () => {
  it("loads the user and then its permissions", async () => {
    const api = stubApi(({ path }) =>
      path.endsWith("/permissions")
        ? { status: 200, body: [read] }
        : { status: 200, body: { username: "alice" } }
    );
    const { wrapper } = setup();
    const { result } = renderHook(() => useUser("alice"), { wrapper });
    expect(result.current.isLoading).toBe(true);
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(result.current.user).toEqual({ username: "alice" });
    expect(result.current.permissions).toEqual([read]);
    expect(api.requests.map((request) => request.path)).toEqual([
      "/auth/v1/users/alice",
      "/auth/v1/users/alice/permissions",
    ]);
  });

  it("has no user, and no error, when the instance has no such user", async () => {
    const api = stubApi(() => ({ status: 404 }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useUser("nobody"), { wrapper });
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(result.current.user).toBeNull();
    expect(result.current.isError).toBe(false);
    // The permissions of a user that does not exist are not asked for.
    expect(api.requests).toHaveLength(1);
  });

  it("fails when the permissions cannot be loaded", async () => {
    stubApi(({ path }) =>
      path.endsWith("/permissions") ? { status: 400 } : { status: 200, body: { username: "alice" } }
    );
    const { wrapper } = setup();
    const { result } = renderHook(() => useUser("alice"), { wrapper });
    await waitFor(() => expect(result.current.isError).toBe(true));
  });
});

describe("usePermissionsOfUsers", () => {
  it("asks for the permissions of each user given, and has no entry for one that failed", async () => {
    const api = stubApi(({ path }) =>
      path.includes("/reader/") ? { status: 403 } : { status: 200, body: [read] }
    );
    const { wrapper } = setup();
    const { result } = renderHook(() => usePermissionsOfUsers(["admin", "reader"]), { wrapper });
    await waitFor(() => expect(result.current.get("admin")).toEqual([read]));
    expect(result.current.has("reader")).toBe(false);
    expect(api.requests.map((request) => request.path).sort()).toEqual([
      "/auth/v1/users/admin/permissions",
      "/auth/v1/users/reader/permissions",
    ]);
  });
});

describe("changing a user", () => {
  it("loads the permissions again after one is added or removed", async () => {
    const permissions = [read];
    const api = stubApi(({ method, path, body }) => {
      if (method === "POST") {
        permissions.push(body as typeof read);
        return { status: 201, body: { message: "ok" } };
      }
      if (method === "DELETE") {
        permissions.length = 0;
        return { status: 204 };
      }
      return path.endsWith("/permissions")
        ? { status: 200, body: [...permissions] }
        : { status: 200, body: { username: "alice" } };
    });
    const { wrapper } = setup();
    const { result } = renderHook(
      () => ({
        user: useUser("alice"),
        add: useAddUserPermission("alice"),
        remove: useRemoveUserPermission("alice"),
      }),
      { wrapper }
    );
    await waitFor(() => expect(result.current.user.permissions).toHaveLength(1));

    await act(() =>
      result.current.add.mutateAsync({ resource: "orders", resource_type: "table", type: "write" })
    );
    await waitFor(() => expect(result.current.user.permissions).toHaveLength(2));

    await act(() =>
      result.current.remove.mutateAsync({
        resource: "orders",
        resource_type: "table",
        type: "read",
      })
    );
    await waitFor(() => expect(result.current.user.permissions).toHaveLength(0));
    expect(api.requests.find((request) => request.method === "DELETE")?.path).toBe(
      "/auth/v1/users/alice/permissions?resource=orders&resourceType=table"
    );
  });

  it("loads the list again after a user is deleted, and not the deleted user", async () => {
    const api = stubApi(({ method, path }) => {
      if (method === "DELETE") return { status: 204 };
      if (path === "/auth/v1/users") return { status: 200, body: [{ username: "alice" }] };
      return path.endsWith("/permissions")
        ? { status: 200, body: [] }
        : { status: 200, body: { username: "alice" } };
    });
    const { wrapper } = setup();
    const { result } = renderHook(
      () => ({ users: useUsers(), user: useUser("alice"), remove: useDeleteUser() }),
      { wrapper }
    );
    await waitFor(() => expect(result.current.user.isLoading).toBe(false));
    const before = api.requests.length;
    await act(() => result.current.remove.mutateAsync("alice"));
    await waitFor(() => expect(api.requests.length).toBe(before + 2));
    expect(
      api.requests.slice(before).map((request) => `${request.method} ${request.path}`)
    ).toEqual(["DELETE /auth/v1/users/alice", "GET /auth/v1/users"]);
  });
});
