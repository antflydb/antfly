import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  addPermissionPath,
  addUserPermission,
  CREATE_USER_PATH,
  changeUserPassword,
  createUser,
  isUsersOff,
  listUsers,
  type Permission,
  permissionKey,
  permissionName,
  permissionResource,
  permissionResourceType,
  permissionSummary,
  permissionType,
  removeUserPermission,
  USERS_OFF_NOTICE,
  userErrorMessage,
  usernameError,
  userPath,
  userSettingsPath,
} from "./users";

afterEach(() => {
  vi.unstubAllGlobals();
});

function stub(status: number, body?: unknown) {
  const fetch = vi.fn().mockResolvedValue({
    ok: status >= 200 && status < 300,
    status,
    text: async () => (body === undefined ? "" : JSON.stringify(body)),
  });
  vi.stubGlobal("fetch", fetch);
  return fetch;
}

const connection = { apiUrl: "/db/v1", authorization: "Basic abc" };

describe("user addresses", () => {
  it("puts a user's pages under its username", () => {
    expect(CREATE_USER_PATH).toBe("/users/new");
    expect(userPath("alice")).toBe("/users/alice");
    expect(userSettingsPath("alice")).toBe("/users/alice/settings");
    expect(addPermissionPath("alice")).toBe("/users/alice/permissions/new");
  });
});

describe("user requests", () => {
  it("go to the sign-in API beside the data API, with the person's credentials", async () => {
    const fetch = stub(200, [{ username: "reader" }, { username: "admin" }, {}]);
    const users = await listUsers(connection);
    expect(fetch.mock.calls[0]?.[0]).toBe("/auth/v1/users");
    expect(fetch.mock.calls[0]?.[1]?.headers).toMatchObject({ Authorization: "Basic abc" });
    // An entry without a username is not a user, and the list is in order.
    expect(users).toEqual([{ username: "admin" }, { username: "reader" }]);
  });

  it("find the sign-in API of a data API at another address", async () => {
    const fetch = stub(200, []);
    await listUsers({ apiUrl: "http://server:8080/db/v1/" });
    expect(fetch.mock.calls[0]?.[0]).toBe("http://server:8080/auth/v1/users");
  });

  it("create a user, change a password and add a permission as the API takes them", async () => {
    let fetch = stub(201, { username: "alice" });
    await createUser(connection, "alice", "pw");
    expect(fetch.mock.calls[0]?.[0]).toBe("/auth/v1/users/alice");
    expect(fetch.mock.calls[0]?.[1]).toMatchObject({ method: "POST", body: '{"password":"pw"}' });

    fetch = stub(200, { message: "ok" });
    await changeUserPassword(connection, "alice", "next");
    expect(fetch.mock.calls[0]?.[0]).toBe("/auth/v1/users/alice/password");
    expect(fetch.mock.calls[0]?.[1]).toMatchObject({
      method: "PUT",
      body: '{"new_password":"next"}',
    });

    fetch = stub(201, { message: "ok" });
    await addUserPermission(connection, "alice", {
      resource: "orders",
      resource_type: "table",
      type: "read",
    });
    expect(fetch.mock.calls[0]?.[0]).toBe("/auth/v1/users/alice/permissions");
    expect(JSON.parse(fetch.mock.calls[0]?.[1]?.body)).toEqual({
      resource: "orders",
      resource_type: "table",
      type: "read",
    });
  });

  it("remove a permission by its resource and resource type", async () => {
    let fetch = stub(204);
    await removeUserPermission(connection, "alice", {
      resource: "*",
      resource_type: "table",
      type: "read",
    });
    expect(fetch.mock.calls[0]?.[0]).toBe(
      "/auth/v1/users/alice/permissions?resource=*&resourceType=table"
    );
    expect(fetch.mock.calls[0]?.[1]).toMatchObject({ method: "DELETE" });

    fetch = stub(204);
    await removeUserPermission(connection, "alice", {
      table_target: { database: "shop", namespace: "public" },
      resource_type: "table",
      type: "read",
    });
    expect(fetch.mock.calls[0]?.[0]).toBe(
      "/auth/v1/users/alice/permissions?all_tables=true&database=shop&namespace=public&resourceType=table"
    );
  });
});

describe("how a permission reads", () => {
  const read: Permission = { resource: "orders", resource_type: "table", type: "read" };

  it("names the resource, its type and the permission in words", () => {
    expect(permissionResource(read)).toBe("orders");
    expect(permissionResourceType(read)).toBe("Table");
    expect(permissionType(read)).toBe("Read");
    expect(permissionName(read)).toBe("Read on orders");
  });

  it("says every resource in words, never as a wildcard", () => {
    expect(permissionResource({ resource: "*", resource_type: "table", type: "read" })).toBe(
      "All tables"
    );
    expect(permissionResource({ resource: "*", resource_type: "*", type: "admin" })).toBe(
      "Everything"
    );
    expect(permissionResourceType({ resource_type: "*" })).toBe("All");
    expect(permissionName({ resource: "*", resource_type: "*", type: "admin" })).toBe(
      "Admin on everything"
    );
  });

  it("names a table by its database and namespace when the permission gives them", () => {
    expect(
      permissionResource({
        table_target: { database: "shop", namespace: "public", table: "orders" },
        resource_type: "table",
        type: "read",
      })
    ).toBe("shop.public.orders");
    expect(
      permissionResource({
        table_target: { database: "shop", namespace: "public" },
        resource_type: "table",
        type: "read",
      })
    ).toBe("All tables in shop.public");
  });

  it("tells two permissions on one resource apart", () => {
    expect(permissionKey(read)).not.toBe(permissionKey({ ...read, type: "write" }));
    expect(permissionKey(read)).toBe(permissionKey({ ...read }));
  });

  it("sums a user's permissions up for the list", () => {
    expect(permissionSummary([])).toBe("None");
    expect(permissionSummary([read])).toBe("1 permission");
    expect(permissionSummary([read, { ...read, type: "write" }])).toBe("2 permissions");
    expect(permissionSummary([read, { resource: "*", resource_type: "*", type: "admin" }])).toBe(
      "Administrator"
    );
  });
});

describe("a username", () => {
  it("is letters, numbers, dots, dashes and underscores", () => {
    expect(usernameError("alice")).toBeNull();
    expect(usernameError("a.b-c_d9")).toBeNull();
    expect(usernameError("")).toBe("Enter a username.");
    expect(usernameError("   ")).toBe("Enter a username.");
    expect(usernameError("two words")).toContain("This username cannot be used.");
    expect(usernameError("a/b")).toContain("This username cannot be used.");
    expect(usernameError("new")).toBe('A username cannot be "new".');
    expect(usernameError("New")).toBe('A username cannot be "New".');
  });
});

describe("what a failed request says", () => {
  const refused = (status: number | null) => new ApiRequestError("refused", status);

  it("says the same as every page for a failure every page can have", () => {
    expect(userErrorMessage("load", refused(null))).toContain("could not be reached");
    expect(userErrorMessage("create", refused(401))).toContain("session has ended");
    expect(userErrorMessage("delete", refused(403))).toContain("not allowed");
  });

  it("says that sign-in is off for the answer a server without users gives", () => {
    expect(isUsersOff(refused(503))).toBe(true);
    expect(isUsersOff(refused(500))).toBe(false);
    expect(userErrorMessage("load", refused(503))).toBe(USERS_OFF_NOTICE);
  });

  it("chooses a sentence by what was asked and how it was refused", () => {
    expect(userErrorMessage("create", refused(409))).toBe(
      "A user with this username already exists."
    );
    expect(userErrorMessage("create", refused(400))).toContain("did not accept this user");
    expect(userErrorMessage("password", refused(400))).toBe(
      "The server did not accept this password."
    );
    expect(userErrorMessage("add-permission", refused(400))).toBe(
      "The server did not accept this permission."
    );
    expect(userErrorMessage("remove-permission", refused(404))).toBe(
      "This user no longer has this permission."
    );
    expect(userErrorMessage("delete", refused(404))).toBe("This user no longer exists.");
    expect(userErrorMessage("load", refused(500))).toBe(
      "Users could not be loaded. Retry in a moment."
    );
    expect(userErrorMessage("password", refused(500))).toBe(
      "The password could not be saved. Try again in a moment."
    );
  });

  it("never shows text from the server", () => {
    const error = new ApiRequestError("HTTP 500", 500, { error: "pq: relation does not exist" });
    for (const action of ["load", "create", "delete", "password"] as const) {
      expect(userErrorMessage(action, error)).not.toContain("pq:");
    }
  });
});
