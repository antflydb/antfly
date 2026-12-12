import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { useAuth } from "../hooks/use-auth";
import { AuthProvider } from "./auth-provider";

const api = vi.hoisted(() => ({
  url: "https://one.example/api",
  setClientAuth: vi.fn(),
  /** What the server answers `/auth/v1/me` with. */
  me: { status: 200, body: { username: "alice", permissions: [] } as unknown },
  /** What the server answers `/db/v1/status` with. */
  status: { status: 200, body: { auth_enabled: true } as unknown },
}));
vi.mock("../hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: api.url, setClientAuth: api.setClientAuth }),
}));
vi.mock("../config/products", () => ({ isProductEnabled: () => true }));
vi.mock("../runtime-config", () => ({ isExternalAuthMode: () => false }));

const fetchMock = vi.fn();
beforeEach(() => {
  api.url = "https://one.example/api";
  api.setClientAuth.mockClear();
  api.me = { status: 200, body: { username: "alice", permissions: [] } };
  api.status = { status: 200, body: { auth_enabled: true } };
  fetchMock.mockReset();
  fetchMock.mockImplementation(async (url: string) => {
    const answer = url.endsWith("/auth/v1/me") ? api.me : api.status;
    return {
      ok: answer.status >= 200 && answer.status < 300,
      status: answer.status,
      text: async () => JSON.stringify(answer.body),
    };
  });
  vi.stubGlobal("fetch", fetchMock);
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

function requests(path: string) {
  return fetchMock.mock.calls.filter(([url]) => String(url).endsWith(path));
}

it("removes legacy passwords and limits a login to the current endpoint and mount", async () => {
  localStorage.setItem("antfly_auth", JSON.stringify({ username: "old", password: "fixture" }));
  const view = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  expect(view.result.current.credentials).toBeNull();
  expect(requests("/auth/v1/me")).toHaveLength(0);
  expect(localStorage.getItem("antfly_auth")).toBeNull();
  await act(() => view.result.current.login("alice", "fixture"));
  expect(view.result.current.credentials?.username).toBe("alice");
  expect(localStorage.length).toBe(0);
  expect(sessionStorage.length).toBe(0);
  await act(() => view.result.current.refreshUser());
  expect(view.result.current.user?.username).toBe("alice");
  api.url = "https://two.example/api";
  view.rerender();
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  expect(view.result.current.credentials).toBeNull();
  expect(requests("/auth/v1/me")).toHaveLength(2);
});

it("asks whether the server wants sign-in, and who a person is, without the browser's own credentials", async () => {
  const view = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  expect(view.result.current.authEnabled).toBe(true);
  const [statusUrl, statusInit] = requests("/db/v1/status")[0] ?? [];
  expect(statusUrl).toBe("https://one.example/api/db/v1/status");
  // A refusal comes back to the page. The browser does not ask in a prompt of its own.
  expect(statusInit.credentials).toBe("omit");

  await act(() => view.result.current.login("alice", "fixture"));
  const [meUrl, meInit] = requests("/auth/v1/me")[0] ?? [];
  expect(meUrl).toBe("https://one.example/api/auth/v1/me");
  expect(meInit.credentials).toBe("omit");
  expect(meInit.headers.Authorization).toBe(`Basic ${btoa("alice:fixture")}`);
});

it("takes a server that refuses the question, or cannot be reached, to want sign-in", async () => {
  api.status = { status: 401, body: { error: "unauthorized" } };
  const refused = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(refused.result.current.isLoading).toBe(false));
  expect(refused.result.current.authEnabled).toBe(true);
  expect(refused.result.current.isAuthenticated).toBe(false);
  cleanup();

  fetchMock.mockRejectedValue(new TypeError("Failed to fetch"));
  const unreachable = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(unreachable.result.current.isLoading).toBe(false));
  expect(unreachable.result.current.authEnabled).toBe(true);
});

it("lets everyone in, as nobody, when the server has sign-in off", async () => {
  api.status = { status: 200, body: { auth_enabled: false } };
  const view = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  expect(view.result.current.authEnabled).toBe(false);
  expect(view.result.current.isAuthenticated).toBe(true);
  expect(view.result.current.user).toBeNull();
  expect(view.result.current.hasPermission("*", "*", "admin")).toBe(true);
});

it("refuses a wrong password with the status the server gave, and signs nobody in", async () => {
  api.me = { status: 401, body: { error: "unauthorized" } };
  const view = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  let refusal: unknown;
  await act(async () => {
    refusal = await view.result.current.login("alice", "wrong").catch((error) => error);
  });
  expect((refusal as { status?: number }).status).toBe(401);
  expect(view.result.current.isAuthenticated).toBe(false);
  expect(view.result.current.credentials).toBeNull();
  expect(view.result.current.error).toBe("The username or the password is not right.");
  expect(api.setClientAuth).not.toHaveBeenCalledWith(
    expect.objectContaining({ username: "alice" })
  );
});

it("gives the shared client the session, and takes it away on sign-out", async () => {
  const view = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  await act(() => view.result.current.login("alice", "fixture"));
  expect(api.setClientAuth).toHaveBeenLastCalledWith({ username: "alice", password: "fixture" });
  act(() => view.result.current.logout());
  expect(api.setClientAuth).toHaveBeenLastCalledWith(null);
  expect(view.result.current.isAuthenticated).toBe(false);
});

it("goes on with a new password after the signed-in person changes their own", async () => {
  const view = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  await act(() => view.result.current.login("alice", "fixture"));
  act(() => view.result.current.replacePassword("next"));
  expect(view.result.current.credentials).toEqual({ username: "alice", password: "next" });
  expect(api.setClientAuth).toHaveBeenLastCalledWith({ username: "alice", password: "next" });
  expect(view.result.current.user?.username).toBe("alice");
});
