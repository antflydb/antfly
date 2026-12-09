import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { useAuth } from "../hooks/use-auth";
import { AuthProvider } from "./auth-provider";

const api = vi.hoisted(() => ({ url: "https://one.example/api", currentUser: vi.fn() }));
vi.mock("../hooks/use-api-config", () => ({ useApiConfig: () => ({ apiUrl: api.url }) }));
vi.mock("../config/products", () => ({ isProductEnabled: () => true }));
vi.mock("../runtime-config", () => ({ isExternalAuthMode: () => false }));
vi.mock("@antfly/sdk", () => ({
  AntflyClient: class {
    getStatus = async () => ({ auth_enabled: true });
    users = { getCurrentUser: api.currentUser };
  },
}));
afterEach(cleanup);

it("removes legacy passwords and limits a login to the current endpoint and mount", async () => {
  localStorage.setItem("antfly_auth", JSON.stringify({ username: "old", password: "fixture" }));
  api.currentUser.mockResolvedValue({ username: "alice", permissions: [] });
  const view = renderHook(useAuth, { wrapper: AuthProvider });
  await waitFor(() => expect(view.result.current.isLoading).toBe(false));
  expect(view.result.current.credentials).toBeNull();
  expect(api.currentUser).not.toHaveBeenCalled();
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
  expect(api.currentUser).toHaveBeenCalledTimes(2);
});
