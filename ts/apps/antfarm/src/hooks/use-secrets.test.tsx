import { QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { secretsQueryKey } from "@/lib/secrets";
import { stubApi, testQueryClient } from "@/test-support/console";
import { useDeleteSecret, usePutSecret, useSecret, useSecrets } from "./use-secrets";

vi.mock("@/hooks/use-api-connection", () => ({
  useApiConnection: () => ({ apiUrl: "/db/v1", authorization: "Basic abc" }),
}));

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const stored = {
  key: "cohere.api_key",
  status: "configured_file",
  source: "native",
  managed: true,
};
const fromEnvironment = {
  key: "openai.api_key",
  status: "configured_env",
  source: "environment",
  managed: false,
  env_var: "OPENAI_API_KEY",
};

function setup() {
  const client = testQueryClient();
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  return { client, wrapper };
}

describe("useSecrets", () => {
  it("loads the list and whether the server can be written to", async () => {
    const api = stubApi(() => ({
      status: 200,
      body: { writable: true, secrets: [stored, fromEnvironment] },
    }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useSecrets(), { wrapper });
    expect(result.current.isLoading).toBe(true);
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(result.current.secrets.map((secret) => secret.key)).toEqual([
      "cohere.api_key",
      "openai.api_key",
    ]);
    expect(result.current.writable).toBe(true);
    expect(api.requests).toEqual([{ method: "GET", path: "/db/v1/secrets", body: undefined }]);
    expect(api.fetch.mock.calls[0]?.[1]?.headers).toMatchObject({ Authorization: "Basic abc" });
  });

  it("takes a list without the field for one that cannot be written to", async () => {
    stubApi(() => ({ status: 200, body: { secrets: [] } }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useSecrets(), { wrapper });
    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(result.current.writable).toBe(false);
    expect(result.current.secrets).toEqual([]);
  });

  it("says a refusal is a refusal, and does not ask again", async () => {
    const api = stubApi(() => ({ status: 403, body: { error: "forbidden" } }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useSecrets(), { wrapper });
    await waitFor(() => expect(result.current.denied).toBe(true));
    expect(result.current.isError).toBe(false);
    expect(api.requests).toHaveLength(1);
  });

  it("reports a failure after asking again, and loads on a retry", async () => {
    let fail = true;
    const api = stubApi(() =>
      fail ? { status: 500 } : { status: 200, body: { writable: true, secrets: [stored] } }
    );
    const { wrapper } = setup();
    const { result } = renderHook(() => useSecrets(), { wrapper });
    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(api.requests).toHaveLength(4);
    fail = false;
    act(() => result.current.refetch());
    await waitFor(() => expect(result.current.secrets).toHaveLength(1));
    expect(result.current.isError).toBe(false);
  });

  it("loads nothing when it is not enabled", async () => {
    const api = stubApi(() => ({ status: 200, body: { secrets: [] } }));
    const { wrapper } = setup();
    const { result } = renderHook(() => useSecrets({ enabled: false }), { wrapper });
    expect(result.current.isLoading).toBe(false);
    expect(api.requests).toHaveLength(0);
  });
});

describe("useSecret", () => {
  it("picks one secret from the list, and is null for a key the list does not have", async () => {
    stubApi(() => ({ status: 200, body: { writable: true, secrets: [stored, fromEnvironment] } }));
    const { wrapper } = setup();
    const found = renderHook(() => useSecret("openai.api_key"), { wrapper });
    await waitFor(() => expect(found.result.current.secret?.env_var).toBe("OPENAI_API_KEY"));
    const missing = renderHook(() => useSecret("nothing"), { wrapper });
    await waitFor(() => expect(missing.result.current.isLoading).toBe(false));
    expect(missing.result.current.secret).toBeNull();
  });
});

describe("changing secrets", () => {
  it("stores a value and loads the list again", async () => {
    const secrets: Array<Record<string, unknown>> = [fromEnvironment];
    const api = stubApi(({ method, path, body }) => {
      if (method === "GET") return { status: 200, body: { writable: true, secrets } };
      if (method === "PUT" && path === "/db/v1/secrets/my.key") {
        expect(body).toEqual({ value: "s3cret" });
        secrets.push({ ...stored, key: "my.key" });
        return { status: 200, body: { ...stored, key: "my.key" } };
      }
    });
    const { wrapper, client } = setup();
    const list = renderHook(() => useSecrets(), { wrapper });
    await waitFor(() => expect(list.result.current.secrets).toHaveLength(1));
    const put = renderHook(() => usePutSecret(), { wrapper });
    await act(() => put.result.current.mutateAsync({ key: "my.key", value: "s3cret" }));
    await waitFor(() =>
      expect(list.result.current.secrets.map((secret) => secret.key)).toContain("my.key")
    );
    expect(api.requests.filter((request) => request.method === "GET")).toHaveLength(2);
    expect(client.getQueryData(secretsQueryKey("/db/v1"))).toMatchObject({ writable: true });
  });

  it("encodes the key in the address of the request", async () => {
    const api = stubApi(({ method }) =>
      method === "GET" ? { status: 200, body: { secrets: [] } } : { status: 204 }
    );
    const { wrapper } = setup();
    const remove = renderHook(() => useDeleteSecret(), { wrapper });
    await act(() => remove.result.current.mutateAsync("a b"));
    expect(api.requests[0]).toMatchObject({ method: "DELETE", path: "/db/v1/secrets/a%20b" });
  });

  it("throws a refusal with its status and does not send it twice", async () => {
    const api = stubApi(({ method }) =>
      method === "PUT" ? { status: 503 } : { status: 200, body: { secrets: [] } }
    );
    const { wrapper } = setup();
    const put = renderHook(() => usePutSecret(), { wrapper });
    await expect(
      act(() => put.result.current.mutateAsync({ key: "k", value: "v" }))
    ).rejects.toMatchObject({ status: 503 });
    expect(api.requests.filter((request) => request.method === "PUT")).toHaveLength(1);
  });
});
