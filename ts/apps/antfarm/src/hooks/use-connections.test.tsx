import { QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type FakeAnswer, stubApi, testQueryClient } from "@/test-support/console";
import {
  useConnectedModels,
  useConnectionsWithModels,
  useSelectedInferenceModelNames,
} from "./use-connections";

const config = vi.hoisted(() => ({ apiUrl: "/db/v1", products: ["antfly", "inference"] }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({
    apiUrl: config.apiUrl,
    inferenceApiUrl: "http://inference.test",
    inferenceConnectionId: "openai",
  }),
}));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => ({ credentials: null }) }));
vi.mock("@/config/products", () => ({
  isProductEnabled: (product: string) => config.products.includes(product),
}));

const openai = {
  id: "openai",
  name: "openai",
  kind: "inference",
  status: "connected",
  capabilities: [],
  inference: {
    provider: "openai",
    models: { embedders: [{ name: "embed-small" }], other: [{ name: "gpt" }] },
  },
};
const bucket = { id: "bucket", name: "bucket", kind: "external_io", status: "configured" };

function setup(respond: (path: string) => FakeAnswer | undefined) {
  const api = stubApi(({ path }) => respond(path));
  const client = testQueryClient();
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  return { ...api, client, wrapper };
}

const paths = (api: { requests: Array<{ path: string }> }) => api.requests.map((r) => r.path);

beforeEach(() => {
  config.apiUrl = "/db/v1";
  config.products = ["antfly", "inference"];
});

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("useConnectionsWithModels", () => {
  it("asks once for every page that shows the list", async () => {
    const api = setup(() => ({ status: 200, body: { connections: [openai, bucket] } }));
    const first = renderHook(() => useConnectionsWithModels(), { wrapper: api.wrapper });
    const second = renderHook(() => useConnectionsWithModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(first.result.current.loading).toBe(false));
    expect(second.result.current.connections).toHaveLength(2);
    expect(paths(api)).toEqual(["/db/v1/connections?include=models"]);
  });

  it("asks the server to ask its providers again only on a retry", async () => {
    const api = setup(() => ({ status: 200, body: { connections: [openai] } }));
    const hook = renderHook(() => useConnectionsWithModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(hook.result.current.loading).toBe(false));
    act(() => hook.result.current.retry());
    await waitFor(() => expect(api.requests).toHaveLength(2));
    expect(paths(api)[1]).toBe("/db/v1/connections?include=models&refresh=true");
    // The request after the retry is an ordinary one.
    await act(async () => {
      await api.client.refetchQueries();
    });
    expect(paths(api)[2]).toBe("/db/v1/connections?include=models");
  });

  it("keeps the list it has when asking again fails", async () => {
    let fail = false;
    const api = setup(() =>
      fail ? { status: 500 } : { status: 200, body: { connections: [openai] } }
    );
    const hook = renderHook(() => useConnectionsWithModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(hook.result.current.connections).toHaveLength(1));
    fail = true;
    await act(async () => {
      await api.client.refetchQueries();
    });
    expect(hook.result.current.connections).toHaveLength(1);
    expect(hook.result.current.error).toBeNull();
    expect(hook.result.current.loading).toBe(false);
  });

  it("says a first load that failed in a sentence of its own, and a refusal as denied", async () => {
    const failing = setup(() => ({ status: 500, body: { error: "stack trace" } }));
    const hook = renderHook(() => useConnectionsWithModels(), { wrapper: failing.wrapper });
    await waitFor(() => expect(hook.result.current.error).not.toBeNull());
    expect(hook.result.current.error).not.toMatch(/stack trace/);
    cleanup();
    const refusing = setup(() => ({ status: 403 }));
    const refused = renderHook(() => useConnectionsWithModels(), { wrapper: refusing.wrapper });
    await waitFor(() => expect(refused.result.current.denied).toBe(true));
    expect(refused.result.current.error).toBeNull();
  });

  it("never shows one server's connections for another", async () => {
    const api = setup((path) => ({
      status: 200,
      body: { connections: path.startsWith("/other") ? [bucket] : [openai] },
    }));
    const hook = renderHook(() => useConnectionsWithModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(hook.result.current.connections[0]?.id).toBe("openai"));
    config.apiUrl = "/other/db/v1";
    hook.rerender();
    expect(hook.result.current.connections).toEqual([]);
    await waitFor(() => expect(hook.result.current.connections[0]?.id).toBe("bucket"));
  });

  it("asks again every 30 seconds while it is shown, and stops when it is not", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const api = setup(() => ({ status: 200, body: { connections: [openai] } }));
    const hook = renderHook(() => useConnectionsWithModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(api.requests).toHaveLength(1));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    expect(api.requests).toHaveLength(2);
    expect(paths(api)[1]).toBe("/db/v1/connections?include=models");
    hook.unmount();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(90_000);
    });
    expect(api.requests).toHaveLength(2);
  });
});

describe("useConnectedModels", () => {
  it("gives the inference connections alone", async () => {
    const api = setup(() => ({ status: 200, body: { connections: [openai, bucket] } }));
    const hook = renderHook(() => useConnectedModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(hook.result.current.providers).toHaveLength(1));
    expect(hook.result.current.providers[0]?.id).toBe("openai");
    expect(paths(api)).toEqual(["/db/v1/connections?include=models"]);
  });

  it("reads the inference server's own list on a server with no list of connections", async () => {
    const api = setup((path) =>
      path === "http://inference.test/ai/v1/models"
        ? { status: 200, body: { embedders: { "acme/text-embed": { inputs: ["text"] } } } }
        : { status: 404 }
    );
    const hook = renderHook(() => useConnectedModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(hook.result.current.providers).toHaveLength(1));
    expect(hook.result.current.loading).toBe(false);
    expect(hook.result.current.providers[0]?.inference?.models?.embedders).toEqual([
      expect.objectContaining({ name: "acme/text-embed", inputs: ["text"] }),
    ]);
    expect(api.fetch.mock.calls.at(-1)?.[1]?.credentials).toBe("omit");
  });

  it("asks the inference server alone in a build that holds the model pages alone", async () => {
    config.products = ["inference"];
    const api = setup(() => ({ status: 200, body: { rerankers: { "acme/rerank": {} } } }));
    const hook = renderHook(() => useConnectedModels(), { wrapper: api.wrapper });
    await waitFor(() => expect(hook.result.current.providers).toHaveLength(1));
    expect(paths(api)).toEqual(["http://inference.test/ai/v1/models"]);
  });
});

describe("useSelectedInferenceModelNames", () => {
  it("names the models of the connection in use, with unsorted models among its generators", async () => {
    const api = setup(() => ({ status: 200, body: { connections: [openai] } }));
    const embedders = renderHook(() => useSelectedInferenceModelNames("embedder"), {
      wrapper: api.wrapper,
    });
    const generators = renderHook(() => useSelectedInferenceModelNames("generator"), {
      wrapper: api.wrapper,
    });
    await waitFor(() => expect(embedders.result.current.models).toEqual(["embed-small"]));
    expect(generators.result.current.models).toEqual(["gpt"]);
  });
});
