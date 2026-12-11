import type { Connection } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { type FakeAnswer, renderConsole, stubApi } from "@/test-support/console";
import { RuntimeProfilePage } from "../runtime-profile/RuntimeProfilePage";
import { RuntimeProfileSettingsPage } from "../runtime-profile/RuntimeProfileSettingsPage";
import { ModelPage } from "./ModelPage";
import { ModelsPage } from "./ModelsPage";

const state = vi.hoisted(() => ({
  providers: [] as unknown[],
  loading: false,
  error: null as string | null,
  retry: vi.fn(),
}));
vi.mock("@/hooks/use-connections", () => ({ useConnectedModels: () => state }));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => ({ credentials: null }) }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1", inferenceApiUrl: "" }),
}));

const toast = vi.hoisted(() => ({ success: vi.fn(), error: vi.fn() }));
vi.mock("@antfly/design-system", async (original) => ({
  ...(await original<typeof import("@antfly/design-system")>()),
  toast,
}));

beforeAll(() => {
  // Radix Select measures and scrolls, which jsdom does not do.
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  Element.prototype.releasePointerCapture ??= () => {};
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

const local = {
  id: "local-inference",
  name: "local-inference",
  display_name: "Local inference",
  kind: "inference",
  status: "connected",
  inference: {
    provider: "antfly",
    models: {
      embedders: [{ name: "acme/embed", capabilities: ["embedding_similarity"], inputs: ["text"] }],
      rerankers: [{ name: "acme/rerank" }],
      chunkers: [{ name: "fixed" }],
    },
  },
} as unknown as Connection;

const openai = {
  id: "openai",
  name: "openai",
  display_name: "OpenAI",
  kind: "inference",
  status: "connected",
  inference: { provider: "openai", models: { generators: [{ name: "gpt", display_name: "GPT" }] } },
} as unknown as Connection;

const EMBED = "embedder-local-inference-acme-embed";

const loadedInstance = (patch: Record<string, unknown> = {}) => ({
  id: "inst-1",
  model: "acme/embed",
  tasks: ["embedder"],
  state: "loaded",
  active_handles: 0,
  startup_managed: false,
  unloadable: true,
  residency_mode: "resident",
  idle_ms: 10,
  ...patch,
});

/** An inference server that keeps instances in memory, and a Hugging Face that lists one model. */
function fakeServer(options: { instances?: unknown[]; supported?: boolean } = {}) {
  let instances = [...(options.instances ?? [])];
  const overrides: Array<(method: string, path: string) => FakeAnswer | undefined> = [];
  const api = stubApi(({ method, path }) => {
    for (const override of overrides) {
      const answer = override(method, path);
      if (answer) return answer;
    }
    if (path.startsWith("https://huggingface.co/api/models?search=acme%2Fembed")) {
      return { status: 200, body: [{ id: "acme/embed", downloads: 1234, likes: 5 }] };
    }
    if (path.startsWith("https://huggingface.co/")) return { status: 200, body: [] };
    if (options.supported === false) return { status: 404 };
    if (method === "GET" && path === "/ai/v1/models/instances") {
      return { status: 200, body: { object: "list", data: instances } };
    }
    if (method === "POST" && path === "/ai/v1/models/instances") {
      instances = [loadedInstance()];
      return { status: 200, body: instances[0] };
    }
    if (method === "DELETE" && path.startsWith("/ai/v1/models/instances/")) {
      instances = [];
      return { status: 200, body: { outcome: "unloaded" } };
    }
    return undefined;
  });
  return { ...api, overrides };
}

const routes = {
  "/models": <ModelsPage />,
  "/models/:modelId": <ModelPage />,
  "/runtime-profile": <RuntimeProfilePage />,
  "/runtime-profile/settings": <RuntimeProfileSettingsPage />,
};

beforeEach(() => {
  state.providers = [local, openai];
  state.loading = false;
  state.error = null;
  state.retry.mockClear();
  toast.success.mockClear();
  toast.error.mockClear();
  localStorage.clear();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const address = () => screen.getByTestId("address").textContent;

describe("Models", () => {
  it("lists every model with its status, type and connection, and no create button", () => {
    fakeServer();
    renderConsole(routes, "/models");
    const table = screen.getByRole("table", { name: "Models" });
    const row = within(table).getByRole("row", { name: /acme\/embed/ });
    expect(row.textContent).toContain("Ready");
    expect(row.textContent).toContain("Embedder");
    expect(row.textContent).toContain("Local inference");
    // A model shown under another name has the connection's name for it beneath.
    expect(within(table).getByRole("row", { name: /GPT/ }).textContent).toContain("gpt");
    expect(within(table).getByRole("link", { name: "acme/embed" }).getAttribute("href")).toBe(
      `/models/${EMBED}`
    );
    expect(screen.queryByRole("link", { name: /Create/ })).toBeNull();
    expect(screen.queryByRole("button", { name: /Create/ })).toBeNull();
  });

  it("narrows by name, type and connection from the address", () => {
    fakeServer();
    renderConsole(routes, "/models?type=reranker");
    expect(screen.getAllByRole("row")).toHaveLength(2);
    expect(screen.getByText(/A reranker reads a query/)).toBeTruthy();
    cleanup();
    renderConsole(routes, "/models?connection=openai");
    expect(screen.getAllByRole("row")).toHaveLength(2);
    expect(screen.getByRole("link", { name: "GPT" })).toBeTruthy();
    cleanup();
    renderConsole(routes, "/models?q=rerank");
    expect(screen.getAllByRole("row")).toHaveLength(2);
  });

  it("narrows by provider, which is the owner of a Hugging Face model or else its connection's provider", async () => {
    fakeServer();
    renderConsole(routes, "/models?provider=acme");
    expect(screen.getByRole("link", { name: "acme/embed" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "acme/rerank" })).toBeTruthy();
    expect(screen.queryByRole("link", { name: "GPT" })).toBeNull();
    expect(screen.queryByRole("link", { name: "fixed" })).toBeNull();
    cleanup();
    renderConsole(routes, "/models?provider=openai");
    expect(screen.getByRole("link", { name: "GPT" })).toBeTruthy();
    expect(screen.getAllByRole("row")).toHaveLength(2);
    cleanup();
    renderConsole(routes, "/models");
    expect(screen.getByLabelText("Provider")).toBeTruthy();
  });

  it("keeps the other filters when the name changes", async () => {
    fakeServer();
    renderConsole(routes, "/models?type=embedder");
    fireEvent.change(screen.getByLabelText("Name"), { target: { value: "acme" } });
    await waitFor(() => expect(address()).toBe("/models?type=embedder&q=acme"));
  });

  it("says what models are when there are none", () => {
    state.providers = [];
    fakeServer();
    renderConsole(routes, "/models");
    expect(screen.getByText(/No models yet\. Models come from/)).toBeTruthy();
  });

  it("shows an error with a retry when the connections cannot be read", () => {
    state.error = "boom";
    fakeServer();
    renderConsole(routes, "/models");
    expect(screen.queryByText(/boom/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: /Retry/ }));
    expect(state.retry).toHaveBeenCalled();
  });
});

describe("Model", () => {
  it("opens the model in its playground page with the model and its connection chosen", async () => {
    fakeServer();
    renderConsole(routes, `/models/${EMBED}`);
    fireEvent.pointerDown(screen.getByRole("button", { name: "More actions" }), {
      button: 0,
      ctrlKey: false,
    });
    const open = await screen.findByRole("menuitem", { name: "Open in Embed" });
    const link = open.closest("a") ?? open.querySelector("a") ?? open;
    expect(link.getAttribute("href")).toBe(
      "/playground/embed?model=acme%2Fembed&connection=local-inference"
    );
  });

  it("shows the facts of a model, what Hugging Face says and the download command", async () => {
    fakeServer();
    renderConsole(routes, `/models/${EMBED}`);
    expect(screen.getByRole("heading", { level: 1, name: "acme/embed" })).toBeTruthy();
    expect(screen.getByText("Embedder")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Local inference" }).getAttribute("href")).toBe(
      "/connections/local-inference"
    );
    expect(screen.getByText("Embedding similarity")).toBeTruthy();
    expect(await screen.findByText("1,234")).toBeTruthy();
    expect(screen.getByText("antfly inference pull acme/embed")).toBeTruthy();
  });

  it("links to the model on Hugging Face, in a new tab", async () => {
    fakeServer();
    renderConsole(routes, `/models/${EMBED}`);
    fireEvent.keyDown(await screen.findByRole("button", { name: "More actions" }), {
      key: "Enter",
    });
    const menu = await screen.findByRole("menu");
    const source = within(menu).getByRole("menuitem", {
      name: /^View on Hugging Face ?\(opens in a new tab\)$/,
    });
    expect(source.getAttribute("href")).toBe("https://huggingface.co/acme/embed");
    expect(source.getAttribute("target")).toBe("_blank");
  });

  it("loads a model that has no instance, and then lists the instance", async () => {
    const api = fakeServer();
    renderConsole(routes, `/models/${EMBED}`);
    fireEvent.click(await screen.findByRole("button", { name: "Load model" }));
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Model loaded"));
    expect(api.requests.find((request) => request.method === "POST")?.body).toEqual({
      task: "embedder",
      model: "acme/embed",
    });
    const table = await screen.findByRole("table", { name: "Instances" });
    expect(within(table).getByText("inst-1")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Load model" })).toBeNull();
  });

  it("unloads an instance after a confirmation", async () => {
    const api = fakeServer({ instances: [loadedInstance()] });
    renderConsole(routes, `/models/${EMBED}`);
    fireEvent.click(await screen.findByRole("button", { name: /Unload instance/ }));
    const dialog = await screen.findByRole("alertdialog");
    expect(dialog.textContent).toContain("Unload acme/embed?");
    fireEvent.click(within(dialog).getByRole("button", { name: "Unload instance" }));
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Instance unloaded"));
    expect(api.requests.some((request) => request.method === "DELETE")).toBe(true);
  });

  it("holds the unload of an instance that started with the server, with the reason", async () => {
    fakeServer({ instances: [loadedInstance({ unloadable: false, startup_managed: true })] });
    renderConsole(routes, `/models/${EMBED}`);
    expect(
      ((await screen.findByRole("button", { name: /Unload instance/ })) as HTMLButtonElement)
        .disabled
    ).toBe(true);
    expect(screen.getByText(/started with the server/)).toBeTruthy();
  });

  it("has no load button for a provider's model and asks for no instances", async () => {
    const api = fakeServer();
    renderConsole(routes, "/models/generator-openai-gpt");
    expect(screen.getByRole("heading", { level: 1, name: "GPT" })).toBeTruthy();
    expect(screen.getByText(/The provider of this model loads and unloads it/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Load model" })).toBeNull();
    expect(api.requests.some((request) => request.path.includes("instances"))).toBe(false);
  });

  it("has no load button on a server with no instance controls", async () => {
    fakeServer({ supported: false });
    renderConsole(routes, `/models/${EMBED}`);
    expect(await screen.findByText(/loads the model when a request first uses it/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Load model" })).toBeNull();
  });

  it("says a refused load in a sentence of its own", async () => {
    const api = fakeServer();
    api.overrides.push((method) =>
      method === "POST" ? { status: 507, body: { error: "oom at 0xdead" } } : undefined
    );
    renderConsole(routes, `/models/${EMBED}`);
    fireEvent.click(await screen.findByRole("button", { name: "Load model" }));
    await waitFor(() => expect(toast.error).toHaveBeenCalled());
    expect(toast.error.mock.calls[0]?.[0]).toMatch(/no room/);
  });

  it("says when no connection lists the model", () => {
    fakeServer();
    renderConsole(routes, "/models/nope");
    expect(screen.getByRole("heading", { name: "Model not found" })).toBeTruthy();
    expect(screen.getByRole("link", { name: "Back to models" }).getAttribute("href")).toBe(
      "/models"
    );
  });
});

describe("Runtime profile", () => {
  const key = 'antfarm-runtime-profile:["[\\"/db/v1\\",\\"\\"]","local-inference"]';
  const saved = {
    version: 1,
    device: { name: "Laptop", chip: "M4", memoryGB: 32 },
    models: {
      '["embedder","acme/embed"]': { quantization: "Q4", qualityPercent: 80, notes: "run 1" },
    },
  };

  it("says nothing is recorded yet, and names the connection", () => {
    fakeServer();
    renderConsole(routes, "/runtime-profile");
    expect(screen.getByText("Nothing recorded yet")).toBeTruthy();
    expect(screen.getByText("Local inference")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Settings" }).getAttribute("href")).toBe(
      "/runtime-profile/settings?connection=local-inference"
    );
    expect(screen.getByRole("link", { name: "OpenAI" }).getAttribute("href")).toBe(
      "/runtime-profile?connection=openai"
    );
  });

  it("shows the device, the measurements and one chart with its values", () => {
    localStorage.setItem(key, JSON.stringify(saved));
    fakeServer();
    renderConsole(routes, "/runtime-profile");
    expect(screen.getByText("Laptop")).toBeTruthy();
    expect(screen.getByText("32 GB")).toBeTruthy();
    const table = screen.getByRole("table", { name: "Measurements" });
    expect(within(table).getByRole("row", { name: /acme\/embed/ }).textContent).toContain("80%");
    expect(screen.getByRole("heading", { name: "Measured models" })).toBeTruthy();
  });

  it("saves the device, and says a change of device removes the measurements", async () => {
    localStorage.setItem(key, JSON.stringify(saved));
    fakeServer();
    renderConsole(routes, "/runtime-profile/settings");
    const save = screen.getByRole("button", { name: "Save device" });
    expect((save as HTMLButtonElement).disabled).toBe(true);
    fireEvent.change(screen.getByLabelText("Chip or GPU"), { target: { value: "M5" } });
    expect(screen.getByText(/removes the measurements of this connection/)).toBeTruthy();
    fireEvent.click(save);
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Device saved"));
    expect(JSON.parse(localStorage.getItem(key) ?? "{}")).toMatchObject({
      device: { chip: "M5" },
      models: {},
    });
  });

  it("holds a save of a measurement that is out of range", () => {
    localStorage.setItem(key, JSON.stringify(saved));
    fakeServer();
    renderConsole(routes, "/runtime-profile/settings");
    fireEvent.change(screen.getByLabelText("Evaluation score (%)"), { target: { value: "140" } });
    expect(
      (screen.getByRole("button", { name: "Save measurements" }) as HTMLButtonElement).disabled
    ).toBe(true);
    expect(screen.getByText(/an evaluation score is from 0 to 100/)).toBeTruthy();
  });

  it("adds and saves a measurement", async () => {
    fakeServer();
    renderConsole(routes, "/runtime-profile/settings");
    fireEvent.click(screen.getByRole("button", { name: "Add measurement" }));
    fireEvent.change(screen.getByLabelText("Decode speed (tokens per second)"), {
      target: { value: "42" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Save measurements" }));
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Measurements saved"));
    expect(JSON.parse(localStorage.getItem(key) ?? "{}").models).toEqual({
      '["embedder","acme/embed"]': { quantization: "", decodeTokensPerSecond: 42, notes: "" },
    });
  });

  it("clears the measurements after a confirmation and keeps the device", async () => {
    localStorage.setItem(key, JSON.stringify(saved));
    fakeServer();
    renderConsole(routes, "/runtime-profile/settings");
    fireEvent.click(screen.getByRole("button", { name: "Clear measurements" }));
    const dialog = await screen.findByRole("alertdialog");
    fireEvent.click(within(dialog).getByRole("button", { name: "Clear measurements" }));
    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Measurements cleared"));
    expect(JSON.parse(localStorage.getItem(key) ?? "{}")).toMatchObject({
      device: { name: "Laptop" },
      models: {},
    });
  });

  it("keeps a profile for each connection", () => {
    localStorage.setItem(key, JSON.stringify(saved));
    fakeServer();
    renderConsole(routes, "/runtime-profile?connection=openai");
    expect(screen.getByText("Nothing recorded yet")).toBeTruthy();
    expect(screen.queryByText("Laptop")).toBeNull();
  });
});
