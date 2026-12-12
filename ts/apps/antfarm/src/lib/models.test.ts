import type { Connection } from "@antfly/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  capabilityName,
  downloadCommand,
  getHuggingFaceStats,
  hardwareTargets,
  instanceStatus,
  instancesOfModel,
  instanceTask,
  listModelInstances,
  loadAbsentReason,
  type Model,
  type ModelInstance,
  modelErrorMessage,
  modelPageLinks,
  modelStatus,
  modelsOfConnections,
  modelsPath,
  modelVariants,
  unloadUnavailable,
} from "./models";

const local = {
  id: "local-inference",
  name: "local-inference",
  display_name: "Local inference",
  kind: "inference",
  status: "connected",
  inference: {
    provider: "antfly",
    models: {
      embedders: [{ name: "acme/embed", capabilities: ["embedding_similarity"] }],
      rerankers: [{ name: "acme/rerank" }],
      chunkers: [{ name: "fixed" }],
      other: [{ name: "plain" }],
      rewriters: [{ name: "acme/rewrite" }],
    },
  },
} as unknown as Connection;

const openai = {
  id: "openai",
  name: "openai",
  kind: "inference",
  status: "error",
  inference: { provider: "openai", models: { generators: [{ name: "gpt", display_name: "GPT" }] } },
} as unknown as Connection;

const gateway = {
  id: "named-inference",
  name: "named-inference",
  kind: "inference",
  status: "connected",
  inference: { provider: "antfly", models: { generators: [{ name: "team/chat" }] } },
} as unknown as Connection;

const models = modelsOfConnections([local, openai, gateway]);
const find = (source: string) => models.find((model) => model.source === source) as Model;

const instance = (patch: Partial<ModelInstance>): ModelInstance => ({
  id: "i-1",
  model: "acme/embed",
  tasks: ["embedder"],
  state: "loaded",
  active_handles: 0,
  startup_managed: false,
  unloadable: true,
  residency_mode: "resident",
  idle_ms: 0,
  ...patch,
});

afterEach(() => vi.unstubAllGlobals());

describe("modelsOfConnections", () => {
  it("lists each model under its type and leaves rewriters out", () => {
    expect(models.map((model) => [model.type, model.source])).toEqual([
      ["embedder", "acme/embed"],
      ["reranker", "acme/rerank"],
      ["chunker", "fixed"],
      ["generator", "plain"],
      ["generator", "gpt"],
      ["generator", "team/chat"],
    ]);
  });

  it("names a model by its display name and addresses it by type, connection and name", () => {
    expect(find("gpt").name).toBe("GPT");
    expect(find("acme/embed").id).toBe("embedder-local-inference-acme-embed");
  });

  it("links a model of a connection to Hugging Face and a model of the gateway to nothing", () => {
    expect(find("acme/embed").sourceUrl).toBe("https://huggingface.co/acme/embed");
    expect(find("fixed").sourceUrl).toBe("");
    expect(find("team/chat").sourceUrl).toBe("");
  });
});

describe("status", () => {
  it("is Ready, Configured or Not downloaded", () => {
    expect(modelStatus(find("acme/embed")).label).toBe("Ready");
    expect(modelStatus(find("team/chat")).label).toBe("Configured");
    expect(modelStatus(find("gpt")).label).toBe("Not downloaded");
  });
});

describe("addresses", () => {
  it("keeps the filters of the list", () => {
    expect(modelsPath({})).toBe("/models");
    expect(modelsPath({ type: "embedder", connection: "openai" })).toBe(
      "/models?type=embedder&connection=openai"
    );
  });

  it("opens a model in the playground page for its type, with the model and the connection", () => {
    expect(modelPageLinks(find("acme/embed"))).toEqual([
      {
        label: "Open in Embed",
        href: "/playground/embed?model=acme%2Fembed&connection=local-inference",
      },
    ]);
  });

  it("opens an extractor that finds relations in Knowledge graph too", () => {
    const extractor = { ...find("acme/embed"), type: "extractor" as const, source: "acme/gliner" };
    expect(
      modelPageLinks({ ...extractor, capabilities: ["relations"] }).map((link) => link.label)
    ).toEqual(["Open in Extract", "Open in Knowledge graph"]);
    expect(
      modelPageLinks({ ...extractor, capabilities: ["entities"] }).map((link) => link.label)
    ).toEqual(["Open in Extract"]);
  });

  it("opens a model of the gateway in the gateway", () => {
    expect(modelPageLinks(find("team/chat"))).toEqual([
      { label: "Open in Inference gateway", href: "/gateway?model=team%2Fchat" },
    ]);
  });

  it("has no page to open a generator or a provider's model in", () => {
    expect(modelPageLinks(find("plain"))).toEqual([]);
    expect(modelPageLinks(find("gpt"))).toEqual([]);
  });
});

describe("what a model reads as", () => {
  it("names a capability", () => {
    expect(capabilityName("zeroshot")).toBe("Labels without training");
    expect(capabilityName("cross_encoder")).toBe("Cross encoder");
  });

  it("names the hardware of a model's backends", () => {
    expect(hardwareTargets(["metal", "native"])).toBe("Apple silicon, CPU");
    expect(hardwareTargets(undefined)).toBeNull();
  });

  it("lists the variants a model has, with the recommended one marked", () => {
    const variants = modelVariants({ ...find("acme/embed"), variants: ["i8", "f16", "i4"] });
    expect(variants.map((variant) => [variant.type, variant.recommended])).toEqual([
      ["f16", true],
      ["i8", false],
    ]);
  });
});

describe("downloadCommand", () => {
  it("pulls a model the server has by name", () => {
    expect(downloadCommand(find("acme/embed"))).toBe("antfly inference pull acme/embed");
  });

  it("names the recommended variant", () => {
    expect(downloadCommand({ ...find("acme/embed"), variants: ["i8", "f16"] })).toBe(
      "antfly inference pull acme/embed:f16"
    );
  });

  it("names another variant when asked for one", () => {
    expect(downloadCommand({ ...find("acme/embed"), variants: ["i8", "f16"] }, "i8")).toBe(
      "antfly inference pull acme/embed:i8"
    );
  });

  it("names the type of a model the server does not have", () => {
    expect(downloadCommand({ ...find("acme/embed"), inRegistry: false, variants: ["i8"] })).toBe(
      "antfly inference pull acme/embed --type embedder --variant int8"
    );
  });

  it("quotes a source a shell would read as more than one word", () => {
    expect(downloadCommand({ ...find("acme/embed"), source: "acme/embed; rm -rf ~" })).toBe(
      "antfly inference pull 'acme/embed; rm -rf ~'"
    );
  });

  it("quotes a source with a single quote in it", () => {
    expect(downloadCommand({ ...find("acme/embed"), source: "acme/it's" })).toBe(
      "antfly inference pull 'acme/it'\\''s'"
    );
  });

  it("quotes a source that starts with a dash", () => {
    expect(downloadCommand({ ...find("acme/embed"), source: "-rf" })).toBe(
      "antfly inference pull '-rf'"
    );
  });

  it("quotes the source and variant together as one word", () => {
    expect(
      downloadCommand({ ...find("acme/embed"), source: "acme/$(id)", variants: ["i8"] }, "i8")
    ).toBe("antfly inference pull 'acme/$(id):i8'");
  });

  it("quotes the type of a model the server does not have", () => {
    // The type is read from the server's answer, which nothing checks against the schema's list.
    expect(
      downloadCommand({
        ...find("acme/embed"),
        inRegistry: false,
        type: "embedder;id" as Model["type"],
        variants: [],
      })
    ).toBe("antfly inference pull acme/embed --type 'embedder;id'");
  });

  it("has none for a provider's model or a model that is not from Hugging Face", () => {
    expect(downloadCommand(find("gpt"))).toBeNull();
    expect(downloadCommand(find("fixed"))).toBeNull();
  });
});

describe("instances", () => {
  it("loads a decider as a classifier, and cannot load a synthesizer", () => {
    expect(instanceTask("decider")).toBe("classifier");
    expect(instanceTask("synthesizer")).toBeNull();
  });

  it("finds the instances of a model by its name and its task", () => {
    const loaded = [
      instance({ id: "a" }),
      instance({ id: "b", tasks: ["reranker"] }),
      instance({ id: "c", model: "other" }),
    ];
    expect(instancesOfModel(loaded, find("acme/embed")).map((found) => found.id)).toEqual(["a"]);
  });

  it("reads Loading, In use or Loaded", () => {
    expect(instanceStatus(instance({ state: "loading" })).label).toBe("Loading");
    expect(instanceStatus(instance({ active_handles: 2 })).label).toBe("In use");
    expect(instanceStatus(instance({})).label).toBe("Loaded");
  });

  it("says why an instance cannot be unloaded", () => {
    expect(unloadUnavailable(instance({}))).toBeUndefined();
    expect(unloadUnavailable(instance({ unloadable: false, startup_managed: true }))).toMatch(
      /started with the server/
    );
    expect(
      unloadUnavailable(instance({ unloadable: false, unload_blocked_reason: "in_use" }))
    ).toMatch(/running a request/);
  });

  it("says why a model is not loaded from its page", () => {
    expect(loadAbsentReason(find("acme/embed"), true)).toBeNull();
    expect(loadAbsentReason(find("fixed"), true)).toMatch(/built in/);
    expect(loadAbsentReason(find("gpt"), true)).toMatch(/provider/);
    expect(loadAbsentReason(find("acme/embed"), false)).toMatch(/first uses it/);
  });

  it("reads a server with no instance controls as null", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("{}", { status: 404 }))
    );
    expect(await listModelInstances({ apiUrl: "/ai/v1" })).toBeNull();
  });

  it("reads the instances a server has", async () => {
    const fetch = vi.fn(
      async (_input: string, _init?: RequestInit) =>
        new Response(JSON.stringify({ object: "list", data: [instance({})] }))
    );
    vi.stubGlobal("fetch", fetch);
    expect(await listModelInstances({ apiUrl: "/ai/v1" })).toHaveLength(1);
    expect(fetch.mock.calls[0]?.[0]).toBe("/ai/v1/models/instances");
  });
});

describe("getHuggingFaceStats", () => {
  it("asks the list, which answers a missing model with an empty list", async () => {
    const fetch = vi.fn(async (_input: string, _init?: RequestInit) => new Response("[]"));
    vi.stubGlobal("fetch", fetch);
    expect(await getHuggingFaceStats("acme/embed")).toBeNull();
    expect(fetch.mock.calls[0]?.[0]).toBe(
      "https://huggingface.co/api/models?search=acme%2Fembed&limit=20"
    );
    expect(fetch.mock.calls[0]?.[1]?.credentials).toBe("omit");
  });

  it("takes the entry whose name is the model's", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(
        async () =>
          new Response(
            JSON.stringify([
              { id: "acme/embed-large", downloads: 1, likes: 1 },
              { id: "Acme/Embed", downloads: 300, likes: 4 },
            ])
          )
      )
    );
    expect(await getHuggingFaceStats("acme/embed")).toEqual({ downloads: 300, likes: 4 });
  });
});

describe("modelErrorMessage", () => {
  it("chooses a sentence by status and never shows the server's text", () => {
    const refusal = (status: number) => Object.assign(new Error("secret detail"), { status });
    expect(modelErrorMessage("start", refusal(404))).toMatch(/Download it/);
    expect(modelErrorMessage("unload", refusal(409))).toMatch(/running a request/);
    expect(modelErrorMessage("unload", refusal(500))).not.toMatch(/secret detail/);
    expect(modelErrorMessage("instances", refusal(403))).toMatch(/not allowed/);
  });
});
