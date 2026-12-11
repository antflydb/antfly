import type { ChatGPTAccount, Connection } from "@antfly/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  capabilityName,
  chatGPTEntry,
  connectionEntries,
  connectionEntry,
  connectionErrorMessage,
  connectionKindLabel,
  connectionStatus,
  connectionsPath,
  formatLag,
  listConnections,
  listDirectModels,
  liveModelSuggestions,
  planUsage,
  providerName,
} from "./connections";
import { modelsOfConnections } from "./models";

afterEach(() => vi.unstubAllGlobals());

function providerConnection(overrides: Partial<Connection> = {}): Connection {
  return {
    id: "openai",
    name: "openai",
    kind: "inference",
    status: "connected",
    capabilities: ["models.embed", "models.generate"],
    inference: {
      provider: "openai",
      models: {
        embedders: [{ name: "text-embedding-3-small" }],
        other: [{ name: "gpt-4o" }],
      },
    },
    ...overrides,
  };
}

describe("liveModelSuggestions", () => {
  it("does not merge unclassified models into embedder suggestions", () => {
    const suggestions = liveModelSuggestions([providerConnection()], "embedder");
    expect(suggestions.openai).toEqual(["text-embedding-3-small"]);
  });

  it("ignores providers that are not connected", () => {
    const suggestions = liveModelSuggestions([providerConnection({ status: "error" })], "embedder");
    expect(suggestions.openai).toBeUndefined();
  });

  it("ignores connections without model expansions", () => {
    const suggestions = liveModelSuggestions(
      [
        providerConnection({
          inference: { provider: "openai" },
        }),
      ],
      "embedder"
    );
    expect(suggestions).toEqual({});
  });

  it("dedupes models across instances of the same provider type", () => {
    const first = providerConnection();
    const second = providerConnection({
      name: "openai-2",
      inference: {
        provider: "openai",
        models: {
          embedders: [{ name: "text-embedding-3-small" }, { name: "text-embedding-3-large" }],
        },
      },
    });
    const suggestions = liveModelSuggestions([first, second], "embedder");
    expect(suggestions.openai).toEqual(["text-embedding-3-small", "text-embedding-3-large"]);
  });

  it("returns generator models for the generator kind", () => {
    const connection = providerConnection({
      name: "claude",
      inference: {
        provider: "anthropic",
        models: {
          generators: [{ name: "claude-sonnet-4-5" }],
        },
      },
    });
    const suggestions = liveModelSuggestions([connection], "generator");
    expect(suggestions.anthropic).toEqual(["claude-sonnet-4-5"]);
  });

  it("includes chain aliases in generator suggestions without duplicating shared IDs", () => {
    const suggestions = liveModelSuggestions(
      [
        providerConnection({
          inference: {
            provider: "antfly",
            models: {
              generators: [{ name: "owner/chat" }],
              chains: [{ name: "chains/support" }, { name: "owner/chat" }],
            },
          },
        }),
      ],
      "generator"
    );
    expect(suggestions.antfly).toEqual(["owner/chat", "chains/support"]);
  });

  it("merges unclassified models into generator suggestions", () => {
    const suggestions = liveModelSuggestions([providerConnection()], "generator");
    expect(suggestions.openai).toEqual(["gpt-4o"]);
  });
});

const account: ChatGPTAccount = {
  connection_id: "one",
  email: "ada@example.com",
  label: "Work",
  connected: true,
  plan_enabled: true,
};

describe("what a connection reads as", () => {
  it("names the kind, the provider and where an inference provider is reached", () => {
    const entry = connectionEntry(
      providerConnection({
        display_name: "OpenAI (team)",
        inference: { provider: "openai", url: "https://api.openai.com/v1" },
      })
    );
    expect(entry).toMatchObject({
      id: "openai",
      name: "OpenAI (team)",
      kind: "inference",
      provider: "OpenAI",
      endpoint: "https://api.openai.com/v1",
    });
    expect(connectionKindLabel(entry.kind)).toBe("Inference provider");
    expect(entry.status.label).toBe("Connected");
  });

  it("reads external IO, a CDC source and web search", () => {
    const io = connectionEntry({
      id: "bucket",
      name: "bucket",
      kind: "external_io",
      status: "configured",
      capabilities: [],
      external_io: { protocol: "s3", hosts: ["a.example", "b.example"] },
    });
    expect([io.provider, io.endpoint, io.status.label]).toEqual([
      "S3",
      "a.example, b.example",
      "Configured",
    ]);
    const cdc = connectionEntry({
      id: "orders",
      name: "orders",
      kind: "cdc",
      status: "error",
      capabilities: [],
      cdc: {
        provider: "postgres",
        table_name: "orders",
        source_ordinal: 0,
        external_table: "public.orders",
      },
    } as Connection);
    expect([cdc.provider, cdc.endpoint, cdc.status.label]).toEqual([
      "PostgreSQL",
      "public.orders",
      "Error",
    ]);
    const web = connectionEntry({
      id: "web",
      name: "web",
      provider: "exa",
      kind: "web_search",
      status: "unsupported",
      capabilities: [],
      web_search: { service: "search" },
    });
    expect([web.provider, web.endpoint, web.status.label]).toEqual([
      "exa",
      "search",
      "Unsupported",
    ]);
  });

  it("lists a ChatGPT account as a connection of its own kind, under an address of its own", () => {
    const entry = chatGPTEntry(account);
    expect(entry).toMatchObject({ id: "chatgpt:one", name: "ada@example.com", kind: "chatgpt" });
    expect(chatGPTEntry({ ...account, connected: false }).status.label).toBe("Disconnected");
    expect(connectionEntries([providerConnection()], [account]).map((row) => row.id)).toEqual([
      "openai",
      "chatgpt:one",
    ]);
  });

  it("says whether an account's use counts toward the plan", () => {
    expect(planUsage(account)).toBe("Allowed");
    expect(planUsage({ ...account, plan_enabled: false })).toBe("Not allowed");
    expect(planUsage({ ...account, connected: false })).toBe("Disconnected");
  });

  it("names a status, a provider, a capability and a lag in words", () => {
    expect(connectionStatus("anything").label).toBe("Configured");
    expect(providerName("bedrock")).toBe("AWS Bedrock");
    expect(providerName("custom")).toBe("custom");
    expect(capabilityName("models.embedder")).toBe("Embedder models");
    expect(capabilityName("web_search")).toBe("Web search");
    expect(formatLag(420)).toBe("420 ms");
    expect(formatLag(4200)).toBe("4.2 seconds");
    expect(formatLag(90_000)).toBe("1.5 minutes");
  });

  it("keeps the kind of the list in its address", () => {
    expect(connectionsPath()).toBe("/connections");
    expect(connectionsPath("cdc")).toBe("/connections?kind=cdc");
  });
});

describe("listConnections", () => {
  it("asks for the models and a refresh in the address", async () => {
    const fetch = vi.fn(
      async (_input: string, _init?: RequestInit) =>
        new Response(JSON.stringify({ connections: [providerConnection()] }))
    );
    vi.stubGlobal("fetch", fetch);
    const answer = await listConnections({ apiUrl: "/db/v1" }, { models: true, refresh: true });
    expect(fetch.mock.calls[0]?.[0]).toBe("/db/v1/connections?include=models&refresh=true");
    expect(answer.supported).toBe(true);
    expect(answer.connections).toHaveLength(1);
  });

  it("reads a server with no list of connections as unsupported", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("{}", { status: 404 }))
    );
    expect(await listConnections({ apiUrl: "/db/v1" })).toEqual({
      connections: [],
      supported: false,
    });
  });

  it("throws a refusal with its status", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("{}", { status: 403 }))
    );
    await expect(listConnections({ apiUrl: "/db/v1" })).rejects.toMatchObject({ status: 403 });
  });
});

describe("listDirectModels", () => {
  it("reads the inference server's own list as one connection, with every task", async () => {
    const fetch = vi.fn(
      async (_input: string, _init?: RequestInit) =>
        new Response(
          JSON.stringify({
            deciders: { "owner/decider": { capabilities: ["typed_decisions"], inputs: ["text"] } },
            synthesizers: { "owner/voice": { inputs: ["text"] } },
            predictors: { risk: {} },
            generators: { "owner/chat": {} },
            chains: { "chains/support": {} },
            other: { unclassified: {} },
          })
        )
    );
    vi.stubGlobal("fetch", fetch);
    const [provider] = await listDirectModels({ apiUrl: "http://inference.test/ai/v1" });
    expect(fetch.mock.calls[0]?.[0]).toBe("http://inference.test/ai/v1/models");
    expect(fetch.mock.calls[0]?.[1]?.credentials).toBe("omit");
    expect(provider?.id).toBe("local-inference");
    expect(provider?.inference?.models).toMatchObject({
      deciders: [{ name: "owner/decider", capabilities: ["typed_decisions"], inputs: ["text"] }],
      synthesizers: [{ name: "owner/voice", inputs: ["text"] }],
      predictors: [{ name: "risk" }],
      chains: [{ name: "chains/support" }],
      other: [{ name: "unclassified" }],
    });
    expect(
      provider?.inference?.configured_model_types?.filter((kind) => kind === "generator")
    ).toHaveLength(1);
    // The same list feeds Models.
    const models = modelsOfConnections(provider ? [provider] : []);
    expect(models.map(({ type, source }) => [type, source])).toEqual(
      expect.arrayContaining([
        ["decider", "owner/decider"],
        ["synthesizer", "owner/voice"],
        ["predictor", "risk"],
        ["generator", "chains/support"],
        ["generator", "unclassified"],
      ])
    );
  });
});

describe("connectionErrorMessage", () => {
  it("chooses a sentence by status and never shows the server's text", () => {
    const refusal = (status: number) => Object.assign(new Error("secret detail"), { status });
    expect(connectionErrorMessage(refusal(401))).toMatch(/session has ended/);
    expect(connectionErrorMessage(refusal(500))).toMatch(/could not be loaded/);
    expect(connectionErrorMessage(refusal(500))).not.toMatch(/secret detail/);
  });
});
