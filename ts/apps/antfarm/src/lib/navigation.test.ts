import { afterEach, describe, expect, it, vi } from "vitest";

const flags = vi.hoisted(() => ({ products: ["antfly", "inference"], external: false }));
vi.mock("@/config/products", () => ({
  isProductEnabled: (product: string) => flags.products.includes(product),
}));
vi.mock("@/runtime-config", () => ({ isExternalAuthMode: () => flags.external }));

import {
  activeNavItem,
  instanceNav,
  navCrumbs,
  navFor,
  switchTablePath,
  tableNav,
} from "./navigation";

afterEach(() => {
  flags.products = ["antfly", "inference"];
  flags.external = false;
});

function labels(groups: ReturnType<typeof instanceNav>): Record<string, string[]> {
  return Object.fromEntries(
    groups.map((group) => [group.label, group.items.map((item) => item.label)])
  );
}

describe("the instance sidebar", () => {
  it("lists every group in the default build", () => {
    expect(labels(instanceNav())).toEqual({
      Data: ["Tables", "Graphs", "Graph query", "SQL"],
      Models: ["Models", "Runtime profile", "Connections", "Inference gateway"],
      "Model tools": [
        "Chunk text",
        "Extract",
        "Rerank",
        "Knowledge graph",
        "Embed",
        "Read image",
        "Transcribe",
      ],
      Instance: ["Cluster", "Users", "Secrets"],
    });
  });

  it("builds Data, Connections and Instance for the data product alone", () => {
    flags.products = ["antfly"];
    expect(labels(instanceNav())).toEqual({
      Data: ["Tables", "Graphs", "Graph query", "SQL"],
      Models: ["Connections"],
      Instance: ["Cluster", "Users", "Secrets"],
    });
  });

  it("builds the model pages and tools for the inference product alone", () => {
    flags.products = ["inference"];
    const groups = labels(instanceNav());
    expect(Object.keys(groups)).toEqual(["Models", "Model tools"]);
    expect(groups.Models).toEqual(["Models", "Runtime profile", "Inference gateway"]);
  });

  it("has no Users or Secrets when sign-in is handled outside Antfarm", () => {
    flags.external = true;
    expect(labels(instanceNav()).Instance).toEqual(["Cluster"]);
  });
});

describe("the table sidebar", () => {
  it("lists the table's pages under the table's address", () => {
    const groups = tableNav("docs");
    expect(labels(groups)).toEqual({
      Table: ["Overview", "Indexes", "Artifacts", "Privacy", "Settings"],
      Retrieval: [
        "Search",
        "Search component",
        "Ask",
        "Answer pipeline",
        "Time series",
        "Graph index",
        "Eval sets",
      ],
      Explore: ["Embeddings", "Reranking", "Chunking"],
    });
    expect(groups[0]?.items[0]?.href).toBe("/tables/docs");
    expect(groups[1]?.items[3]?.href).toBe("/tables/docs/ask/pipeline");
  });

  it("is the sidebar of every address under a table, and of no other", () => {
    expect(navFor("/tables/docs/indexes").table).toBe("docs");
    expect(navFor("/tables/new").table).toBeNull();
    expect(navFor("/secrets/openai.api_key").table).toBeNull();
  });
});

describe("the highlighted item", () => {
  it.each([
    ["/", "Tables"],
    ["/tables/new", "Tables"],
    ["/secrets", "Secrets"],
    ["/secrets/new", "Secrets"],
    ["/secrets/openai.api_key/settings", "Secrets"],
    ["/graphs", "Graphs"],
    ["/graph-query", "Graph query"],
    ["/tools/knowledge-graph", "Knowledge graph"],
  ])("%s keeps %s highlighted", (pathname, label) => {
    expect(activeNavItem(instanceNav(), pathname)?.label).toBe(label);
  });

  it.each([
    ["/tables/docs", "Overview"],
    ["/tables/docs/documents/upload", "Overview"],
    ["/tables/docs/documents/new", "Overview"],
    ["/tables/docs/indexes/new", "Indexes"],
    ["/tables/docs/indexes/title_embedding", "Indexes"],
    ["/tables/docs/artifacts", "Artifacts"],
    ["/tables/docs/reprocess/new", "Artifacts"],
    ["/tables/docs/documents/doc-1/artifacts/summary", "Artifacts"],
    ["/tables/docs/search", "Search"],
    ["/tables/docs/search/component", "Search component"],
    ["/tables/docs/ask", "Ask"],
    ["/tables/docs/ask/pipeline", "Answer pipeline"],
    ["/tables/docs/evals/set-1/run", "Eval sets"],
    ["/tables/docs/privacy/findings", "Privacy"],
  ])("%s keeps %s highlighted", (pathname, label) => {
    expect(activeNavItem(tableNav("docs"), pathname)?.label).toBe(label);
  });

  it("highlights nothing for an address no item owns", () => {
    expect(activeNavItem(instanceNav(), "/nowhere")).toBeNull();
  });
});

describe("the table switcher", () => {
  it("keeps the current page when it changes table", () => {
    expect(switchTablePath("/tables/docs/search", "other")).toBe("/tables/other/search");
    expect(switchTablePath("/tables/docs", "other")).toBe("/tables/other");
    expect(switchTablePath("/tables/docs/ask/pipeline", "my docs")).toBe(
      "/tables/my%20docs/ask/pipeline"
    );
  });

  it("lands on the sidebar item of a page that has no counterpart in the other table", () => {
    expect(switchTablePath("/tables/docs/indexes/title_embedding", "other")).toBe(
      "/tables/other/indexes"
    );
  });

  it("opens the table's Overview from outside a table", () => {
    expect(switchTablePath("/secrets", "other")).toBe("/tables/other");
  });
});

describe("the crumbs the sidebar knows", () => {
  it("names the sidebar item on an instance page", () => {
    expect(navCrumbs("/secrets")).toEqual([{ label: "Secrets", href: "/secrets" }]);
  });

  it("names the item a page below it belongs to, and leaves the rest to the page", () => {
    expect(navCrumbs("/secrets/openai.api_key/settings")).toEqual([
      { label: "Secrets", href: "/secrets" },
    ]);
  });

  it("names Tables and the table before a table's page", () => {
    expect(navCrumbs("/tables/docs/evals")).toEqual([
      { label: "Tables", href: "/" },
      { label: "docs", href: "/tables/docs" },
      { label: "Eval sets", href: "/tables/docs/evals" },
    ]);
  });

  it("names Tables alone before a page that names the table and itself", () => {
    const tables = [{ label: "Tables", href: "/" }];
    expect(navCrumbs("/tables/docs")).toEqual(tables);
    expect(navCrumbs("/tables/docs/ask")).toEqual(tables);
    expect(navCrumbs("/tables/docs/ask/pipeline")).toEqual(tables);
    expect(navCrumbs("/tables/docs/settings")).toEqual(tables);
    expect(navCrumbs("/tables/docs/indexes")).toEqual(tables);
    expect(navCrumbs("/tables/docs/indexes/new")).toEqual(tables);
    expect(navCrumbs("/tables/docs/indexes/by_title")).toEqual(tables);
    expect(navCrumbs("/tables/docs/documents/upload")).toEqual(tables);
    expect(navCrumbs("/tables/docs/documents/new")).toEqual(tables);
    expect(navCrumbs("/tables/docs/artifacts")).toEqual(tables);
    expect(navCrumbs("/tables/docs/reprocess/new")).toEqual(tables);
    expect(navCrumbs("/tables/docs/documents/doc%3Aa/artifacts/units")).toEqual(tables);
    expect(navCrumbs("/tables/docs/privacy")).toEqual(tables);
    expect(navCrumbs("/tables/docs/privacy/findings")).toEqual(tables);
    expect(navCrumbs("/tables/docs/privacy/settings")).toEqual(tables);
  });

  it("is empty for an address no item owns", () => {
    expect(navCrumbs("/nowhere")).toEqual([]);
  });
});
