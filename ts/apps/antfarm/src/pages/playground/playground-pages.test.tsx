import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { resetDraftsForTest } from "@/lib/drafts";
import { keepBoundDraft, type ModelTool } from "@/lib/model-playground";
import { defaultChunkForm } from "@/lib/playground/chunk";
import { defaultEmbedForm, embedDocument } from "@/lib/playground/embed";
import { defaultExtractForm, EXTRACT_SAMPLES, withSample } from "@/lib/playground/extract";
import { defaultKnowledgeGraphForm } from "@/lib/playground/knowledge-graph";
import { defaultRerankForm, rerankDocument } from "@/lib/playground/rerank";
import { renderConsole, stubApi } from "@/test-support/console";
import { ChunkPlaygroundPage } from "./ChunkPlaygroundPage";
import { EmbedPlaygroundPage } from "./EmbedPlaygroundPage";
import { ExtractPlaygroundPage } from "./ExtractPlaygroundPage";
import { KnowledgeGraphPlaygroundPage } from "./KnowledgeGraphPlaygroundPage";
import { ReadPlaygroundPage } from "./ReadPlaygroundPage";
import { RerankPlaygroundPage } from "./RerankPlaygroundPage";

vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({
    apiUrl: "/db/v1",
    inferenceConnectionId: "local-inference",
    setInferenceConnectionId: () => {},
    inferenceUrl: (operation: string) => `/ai/v1/${operation}`,
  }),
  useApi: () => ({}),
}));
vi.mock("@/hooks/use-api-connection", () => ({
  useInferenceConnection: () => ({ apiUrl: "/ai/v1" }),
  useLocalInferenceConnection: () => ({ apiUrl: "/ai/v1" }),
}));
const MODELS: Record<string, Array<{ name: string }>> = {
  reranker: [{ name: "mock-rerank" }],
  embedder: [{ name: "mock-embed" }],
  chunker: [],
  extractor: [{ name: "mock-extractor" }],
  reader: [{ name: "mock-reader" }],
};
vi.mock("@/hooks/use-connections", () => ({
  useConnectedModels: () => ({
    providers: [
      {
        id: "local-inference",
        name: "Local",
        kind: "inference",
        status: "connected",
        inference: { provider: "antfly" },
      },
    ],
    loading: false,
    error: null,
    retry: () => {},
  }),
  useSelectedInferenceModels: (kind: string) => ({ models: MODELS[kind] ?? [], loading: false }),
}));
vi.mock("@/hooks/use-models", () => ({ useModels: () => ({ models: [] }) }));
vi.mock("@/hooks/use-apple-ocr", () => ({
  useAppleOcr: () => ({ available: false, loading: false }),
}));

beforeAll(() => {
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  Element.prototype.releasePointerCapture ??= () => {};
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  localStorage.clear();
  resetDraftsForTest();
});

const ROUTES: Record<string, ReactNode> = {
  "/playground/rerank": <RerankPlaygroundPage />,
  "/playground/embed": <EmbedPlaygroundPage />,
  "/playground/chunk": <ChunkPlaygroundPage />,
  "/playground/extract": <ExtractPlaygroundPage />,
  "/playground/knowledge-graph": <KnowledgeGraphPlaygroundPage />,
  "/playground/read": <ReadPlaygroundPage />,
};

const SECRET = "marker-playground-secret";
/** The inference connection the pages use. */
const CONNECTION = "local-inference";

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

/** What every field of the page holds, to check a text is not loaded into the form. */
function fieldValues(): string {
  return [...document.querySelectorAll("input, textarea")]
    .map((field) => (field as HTMLInputElement | HTMLTextAreaElement).value)
    .join(" ");
}

/** A model server that answers each run with what the page reads. */
function inference() {
  return stubApi(({ path }) => {
    if (path.endsWith("/rerank")) {
      return { status: 200, body: { model: "mock-rerank", data: [{ index: 0, score: 0.9 }] } };
    }
    if (path.endsWith("/embed")) {
      return {
        status: 200,
        body: {
          object: "list",
          model: "mock-embed",
          data: [
            { index: 0, embedding: [1, 0] },
            { index: 1, embedding: [0.5, 0.5] },
          ],
        },
      };
    }
    if (path.endsWith("/chunk")) {
      return {
        status: 200,
        body: { model: "fixed", data: [{ id: 0, text: "marker", start_char: 0, end_char: 6 }] },
      };
    }
    if (path.endsWith("/extract")) {
      return { status: 200, body: { model: "mock-extractor", data: [] } };
    }
    return undefined;
  });
}

interface TextPage {
  name: string;
  tool: ModelTool;
  path: string;
  run: string;
  sent: string;
  draft: () => object;
  /** An address an older version wrote, with the request's text in it. */
  old: string;
}

const PAGES: TextPage[] = [
  {
    name: "Rerank",
    tool: "rerank",
    path: "/playground/rerank",
    run: "Rerank documents",
    sent: "/ai/v1/rerank",
    draft: () => ({
      ...defaultRerankForm(),
      model: "mock-rerank",
      query: "plants",
      documents: [rerankDocument(`${SECRET} document`)],
    }),
    old: `q=plants&doc=${SECRET}&model=mock-rerank`,
  },
  {
    name: "Embed",
    tool: "embed",
    path: "/playground/embed",
    run: "Embed documents",
    sent: "/ai/v1/embed",
    draft: () => ({
      ...defaultEmbedForm(),
      model: "mock-embed",
      query: "plants",
      documents: [embedDocument(`${SECRET} document`)],
    }),
    old: `q=plants&doc=${SECRET}&doc-length=9999&model=mock-embed`,
  },
  {
    name: "Chunk",
    tool: "chunk",
    path: "/playground/chunk",
    run: "Chunk text",
    sent: "/ai/v1/chunk",
    draft: () => ({ ...defaultChunkForm(), text: `${SECRET} text to chunk` }),
    old: `text=${SECRET}&target=500&overlap=50&separator=paragraph&chunks=50&model=fixed`,
  },
  {
    name: "Extract",
    tool: "extract",
    path: "/playground/extract",
    run: "Extract",
    sent: "/ai/v1/extract",
    draft: () => ({
      ...withSample(defaultExtractForm(), EXTRACT_SAMPLES[0] as (typeof EXTRACT_SAMPLES)[0]),
      model: "mock-extractor",
      text: `${SECRET} works at Acme.`,
    }),
    old: `text=${SECRET}&label=person&model=mock-extractor`,
  },
  {
    name: "Knowledge graph",
    tool: "knowledge-graph",
    path: "/playground/knowledge-graph",
    run: "Build graph",
    sent: "/ai/v1/extract",
    draft: () => ({
      ...defaultKnowledgeGraphForm(),
      model: "mock-extractor",
      text: `${SECRET} founded Acme.`,
    }),
    old: `text=${SECRET}&threshold=0.85&model=mock-extractor`,
  },
];

describe.each(PAGES)("$name playground", (page) => {
  it("runs the text of the form, and the address after the run holds none of it", async () => {
    const { requests } = inference();
    keepBoundDraft(page.tool, CONNECTION, page.draft());
    renderConsole(ROUTES, page.path);
    const run = await screen.findByRole("button", { name: new RegExp(`^${page.run}`) });
    await waitFor(() => expect((run as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(run);
    await waitFor(() => expect(requests.some((request) => request.path === page.sent)).toBe(true));
    const sent = requests.find((request) => request.path === page.sent);
    expect(JSON.stringify(sent?.body)).toContain(SECRET);
    await waitFor(() => expect(address()).toContain("model="));
    expect(address()).not.toContain(SECRET);
    expect(address()).not.toContain("marker");
  });

  it("opens an older address that holds the text, ignores it, and takes it out", async () => {
    const { requests } = inference();
    renderConsole(ROUTES, `${page.path}?${page.old}`);
    await screen.findByRole("button", { name: new RegExp(`^${page.run}`) });
    await waitFor(() => expect(address()).not.toContain(SECRET));
    expect(address()).toContain("model=");
    expect(fieldValues()).not.toContain(SECRET);
    expect(requests.filter((request) => request.method === "POST")).toHaveLength(0);
  });

  it("fills in the draft kept for the connection in use", async () => {
    inference();
    keepBoundDraft(page.tool, CONNECTION, page.draft());
    renderConsole(ROUTES, page.path);
    await screen.findByRole("button", { name: new RegExp(`^${page.run}`) });
    await waitFor(() => expect(fieldValues()).toContain(SECRET));
  });

  it("does not fill in a draft kept for another connection", async () => {
    inference();
    keepBoundDraft(page.tool, "other-inference", page.draft());
    renderConsole(ROUTES, page.path);
    await screen.findByRole("button", { name: new RegExp(`^${page.run}`) });
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(fieldValues()).not.toContain(SECRET);
  });
});

describe("Rerank playground draft and address", () => {
  const draft = () => ({
    ...defaultRerankForm(),
    model: "mock-rerank",
    query: "plants",
    documents: [rerankDocument(`${SECRET} document`)],
  });

  it("does not fill in a draft kept for another model than the address names", async () => {
    inference();
    keepBoundDraft("rerank", CONNECTION, draft());
    renderConsole(
      ROUTES,
      `/playground/rerank?q=plants&model=other-rerank&connection=${CONNECTION}`
    );
    await screen.findByRole("button", { name: /^Rerank documents/ });
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(fieldValues()).not.toContain(SECRET);
  });

  it("fills in the draft for the connection and model the address names, and runs nothing until asked", async () => {
    const { requests } = inference();
    keepBoundDraft("rerank", CONNECTION, draft());
    renderConsole(ROUTES, `/playground/rerank?q=plants&model=mock-rerank&connection=${CONNECTION}`);
    const run = await screen.findByRole("button", { name: /^Rerank documents/ });
    await waitFor(() => expect(fieldValues()).toContain(SECRET));
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(requests.filter((request) => request.method === "POST")).toHaveLength(0);
    await waitFor(() => expect((run as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(run);
    await waitFor(() =>
      expect(requests.some((request) => request.path === "/ai/v1/rerank")).toBe(true)
    );
    const sent = requests.find((request) => request.path === "/ai/v1/rerank");
    expect(JSON.stringify(sent?.body)).toContain(SECRET);
  });
});

describe("Read image playground", () => {
  it("opens an older address that holds a prompt, ignores it, and takes it out", async () => {
    stubApi(() => undefined);
    renderConsole(ROUTES, `/playground/read?prompt=${SECRET}&max=32&images=1&model=mock-reader`);
    await screen.findByRole("button", { name: /^Read images/ });
    await waitFor(() => expect(address()).not.toContain(SECRET));
    expect(address()).toContain("max=32");
    expect(fieldValues()).not.toContain(SECRET);
  });

  it("says the address holds the settings of a read before anything is run", async () => {
    stubApi(() => undefined);
    renderConsole(ROUTES, "/playground/read?max=32&images=2&model=mock-reader");
    expect(await screen.findByText(/holds the settings of a read of 2 images/)).toBeTruthy();
  });
});
