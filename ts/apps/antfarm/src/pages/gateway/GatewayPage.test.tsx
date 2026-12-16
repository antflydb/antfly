import { act, cleanup, fireEvent, screen, waitFor, within } from "@testing-library/react";
import { Link } from "react-router-dom";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { resetDraftsForTest, setDraftOwner } from "@/lib/drafts";
import { renderConsole } from "@/test-support/console";
import { GatewayPage } from "./GatewayPage";

const { client } = vi.hoisted(() => ({
  client: { inference: { models: vi.fn(), invoke: vi.fn() } },
}));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1", client }),
  useApi: () => client,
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
  URL.createObjectURL ??= () => "blob:audio";
  URL.revokeObjectURL ??= () => {};
});

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  localStorage.clear();
  sessionStorage.clear();
  resetDraftsForTest();
});

const ROUTES = {
  "/gateway": (
    <>
      <Link to="/gateway?model=embedders%2Fnew">Next model</Link>
      <GatewayPage />
    </>
  ),
};

function json(body: unknown, headers: Record<string, string> = {}) {
  return new Response(JSON.stringify(body), {
    headers: { "content-type": "application/json", ...headers },
  });
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

const operation = () => screen.getByRole("combobox", { name: "Operation" }).textContent;
const request = () => screen.getByLabelText("JSON request") as HTMLTextAreaElement;
const run = () => screen.getByRole("button", { name: "Run request" });

it("opens a model from the address with the operation of its task, and runs it", async () => {
  client.inference.models.mockResolvedValue({
    object: "list",
    data: [{ id: "embedders/new", task: "embed", availability: "connected", freshness: "cached" }],
  });
  client.inference.invoke.mockResolvedValue(json({ data: [[0.1]] }, { "x-request-id": "req-7" }));
  renderConsole(ROUTES, "/gateway?model=embedders%2Fnew");
  await waitFor(() => expect(operation()).toBe("embeddings"));
  expect((screen.getByLabelText("Model") as HTMLInputElement).value).toBe("embedders/new");
  expect(screen.getByText("Availability: connected. Catalog: cached.")).toBeTruthy();
  fireEvent.click(run());
  await waitFor(() =>
    expect(client.inference.invoke).toHaveBeenCalledWith(
      "embeddings",
      { input: ["Hello world"], model: "embedders/new" },
      expect.any(AbortSignal)
    )
  );
  await screen.findByText("req-7");
  expect(screen.getByText("Request ID")).toBeTruthy();
  expect(screen.getByRole("button", { name: "Copy response" })).toBeTruthy();
  // The address holds the request's choices, and never its JSON.
  const address = screen.getByTestId("address").textContent ?? "";
  expect(address).toContain("op=embeddings");
  expect(address).toContain("sample=embeddings");
  expect(address).not.toContain("body=");
  expect(address).not.toContain("Hello");
});

it("keeps an edited request out of the address when it runs", async () => {
  client.inference.models.mockResolvedValue({
    object: "list",
    data: [{ id: "embedders/new", task: "embed" }],
  });
  client.inference.invoke.mockResolvedValue(json({ data: [[0.1]] }));
  renderConsole(ROUTES, "/gateway?model=embedders%2Fnew");
  await waitFor(() => expect(operation()).toBe("embeddings"));
  fireEvent.change(request(), { target: { value: '{"input":["marker-gateway-secret"]}' } });
  fireEvent.click(run());
  await waitFor(() =>
    expect(client.inference.invoke).toHaveBeenCalledWith(
      "embeddings",
      { input: ["marker-gateway-secret"], model: "embedders/new" },
      expect.any(AbortSignal)
    )
  );
  const address = screen.getByTestId("address").textContent ?? "";
  expect(address).toContain("op=embeddings");
  expect(address).not.toContain("marker-gateway-secret");
  expect(address).not.toContain("body=");
});

it("opens an older address that holds a request's JSON, ignores it, and takes it out", async () => {
  client.inference.models.mockResolvedValue({
    object: "list",
    data: [{ id: "x", task: "generate" }],
  });
  renderConsole(ROUTES, "/gateway?op=chat/completions&body=%7B%22secret%22%3A1%7D&model=x");
  await waitFor(() => expect(client.inference.models).toHaveBeenCalled());
  await waitFor(() =>
    expect(screen.getByTestId("address").textContent ?? "").not.toContain("body=")
  );
  const address = screen.getByTestId("address").textContent ?? "";
  expect(address).toContain("op=chat");
  expect(address).toContain("model=x");
  expect(address).not.toContain("secret");
  expect(request().value).not.toContain("secret");
  expect(client.inference.invoke).not.toHaveBeenCalled();
});

it("shows a streamed response as it arrives", async () => {
  client.inference.models.mockResolvedValue({
    object: "list",
    data: [
      { id: "generators/chat", task: "generate", gateway_capabilities: { streaming: "supported" } },
    ],
  });
  const encoder = new TextEncoder();
  let push!: ReadableStreamDefaultController<Uint8Array>;
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      push = controller;
    },
  });
  client.inference.invoke.mockResolvedValue(
    new Response(body, { headers: { "content-type": "text/event-stream" } })
  );
  renderConsole(ROUTES, "/gateway?model=generators%2Fchat");
  await waitFor(() => expect(JSON.parse(request().value).stream).toBe(true));
  fireEvent.click(run());
  await waitFor(() => expect(client.inference.invoke).toHaveBeenCalled());
  await act(async () => push.enqueue(encoder.encode("data: first part\n\n")));
  await screen.findByText(/first part/);
  expect(screen.getByRole("button", { name: "Cancel request" })).toBeTruthy();
  // The parts are not read out as they arrive: the workbench's one region
  // announces the response once it is whole.
  const result = screen.getByRole("region", { name: "Response" });
  expect(screen.getByText(/first part/).closest("[aria-live]")).toBeNull();
  const regions = [...result.querySelectorAll('[role="status"]')];
  expect(regions.map((region) => region.getAttribute("data-slot"))).toEqual([
    "workbench-announcement",
  ]);
  await act(async () => {
    push.enqueue(encoder.encode("data: second part\n\n"));
    push.close();
  });
  await screen.findByText(/second part/);
  await waitFor(() => expect(screen.getByRole("button", { name: "Run request" })).toBeTruthy());
});

it("plays an audio response", async () => {
  client.inference.models.mockResolvedValue({
    object: "list",
    data: [{ id: "speakers/voice", task: "synthesize" }],
  });
  client.inference.invoke.mockResolvedValue(
    new Response(new Uint8Array([1, 2, 3]), { headers: { "content-type": "audio/mpeg" } })
  );
  renderConsole(ROUTES, "/gateway?model=speakers%2Fvoice");
  await waitFor(() => expect(operation()).toBe("synthesize"));
  fireEvent.click(run());
  await waitFor(() =>
    expect(document.querySelector('audio[aria-label="Audio response"]')).not.toBeNull()
  );
  expect(screen.getByText("3 B")).toBeTruthy();
});

it("shows the server's message under a failure", async () => {
  client.inference.models.mockResolvedValue({ object: "list", data: [] });
  client.inference.invoke.mockResolvedValue(
    new Response(JSON.stringify({ error: { message: "unknown model nothing/here" } }), {
      status: 404,
      headers: { "x-request-id": "req-9" },
    })
  );
  renderConsole(ROUTES, "/gateway?model=nothing%2Fhere");
  await waitFor(() => expect(client.inference.models).toHaveBeenCalled());
  await waitFor(() => expect((run() as HTMLButtonElement).disabled).toBe(false));
  fireEvent.click(run());
  await screen.findByText(
    "The server has no model with this ID for this operation. Check the model's ID."
  );
  expect(screen.getByText(/unknown model nothing\/here/)).toBeTruthy();
  expect(screen.getByRole("group", { name: "The server's message" }).textContent).toContain(
    "Request ID req-9"
  );
});

it("keeps an edited request in memory while the page is open, and never in the browser's storage", async () => {
  // A console that knows who is signed in keeps other drafts in the browser's storage.
  setDraftOwner("/db/v1", "nobody");
  client.inference.models.mockResolvedValue({
    object: "list",
    data: [{ id: "generators/chat", task: "generate" }],
  });
  const body = JSON.stringify({
    messages: [{ role: "user", content: "hello" }],
    api_key: "marker-gateway-key",
  });
  const first = renderConsole(ROUTES, "/gateway?model=generators%2Fchat");
  await waitFor(() => expect(operation()).toBe("chat/completions"));
  fireEvent.change(request(), { target: { value: body } });
  await waitFor(() => expect(request().value).toBe(body));
  const stored = () =>
    [localStorage, sessionStorage].flatMap((storage) =>
      Object.keys(storage).map((key) => `${key}=${storage.getItem(key)}`)
    );
  expect(stored().join("\n")).not.toContain("marker-gateway-key");

  // Leaving the page and coming back in the same visit finds the request.
  first.unmount();
  renderConsole(ROUTES, "/gateway?model=generators%2Fchat");
  await waitFor(() => expect(request().value).toBe(body));
  cleanup();

  // Loading the page again lets it go.
  resetDraftsForTest();
  setDraftOwner("/db/v1", "nobody");
  renderConsole(ROUTES, "/gateway?model=generators%2Fchat");
  await waitFor(() => expect(operation()).toBe("chat/completions"));
  expect(request().value).not.toContain("marker-gateway-key");
  expect(stored().join("\n")).not.toContain("marker-gateway-key");
});

it("keeps an edited request when the list of models arrives", async () => {
  const pending = deferred<unknown>();
  client.inference.models.mockReturnValue(pending.promise);
  renderConsole(ROUTES, "/gateway?model=generators%2Fchat");
  const custom = JSON.stringify({ messages: [{ role: "user", content: "The actual prompt" }] });
  fireEvent.change(request(), { target: { value: custom } });
  await act(async () =>
    pending.resolve({
      object: "list",
      data: [
        { id: "generators/chat", task: "embed", gateway_capabilities: { streaming: "supported" } },
      ],
    })
  );
  await waitFor(() =>
    expect(document.querySelector('option[value="generators/chat"]')).not.toBeNull()
  );
  expect(request().value).toBe(custom);
  expect(operation()).toBe("chat/completions");
});

it("applies the list of models to the model the form holds when it arrives", async () => {
  const pending = deferred<unknown>();
  client.inference.models.mockReturnValue(pending.promise);
  renderConsole(ROUTES, "/gateway?model=generators%2Fchat");
  fireEvent.change(screen.getByLabelText("Model"), { target: { value: "embedders/current" } });
  await act(async () =>
    pending.resolve({
      object: "list",
      data: [
        { id: "generators/chat", task: "generate" },
        { id: "embedders/current", task: "embed" },
      ],
    })
  );
  expect((screen.getByLabelText("Model") as HTMLInputElement).value).toBe("embedders/current");
  await waitFor(() => expect(operation()).toBe("embeddings"));
});

it("starts a fresh form, and stops the running request, at another model's address", async () => {
  client.inference.models.mockResolvedValue({
    object: "list",
    data: [
      { id: "generators/old", task: "generate" },
      { id: "embedders/new", task: "embed" },
    ],
  });
  let signal: AbortSignal | undefined;
  client.inference.invoke.mockImplementation(
    (_operation: string, _body: unknown, given: AbortSignal) => {
      signal = given;
      return new Promise(() => {});
    }
  );
  renderConsole(ROUTES, "/gateway?model=generators%2Fold");
  await waitFor(() => expect(operation()).toBe("chat/completions"));
  fireEvent.change(request(), { target: { value: '{"messages":[]}' } });
  fireEvent.click(run());
  await waitFor(() => expect(signal).toBeDefined());
  fireEvent.click(screen.getByText("Next model"));
  await waitFor(() => expect(operation()).toBe("embeddings"));
  expect(signal?.aborted).toBe(true);
  expect((screen.getByLabelText("Model") as HTMLInputElement).value).toBe("embedders/new");
  expect(JSON.parse(request().value)).toEqual({ input: ["Hello world"] });
});

it("a model change stops the running request", async () => {
  client.inference.models.mockResolvedValue({ object: "list", data: [] });
  let signal: AbortSignal | undefined;
  client.inference.invoke.mockImplementation(
    (_operation: string, _body: unknown, given: AbortSignal) => {
      signal = given;
      return new Promise(() => {});
    }
  );
  renderConsole(ROUTES, "/gateway?model=generators%2Fold");
  await waitFor(() => expect((run() as HTMLButtonElement).disabled).toBe(false));
  fireEvent.click(run());
  await waitFor(() => expect(signal).toBeDefined());
  fireEvent.change(screen.getByLabelText("Model"), { target: { value: "generators/other" } });
  expect(signal?.aborted).toBe(true);
});

it("shows one sentence and the installed models in place of the request when public inference is off", async () => {
  client.inference.models.mockResolvedValue({
    object: "list",
    public_inference_enabled: false,
    data: [
      { id: "acme/demo", task: "generate", invocable: false },
      { id: "acme/embed", invocable: false },
    ],
  });
  renderConsole(ROUTES, "/gateway");
  await screen.findByText(/public inference is turned off/);
  const table = screen.getByRole("table", { name: "Installed models" });
  expect(within(table).getByText("acme/demo")).toBeTruthy();
  expect(within(table).getByText("generate")).toBeTruthy();
  expect(within(table).getByText("acme/embed")).toBeTruthy();
  expect(screen.queryByRole("button", { name: "Run request" })).toBeNull();
  expect(screen.queryByLabelText("Model")).toBeNull();
  expect(client.inference.invoke).not.toHaveBeenCalled();
});
