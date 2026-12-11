import { AntflyClient } from "@antfly/sdk";
import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { renderConsole } from "@/test-support/console";
import { fakeTablesServer } from "@/test-support/fake-tables";
import { AddDocumentPage } from "./AddDocumentPage";
import { UploadDocumentsPage } from "./UploadDocumentsPage";

const auth = vi.hoisted(() => ({ write: true }));
vi.mock("@/hooks/use-auth", () => ({
  useAuth: () => ({
    hasPermission: (_resource: string, _resourceType: string, type: string) =>
      type === "read" || auth.write,
    credentials: null,
  }),
}));
const client = vi.hoisted(() => ({ current: null as unknown }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({ apiUrl: "/db/v1" }),
  useApi: () => client.current,
}));
const toast = vi.hoisted(() => ({ success: vi.fn(), error: vi.fn() }));
vi.mock("@antfly/design-system", async (original) => ({
  ...(await original<typeof import("@antfly/design-system")>()),
  toast,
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

beforeEach(() => {
  auth.write = true;
  client.current = new AntflyClient({ baseUrl: "http://antfly.test/db/v1" });
  toast.success.mockClear();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const ROUTES = {
  "/tables/:tableName/documents/upload": <UploadDocumentsPage />,
  "/tables/:tableName/documents/new": <AddDocumentPage />,
};

const ARTICLES = {
  schema: {
    version: 1,
    default_type: "article",
    document_schemas: {
      article: {
        schema: {
          type: "object",
          properties: {
            title: { type: "string" },
            words: { type: "integer" },
            published: { type: "boolean" },
          },
        },
      },
      note: { schema: { type: "object", properties: { text: { type: "string" } } } },
    },
  },
};

/** A server that takes documents, and remembers every batch it was sent. */
function serverWithBatches(tables: Parameters<typeof fakeTablesServer>[0]) {
  const server = fakeTablesServer(tables);
  const batches: Array<Record<string, unknown>> = [];
  let refuse: number | null = null;
  server.override((request) => {
    if (request.method !== "POST" || !request.path.endsWith("/batch")) return undefined;
    if (refuse !== null) return { status: refuse, body: { error: "refused" } };
    const inserts = (request.body as { inserts: Record<string, unknown> }).inserts;
    batches.push(inserts);
    return {
      status: 201,
      body: { status: "committed", inserted: Object.keys(inserts).length, deleted: 0 },
    };
  });
  return {
    server,
    batches,
    refuseWith: (status: number | null) => {
      refuse = status;
    },
  };
}

function chooseFile(text: string, name = "articles.jsonl") {
  const file = new File([text], name, { type: "application/x-ndjson" });
  // jsdom's File has no text() in every version.
  Object.defineProperty(file, "text", { value: async () => text });
  fireEvent.change(screen.getByLabelText("Newline-delimited JSON file"), {
    target: { files: [file] },
  });
}

describe("Upload documents", () => {
  it("uploads the documents of a file under keys made from a template, and links to Search", async () => {
    const { batches } = serverWithBatches({ orders: {} });
    renderConsole(ROUTES, "/tables/orders/documents/upload");

    const upload = await screen.findByRole("button", { name: "Upload documents" });
    expect(upload).toHaveProperty("disabled", true);
    expect(screen.getByText("Choose a file.")).toBeTruthy();
    expect(screen.getByText("A file can be up to 32 MB.")).toBeTruthy();
    expect(screen.getByRole("link", { name: "Cancel" }).getAttribute("href")).toBe(
      "/tables/orders"
    );

    chooseFile('{"category":"a","slug":"one"}\n{"category":"b","slug":"two"}\n');
    expect(await screen.findByText("2 documents in articles.jsonl")).toBeTruthy();
    expect(screen.getByText("Enter the field or the template each key is made from.")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Add field category" }));
    fireEvent.change(screen.getByLabelText("Key field or template"), {
      target: { value: "{{category}}-{{slug}}" },
    });
    expect(screen.getByText("a-one")).toBeTruthy();
    expect(upload).toHaveProperty("disabled", false);
    fireEvent.click(upload);

    expect(await screen.findByText("2 documents were added to orders.")).toBeTruthy();
    expect(batches).toEqual([
      { "a-one": { category: "a", slug: "one" }, "b-two": { category: "b", slug: "two" } },
    ]);
    expect(screen.getByRole("link", { name: "Search documents" }).getAttribute("href")).toBe(
      "/tables/orders/search"
    );
  });

  it("says what is wrong with a file, and with a key a document has no value for", async () => {
    serverWithBatches({ orders: {} });
    renderConsole(ROUTES, "/tables/orders/documents/upload");
    await screen.findByRole("button", { name: "Upload documents" });

    chooseFile('{"id":1}\nnot json');
    expect((await screen.findAllByText("Line 2 is not valid JSON.")).length).toBeGreaterThan(0);

    chooseFile('{"id":1}\n{"name":"x"}');
    await screen.findByText("2 documents in articles.jsonl");
    fireEvent.change(screen.getByLabelText("Key field or template"), { target: { value: "id" } });
    expect(
      screen.getAllByText('Document 2: A document has no value in the field "id".').length
    ).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Upload documents" })).toHaveProperty(
      "disabled",
      true
    );
  });

  it("starts from the key field of the default document type", async () => {
    serverWithBatches({
      orders: {
        schema: {
          default_type: "order",
          document_schemas: { order: { key: "order_id", schema: { type: "object" } } },
        },
      },
    });
    renderConsole(ROUTES, "/tables/orders/documents/upload");
    await screen.findByRole("button", { name: "Upload documents" });
    expect((screen.getByLabelText("Key field or template") as HTMLInputElement).value).toBe(
      "order_id"
    );
  });

  it("says how many documents were sent when the upload fails", async () => {
    const { refuseWith } = serverWithBatches({ orders: {} });
    refuseWith(400);
    renderConsole(ROUTES, "/tables/orders/documents/upload");
    await screen.findByRole("button", { name: "Upload documents" });
    chooseFile('{"id":"a"}');
    await screen.findByText("1 document in articles.jsonl");
    fireEvent.change(screen.getByLabelText("Key field or template"), { target: { value: "id" } });
    fireEvent.click(screen.getByRole("button", { name: "Upload documents" }));

    expect(
      await screen.findByText(
        "The server did not accept these documents. Check that they fit the table's schema."
      )
    ).toBeTruthy();
    expect(screen.getByText("No documents were added.")).toBeTruthy();
  });

  it("shows the button disabled, with who can use it, to a person who may not write to the table", async () => {
    auth.write = false;
    serverWithBatches({ orders: {} });
    renderConsole(ROUTES, "/tables/orders/documents/upload");
    expect(await screen.findByRole("button", { name: "Upload documents" })).toHaveProperty(
      "disabled",
      true
    );
    expect(
      screen.getByText(
        "Only a person with the Write permission on this table can add documents to it."
      )
    ).toBeTruthy();
  });

  it("says Table not found under a table the instance does not have", async () => {
    serverWithBatches({});
    renderConsole(ROUTES, "/tables/missing/documents/upload");
    expect(await screen.findByRole("heading", { name: "Table not found" })).toBeTruthy();
  });
});

describe("Add document", () => {
  it("adds a document from the fields of its type, then clears the form", async () => {
    const { batches } = serverWithBatches({ orders: ARTICLES });
    renderConsole(ROUTES, "/tables/orders/documents/new");

    const add = await screen.findByRole("button", { name: "Add document" });
    expect(add).toHaveProperty("disabled", true);
    expect(screen.getByText("Enter the document key.")).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "a-1" } });
    fireEvent.change(screen.getByLabelText("title"), { target: { value: "Rivers" } });
    fireEvent.change(screen.getByLabelText("words"), { target: { value: "120" } });
    fireEvent.click(screen.getByLabelText("published"));
    fireEvent.click(add);

    await waitFor(() => expect(toast.success).toHaveBeenCalledWith("Document added"));
    expect(batches).toEqual([{ "a-1": { title: "Rivers", words: 120, published: true } }]);
    expect((screen.getByLabelText("Document key") as HTMLInputElement).value).toBe("");
    expect((screen.getByLabelText("title") as HTMLInputElement).value).toBe("");
  });

  it("holds the button while a field cannot be used", async () => {
    serverWithBatches({ orders: ARTICLES });
    renderConsole(ROUTES, "/tables/orders/documents/new");
    await screen.findByRole("button", { name: "Add document" });
    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "a-1" } });
    fireEvent.change(screen.getByLabelText("words"), { target: { value: "many" } });
    expect(screen.getAllByText('Enter a whole number in "words".').length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Add document" })).toHaveProperty("disabled", true);
  });

  it("shows the same document as JSON, and refuses to switch back with a field the form lacks", async () => {
    const { batches } = serverWithBatches({ orders: ARTICLES });
    renderConsole(ROUTES, "/tables/orders/documents/new");
    await screen.findByRole("button", { name: "Add document" });
    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "a-2" } });
    fireEvent.change(screen.getByLabelText("title"), { target: { value: "Rivers" } });

    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    const editor = screen.getByLabelText("Document as JSON") as HTMLTextAreaElement;
    expect(JSON.parse(editor.value)).toEqual({ title: "Rivers", published: false });

    fireEvent.change(editor, { target: { value: '{"title":"Rivers","subtitle":"x"}' } });
    fireEvent.click(screen.getByRole("switch", { name: "Edit as JSON" }));
    expect(screen.getByRole("alert").textContent).toMatch(/no field for "subtitle"/);
    expect(screen.getByLabelText("Document as JSON")).toBeTruthy();

    fireEvent.click(screen.getByRole("button", { name: "Add document" }));
    await waitFor(() => expect(batches).toHaveLength(1));
    expect(batches[0]).toEqual({ "a-2": { title: "Rivers", subtitle: "x" } });
  });

  it("names the type of a document that is not of the default type", async () => {
    const { batches } = serverWithBatches({ orders: ARTICLES });
    renderConsole(ROUTES, "/tables/orders/documents/new");
    await screen.findByRole("button", { name: "Add document" });
    fireEvent.click(screen.getByRole("combobox", { name: "Document type" }));
    fireEvent.click(await screen.findByRole("option", { name: "note" }));
    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "n-1" } });
    fireEvent.change(screen.getByLabelText("text"), { target: { value: "hello" } });
    fireEvent.click(screen.getByRole("button", { name: "Add document" }));
    await waitFor(() => expect(batches).toHaveLength(1));
    expect(batches[0]).toEqual({ "n-1": { _type: "note", text: "hello" } });
  });

  it("shows the JSON editor alone for a table with no schema", async () => {
    const { batches } = serverWithBatches({ orders: {} });
    renderConsole(ROUTES, "/tables/orders/documents/new");
    await screen.findByRole("button", { name: "Add document" });
    expect(screen.queryByRole("switch", { name: "Edit as JSON" })).toBeNull();
    expect(screen.queryByLabelText("Document type")).toBeNull();
    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "k" } });
    fireEvent.change(screen.getByLabelText("Document as JSON"), { target: { value: "[" } });
    expect(screen.getAllByText("This is not valid JSON.").length).toBeGreaterThan(0);
    fireEvent.change(screen.getByLabelText("Document as JSON"), {
      target: { value: '{"a":1}' },
    });
    fireEvent.click(screen.getByRole("button", { name: "Add document" }));
    await waitFor(() => expect(batches).toEqual([{ k: { a: 1 } }]));
  });

  it("says why a document was refused, and keeps the form", async () => {
    const { refuseWith } = serverWithBatches({ orders: ARTICLES });
    refuseWith(403);
    renderConsole(ROUTES, "/tables/orders/documents/new");
    await screen.findByRole("button", { name: "Add document" });
    fireEvent.change(screen.getByLabelText("Document key"), { target: { value: "a-1" } });
    fireEvent.click(screen.getByRole("button", { name: "Add document" }));
    expect(
      await screen.findByText(
        "Your account is not allowed to do this. Ask an administrator to review your permissions."
      )
    ).toBeTruthy();
    expect((screen.getByLabelText("Document key") as HTMLInputElement).value).toBe("a-1");
  });
});
