import { describe, expect, it } from "vitest";
import {
  defaultKeyField,
  documentErrorMessage,
  documentFields,
  documentFromForm,
  documentKey,
  emptyDocumentForm,
  formFromDocument,
  keyDocuments,
  parseDocumentJson,
  parseDocuments,
  previewDocuments,
  typedDocument,
} from "./documents";

const SCHEMA = {
  default_type: "article",
  document_schemas: {
    article: {
      key: "slug",
      schema: {
        type: "object",
        properties: {
          title: { type: "string", description: "The headline." },
          words: { type: "integer" },
          score: { type: "number" },
          published: { type: "boolean" },
          tags: { type: "array" },
          author: { type: "object" },
        },
      },
    },
    note: { schema: { type: "object" } },
  },
} as never;

describe("reading a file of documents", () => {
  it("reads one document from each line that is not blank", () => {
    expect(parseDocuments('{"id":1}\n\n{"id":2}\n')).toEqual({
      documents: [{ id: 1 }, { id: 2 }],
      error: null,
    });
  });

  it("names the first line that is not a JSON object", () => {
    expect(parseDocuments('{"id":1}\nnope').error).toBe("Line 2 is not valid JSON.");
    expect(parseDocuments("[1]").error).toBe("Line 1 is not a JSON object.");
    expect(parseDocuments(" \n").error).toBe("This file holds no documents.");
  });

  it("previews the first three documents", () => {
    const preview = previewDocuments([{ a: 1 }, { a: 2 }, { a: 3 }, { a: 4 }]);
    expect(preview).toContain('"a": 3');
    expect(preview).not.toContain('"a": 4');
  });
});

describe("making a key", () => {
  it("takes the value of one field", () => {
    expect(documentKey("id", { id: 7 })).toEqual({ key: "7" });
    expect(documentKey("id", { name: "x" }).error).toBe(
      'A document has no value in the field "id".'
    );
  });

  it("fills a template from several fields", () => {
    expect(documentKey("{{category}}-{{ slug }}", { category: "a", slug: "b" })).toEqual({
      key: "a-b",
    });
    expect(documentKey("{{category}}-{{slug}}", { category: "a" }).error).toBe(
      'A document has no value in the field "slug".'
    );
    expect(documentKey("{{category", { category: "a" }).error).toMatch(/not closed/);
  });

  it("keys every document, and names the one a key cannot be made for", () => {
    expect(keyDocuments("id", [{ id: "a" }, { id: "b" }]).inserts).toEqual([
      ["a", { id: "a" }],
      ["b", { id: "b" }],
    ]);
    expect(keyDocuments("id", [{ id: "a" }, {}]).error).toBe(
      'Document 2: A document has no value in the field "id".'
    );
    // Two documents with one key keep the later one.
    expect(
      keyDocuments("id", [
        { id: "a", n: 1 },
        { id: "a", n: 2 },
      ]).inserts
    ).toEqual([["a", { id: "a", n: 2 }]]);
  });

  it("starts from the key field of the default document type", () => {
    expect(defaultKeyField(SCHEMA)).toBe("slug");
    expect(defaultKeyField(undefined)).toBe("");
  });
});

describe("the form of Add document", () => {
  const fields = documentFields(SCHEMA, "article");

  it("has one field for each field of the type", () => {
    expect(fields.map((field) => field.name)).toEqual([
      "title",
      "words",
      "score",
      "published",
      "tags",
      "author",
    ]);
    expect(fields[0]?.description).toBe("The headline.");
    expect(documentFields(SCHEMA, "note")).toEqual([]);
  });

  it("makes a document of what is filled in, and leaves out what is empty", () => {
    const values = {
      ...emptyDocumentForm(fields),
      title: "Rivers",
      words: "120",
      tags: '["water"]',
    };
    expect(documentFromForm(fields, values).document).toEqual({
      title: "Rivers",
      words: 120,
      published: false,
      tags: ["water"],
    });
  });

  it("says which field cannot be used", () => {
    const empty = emptyDocumentForm(fields);
    expect(documentFromForm(fields, { ...empty, words: "1.5" }).error).toBe(
      'Enter a whole number in "words".'
    );
    expect(documentFromForm(fields, { ...empty, score: "high" }).error).toBe(
      'Enter a number in "score".'
    );
    expect(documentFromForm(fields, { ...empty, tags: "{}" }).error).toBe(
      'Enter a JSON array in "tags".'
    );
    expect(documentFromForm(fields, { ...empty, author: "{" }).error).toBe(
      'Enter valid JSON in "author".'
    );
  });

  it("shows a document written as JSON, and refuses one it has no fields for", () => {
    expect(formFromDocument(fields, { title: "Rivers", published: true }).values).toMatchObject({
      title: "Rivers",
      published: "true",
      words: "",
    });
    expect(formFromDocument(fields, { subtitle: "x" }).refused).toMatch(/no field for "subtitle"/);
    expect(formFromDocument(fields, { words: "many" }).refused).toMatch(/value of "words"/);
  });

  it("reads a document typed as JSON", () => {
    expect(parseDocumentJson('{"a":1}')).toEqual({ document: { a: 1 } });
    expect(parseDocumentJson("[]").error).toBe("A document is one JSON object.");
    expect(parseDocumentJson("{").error).toBe("This is not valid JSON.");
  });

  it("names the type of a document that is not of the default type", () => {
    expect(typedDocument({ a: 1 }, "article", SCHEMA)).toEqual({ a: 1 });
    expect(typedDocument({ a: 1 }, "note", SCHEMA)).toEqual({ _type: "note", a: 1 });
  });
});

describe("documentErrorMessage", () => {
  it("chooses a sentence by status and never shows the server's text", () => {
    expect(documentErrorMessage("add", { status: 400, message: "bad stuff" })).toBe(
      "The server did not accept this document. Check that it fits the table's schema."
    );
    expect(documentErrorMessage("upload", { status: 413 })).toMatch(/smaller file/);
    expect(documentErrorMessage("upload", { status: 403 })).toMatch(/not allowed/);
    expect(documentErrorMessage("add", new Error("boom"))).toBe(
      "The document could not be added. Try again in a moment."
    );
  });
});
