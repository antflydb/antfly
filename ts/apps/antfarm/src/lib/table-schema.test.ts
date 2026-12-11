import { describe, expect, it } from "vitest";
import {
  addDetectedFields,
  documentsFromText,
  emptySchemaForm,
  newDocumentType,
  newField,
  parseSchemaJson,
  schemaFieldNames,
  schemaFormError,
  schemaFormFromSchema,
  schemaFromForm,
  searchableTogether,
} from "./table-schema";

const SCHEMA = {
  version: 4,
  default_type: "article",
  enforce_types: true,
  document_schemas: {
    article: {
      description: "A published article.",
      schema: {
        type: "object",
        additionalProperties: true,
        "x-antfly-include-in-all": ["title"],
        properties: {
          title: { type: "string", "x-antfly-index": true, "x-antfly-types": ["text"] },
          views: { type: "number", description: "Times read.", minimum: 0 },
          raw: { type: "object", "x-antfly-index": false },
        },
      },
    },
  },
};

function formOf(schema: unknown) {
  const read = schemaFormFromSchema(schema);
  if (!read.form) throw new Error(read.refused);
  return read.form;
}

describe("a schema as a form", () => {
  it("holds the document types and their fields", () => {
    const form = formOf(SCHEMA);
    expect(form.defaultType).toBe("article");
    expect(form.types.map((type) => type.name)).toEqual(["article"]);
    const [article] = form.types;
    expect(article?.searchedTogether).toEqual(["title"]);
    expect(
      article?.fields.map(({ name, type, indexed, indexTypes }) => ({
        name,
        type,
        indexed,
        indexTypes,
      }))
    ).toEqual([
      { name: "title", type: "string", indexed: true, indexTypes: ["text"] },
      { name: "views", type: "number", indexed: true, indexTypes: [] },
      { name: "raw", type: "object", indexed: false, indexTypes: [] },
    ]);
  });

  it("gives back the same schema, with what it has no input for, and without the version", () => {
    const { version: _version, ...rest } = SCHEMA;
    expect(schemaFromForm(formOf(SCHEMA))).toEqual(rest);
  });

  it("carries through a schema with no fields of its own", () => {
    const dynamic = {
      default_type: "doc",
      document_schemas: {
        doc: { schema: { type: "object", "x-antfly-dynamic-indexing": { mode: "infer_types" } } },
      },
    };
    expect(schemaFromForm(formOf(dynamic))).toEqual(dynamic);
  });

  it("starts empty for a table without a schema", () => {
    expect(formOf(null)).toEqual(emptySchemaForm());
    expect(schemaFromForm(emptySchemaForm())).toEqual({ document_schemas: {} });
  });

  it("leaves out rows without a name, and index types of a field that is not indexed", () => {
    const form = emptySchemaForm();
    const type = newDocumentType("note");
    type.fields = [
      newField({ name: "body", indexTypes: ["text"] }),
      newField({ name: "" }),
      newField({ name: "blob", indexed: false, indexTypes: ["text"] }),
    ];
    form.types = [type, newDocumentType("")];
    expect(schemaFromForm(form)).toEqual({
      document_schemas: {
        note: {
          schema: {
            type: "object",
            properties: {
              body: { type: "string", "x-antfly-index": true, "x-antfly-types": ["text"] },
              blob: { type: "string", "x-antfly-index": false },
            },
          },
        },
      },
    });
  });

  it("refuses a schema it cannot show, with the reason", () => {
    expect(schemaFormFromSchema([]).refused).toBe("A schema is one JSON object.");
    expect(schemaFormFromSchema({ document_schemas: [] }).refused).toContain("document_schemas");
    expect(
      schemaFormFromSchema({
        document_schemas: { a: { schema: { properties: { tags: { type: ["string", "null"] } } } } },
      }).refused
    ).toContain('the field "tags" of "a"');
  });
});

describe("what is wrong with a form", () => {
  it("is nothing for a form that can be saved", () => {
    expect(schemaFormError(formOf(SCHEMA))).toBeNull();
    expect(schemaFormError(emptySchemaForm())).toBeNull();
  });

  it("names a missing or repeated name, a reserved name and an unknown default", () => {
    const form = emptySchemaForm();
    form.types = [newDocumentType("")];
    expect(schemaFormError(form)).toContain("every document type");

    const twice = newDocumentType("a");
    form.types = [twice, newDocumentType("a")];
    expect(schemaFormError(form)).toContain('Two document types are named "a"');

    const type = newDocumentType("a");
    type.fields = [newField({ name: "_id" })];
    form.types = [type];
    expect(schemaFormError(form)).toContain('cannot be named "_id"');

    type.fields = [newField({ name: "x" }), newField({ name: "x" })];
    expect(schemaFormError(form)).toContain('Two fields of "a" are named "x"');

    type.fields = [];
    form.defaultType = "gone";
    expect(schemaFormError(form)).toContain('"gone" is not one of the document types');
  });
});

describe("a schema as JSON", () => {
  it("takes one JSON object, without its version", () => {
    expect(parseSchemaJson('{"version":3,"document_schemas":{}}').schema).toEqual({
      document_schemas: {},
    });
    expect(parseSchemaJson("{").error).toContain("not valid JSON");
    expect(parseSchemaJson("[]").error).toBe("A schema is one JSON object.");
  });
});

describe("the fields of a schema", () => {
  it("lists every field name once, in order", () => {
    expect(schemaFieldNames(SCHEMA)).toEqual(["raw", "title", "views"]);
    expect(schemaFieldNames(null)).toEqual([]);
  });

  it("offers the fields indexed as text to be searched together", () => {
    const [article] = formOf(SCHEMA).types;
    expect(article && searchableTogether(article)).toEqual(["title"]);
  });
});

describe("detecting fields from documents", () => {
  it("reads one object, an array, or one object to a line", () => {
    expect(documentsFromText('{"a":1}')).toEqual([{ a: 1 }]);
    expect(documentsFromText('[{"a":1},{"b":2}]')).toEqual([{ a: 1 }, { b: 2 }]);
    expect(documentsFromText('{"a":1}\n{"b":2}\n')).toEqual([{ a: 1 }, { b: 2 }]);
    expect(documentsFromText("not json")).toBeNull();
    expect(documentsFromText("  ")).toBeNull();
    expect(documentsFromText("[1,2]")).toBeNull();
  });

  it("adds the types and fields it finds, and leaves the ones the form has", () => {
    const form = emptySchemaForm();
    const article = newDocumentType("article");
    article.fields = [newField({ name: "title", type: "string", indexTypes: ["keyword"] })];
    form.types = [article];

    const detected = addDetectedFields(form, [
      { _type: "article", _id: "1", title: "a", views: 3, published: "2024-01-09T10:00:00Z" },
      { _type: "article", title: "b", body: "<p>text</p>", tags: ["x"], live: true },
      { name: "no type" },
    ]);

    expect(detected.added).toBe(6);
    const types = detected.form.types;
    expect(types.map((type) => type.name)).toEqual(["article", "default"]);
    const fields = Object.fromEntries(
      (types[0]?.fields ?? []).map((field) => [field.name, [field.type, field.indexTypes]])
    );
    expect(fields).toEqual({
      title: ["string", ["keyword"]],
      views: ["number", ["numeric"]],
      published: ["string", ["datetime"]],
      body: ["string", ["html"]],
      tags: ["array", ["keyword"]],
      live: ["boolean", []],
    });
    expect(types[1]?.fields.map((field) => field.name)).toEqual(["name"]);
    // The form given is not changed.
    expect(form.types[0]?.fields).toHaveLength(1);
  });
});
