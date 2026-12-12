import { describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  cypherPatterns,
  definitionOfForm,
  definitionOfJson,
  draftOfForm,
  emptyGraphForm,
  formOfDefinition,
  formOfJson,
  type GraphDefinition,
  graphErrorMessage,
  graphNameError,
  graphPath,
  graphQueryPath,
  graphSettingsPath,
  labelTable,
  labelTableLink,
  newRelationshipRow,
} from "./graphs";

const DEFINITION: GraphDefinition = {
  labels: [
    { name: "Paper", table: "papers" },
    {
      name: "Person",
      table: { table: "people", database: "research", namespace: "public" },
      where: { kind: "person" },
    },
  ],
  relationships: [
    {
      name: "WROTE",
      index: "authors",
      source_label: "Person",
      target_label: "Paper",
      stored_type: "wrote",
    },
  ],
};

describe("a graph's addresses", () => {
  it("encode the name", () => {
    expect(graphPath("my graph")).toBe("/graphs/my%20graph");
    expect(graphSettingsPath("g")).toBe("/graphs/g/settings");
    expect(graphQueryPath("g")).toBe("/graph-query?graph=g");
    expect(graphQueryPath()).toBe("/graph-query");
  });
});

describe("how a graph reads", () => {
  it("names a label's table, with its database and namespace when it has them", () => {
    expect(labelTable(DEFINITION.labels[0] as never)).toBe("papers");
    expect(labelTable(DEFINITION.labels[1] as never)).toBe("research.public.people");
    expect(labelTableLink(DEFINITION.labels[0] as never)).toBe("papers");
    expect(labelTableLink(DEFINITION.labels[1] as never)).toBeNull();
  });

  it("writes the patterns the definition allows as Cypher", () => {
    expect(cypherPatterns(DEFINITION)).toBe("(:`Person`)-[:`WROTE`]->(:`Paper`)");
    expect(cypherPatterns({ labels: [{ name: "A`b", table: "t" }] })).toBe("(:`A``b`)");
  });
});

describe("the definition form", () => {
  it("goes to a form and back to the same definition", () => {
    const form = formOfDefinition(DEFINITION);
    expect(form.labels[1]).toMatchObject({
      name: "Person",
      table: "people",
      database: "research",
      namespace: "public",
    });
    expect(definitionOfForm(form)).toEqual({ definition: DEFINITION, problem: null });
  });

  it("says what a form still needs", () => {
    const form = emptyGraphForm();
    expect(definitionOfForm(form).problem).toBe("Enter the document table of Document.");
    const label = { ...(form.labels[0] as never as object), table: "docs" } as never;
    expect(definitionOfForm({ ...form, labels: [label] }).problem).toBeNull();
    expect(definitionOfForm({ labels: [label, label], relationships: [] }).problem).toBe(
      "Give every node label a name of its own."
    );
    expect(
      definitionOfForm({
        labels: [{ ...(label as object), filter: "[1]" } as never],
        relationships: [],
      }).problem
    ).toBe("The filter of Document must be a JSON object.");
    const edge = { ...newRelationshipRow(), name: "LINKS", index: "links", storedType: "links" };
    expect(definitionOfForm({ labels: [label], relationships: [edge] }).problem).toBe(
      "Choose the source label and the target label of LINKS."
    );
    const whole = { ...edge, sourceLabel: "Document", targetLabel: "Document" };
    expect(definitionOfForm({ labels: [label], relationships: [whole, whole] }).problem).toBe(
      "Give every relationship type a name of its own."
    );
  });

  it("drafts JSON from an incomplete form, and reads JSON back into the form", () => {
    const draft = draftOfForm(emptyGraphForm());
    expect(draft).toEqual({ labels: [{ name: "Document", table: "" }], relationships: [] });
    const back = formOfJson(JSON.stringify(DEFINITION));
    expect(back.refused).toBeNull();
    expect(back.form?.relationships[0]?.storedType).toBe("wrote");
  });

  it("refuses to show JSON the form has no fields for, and JSON that is no definition", () => {
    const extra = { labels: [{ name: "A", table: "t", key_property: "id" }] };
    expect(formOfJson(JSON.stringify(extra)).form).not.toBeNull();
    const nested = {
      labels: [{ name: "A", table: { table: "t", database: "d", namespace: "n", branch: "b" } }],
    };
    expect(formOfJson(JSON.stringify(nested)).refused).toContain("no fields");
    expect(formOfJson("{").refused).toBe("This is not JSON.");
    expect(definitionOfJson('{"labels":[]}').problem).toContain('"labels"');
    expect(definitionOfJson(JSON.stringify(DEFINITION)).definition).toEqual(DEFINITION);
  });
});

describe("the name of a new graph", () => {
  it("is letters, numbers, dashes and underscores, and not an address", () => {
    expect(graphNameError("")).toBe("Enter a graph name.");
    expect(graphNameError("my graph")).toContain("letters");
    expect(graphNameError("new")).toContain("cannot be named");
    expect(graphNameError("citations_2")).toBeNull();
  });
});

describe("what the pages say when a request about graphs fails", () => {
  it("chooses the sentence by status and never shows the server's text", () => {
    expect(graphErrorMessage("create", new ApiRequestError("x", 409))).toContain("already has");
    expect(graphErrorMessage("save", new ApiRequestError("x", 409))).toContain("changed elsewhere");
    expect(
      graphErrorMessage("create", new ApiRequestError("x", 400, { error: "no index foo" }))
    ).not.toContain("foo");
    expect(graphErrorMessage("check", new ApiRequestError("x", 409))).toContain(
      "cannot be queried now"
    );
    expect(graphErrorMessage("load", new ApiRequestError("x", 403))).toContain("not allowed");
    expect(graphErrorMessage("drop", new ApiRequestError("x", 500))).toContain(
      "could not be dropped"
    );
  });
});
