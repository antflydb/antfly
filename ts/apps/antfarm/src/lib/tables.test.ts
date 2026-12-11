import { describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  CREATE_TABLE_PATH,
  changeTableUnavailable,
  createTableUnavailable,
  type Table,
  tableErrorMessage,
  tableIndexSummary,
  tableNameError,
  tablePath,
  tableRebuilding,
  tableRetrieval,
  tableSchemaSummary,
  tableSettingsPath,
  tableShardCount,
  tableSize,
  tableStatus,
  tableStatusRank,
} from "./tables";

function table(values: Record<string, unknown> = {}): Table {
  return {
    name: "docs",
    indexes: { full_text_index_v0: { name: "full_text_index_v0", type: "full_text" } },
    shards: { a: {} },
    storage_status: { empty: false, disk_usage: 2048 },
    ...values,
  } as unknown as Table;
}

describe("table addresses", () => {
  it("puts a table's pages under its name", () => {
    expect(CREATE_TABLE_PATH).toBe("/tables/new");
    expect(tablePath("docs")).toBe("/tables/docs");
    expect(tablePath("a b")).toBe("/tables/a%20b");
    expect(tableSettingsPath("docs")).toBe("/tables/docs/settings");
  });
});

describe("a table's status", () => {
  it("is Rebuilding while a schema change is applied, whatever else is true", () => {
    const rebuilding = table({ migration: { state: "rebuilding", read_schema: { version: 1 } } });
    expect(tableStatus(rebuilding, 0)).toEqual({ kind: "info", label: "Rebuilding" });
  });

  it("is Empty with no documents, by the count when it is known", () => {
    expect(tableStatus(table({ storage_status: { empty: true } }))).toEqual({
      kind: "neutral",
      label: "Empty",
    });
    expect(tableStatus(table(), 0).label).toBe("Empty");
    // The count wins over what the storage reports.
    expect(tableStatus(table({ storage_status: { empty: true } }), 5).label).toBe("Ready");
  });

  it("is Setup needed with documents and no index, and Ready otherwise", () => {
    expect(tableStatus(table({ indexes: {} }), 3)).toEqual({ kind: "warn", label: "Setup needed" });
    expect(tableStatus(table(), 3)).toEqual({ kind: "ok", label: "Ready" });
    expect(tableStatus(table(), undefined).label).toBe("Ready");
  });

  it("sorts what needs attention first", () => {
    const labels = ["Ready", "Empty", "Setup needed", "Rebuilding"];
    const sorted = [...labels].sort(
      (a, b) =>
        tableStatusRank({ kind: "ok", label: a }) - tableStatusRank({ kind: "ok", label: b })
    );
    expect(sorted).toEqual(["Setup needed", "Rebuilding", "Empty", "Ready"]);
  });
});

describe("how a table reads", () => {
  it("counts its indexes by type", () => {
    expect(tableIndexSummary(table({ indexes: {} }))).toBe("None");
    expect(
      tableIndexSummary(
        table({
          indexes: {
            a: { type: "embeddings" },
            b: { type: "embeddings" },
            c: { type: "full_text" },
            d: { type: "graph" },
            e: { type: "something_new" },
          },
        })
      )
    ).toBe("2 vector, 1 full-text, 1 graph, 1 other");
  });

  it("gives its size, its shards and its schema", () => {
    expect(tableSize(table())).toBe(2048);
    expect(tableSize(table({ storage_status: {} }))).toBeNull();
    expect(tableShardCount(table({ shards: { a: {}, b: {} } }))).toBe(2);
    expect(tableSchemaSummary(table())).toBeNull();
    expect(tableSchemaSummary(table({ schema: { version: 3, document_schemas: { a: {} } } }))).toBe(
      "1 document type, version 3"
    );
    expect(
      tableSchemaSummary(table({ schema: { version: 0, document_schemas: { a: {}, b: {} } } }))
    ).toBe("2 document types, version 0");
    expect(tableSchemaSummary(table({ schema: {} }))).toBe("No document types");
  });

  it("says whether it can be searched, or what it still needs", () => {
    expect(tableRetrieval(table(), 4)).toBe("Ready");
    expect(tableRetrieval(table(), 0)).toBe("Needs documents");
    expect(tableRetrieval(table({ indexes: {} }), 4)).toBe("Needs an index");
  });

  it("names the versions a rebuild moves between", () => {
    expect(tableRebuilding(table())).toBeNull();
    expect(
      tableRebuilding(
        table({
          migration: { state: "rebuilding", read_schema: { version: 1 } },
          schema: { version: 2 },
        })
      )
    ).toBe("Rebuilding from version 1 to 2. Searches use version 1 until it is done.");
  });
});

describe("a table's name", () => {
  it("accepts letters, numbers, dots, dashes and underscores", () => {
    expect(tableNameError("orders_2024.v1-eu")).toBeNull();
    expect(tableNameError("  docs  ")).toBeNull();
  });

  it("says what is wrong with any other name", () => {
    expect(tableNameError("")).toBe("Enter a table name.");
    expect(tableNameError("has space")).toContain("letters, numbers, dots, dashes or underscores");
    expect(tableNameError("a/b")).toContain("cannot be used");
    expect(tableNameError("new")).toContain('"new"');
    expect(tableNameError("New")).toBe('A table cannot be named "New".');
  });
});

describe("who may change a table", () => {
  const only =
    (resource: string, type: string) => (asked: string, resourceType: string, permission: string) =>
      resourceType === "table" && permission === type && (resource === "*" || resource === asked);

  it("lets a person with Admin on all tables create one", () => {
    expect(createTableUnavailable(only("*", "admin"))).toBeUndefined();
    expect(createTableUnavailable(only("docs", "admin"))).toContain("Admin permission");
    expect(createTableUnavailable(only("*", "read"))).toContain("Admin permission");
  });

  it("lets a person with Admin on the table change it", () => {
    expect(changeTableUnavailable(only("docs", "admin"), "docs")).toBeUndefined();
    expect(changeTableUnavailable(only("orders", "admin"), "docs")).toContain("this table");
  });
});

describe("what a failed request says", () => {
  it("uses the sentence every page shares when there is one", () => {
    expect(tableErrorMessage("load", new ApiRequestError("x", null))).toContain(
      "could not be reached"
    );
    expect(tableErrorMessage("drop", new ApiRequestError("x", 403))).toContain("not allowed");
  });

  it("chooses a sentence by the status and what was being done", () => {
    expect(tableErrorMessage("create", new ApiRequestError("x", 409))).toBe(
      "A table with this name already exists."
    );
    expect(tableErrorMessage("create", new ApiRequestError("x", 400))).toContain(
      "did not accept this table"
    );
    expect(tableErrorMessage("save-schema", new ApiRequestError("x", 400))).toContain(
      "did not accept this schema"
    );
    expect(tableErrorMessage("drop", new ApiRequestError("x", 404))).toBe(
      "This table no longer exists."
    );
    expect(tableErrorMessage("load", new ApiRequestError("x", 500))).toBe(
      "Tables could not be loaded. Retry in a moment."
    );
  });

  it("says it is not known whether a drop or a schema was applied", () => {
    const unknown = Object.assign(new ApiRequestError("x", 503), { mutationOutcome: "unknown" });
    expect(tableErrorMessage("drop", unknown)).toBe(
      "It is not known whether this table was dropped. Retry to read the table again and see whether it is still here."
    );
    expect(tableErrorMessage("save-schema", unknown)).toBe(
      "It is not known whether the schema was saved. Retry to read the table again and see the schema it holds."
    );
    expect(tableErrorMessage("drop", new ApiRequestError("x", 503))).toContain("busy");
  });

  it("never shows the text an error carries", () => {
    const sentence = tableErrorMessage("create", new Error("raft: leader lost at 10.0.0.4"));
    expect(sentence).toBe("The table could not be created. Try again in a moment.");
  });
});
