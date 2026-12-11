import { SQLExecutionError, type SQLResponse } from "@antfly/sdk";
import { describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  defaultSqlForm,
  readSqlAddress,
  readSqlView,
  sqlCell,
  sqlFailure,
  sqlFormNeeds,
  sqlGraphValues,
  sqlParameters,
  sqlPath,
  sqlRawRequest,
  sqlRowsText,
  sqlSummary,
  sqlTime,
  sqlTransactionStatus,
} from "./sql";

describe("SQL values", () => {
  it("keeps exact integers and tells SQL NULL from JSON null", () => {
    const result = {
      columns: [],
      rows: [["9007199254740993", null, null]],
      sql_nulls: [[false, true, false]],
      rows_affected: 0,
      command_tag: "SELECT",
    };
    expect(sqlCell(result, 0, 0)).toBe("9007199254740993");
    expect(sqlCell(result, 0, 1)).toBe("NULL");
    expect(sqlCell(result, 0, 2)).toBe("null");
  });

  it("refuses parameters that would lose digits, before they are sent", () => {
    expect(() => sqlParameters("[9007199254740993]")).toThrow("quoted text");
    expect(sqlParameters('["9007199254740993",null]')).toEqual(["9007199254740993", null]);
    expect(() => sqlParameters("{}")).toThrow("JSON array");
    expect(() => sqlParameters("[1,")).toThrow("JSON array");
    expect(sqlParameters("  ")).toEqual([]);
  });
});

describe("the SQL request", () => {
  it("says what it still needs", () => {
    expect(sqlFormNeeds(defaultSqlForm())).toBeNull();
    expect(sqlFormNeeds({ ...defaultSqlForm(), statement: " " })).toBe("Enter a statement.");
    expect(sqlFormNeeds({ ...defaultSqlForm(), database: "" })).toBe("Enter a database.");
    expect(sqlFormNeeds({ ...defaultSqlForm(), parameters: "{}" })).toContain("JSON array");
  });

  it("keeps the statement in the address, and a database and namespace of its own", () => {
    expect(sqlPath()).toBe("/sql");
    expect(sqlPath(defaultSqlForm())).toBe("/sql?statement=SELECT+1");
    const path = sqlPath(
      { statement: "SELECT * FROM t", database: "analytics", namespace: "public" },
      "raw"
    );
    expect(path).toBe("/sql?statement=SELECT+*+FROM+t&database=analytics&view=raw");
    expect(readSqlAddress(new URLSearchParams(path.split("?")[1]))).toEqual({
      statement: "SELECT * FROM t",
      database: "analytics",
    });
    expect(readSqlAddress(new URLSearchParams(""))).toEqual({});
  });

  it("offers the Graph view only for a result with something to draw", () => {
    expect(readSqlView(new URLSearchParams("view=graph"), true)).toBe("graph");
    expect(readSqlView(new URLSearchParams("view=graph"), false)).toBe("table");
    expect(readSqlView(new URLSearchParams("view=raw"), false)).toBe("raw");
    // The JSON view is gone: Raw shows the response as it arrived.
    expect(readSqlView(new URLSearchParams("view=json"), false)).toBe("table");
    expect(readSqlView(new URLSearchParams(""), true)).toBe("table");
  });
});

describe("how a SQL result reads", () => {
  it("sums it up in words", () => {
    const base = { columns: [], rows: [["1"]], rows_affected: 0, command_tag: "SELECT" };
    expect(sqlSummary(base as SQLResponse)).toBe(
      "SELECT: 1 row, 0 rows affected. No transaction is open."
    );
    expect(
      sqlSummary({
        ...base,
        rows: [],
        rows_affected: 2,
        command_tag: "UPDATE",
        transaction_status: "in_transaction",
        mutation_outcome: "committed_pending",
      } as SQLResponse)
    ).toBe(
      "UPDATE: 0 rows, 2 rows affected. A transaction is open. The change is committed, and work on it is still pending."
    );
  });
});

describe("what the result bar and the Raw view show", () => {
  it("writes the request the form would send, or nothing while it cannot be sent", () => {
    expect(JSON.parse(sqlRawRequest(defaultSqlForm(), "session-a") ?? "null")).toEqual({
      statement: "SELECT 1",
      parameters: [],
      database: "default",
      namespace: "public",
      session_id: "session-a",
      limit: 128,
    });
    expect(sqlRawRequest({ ...defaultSqlForm(), parameters: "{}" }, undefined)).toBeNull();
  });

  it("copies the rows as tab-separated text, with SQL NULL as NULL", () => {
    expect(
      sqlRowsText({
        columns: [
          { name: "id", type: "integer" },
          { name: "note", type: "string" },
        ],
        rows: [
          ["1", "two\nlines"],
          ["2", null],
        ],
        sql_nulls: [
          [false, false],
          [false, true],
        ],
        rows_affected: 0,
        command_tag: "SELECT",
      } as SQLResponse)
    ).toBe("id\tnote\n1\ttwo lines\n2\tNULL");
  });

  it("draws the transaction as a status, and the time as it is read", () => {
    const base = { columns: [], rows: [], rows_affected: 0, command_tag: "BEGIN" };
    expect(
      sqlTransactionStatus({ ...base, transaction_status: "in_transaction" } as SQLResponse)
    ).toEqual({ kind: "info", label: "Open" });
    expect(sqlTransactionStatus(base as SQLResponse)).toEqual({ kind: "neutral", label: "None" });
    expect(sqlTime(0.4)).toBe("under 1 ms");
    expect(sqlTime(31.2)).toBe("31 ms");
    expect(sqlTime(1520)).toBe("1.5 s");
  });
});

describe("how a SQL failure reads", () => {
  it("shows the server's diagnostic as data, and a sentence of its own", () => {
    const failure = sqlFailure(
      new SQLExecutionError(400, {
        code: "42P01",
        message: "relation does not exist",
        position: 15,
        transaction_status: "idle",
      })
    );
    expect(failure.unknownOutcome).toBe(false);
    expect(failure.sessionEnded).toBe(true);
    expect(failure.message).not.toContain("relation");
    expect(failure.data).toBe("42P01: relation does not exist\nAt character 15 of the statement.");
  });

  it("keeps a failed session open, with its receipt", () => {
    const failure = sqlFailure(
      new SQLExecutionError(409, {
        code: "40001",
        message: "serialization conflict",
        transaction_status: "failed",
        transaction_id: "receipt-c",
      })
    );
    expect(failure.sessionEnded).toBe(false);
    expect(failure.data).toContain("Transaction receipt: receipt-c");
  });

  it("holds new statements when the outcome is not known", () => {
    expect(
      sqlFailure(new SQLExecutionError(409, { code: "40003", message: "outcome unknown" }))
        .unknownOutcome
    ).toBe(true);
    expect(sqlFailure(new DOMException("Canceled", "AbortError")).unknownOutcome).toBe(true);
    expect(sqlFailure(new TypeError("Failed to fetch")).unknownOutcome).toBe(true);
    expect(sqlFailure(new ApiRequestError("x", 502)).unknownOutcome).toBe(true);
  });

  it("reads a request the server did not take up as refused", () => {
    const ended = sqlFailure(new ApiRequestError("x", 401));
    expect(ended.unknownOutcome).toBe(false);
    expect(ended.message).toContain("Sign in again");
    expect(sqlFailure(new ApiRequestError("x", 403)).message).toContain("not allowed");
  });
});

const result = (rows: unknown[][]): SQLResponse => ({
  columns: [{ name: "value", type: "json" }],
  rows,
  rows_affected: 0,
  command_tag: "SELECT",
});
describe("SQL returned graph values", () => {
  it("ignores scalar identifiers and malformed graph-shaped JSON", () => {
    expect(
      sqlGraphValues(
        result([
          ["a"],
          [{ type: "node", value: null }],
          [{ type: "map", value: null }],
          [{ type: "relationship", value: { identity: { table: "docs", key: "edge" } } }],
        ])
      )
    ).toEqual([]);
  });
  it("accepts every managed relationship kind and preserves its producer", () => {
    for (const ownership of ["document", "field", "artifact"]) {
      const edge = {
        type: "relationship",
        value: {
          identity: { table: "docs", key: "opaque-fact" },
          index: "links",
          type: "LINK",
          source: { table: "docs", key: "a" },
          target: { table: "docs", key: "b" },
          ownership,
          producer: { table: "docs", key: "claim" },
          properties: { type: "map", value: {} },
        },
      };
      expect(sqlGraphValues(result([[JSON.stringify(edge)]]))).toEqual([edge]);
    }
  });
  it("preserves qualified identities inside encoded JSON paths", () => {
    const node = {
      type: "node",
      value: {
        identity: { table: "docs", key: "a" },
        labels: ["Document"],
        properties: { type: "map", value: {} },
      },
    };
    const path = { type: "path", value: { nodes: [node], relationships: [] } };
    expect(sqlGraphValues(result([[JSON.stringify(path)]]))).toEqual([path]);
  });
});

it("finds entity envelopes inside ordinary SQL JSON lists and maps", () => {
  const node = {
    type: "node",
    value: {
      identity: { table: "docs", key: "a" },
      labels: ["Document"],
      properties: { type: "map", value: {} },
    },
  };
  const cell = { nested: [node], ordinary: { type: "node", value: "user data" } };
  expect(sqlGraphValues(result([[cell]]))).toEqual([node]);
  expect(sqlGraphValues(result([[JSON.stringify(cell)]]))).toEqual([node]);
  const nullResult = { ...result([[cell]]), sql_nulls: [[true]] };
  expect(sqlGraphValues(nullResult)).toEqual([]);
});
