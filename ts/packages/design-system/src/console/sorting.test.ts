import { describe, expect, it } from "vitest";
import {
  type ListSort,
  listHref,
  nextSort,
  readSort,
  type Sorters,
  sortDate,
  sortList,
  sortRows,
} from "./index";

interface Key {
  id: string;
  name: string;
  kind: string;
  uses: number;
  lastUsed: string | null;
}

// The list's own order: newest first.
const keys: Key[] = [
  { id: "k1", name: "staging", kind: "Server", uses: 10, lastUsed: "2024-03-01T00:00:00Z" },
  { id: "k2", name: "Production", kind: "Browser", uses: 2, lastUsed: null },
  { id: "k3", name: "analytics", kind: "Server", uses: 30, lastUsed: "2024-01-01T00:00:00Z" },
  { id: "k4", name: "Key 10", kind: "Browser", uses: 2, lastUsed: "2024-02-01T00:00:00Z" },
  { id: "k5", name: "Key 9", kind: "Server", uses: 0, lastUsed: null },
];

const sorters: Sorters<Key> = {
  name: (key) => key.name,
  kind: (key) => key.kind,
  uses: (key) => key.uses,
  lastUsed: (key) => sortDate(key.lastUsed),
};

const ids = (rows: Key[]) => rows.map((key) => key.id);
const by = (id: string, desc = false): ListSort => ({ id, desc });
const query = (text: string) => new URLSearchParams(text);

describe("sortRows", () => {
  it("leaves the list in its own order when no order is chosen", () => {
    expect(sortRows(keys, sorters, null)).toBe(keys);
  });

  it("orders names without regard to case, and numbers within them by value", () => {
    expect(ids(sortRows(keys, sorters, by("name")))).toEqual(["k3", "k5", "k4", "k2", "k1"]);
    expect(ids(sortRows(keys, sorters, by("name", true)))).toEqual(["k1", "k2", "k4", "k5", "k3"]);
  });

  it("orders numbers by value, not as text", () => {
    expect(ids(sortRows(keys, sorters, by("uses")))).toEqual(["k5", "k2", "k4", "k1", "k3"]);
  });

  it("orders dates by time, with missing dates last in both directions", () => {
    expect(ids(sortRows(keys, sorters, by("lastUsed")))).toEqual(["k3", "k4", "k1", "k2", "k5"]);
    expect(ids(sortRows(keys, sorters, by("lastUsed", true)))).toEqual([
      "k1",
      "k4",
      "k3",
      "k2",
      "k5",
    ]);
  });

  it("keeps rows that compare equal in the list's own order, in both directions", () => {
    expect(ids(sortRows(keys, sorters, by("kind")))).toEqual(["k2", "k4", "k1", "k3", "k5"]);
    expect(ids(sortRows(keys, sorters, by("kind", true)))).toEqual(["k1", "k3", "k5", "k2", "k4"]);
  });

  it("does not change the list it is given", () => {
    const before = ids(keys);
    sortRows(keys, sorters, by("name"));
    expect(ids(keys)).toEqual(before);
  });

  it("ignores a column the list does not sort by", () => {
    expect(sortRows(keys, sorters, by("secret"))).toBe(keys);
    expect(sortRows(keys, sorters, by("constructor"))).toBe(keys);
  });
});

describe("sortDate", () => {
  it("is the timestamp, or null when there is no date", () => {
    expect(sortDate("2024-01-01T00:00:00Z")).toBe(Date.UTC(2024, 0, 1));
    expect(sortDate(new Date(5))).toBe(5);
    expect(sortDate(null)).toBeNull();
    expect(sortDate(undefined)).toBeNull();
    expect(sortDate("")).toBeNull();
    expect(sortDate("not a date")).toBeNull();
  });
});

describe("nextSort", () => {
  it("goes ascending, descending, then back to the list's own order", () => {
    const first = nextSort(null, "name");
    expect(first).toEqual({ id: "name", desc: false });
    const second = nextSort(first, "name");
    expect(second).toEqual({ id: "name", desc: true });
    expect(nextSort(second, "name")).toBeNull();
  });

  it("starts another column ascending, so one column is sorted at a time", () => {
    expect(nextSort(by("name", true), "kind")).toEqual({ id: "kind", desc: false });
  });
});

describe("readSort", () => {
  it("reads the column and the direction from the address", () => {
    expect(readSort(query("sort=name&dir=asc"), sorters)).toEqual(by("name"));
    expect(readSort(query("sort=lastUsed&dir=desc&page=3"), sorters)).toEqual(by("lastUsed", true));
  });

  it("reads a column with no direction as ascending", () => {
    expect(readSort(query("sort=name"), sorters)).toEqual(by("name"));
  });

  it("ignores a column or a direction the list does not have", () => {
    expect(readSort(query(""), sorters)).toBeNull();
    expect(readSort(query("dir=desc"), sorters)).toBeNull();
    expect(readSort(query("sort=secret&dir=asc"), sorters)).toBeNull();
    expect(readSort(query("sort=toString"), sorters)).toBeNull();
    expect(readSort(query("sort=name&dir=sideways"), sorters)).toBeNull();
    expect(readSort(query("sort=NAME"), sorters)).toBeNull();
  });
});

describe("listHref", () => {
  it("writes nothing for the list's own order and its first page", () => {
    expect(listHref("/keys", {})).toBe("/keys");
    expect(listHref("/keys", { sort: null, page: 1 })).toBe("/keys");
  });

  it("writes the filters, then the order, then the page", () => {
    expect(listHref("/keys", { page: 2 })).toBe("/keys?page=2");
    expect(listHref("/keys", { sort: by("name") })).toBe("/keys?sort=name&dir=asc");
    expect(
      listHref("/jobs", { sort: by("lastRun", true), page: 3, filters: query("archived=1") })
    ).toBe("/jobs?archived=1&sort=lastRun&dir=desc&page=3");
  });
});

describe("sortList", () => {
  it("orders the whole list as the address asks, and keeps the order in each page link", () => {
    const sorted = sortList(keys, sorters, query("sort=uses&dir=desc&page=2"), "/keys");
    expect(ids(sorted.rows)).toEqual(["k3", "k1", "k2", "k4", "k5"]);
    expect(sorted.sort.current).toEqual(by("uses", true));
    expect([...sorted.sort.keys]).toEqual(["name", "kind", "uses", "lastUsed"]);
    expect(sorted.hrefForPage(1)).toBe("/keys?sort=uses&dir=desc");
    expect(sorted.hrefForPage(2)).toBe("/keys?sort=uses&dir=desc&page=2");
  });

  it("returns to page 1 when the order changes, and keeps the filters", () => {
    const sorted = sortList(
      keys,
      sorters,
      query("archived=1&page=4"),
      "/jobs",
      query("archived=1")
    );
    expect(sorted.sort.hrefFor(by("name"))).toBe("/jobs?archived=1&sort=name&dir=asc");
    expect(sorted.sort.hrefFor(null)).toBe("/jobs?archived=1");
  });

  it("leaves the list and its addresses alone when the address holds a bad value", () => {
    const sorted = sortList(keys, sorters, query("sort=secret&dir=desc"), "/keys");
    expect(sorted.rows).toBe(keys);
    expect(sorted.sort.current).toBeNull();
    expect(sorted.hrefForPage(2)).toBe("/keys?page=2");
  });
});
