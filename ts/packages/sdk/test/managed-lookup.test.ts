import { afterEach, expect, it, vi } from "vitest";
import { AntflyClient } from "../src/client.js";

afterEach(() => vi.unstubAllGlobals());

it("encodes the signed projection and decryption opt-in once on the wire", async () => {
  const requests: URL[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (request: Request) => {
      requests.push(new URL(request.url));
      return Response.json({ title: "A" });
    })
  );
  const client = new AntflyClient({ baseUrl: "http://localhost" });
  const fields = "patient.*,-patient.notes";
  await client.tables.lookup("docs", "a", { decrypt: true, fields });
  await client.tables.lookup("docs", "a", { decrypt: true });
  await client.tables.lookup("docs", "a");
  expect(requests.map((url) => url.searchParams.getAll("fields"))).toEqual([[fields], [], []]);
  expect(requests.map((url) => url.searchParams.getAll("decrypt"))).toEqual([
    ["true"],
    ["true"],
    [],
  ]);
  for (const url of requests) expect(url.searchParams.has("filter_query")).toBe(false);
});

it("forwards exact managed predicates on both routes and preserves access decisions", async () => {
  const requests: URL[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (request: Request) => {
      const url = new URL(request.url);
      requests.push(url);
      if (url.pathname.endsWith("/denied"))
        return Response.json({ error: "denied" }, { status: 403 });
      if (url.pathname.endsWith("/hidden"))
        return Response.json({ error: "missing" }, { status: 404 });
      return Response.json({ title: "A" });
    })
  );
  const client = new AntflyClient({ baseUrl: "http://localhost" });
  const scope = { database: "clinic", namespace: "care" };
  const filterQuery = { term: { ward: "A+B & C/50% #1" } };
  const literal = '{"term":{"visits":9007199254740993}}';
  await client.tables.lookup("docs", "a", { filterQuery });
  await client.tables.lookup("docs", "a", {
    scope,
    fields: "notes",
    decrypt: true,
    filter_query: literal,
  });
  await expect(
    client.tables.lookup("docs", "denied", { scope, filterQuery })
  ).rejects.toMatchObject({
    status: 403,
  });
  await expect(client.tables.lookup("docs", "hidden", { filterQuery })).rejects.toMatchObject({
    status: 404,
  });
  await client.tables.lookup("docs", "a", { scope });
  expect(requests.map((url) => url.searchParams.getAll("filter_query"))).toEqual([
    [JSON.stringify(filterQuery)],
    [literal],
    [JSON.stringify(filterQuery)],
    [JSON.stringify(filterQuery)],
    [],
  ]);
  expect(requests[0]?.pathname).toBe("/db/v1/tables/docs/documents/a");
  expect(requests[1]?.pathname).toBe(
    "/db/v1/databases/clinic/namespaces/care/tables/docs/documents/a"
  );
  expect(requests[1]?.searchParams.getAll("fields")).toEqual(["notes"]);
  expect(requests[1]?.searchParams.getAll("decrypt")).toEqual(["true"]);
  await expect(client.tables.lookup("docs", "a", { filterQuery: "" })).rejects.toThrow("empty");
  await expect(
    client.tables.lookup("docs", "a", { filterQuery, filter_query: literal })
  ).rejects.toThrow("only one");
  await expect(
    client.tables.lookup("docs", "a", { filterQuery: { term: { visits: 2 ** 53 } } })
  ).rejects.toThrow("safe range");
  await expect(
    client.tables.lookup("docs", "a", { scope: { database: "clinic", namespace: "" } })
  ).rejects.toThrow("namespace");
  expect(requests).toHaveLength(5);
});
