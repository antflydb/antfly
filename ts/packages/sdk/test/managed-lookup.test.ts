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
});
