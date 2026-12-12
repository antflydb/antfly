import { afterEach, describe, expect, it, vi } from "vitest";
import { inferenceConnection } from "@/hooks/use-api-connection";
import { apiRequest, credentialsMayGoTo, sessionFetchFor } from "./api-request";

afterEach(() => {
  vi.unstubAllGlobals();
});

const PAGE = "http://localhost:5290/tables";

describe("credentialsMayGoTo", () => {
  const atRoot: Array<[string, boolean]> = [
    ["/ai/v1", true],
    ["/db/v1/tables", true],
    ["http://localhost:5290/ai/v1", true],
    ["HtTp://LOCALHOST:5290/ai/v1", true],
    ["http:same-server-path", true],
    ["//evil.example/ai/v1", false],
    ["/\\evil.example/ai/v1", false],
    ["\\\\evil.example/ai/v1", false],
    ["\\/evil.example/ai/v1", false],
    ["https:evil.example/ai/v1", false],
    ["HTTPS://localhost:5290/ai/v1", false],
    ["http://localhost:5290@evil.example/ai/v1", false],
    ["http://user:pass@localhost:5290/ai/v1", false],
    ["http://localhost:5291/ai/v1", false],
    ["https://localhost:5290/ai/v1", false],
    [" //evil.example/ai/v1", false],
    ["\t//evil.example/ai/v1", false],
    ["\n//evil.example/ai/v1", false],
    ["\u0000//evil.example/ai/v1", false],
    ["\u001f//evil.example/ai/v1", false],
    ["/\t/evil.example/ai/v1", false],
    ["javascript:alert(1)", false],
    ["data:text/plain,hello", false],
    ["http://[::1", false],
  ];
  it.each(atRoot)("for a data API at the root of the page's server, %j is %s", (target, ok) => {
    expect(credentialsMayGoTo(target, "/db/v1", PAGE)).toBe(ok);
  });

  const underPath: Array<[string, boolean]> = [
    ["/antfly/ai/v1", true],
    ["http://localhost:5290/antfly/db/v1/tables", true],
    ["/antfly2/ai/v1", false],
    ["/other/ai/v1", false],
    ["/antfly/../other/ai/v1", false],
    ["/antfly/%2e%2e/other", false],
    ["/", false],
  ];
  it.each(underPath)("for a data API under a path, %j is %s", (target, ok) => {
    expect(credentialsMayGoTo(target, "/antfly/db/v1", PAGE)).toBe(ok);
  });

  it("follows a data API on another server to that server only", () => {
    const api = "https://db.example:8443/db/v1";
    expect(credentialsMayGoTo("https://db.example:8443/ai/v1", api, PAGE)).toBe(true);
    expect(credentialsMayGoTo("/ai/v1", api, PAGE)).toBe(false);
    expect(credentialsMayGoTo("https://db.example/ai/v1", api, PAGE)).toBe(false);
    expect(credentialsMayGoTo("http://db.example:8443/ai/v1", api, PAGE)).toBe(false);
  });
});

describe("inferenceConnection", () => {
  it.each([
    ["/ai/v1", "Basic abc"],
    ["http://localhost:3000/ai/v1", "Basic abc"],
    ["//127.0.0.1:9999/ai/v1", undefined],
    ["/\\127.0.0.1:9999/ai/v1", undefined],
    ["\\\\127.0.0.1:9999/ai/v1", undefined],
    ["http://localhost:3000@127.0.0.1:9999/ai/v1", undefined],
  ])("sends the credentials to %j only on the data API's server", (address, sent) => {
    vi.stubGlobal("location", new URL("http://localhost:3000/models"));
    expect(inferenceConnection(address, "/db/v1", "Basic abc").authorization).toBe(sent);
  });
});

describe("apiRequest", () => {
  function okAnswer() {
    return { ok: true, status: 200, text: async () => "{}" };
  }

  it.each([
    "//evil.example/ai/v1",
    "/\\evil.example/ai/v1",
    "\\\\evil.example",
    " //evil.example",
    "http://localhost@evil.example",
  ])("leaves the credentials off a request to %j", async (apiUrl) => {
    const fetch = vi.fn().mockResolvedValue(okAnswer());
    vi.stubGlobal("fetch", fetch);
    await apiRequest(
      { apiUrl, authorization: "Basic abc", credentialScope: "/db/v1" },
      "GET",
      "/models"
    );
    expect(fetch.mock.calls[0][1].headers.Authorization).toBeUndefined();
  });

  it("keeps the credentials on a request to the data API's server", async () => {
    const fetch = vi.fn().mockResolvedValue(okAnswer());
    vi.stubGlobal("fetch", fetch);
    await apiRequest(
      { apiUrl: "/ai/v1", authorization: "Basic abc", credentialScope: "/db/v1" },
      "GET",
      "/models"
    );
    expect(fetch.mock.calls[0][1].headers.Authorization).toBe("Basic abc");
  });
});

describe("sessionFetchFor", () => {
  it("takes the Authorization header off a request to another server", async () => {
    const fetch = vi.fn().mockResolvedValue(new Response("{}"));
    vi.stubGlobal("fetch", fetch);
    const send = sessionFetchFor("/db/v1");
    await send("//evil.example/db/v1/tables", { headers: { Authorization: "Basic abc", A: "1" } });
    const init = fetch.mock.calls[0][1] as RequestInit;
    expect(new Headers(init.headers).has("Authorization")).toBe(false);
    expect(new Headers(init.headers).get("A")).toBe("1");
  });

  it("takes it off a Request object as well", async () => {
    const fetch = vi.fn().mockResolvedValue(new Response("{}"));
    vi.stubGlobal("fetch", fetch);
    const send = sessionFetchFor("/db/v1");
    await send(
      new Request("http://evil.example/db/v1/tables", { headers: { Authorization: "Basic abc" } })
    );
    const init = fetch.mock.calls[0][1] as RequestInit;
    expect(new Headers(init.headers).has("Authorization")).toBe(false);
  });

  it("keeps it on a request to the data API", async () => {
    const fetch = vi.fn().mockResolvedValue(new Response("{}"));
    vi.stubGlobal("fetch", fetch);
    await sessionFetchFor("/db/v1")("/db/v1/tables", { headers: { Authorization: "Basic abc" } });
    const init = fetch.mock.calls[0][1] as RequestInit;
    expect(new Headers(init.headers).get("Authorization")).toBe("Basic abc");
  });
});
