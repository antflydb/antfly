import { describe, expect, it } from "vitest";
import { ApiRequestError, apiRoot } from "./api-request";
import { basicAuthorization, returnAddress, signInErrorMessage } from "./sign-in";

describe("the server an API address belongs to", () => {
  it("is the address without the name of the API", () => {
    expect(apiRoot("/db/v1")).toBe("");
    expect(apiRoot("/db/v1/")).toBe("");
    expect(apiRoot("http://server:8080/db/v1")).toBe("http://server:8080");
    expect(apiRoot("http://server:8080/auth/v1")).toBe("http://server:8080");
    expect(apiRoot("https://one.example/api")).toBe("https://one.example/api");
    expect(apiRoot(" /hosted/instance/db/v1 ")).toBe("/hosted/instance");
  });
});

describe("signing in", () => {
  it("sends a username and a password as a Basic header", () => {
    expect(basicAuthorization("admin", "admin")).toBe("Basic YWRtaW46YWRtaW4=");
  });

  it("says the username or the password is not right, and not which", () => {
    expect(signInErrorMessage(new ApiRequestError("HTTP 401", 401))).toBe(
      "The username or the password is not right."
    );
  });

  it("names the address it asked, and how to start a server or point the proxy at one", () => {
    const unreachable = new ApiRequestError("unreachable", null);
    expect(
      signInErrorMessage(unreachable, {
        apiUrl: "/db/v1",
        proxyTarget: "http://127.0.0.1:8080",
      })
    ).toBe(
      "No Antfly server answered at http://127.0.0.1:8080/auth/v1. Start Antfly with ./antfly standalone, then try again. To use a server at another address, restart Antfarm with ANTFARM_API_PROXY_TARGET set to it."
    );
    expect(signInErrorMessage(unreachable, { apiUrl: "http://db.example:9000/db/v1" })).toBe(
      "No Antfly server answered at http://db.example:9000/auth/v1. Start Antfly with ./antfly standalone, then try again."
    );
    expect(signInErrorMessage(unreachable, { apiUrl: "/db/v1" })).toContain(
      `${window.location.origin}/auth/v1`
    );
  });

  it("takes a proxy's 502 or 504 as no answer from the server behind it", () => {
    const target = { apiUrl: "/db/v1", proxyTarget: "http://127.0.0.1:8080" };
    for (const status of [502, 504]) {
      expect(signInErrorMessage(new ApiRequestError(`HTTP ${status}`, status), target)).toContain(
        "No Antfly server answered at http://127.0.0.1:8080/auth/v1."
      );
    }
    expect(signInErrorMessage(new ApiRequestError("HTTP 500", 500), target)).toBe(
      "Signing in failed. Try again in a moment."
    );
  });

  it("says the server could not be reached when no answer came", () => {
    expect(signInErrorMessage(new ApiRequestError("unreachable", null))).toContain(
      "could not be reached"
    );
  });

  it("never shows text from the server", () => {
    const error = new ApiRequestError("HTTP 500", 500, { error: "pq: connection refused" });
    expect(signInErrorMessage(error)).toBe("Signing in failed. Try again in a moment.");
    expect(signInErrorMessage(new Error("boom"))).toBe("Signing in failed. Try again in a moment.");
    expect(signInErrorMessage(new ApiRequestError("HTTP 429", 429))).toContain("Too many attempts");
  });
});

describe("the address to return to after signing in", () => {
  it.each([
    [{ pathname: "/tables/books", search: "?q=1" }, "/tables/books?q=1"],
    [{ pathname: "/models" }, "/models"],
    [{ pathname: "//evil.example" }, "/tables"],
    [{ pathname: "//evil.example/path", search: "?a" }, "/tables"],
    [{ pathname: "/\\evil.example" }, "/tables"],
    [{ pathname: "\\\\evil.example" }, "/tables"],
    [{ pathname: "https://evil.example" }, "/tables"],
    [{ pathname: "https:evil.example" }, "/tables"],
    [{ pathname: "/\t/evil.example" }, "/tables"],
    [{ pathname: " //evil.example" }, "/tables"],
    [{ pathname: "/models", search: "x//evil" }, "/models"],
    [{ pathname: "" }, "/tables"],
    [undefined, "/tables"],
  ])("%j returns to %s", (from, expected) => {
    expect(returnAddress(from, "/tables")).toBe(expected);
  });
});
