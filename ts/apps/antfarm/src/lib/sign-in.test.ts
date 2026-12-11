import { describe, expect, it } from "vitest";
import { ApiRequestError, apiRoot } from "./api-request";
import { basicAuthorization, signInErrorMessage } from "./sign-in";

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
