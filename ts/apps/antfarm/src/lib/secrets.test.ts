import { describe, expect, it } from "vitest";
import { ApiRequestError } from "./api-request";
import {
  ADD_SECRET_PATH,
  NO_SECRET_STORE,
  secretConfiguredIn,
  secretErrorMessage,
  secretIsStoredHere,
  secretKeyError,
  secretPath,
  secretSettingsPath,
  secretSource,
  sendsValueUnencrypted,
} from "./secrets";

describe("secret addresses", () => {
  it("puts a secret's pages under its key", () => {
    expect(ADD_SECRET_PATH).toBe("/secrets/new");
    expect(secretPath("openai.api_key")).toBe("/secrets/openai.api_key");
    expect(secretSettingsPath("openai.api_key")).toBe("/secrets/openai.api_key/settings");
  });
});

describe("how a secret reads", () => {
  it("says where a value is set in words", () => {
    expect(secretConfiguredIn({ status: "configured_file" })).toBe("File");
    expect(secretConfiguredIn({ status: "configured_env" })).toBe("Environment");
    expect(secretConfiguredIn({ status: "configured_both" })).toBe("Both");
  });

  it("names the store whose value is in use", () => {
    expect(secretSource({ source: "native", managed: true })).toBe("This server");
    expect(secretSource({ source: "environment", managed: false })).toBe("Environment");
    expect(secretSource({ source: "platform", managed: false })).toBe("platform");
    expect(secretSource({})).toBeNull();
  });

  it("takes only a secret this server stores for one that can be changed here", () => {
    expect(secretIsStoredHere({ managed: true })).toBe(true);
    expect(secretIsStoredHere({ managed: false })).toBe(false);
    expect(secretIsStoredHere({})).toBe(false);
  });
});

describe("a secret's key", () => {
  it("accepts letters, numbers, dots, dashes and underscores", () => {
    expect(secretKeyError("openai.api_key")).toBeNull();
    expect(secretKeyError("  my-key_2  ")).toBeNull();
  });

  it("says what is wrong with any other key", () => {
    expect(secretKeyError("")).toBe("Enter a key.");
    expect(secretKeyError("has space")).toContain("letters, numbers, dots, dashes or underscores");
    expect(secretKeyError("a/b")).toContain("cannot be used");
    expect(secretKeyError("new")).toContain("new");
    expect(secretKeyError("New")).toBe('A key cannot be "New".');
  });
});

describe("the plain-text warning", () => {
  it("is for a page served over HTTP from another machine", () => {
    expect(sendsValueUnencrypted({ protocol: "http:", hostname: "antfly.internal" })).toBe(true);
    expect(sendsValueUnencrypted({ protocol: "http:", hostname: "localhost" })).toBe(false);
    expect(sendsValueUnencrypted({ protocol: "http:", hostname: "127.0.0.1" })).toBe(false);
    expect(sendsValueUnencrypted({ protocol: "https:", hostname: "antfly.internal" })).toBe(false);
  });
});

describe("what a failed request says", () => {
  it("never shows the server's text", () => {
    const error = new ApiRequestError("HTTP 500", 500, { error: "open /var/lib/secrets.json" });
    for (const action of ["load", "add", "save", "delete"] as const) {
      expect(secretErrorMessage(action, error)).not.toContain("/var/lib");
    }
  });

  it("uses the sentences every page shares first", () => {
    expect(secretErrorMessage("load", new ApiRequestError("x", null))).toContain(
      "could not be reached"
    );
    expect(secretErrorMessage("add", new ApiRequestError("x", 401))).toContain("Sign in again");
  });

  it("says a server without a store of its own cannot be written to", () => {
    expect(secretErrorMessage("add", new ApiRequestError("x", 503))).toBe(NO_SECRET_STORE);
  });

  it("names the rule when the server refuses a key or value", () => {
    expect(secretErrorMessage("add", new ApiRequestError("x", 400))).toContain(
      "letters, numbers, dots"
    );
  });

  it("says a value that is already gone is gone", () => {
    expect(secretErrorMessage("delete", new ApiRequestError("x", 404))).toContain("no longer");
  });
});
