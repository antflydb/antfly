import { QueryClient, QueryObserver } from "@tanstack/react-query";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ApiRequestError,
  apiRequest,
  isDenied,
  isOutcomeUnknown,
  retryByDefault,
  sessionFetch,
  sharedRequestError,
  statusOfError,
} from "./api-request";
import { createQueryClient, QUERY_DEFAULTS } from "./query-client";

afterEach(() => {
  vi.unstubAllGlobals();
});

function answer(status: number, body?: unknown) {
  return {
    ok: status >= 200 && status < 300,
    status,
    text: async () => (body === undefined ? "" : JSON.stringify(body)),
  };
}

describe("apiRequest", () => {
  it("sends the request to the data API with the person's credentials", async () => {
    const fetch = vi.fn().mockResolvedValue(answer(200, { ok: true }));
    vi.stubGlobal("fetch", fetch);
    const result = await apiRequest(
      { apiUrl: "/db/v1", authorization: "Basic abc" },
      "PUT",
      "/secrets/a.b",
      { value: "v" }
    );
    expect(result).toEqual({ ok: true });
    expect(fetch).toHaveBeenCalledWith(
      "/db/v1/secrets/a.b",
      expect.objectContaining({
        method: "PUT",
        body: JSON.stringify({ value: "v" }),
        headers: {
          Accept: "application/json",
          "Content-Type": "application/json",
          Authorization: "Basic abc",
        },
      })
    );
  });

  it("returns nothing for an answer with no body", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(answer(204)));
    await expect(apiRequest({ apiUrl: "/db/v1" }, "DELETE", "/secrets/a")).resolves.toBeUndefined();
  });

  it("throws a refusal with its status", async () => {
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue(answer(403, { error: "forbidden" })));
    const error = await apiRequest({ apiUrl: "/db/v1" }, "GET", "/secrets").catch((e) => e);
    expect(error).toBeInstanceOf(ApiRequestError);
    expect(statusOfError(error)).toBe(403);
    expect(isDenied(error)).toBe(true);
  });

  it("throws an error with no status when no answer arrives", async () => {
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new TypeError("Failed to fetch")));
    const error = await apiRequest({ apiUrl: "/db/v1" }, "GET", "/secrets").catch((e) => e);
    expect(error).toBeInstanceOf(ApiRequestError);
    expect(statusOfError(error)).toBeNull();
  });
});

describe("the sentences every page shares", () => {
  it("never shows the server's text", () => {
    const error = new ApiRequestError("HTTP 403", 403, { error: "rbac: denied for admin" });
    expect(sharedRequestError(error)).not.toContain("rbac");
  });

  it("covers a lost connection, an ended session, a refusal and a rate limit", () => {
    expect(sharedRequestError(new ApiRequestError("x", null))).toContain("could not be reached");
    expect(sharedRequestError(new ApiRequestError("x", 401))).toContain("Sign in again");
    expect(sharedRequestError(new ApiRequestError("x", 403))).toContain("not allowed");
    expect(sharedRequestError(new ApiRequestError("x", 429))).toContain("Too many requests");
    expect(sharedRequestError(new ApiRequestError("x", 500))).toBeNull();
  });
});

describe("isOutcomeUnknown", () => {
  it("is true only for an error the SDK marks as of unknown outcome", () => {
    expect(isOutcomeUnknown(Object.assign(new Error("x"), { mutationOutcome: "unknown" }))).toBe(
      true
    );
    expect(isOutcomeUnknown(new ApiRequestError("x", 503))).toBe(false);
    expect(isOutcomeUnknown(Object.assign(new Error("x"), { mutationOutcome: undefined }))).toBe(
      false
    );
    expect(isOutcomeUnknown(null)).toBe(false);
  });
});

describe("query defaults", () => {
  it("does not ask again after a 4xx answer", () => {
    for (const status of [400, 401, 403, 404, 409, 429]) {
      expect(retryByDefault(0, new ApiRequestError("x", status))).toBe(false);
    }
  });

  it("reads the status of an error from the SDK", () => {
    expect(retryByDefault(0, Object.assign(new Error("x"), { status: 404 }))).toBe(false);
  });

  it("asks again, three times at most, after a 5xx answer or none", () => {
    expect(retryByDefault(0, new ApiRequestError("x", 503))).toBe(true);
    expect(retryByDefault(2, new ApiRequestError("x", null))).toBe(true);
    expect(retryByDefault(3, new ApiRequestError("x", 503))).toBe(false);
  });

  it("gives the app's query client these defaults, and mutations no retry", () => {
    const client = createQueryClient();
    expect(client.getDefaultOptions().queries).toEqual(QUERY_DEFAULTS);
    expect(client.getDefaultOptions().mutations?.retry).toBe(false);
  });

  it("settles a query on the first 4xx answer", async () => {
    const client = new QueryClient({ defaultOptions: { queries: QUERY_DEFAULTS } });
    const queryFn = vi.fn().mockRejectedValue(new ApiRequestError("HTTP 403", 403));
    const observer = new QueryObserver(client, { queryKey: ["denied"], queryFn });
    const unsubscribe = observer.subscribe(() => {});
    await vi.waitFor(() => expect(observer.getCurrentResult().isError).toBe(true));
    expect(queryFn).toHaveBeenCalledTimes(1);
    unsubscribe();
    client.clear();
  });
});

describe("a request the client of the SDK could not send", () => {
  it("reads as a server that could not be reached", () => {
    expect(sharedRequestError(new TypeError("Failed to fetch"))).toContain("could not be reached");
    expect(sharedRequestError(new TypeError("NetworkError when attempting to fetch"))).toContain(
      "could not be reached"
    );
    // A TypeError of another kind is the noun's own to word.
    expect(sharedRequestError(new TypeError("edge_types[0].field is required"))).toBeNull();
  });
});

describe("the fetch of the shared SDK client", () => {
  it("sends none of the browser's own credentials, whatever the request asked for", async () => {
    const fetch = vi.fn().mockResolvedValue(answer(200, {}));
    vi.stubGlobal("fetch", fetch);
    await sessionFetch("/db/v1/tables", { method: "GET", credentials: "same-origin" });
    expect(fetch).toHaveBeenCalledWith(
      "/db/v1/tables",
      expect.objectContaining({ method: "GET", credentials: "omit" })
    );
  });
});
