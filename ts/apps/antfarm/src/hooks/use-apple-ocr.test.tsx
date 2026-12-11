import { QueryClientProvider } from "@tanstack/react-query";
import { cleanup, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { type FakeAnswer, stubApi, testQueryClient } from "@/test-support/console";
import { useAppleOcr } from "./use-apple-ocr";

const config = vi.hoisted(() => ({ connection: "local-inference" }));
vi.mock("@/hooks/use-api-config", () => ({
  useApiConfig: () => ({
    apiUrl: "/db/v1",
    inferenceApiUrl: "http://first",
    inferenceConnectionId: config.connection,
  }),
}));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => ({ credentials: null }) }));

function setup(answer: FakeAnswer) {
  const api = stubApi(() => answer);
  const client = testQueryClient();
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>{children}</QueryClientProvider>
  );
  return { ...api, wrapper };
}

beforeEach(() => {
  config.connection = "local-inference";
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

it("uses the server capability instead of the browser platform", async () => {
  const api = setup({ status: 200, body: { apple_ocr: { available: true } } });
  const { result } = renderHook(useAppleOcr, { wrapper: api.wrapper });
  await waitFor(() => expect(result.current.available).toBe(true));
  expect(api.requests[0]?.path).toBe("http://first/ai/v1/_antfarm/readers");
});

it("treats older servers as unavailable", async () => {
  const api = setup({ status: 404, body: { error: "not found" } });
  const { result } = renderHook(useAppleOcr, { wrapper: api.wrapper });
  await waitFor(() => expect(result.current.loading).toBe(false));
  expect(result.current.available).toBe(false);
});

it("does not probe local Apple OCR for a remote connection", () => {
  config.connection = "remote-inference";
  const api = setup({ status: 200, body: { apple_ocr: { available: true } } });
  const { result } = renderHook(useAppleOcr, { wrapper: api.wrapper });
  expect(result.current).toEqual({ available: false, loading: false });
  expect(api.requests).toHaveLength(0);
});
