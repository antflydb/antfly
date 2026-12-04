import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { test } from "node:test";
import { betterAuth } from "better-auth";
import { memoryAdapter } from "better-auth/adapters/memory";

test("the example's auth handler enforces the configured per-client window", async () => {
  process.env.BETTER_AUTH_SECRET = randomBytes(32).toString("hex");
  const { authOptions } = await import("./auth.config.ts");
  assert.equal(authOptions.rateLimit.enabled, true);
  assert.equal(authOptions.rateLimit.max, 100);
  const auth = betterAuth({
    ...authOptions,
    database: memoryAdapter({}),
    rateLimit: { ...authOptions.rateLimit, max: 1 },
  });
  const status = async (ip) =>
    (
      await auth.handler(
        new Request(new URL("/api/auth/ok", authOptions.baseURL), {
          headers: { "x-antfly-client-ip": ip },
        })
      )
    ).status;
  assert.equal(await status("192.0.2.1"), 200);
  assert.equal(await status("192.0.2.1"), 429);
  assert.equal(await status("192.0.2.2"), 200);
});
