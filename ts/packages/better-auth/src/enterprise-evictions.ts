// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { AuthContext } from "@better-auth/core";
import type { DBTransactionAdapter } from "better-auth";
import { symmetricDecrypt, symmetricEncrypt } from "better-auth/crypto";

type Cache = NonNullable<AuthContext["secondaryStorage"]>;
type Reference = { token: string; expiresAt: number };
export const cacheConcurrency = 64;

export async function references(cache: Cache, userId: string): Promise<Reference[]> {
  const raw = await cache.get(`active-sessions-${userId}`);
  if (!raw) return [];
  const refs = typeof raw === "string" ? JSON.parse(raw) : raw;
  if (!Array.isArray(refs)) throw new Error("Invalid Better Auth session index");
  return refs;
}

// Better Auth 1.7 stores a JSON list of token references alongside the session
// keys. Read the current list *after* the deletes so newer logins are retained.
async function clearSessionReferences(cache: Cache, userId: string, removed: Set<string>) {
  if (!removed.size) return;
  const keys = [...removed];
  const failed = new Set<string>();
  for (let i = 0; i < keys.length; i += cacheConcurrency) {
    await Promise.all(
      keys.slice(i, i + cacheConcurrency).map(async (token) => {
        try {
          await cache.delete(token);
        } catch {
          // Continue evicting independent sessions and keep the failed keys
          // discoverable for the next logout.
          failed.add(token);
        }
      })
    );
  }
  await compactReferences(cache, userId, removed, failed);
  if (failed.size) throw new Error("Failed to evict committed Better Auth sessions");
}

async function compactReferences(
  cache: Cache,
  userId: string,
  removed: Set<string>,
  failed: Set<string>
) {
  const index = `active-sessions-${userId}`;
  const refs = await references(cache, userId);
  const now = Date.now();
  let latest = 0;
  const kept = refs.filter((ref) => {
    if ((removed.has(ref.token) && !failed.has(ref.token)) || ref.expiresAt <= now) return false;
    latest = Math.max(latest, ref.expiresAt);
    return true;
  });
  if (kept.length === refs.length) return;
  if (!kept.length) await cache.delete(index);
  else await cache.set(index, JSON.stringify(kept), Math.ceil((latest - now) / 1000));
}

type Evictions = Map<string, Set<string>>;
type Job = { id: string; attempts: number; payload: string };
export const cleanupModel = "antflySessionCleanup";
const jobSize = 256;

export function addEviction(removed: Evictions, owner: string, token: string) {
  const keys = removed.get(owner) ?? new Set<string>();
  keys.add(token);
  removed.set(owner, keys);
}

// Session tokens are bearer credentials. Persist only authenticated ciphertext
// and retain the key versions used by outstanding jobs across secret rotation.
export async function stageEvictions(
  ctx: AuthContext,
  tx: DBTransactionAdapter,
  directory: string,
  removed: Evictions
) {
  const jobs: string[] = [];
  const batch: [string, string][] = [];
  async function write() {
    const payload = await symmetricEncrypt({ key: ctx.secretConfig, data: JSON.stringify(batch) });
    const job = await tx.create({
      model: cleanupModel,
      data: { directory, payload, attempts: 0, nextAttempt: new Date().toISOString() },
    });
    jobs.push(job.id);
    batch.length = 0;
  }
  for (const [owner, keys] of removed) {
    for (const token of keys) {
      batch.push([owner, token]);
      if (batch.length === jobSize) await write();
    }
  }
  if (batch.length) await write();
  return jobs;
}

async function acknowledge(ctx: AuthContext, jobs: string[]) {
  for (let i = 0; i < jobs.length; i += jobSize) {
    await ctx.adapter.deleteMany({
      model: cleanupModel,
      where: [{ field: "id", operator: "in", value: jobs.slice(i, i + jobSize) }],
    });
  }
}

async function evictOwners(cache: Cache, removed: Evictions) {
  const failed = new Set<string>();
  for (const [owner, keys] of removed) {
    try {
      await clearSessionReferences(cache, owner, keys);
    } catch {
      failed.add(owner);
    }
  }
  return failed;
}

export async function finishEvictions(ctx: AuthContext, removed: Evictions, jobs: string[]) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  try {
    const failed = await evictOwners(cache, removed);
    if (!failed.size) {
      await acknowledge(ctx, jobs);
      return;
    }
  } catch {
    // An interrupted acknowledgement is safe to replay.
  }
  ctx.logger.error("Better Auth session cleanup pending, retry via maintain()");
}

export async function retryEvictions(ctx: AuthContext, directory: string) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  const now = new Date().toISOString();
  const jobs = await ctx.adapter.findMany<Job>({
    model: cleanupModel,
    where: [
      { field: "directory", value: directory },
      { field: "nextAttempt", operator: "lte", value: now },
    ],
    sortBy: { field: "nextAttempt", direction: "asc" },
    limit: 32,
  });
  // Multiple jobs can overlap or cover different pages of one logout.
  // Compact each owner's index once, even when a worker is catching up.
  const removed: Evictions = new Map();
  const owners = new Map<string, Set<string>>();
  for (const job of jobs) {
    try {
      const data = await symmetricDecrypt({ key: ctx.secretConfig, data: job.payload });
      const affected = new Set<string>();
      for (const [owner, token] of JSON.parse(data)) {
        addEviction(removed, owner, token);
        affected.add(owner);
      }
      owners.set(job.id, affected);
    } catch {
      // Back off unreadable jobs independently during a secret rotation.
    }
  }
  const failed = await evictOwners(cache, removed);
  const done: string[] = [];
  for (const job of jobs) {
    const affected = owners.get(job.id);
    if (affected && ![...affected].some((owner) => failed.has(owner))) {
      done.push(job.id);
    } else {
      const attempts = job.attempts + 1;
      const delay = Math.min(3600, 2 ** attempts);
      await ctx.adapter.updateMany({
        model: cleanupModel,
        where: [
          { field: "id", value: job.id },
          { field: "attempts", value: job.attempts },
        ],
        update: { attempts, nextAttempt: new Date(Date.now() + 1000 * delay).toISOString() },
      });
    }
  }
  await acknowledge(ctx, done);
  if (done.length !== jobs.length) throw new Error("Better Auth session cleanup pending");
}
