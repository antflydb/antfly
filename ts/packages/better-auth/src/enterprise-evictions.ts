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
const cacheConcurrency = 64;

export async function references(cache: Cache, userId: string): Promise<Reference[]> {
  const raw = await cache.get(`active-sessions-${userId}`);
  if (!raw) return [];
  const refs = typeof raw === "string" ? JSON.parse(raw) : raw;
  if (!Array.isArray(refs)) throw new Error("Invalid Better Auth session index");
  return refs;
}

type Evictions = Map<string, Set<string>>;
// Existing encrypted [owner, token] entries remain readable. An absent owner
// needs a cache lookup. The optional marker means only the index needs repair.
export type Entry = [owner: string | null, token: string, indexOnly?: 1];
export type Job = { id: string; attempts: number; payload: string; entries?: Entry[] };
export const cleanupModel = "antflySessionCleanup";
const jobSize = 256;

export function addEviction(removed: Evictions, owner: string, token: string) {
  const keys = removed.get(owner) ?? new Set<string>();
  keys.add(token);
  removed.set(owner, keys);
}

function encrypt(ctx: AuthContext, entries: Entry[]) {
  return symmetricEncrypt({ key: ctx.secretConfig, data: JSON.stringify(entries) });
}

// Persist even a token without a database row before commit. The worker can
// recover its owner if the process exits before the first cache operation.
export async function stageCacheJobs(
  ctx: AuthContext,
  tx: DBTransactionAdapter,
  directory: string,
  removed: Evictions,
  missing?: Set<string>
) {
  const jobs: Job[] = [];
  let batch: Entry[] = [];
  async function write() {
    const payload = await encrypt(ctx, batch);
    const job = await tx.create({
      model: cleanupModel,
      data: { directory, payload, attempts: 0, nextAttempt: new Date().toISOString() },
    });
    jobs.push({ id: job.id, attempts: 0, payload, entries: batch });
    batch = [];
  }
  for (const [owner, keys] of removed) {
    for (const token of keys) {
      // A later logout of the same token may have found no database row.
      missing?.delete(token);
      batch.push([owner, token]);
      if (batch.length === jobSize) await write();
    }
  }
  if (missing) {
    for (const token of missing) {
      batch.push([null, token]);
      if (batch.length === jobSize) await write();
    }
  }
  if (batch.length) await write();
  return jobs;
}

// A single iterator shares the concurrency budget across all owners and all
// pages. Don't allocate a promise for every key in a large account.
export async function pooled<T>(
  items: Iterable<T>,
  size: number,
  work: (item: T) => Promise<void>
) {
  const next = items[Symbol.iterator]();
  async function worker() {
    for (;;) {
      const item = next.next();
      if (item.done) return;
      await work(item.value);
    }
  }
  await Promise.all(Array.from({ length: Math.min(cacheConcurrency, size) }, worker));
}

export async function compactReferences(cache: Cache, userId: string, removed: Set<string>) {
  const index = `active-sessions-${userId}`;
  const refs = await references(cache, userId);
  const now = Date.now();
  let latest = 0;
  const kept = refs.filter((ref) => {
    if (removed.has(ref.token) || ref.expiresAt <= now) return false;
    latest = Math.max(latest, ref.expiresAt);
    return true;
  });
  if (kept.length === refs.length) return;
  if (!kept.length) await cache.delete(index);
  else await cache.set(index, JSON.stringify(kept), Math.ceil((latest - now) / 1000));
}

// A maintenance worker and the committing request can overlap. A stale
// attempt must never replace a newer, smaller set of outstanding keys.
export async function saveProgress(
  ctx: AuthContext,
  job: Job,
  remaining: Entry[] | undefined,
  retry: boolean
) {
  const attempts = job.attempts + Number(retry);
  // Keep unchanged entries by reference. A complete cache outage should
  // only advance the retry schedule, without rewriting encrypted batches.
  const changed =
    remaining &&
    (remaining.length !== job.entries?.length ||
      remaining.some((entry, i) => entry !== job.entries?.[i]));
  if (!changed && !retry) return true;
  const payload = changed ? await encrypt(ctx, remaining) : undefined;
  const saved = await ctx.adapter.updateMany({
    model: cleanupModel,
    where: [
      { field: "id", value: job.id },
      { field: "attempts", value: job.attempts },
      { field: "payload", value: job.payload },
    ],
    update: {
      ...(payload ? { payload } : {}),
      ...(retry
        ? {
            attempts,
            nextAttempt: new Date(Date.now() + 1000 * Math.min(3600, 2 ** attempts)).toISOString(),
          }
        : {}),
    },
  });
  if (saved && payload) job.payload = payload;
  return !!saved;
}

async function resolveOwners(
  ctx: AuthContext,
  cache: Cache,
  jobs: Job[],
  unknown: Map<string, string | null | undefined>
) {
  await pooled(unknown.keys(), unknown.size, async (token) => {
    try {
      const raw = await cache.get(token);
      if (raw == null) {
        unknown.set(token, null);
        return;
      }
      const value = typeof raw === "string" ? JSON.parse(raw) : raw;
      if (value?.session?.token === token && typeof value.session.userId === "string")
        unknown.set(token, value.session.userId);
    } catch {
      // Leave the encrypted lookup pending.
    }
  });

  for (const job of jobs) {
    if (!job.entries) continue;
    if (job.entries.some(([owner]) => owner === null)) {
      const resolved: Entry[] = [];
      for (const entry of job.entries) {
        const [owner, token] = entry;
        const found = unknown.get(token);
        if (owner !== null || found === undefined) resolved.push(entry);
        else if (found !== null) resolved.push([found, token]);
      }
      // Persist ownership before removing the only cached copy of it. A
      // crash between token and index deletion can then resume either step.
      if (!(await saveProgress(ctx, job, resolved, false))) {
        job.entries = undefined;
        continue;
      }
      job.entries = resolved;
    }
  }
}

// Combine jobs before deleting keys. An owner may span several pages and
// independently scheduled jobs can overlap.
async function evict(cache: Cache, jobs: Job[]) {
  const byOwner: Evictions = new Map();
  const tokens = new Set<string>();
  for (const job of jobs) {
    if (!job.entries) continue;
    for (const [owner, token, indexOnly] of job.entries) {
      if (owner === null) continue;
      addEviction(byOwner, owner, token);
      if (!indexOnly) tokens.add(token);
    }
  }
  const failed = new Set<string>();
  await pooled(tokens, tokens.size, async (token) => {
    try {
      await cache.delete(token);
    } catch {
      failed.add(token);
    }
  });
  const indexes = new Set<string>();
  await pooled(byOwner, byOwner.size, async ([owner, removed]) => {
    for (const token of removed) if (failed.has(token)) removed.delete(token);
    try {
      // Reread once after the deletions so concurrent logins are retained.
      await compactReferences(cache, owner, removed);
    } catch {
      indexes.add(owner);
    }
  });

  return { failed, indexes };
}

export async function readEntries(ctx: AuthContext, job: Job): Promise<Entry[]> {
  if (!job.entries) {
    const data = await symmetricDecrypt({ key: ctx.secretConfig, data: job.payload });
    job.entries = JSON.parse(data) as Entry[];
  }
  return job.entries;
}

async function drain(ctx: AuthContext, cache: Cache, jobs: Job[], retry: boolean) {
  const unknown = new Map<string, string | null | undefined>();
  let pending = false;
  for (const job of jobs) {
    if (!job.entries) {
      try {
        job.entries = await readEntries(ctx, job);
      } catch {
        // Leave unreadable jobs independent during secret rotation.
        pending = true;
        await saveProgress(ctx, job, undefined, true);
        continue;
      }
    }
    for (const [owner, token] of job.entries) if (owner === null) unknown.set(token, undefined);
  }
  if (unknown.size) await resolveOwners(ctx, cache, jobs, unknown);
  const { failed, indexes } = await evict(cache, jobs);

  const done: string[] = [];
  for (const job of jobs) {
    if (!job.entries) continue;
    const remaining: Entry[] = [];
    for (const entry of job.entries) {
      const [owner, token, indexOnly] = entry;
      if (owner === null || failed.has(token)) remaining.push(entry);
      else if (indexes.has(owner)) remaining.push(indexOnly ? entry : [owner, token, 1]);
    }
    if (remaining.length === 0) done.push(job.id);
    else {
      pending = true;
      await saveProgress(ctx, job, remaining, retry);
    }
  }
  await completeJobs(ctx, done);
  if (pending) throw new Error("Better Auth session cleanup pending");
}
export async function completeJobs(ctx: AuthContext, done: string[]) {
  for (let i = 0; i < done.length; i += jobSize) {
    await ctx.adapter.deleteMany({
      model: cleanupModel,
      where: [{ field: "id", operator: "in", value: done.slice(i, i + jobSize) }],
    });
  }
}

export async function finishEvictions(ctx: AuthContext, jobs: Job[]) {
  if (!ctx.secondaryStorage || !jobs.length) return;
  try {
    await drain(ctx, ctx.secondaryStorage, jobs, false);
  } catch {
    ctx.logger.error("Better Auth session cleanup pending, retry via maintain()");
  }
}

export async function retryEvictions(ctx: AuthContext, directory: string) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  const jobs = await dueJobs(ctx, directory);
  if (jobs.length) await drain(ctx, cache, jobs, true);
}
export function dueJobs(ctx: AuthContext, directory: string) {
  return ctx.adapter.findMany<Job>({
    model: cleanupModel,
    where: [
      { field: "directory", value: directory },
      { field: "nextAttempt", operator: "lte", value: new Date().toISOString() },
    ],
    sortBy: { field: "nextAttempt", direction: "asc" },
    limit: 32,
  });
}
