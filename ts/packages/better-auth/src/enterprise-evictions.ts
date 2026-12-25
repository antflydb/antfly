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

import { randomUUID } from "node:crypto";
import type { AuthContext } from "@better-auth/core";
import type { DBTransactionAdapter } from "better-auth";
import { symmetricDecrypt, symmetricEncrypt } from "better-auth/crypto";
import { type LiveIndex, liveIndexes, type Reference } from "./enterprise-pages.js";

type Cache = NonNullable<AuthContext["secondaryStorage"]>;
const cacheConcurrency = 64;

// Propagate transport failures so unfinished work stays durable. A retry
// can replace the index even if cache reads are down.
async function indexEntries(cache: Cache, userId: string): Promise<unknown[]> {
  const raw = await cache.get(`active-sessions-${userId}`);
  if (!raw) return [];
  try {
    const refs = typeof raw === "string" ? JSON.parse(raw) : raw;
    return Array.isArray(refs) ? refs : [];
  } catch {
    return [];
  }
}

function isReference(ref: unknown): ref is Reference {
  return (
    !!ref &&
    typeof ref === "object" &&
    "token" in ref &&
    typeof ref.token === "string" &&
    !!ref.token &&
    "expiresAt" in ref &&
    Number.isFinite(ref.expiresAt)
  );
}

// Logout must still see valid cache-only entries in a damaged index.
// Callers deduplicate these candidates with the live database sessions.
export async function references(cache: Cache, userId: string): Promise<Reference[]> {
  return (await indexEntries(cache, userId)).filter(isReference);
}

// Only merge edits into a well-formed index. A cache miss, empty index
// or corrupt entry requires rebuilding from the authoritative live rows.
async function readIndex(cache: Cache, userId: string): Promise<Reference[] | null> {
  const refs = await indexEntries(cache, userId);
  if (!refs.length) return null;
  const seen = new Set<string>();
  const valid = refs.every((ref): ref is Reference => {
    if (!isReference(ref) || seen.has(ref.token)) return false;
    seen.add(ref.token);
    return true;
  });
  return valid ? refs : null;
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

type IndexRow = { userId: string; version: string };
export type IndexEdit = { remove?: Set<string>; add?: Reference[]; full?: boolean };
const indexModel = "antflySessionIndex";

async function versions(ctx: AuthContext, owners: string[]) {
  const rows = await ctx.adapter.findMany<IndexRow>({
    model: indexModel,
    where: [{ field: "userId", operator: "in", value: owners }],
    limit: owners.length,
  });
  return new Map(rows.map((r) => [r.userId, r.version]));
}

// The cache has no conditional writes. Sample a database fence before the
// cache read, then advance it conditionally AFTER writing. Two workers that
// read the same index cannot both finish without one rebuilding it. A fresh
// nonce is shared only by owners in this batch and is never reused.
export async function editIndexes(
  ctx: AuthContext,
  cache: Cache,
  edits: Map<string, IndexEdit>,
  replay: boolean
) {
  const failed = new Set<string>();
  const ids = [...edits.keys()];
  for (let offset = 0; offset < ids.length; offset += 100) {
    let pending = ids.slice(offset, offset + 100);
    for (let attempt = 0; pending.length && attempt < 3; attempt++) {
      const before = await versions(ctx, pending);
      const changed: string[] = [];
      const fresh: string[] = [];
      const rebuild = replay || attempt > 0;
      const rebuildOwners = new Map<string, Reference[] | null>();
      async function write(owner: string, refs: Reference[] | null, entries: LiveIndex) {
        try {
          if (
            refs &&
            entries.size === refs.length &&
            refs.every((r) => entries.get(r.token)?.expiresAt === r.expiresAt)
          )
            return;
          const sorted = [...entries.values()].sort((a, b) => a.expiresAt - b.expiresAt);
          const ttl = Math.ceil(((sorted.at(-1)?.expiresAt ?? 0) - Date.now()) / 1000);
          if (ttl > 0) await cache.set(`active-sessions-${owner}`, JSON.stringify(sorted), ttl);
          else await cache.delete(`active-sessions-${owner}`);
          (before.has(owner) ? changed : fresh).push(owner);
        } catch {
          failed.add(owner);
        }
      }
      await pooled(pending, pending.length, async (owner) => {
        try {
          const edit = edits.get(owner);
          if (!edit) throw new Error("Missing session index change");
          const refs = rebuild ? null : await readIndex(cache, owner);
          if (!refs || edit.full) {
            rebuildOwners.set(owner, refs);
            return;
          }
          const now = Date.now();
          const merged = new Map<string, Reference>();
          for (const ref of refs)
            if (ref.expiresAt > now && !edit.remove?.has(ref.token)) merged.set(ref.token, ref);
          for (const ref of edit.add ?? []) if (ref.expiresAt > now) merged.set(ref.token, ref);
          await write(owner, refs, merged);
        } catch {
          failed.add(owner);
        }
      });
      // Replays can resume between the cache write and the CAS. Read live
      // ranges under the same fence as incremental edits, once per batch.
      try {
        for await (const indexes of liveIndexes(
          ctx.adapter,
          [...rebuildOwners.keys()],
          new Date()
        )) {
          await pooled(indexes, indexes.size, async ([owner, entries]) => {
            await write(owner, rebuildOwners.get(owner) ?? null, entries);
            rebuildOwners.delete(owner);
          });
        }
      } catch {
        // Still advance the fences for owners already written. Leave only
        // the unfinished ranges in the durable retry queue.
        for (const owner of rebuildOwners.keys()) failed.add(owner);
      }
      pending = [];
      const version = randomUUID();
      if (changed.length) {
        const count = await ctx.adapter.updateMany({
          model: indexModel,
          where: [
            { field: "userId", operator: "in", value: changed },
            {
              field: "version",
              operator: "in",
              value: [...new Set(before.values())],
            },
          ],
          update: { version },
        });
        if (count !== changed.length) {
          const current = await versions(ctx, changed);
          pending = changed.filter((id) => current.get(id) !== version);
        }
      }
      if (fresh.length) {
        // First publication races on a unique key. Deleted users have no
        // fence to create and no future logins to merge.
        const unknown = fresh.filter((id) => !edits.get(id)?.add);
        const existing = fresh.filter((id) => edits.get(id)?.add).map((id) => ({ id }));
        if (unknown.length)
          existing.push(
            ...(await ctx.adapter.findMany<{ id: string }>({
              model: "user",
              where: [{ field: "id", operator: "in", value: unknown }],
              select: ["id"],
              limit: unknown.length,
            }))
          );
        await pooled(existing, existing.length, async ({ id }) => {
          try {
            await ctx.adapter.create({ model: indexModel, data: { userId: id, version } });
          } catch {
            pending.push(id);
          }
        });
      }
    }
    for (const id of pending) failed.add(id);
  }
  return failed;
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
async function evict(ctx: AuthContext, cache: Cache, jobs: Job[], retry: boolean) {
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
  const edits = new Map<string, IndexEdit>();
  for (const [owner, removed] of byOwner) {
    for (const token of removed) if (failed.has(token)) removed.delete(token);
    if (removed.size) edits.set(owner, { remove: removed });
  }
  const indexes = await editIndexes(ctx, cache, edits, retry);
  return { failed, indexes, tokens };
}

export async function readEntries(ctx: AuthContext, job: Job): Promise<Entry[]> {
  if (!job.entries) {
    const data = await symmetricDecrypt({ key: ctx.secretConfig, data: job.payload });
    job.entries = JSON.parse(data) as Entry[];
  }
  return job.entries;
}

type Restore = (ctx: AuthContext, cache: Cache, tokens: Set<string>) => Promise<Set<string>>;

async function drain(
  ctx: AuthContext,
  cache: Cache,
  jobs: Job[],
  retry: boolean,
  restore: Restore
) {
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
  const { failed, indexes, tokens } = await evict(ctx, cache, jobs, retry);
  // A newer publication can finish before our delete reaches the cache.
  // Keep the encrypted job until both the token and index have converged.
  for (const token of await restore(ctx, cache, tokens)) failed.add(token);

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

export async function finishEvictions(ctx: AuthContext, jobs: Job[], restore: Restore) {
  if (!ctx.secondaryStorage || !jobs.length) return;
  try {
    await drain(ctx, ctx.secondaryStorage, jobs, false, restore);
  } catch {
    ctx.logger.error("Better Auth session cleanup pending, retry via maintain()");
  }
}

export async function retryEvictions(ctx: AuthContext, directory: string, restore: Restore) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  const jobs = await dueJobs(ctx, directory);
  if (jobs.length) await drain(ctx, cache, jobs, true, restore);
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
