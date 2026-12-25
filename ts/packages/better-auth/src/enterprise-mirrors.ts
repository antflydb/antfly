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
import {
  addEviction,
  completeJobs,
  dueJobs,
  type Entry,
  editIndexes,
  type IndexEdit,
  type Job,
  pooled,
  readEntries,
  releaseJobs,
  saveProgress,
  stageCacheJobs,
} from "./enterprise-evictions.js";

type Row = {
  id: string;
  userId: string;
  token: string;
  expiresAt: Date;
  antflySessionVersion?: string | null;
};
type Cache = NonNullable<AuthContext["secondaryStorage"]>;

// Use a disjoint queue partition. Older workers only select their directory's
// eviction records and must never interpret a publication as a deletion.
const partition = (directory: string) => `publish:${directory}`;

export function stagePublications(
  ctx: AuthContext,
  tx: DBTransactionAdapter,
  directory: string,
  mirrors: Map<string, string>,
  removed?: Map<string, Set<string>>,
  missing?: Set<string>
) {
  const owners = new Map<string, Set<string>>();
  for (const [token, owner] of mirrors) {
    if (!removed?.get(owner)?.has(token) && !missing?.has(token)) addEviction(owners, owner, token);
  }
  return stageCacheJobs(ctx, tx, partition(directory), owners);
}

async function live(ctx: AuthContext, tokens: string[], verify = false) {
  return ctx.adapter.findMany<Row>({
    model: "session",
    where: [
      { field: "token", operator: "in", value: tokens },
      { field: "expiresAt", operator: "gt", value: new Date() },
    ],
    ...(verify ? { select: ["id", "userId", "token", "antflySessionVersion"] } : {}),
    limit: tokens.length,
  });
}

const pageSize = 100;
type IndexPass = {
  retry: boolean;
  acrossPages: Set<string>;
  results: Map<string, boolean>;
};

// stageCacheJobs groups a transaction's keys by owner before slicing jobs.
// Inspect just page boundaries. Any owner crossing one needs a single full
// reconciliation. Keep the incremental path for owners on only one page.
function indexPass(jobs: Job[], retry: boolean): IndexPass {
  const acrossPages = new Set<string>();
  let last: string | null | undefined;
  if (!retry) {
    for (const { entries } of jobs) {
      if (!entries) continue;
      for (let i = 0; i < entries.length; i += pageSize) {
        const owner = entries[i]?.[0];
        if (owner && owner === last) acrossPages.add(owner);
        last = entries[Math.min(i + pageSize, entries.length) - 1]?.[0];
      }
    }
  }
  return { retry, acrossPages, results: new Map() };
}

// One read/modify/write per owner in a page. A missing row on replay may
// mean logout or expiry while the publisher was unavailable.
async function publish(ctx: AuthContext, cache: Cache, entries: Entry[], pass: IndexPass) {
  const tokens = entries.map(([, token]) => token);
  const rows = await live(ctx, tokens);
  const byToken = new Map(rows.map((row) => [row.token, row]));
  const grouped = new Map<string, Row[]>();
  const stale = new Map<string, Set<string>>();
  const failed = new Set<string>();
  for (const [owner, token] of entries) {
    if (!owner) throw new Error("Missing publication owner");
    const row = byToken.get(token);
    if (!row || owner !== row.userId) addEviction(stale, owner, token);
    if (row) {
      const group = grouped.get(row.userId) ?? [];
      group.push(row);
      grouped.set(row.userId, group);
    }
  }
  const users = grouped.size
    ? await ctx.adapter.findMany<{ id: string; antflyProfileVersion?: string | null }>({
        model: "user",
        where: [{ field: "id", operator: "in", value: [...grouped.keys()] }],
        limit: grouped.size,
      })
    : [];
  const owners = new Map(users.map((u) => [u.id, u]));
  await pooled(tokens, tokens.length, async (token) => {
    if (!byToken.has(token)) {
      try {
        await cache.delete(token);
      } catch {
        failed.add(token);
      }
    }
  });
  const edits = new Map<string, IndexEdit>();
  for (const [owner, remove] of stale) edits.set(owner, { remove });
  for (const [owner, group] of grouped) {
    if (!owners.has(owner)) {
      for (const row of group) failed.add(row.token);
      continue;
    }
    edits.set(owner, {
      ...edits.get(owner),
      add: group.map((row) => ({ token: row.token, expiresAt: row.expiresAt.getTime() })),
    });
  }
  // A full rebuild covers later pages and jobs too. Preserve all pending
  // entries of an owner whose index could not be repaired in this pass.
  const needed = new Map<string, IndexEdit>();
  for (const [owner, edit] of edits) {
    if (pass.results.has(owner)) continue;
    if (pass.acrossPages.has(owner)) edit.full = true;
    needed.set(owner, edit);
  }
  const rejected = await editIndexes(ctx, cache, needed, pass.retry);
  for (const [owner, edit] of needed) {
    if (pass.retry || edit.full) pass.results.set(owner, !rejected.has(owner));
  }
  for (const owner of edits.keys()) {
    if (!rejected.has(owner) && pass.results.get(owner) !== false) continue;
    for (const row of grouped.get(owner) ?? []) failed.add(row.token);
    for (const key of stale.get(owner) ?? []) failed.add(key);
  }
  // An index failure must not prevent refreshing an existing cache entry.
  await pooled(rows, rows.length, async ({ antflySessionVersion: _, ...session }) => {
    const owner = owners.get(session.userId);
    if (!owner) return;
    const { antflyProfileVersion: _version, ...user } = owner;
    try {
      const ttl = Math.ceil((session.expiresAt.getTime() - Date.now()) / 1000);
      if (ttl > 0) await cache.set(session.token, JSON.stringify({ session, user }), ttl);
      else await cache.delete(session.token);
    } catch {
      failed.add(session.token);
    }
  });
  // SecondaryStorage has no compare-and-set. Recheck *after* publishing
  // against the shared database so a delayed writer repairs an overlapping
  // commit even when the other publisher was on a different replica.
  const current = new Map((await live(ctx, tokens, true)).map((row) => [row.token, row]));
  // A user update can race a session write without touching any session
  // columns. Compare an opaque profile revision, even for same-ms updates.
  const profiles = owners.size
    ? await ctx.adapter.findMany<{ id: string; antflyProfileVersion?: string | null }>({
        model: "user",
        where: [{ field: "id", operator: "in", value: [...owners.keys()] }],
        select: ["id", "antflyProfileVersion"],
        limit: owners.size,
      })
    : [];
  const versions = new Map(profiles.map((r) => [r.id, r.antflyProfileVersion]));
  const changed = new Set<string>();
  for (const token of tokens) {
    const before = byToken.get(token);
    const after = current.get(token);
    if (
      (before &&
        (!versions.has(before.userId) ||
          versions.get(before.userId) !== owners.get(before.userId)?.antflyProfileVersion)) ||
      before?.id !== after?.id ||
      before?.userId !== after?.userId ||
      before?.antflySessionVersion !== after?.antflySessionVersion
    )
      changed.add(token);
  }
  return { failed, changed };
}

// An eviction can overlap a later renewal, move to another owner, or
// replacement of the same key. Check the committed rows after the delete,
// normally just one indexed probe per job. Use the regular publication
// checks for any live keys, retaining unresolved work for maintenance.
export async function restoreLive(ctx: AuthContext, cache: Cache, tokens: Set<string>) {
  const failed = new Set<string>();
  const pass = indexPass([], true);
  const keys: string[] = [];
  async function check() {
    try {
      const rows = await live(ctx, keys, true);
      for (let i = 0; i < rows.length; i += pageSize) {
        const entries: Entry[] = rows.slice(i, i + pageSize).map((row) => [row.userId, row.token]);
        const result = await publish(ctx, cache, entries, pass);
        for (const key of result.failed) failed.add(key);
        for (const key of result.changed) failed.add(key);
      }
    } catch {
      for (const key of keys) failed.add(key);
    }
    keys.length = 0;
  }
  for (const key of tokens) {
    keys.push(key);
    if (keys.length === 256) await check();
  }
  if (keys.length) await check();
  return failed;
}

async function drain(ctx: AuthContext, jobs: Job[], retry: boolean) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  const pass = indexPass(jobs, retry);
  const done: Job[] = [];
  let pending = false;
  for (const job of jobs) {
    try {
      const entries = await readEntries(ctx, job);
      const failed = new Set<string>();
      for (let i = 0; i < entries.length; i += pageSize) {
        let batch = entries.slice(i, i + pageSize);
        // Bound immediate reconciliation under continuous writes. Persist the
        // unresolved keys for the next maintenance pass.
        for (let n = 0; batch.length && n < 3; n++) {
          const result = await publish(ctx, cache, batch, pass);
          for (const token of result.failed) failed.add(token);
          batch = batch.filter(([, token]) => result.changed.has(token) && !failed.has(token));
        }
        for (const [, token] of batch) failed.add(token);
      }
      if (!failed.size) {
        done.push(job);
        continue;
      }
      pending = true;
      await saveProgress(
        ctx,
        job,
        entries.filter(([, token]) => failed.has(token)),
        retry ? "backoff" : "release"
      );
    } catch {
      pending = true;
      await saveProgress(ctx, job, undefined, retry ? "backoff" : "release");
    }
  }
  await completeJobs(ctx, done);
  if (pending) throw new Error("Session publication pending");
}

export async function finishPublications(ctx: AuthContext, jobs: Job[]) {
  try {
    await drain(ctx, jobs, false);
  } catch {
    await releaseJobs(ctx, jobs);
    ctx.logger.error("Better Auth session publication pending, retry via maintain()");
  }
}
export async function retryPublications(ctx: AuthContext, directory: string) {
  if (!ctx.secondaryStorage) return;
  await drain(ctx, await dueJobs(ctx, partition(directory)), true);
}
