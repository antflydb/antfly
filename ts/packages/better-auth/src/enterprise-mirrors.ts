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
  compactReferences,
  completeJobs,
  dueJobs,
  type Entry,
  type Job,
  pooled,
  readEntries,
  references,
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

// One read/modify/write per owner in a page. A missing row on replay may
// mean logout or expiry while the publisher was unavailable.
async function publish(ctx: AuthContext, cache: Cache, entries: Entry[]) {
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
    ? await ctx.adapter.findMany<{ id: string }>({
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
  // Update removed owners first, including the previous owner of a moved session.
  await pooled(stale, stale.size, async ([owner, keys]) => {
    try {
      await compactReferences(cache, owner, keys);
    } catch {
      for (const key of keys) failed.add(key);
    }
  });
  await pooled(grouped, grouped.size, async ([owner, group]) => {
    try {
      if (!owners.has(owner)) throw new Error("Missing session user");
      const refs = await references(cache, owner);
      const now = Date.now();
      const updated = new Map<string, { token: string; expiresAt: number }>();
      for (const ref of refs) if (ref.expiresAt > now) updated.set(ref.token, ref);
      let dirty = updated.size !== refs.length;
      for (const { token, expiresAt } of group) {
        const deadline = expiresAt.getTime();
        if (deadline > now && updated.get(token)?.expiresAt !== deadline) {
          updated.set(token, { token, expiresAt: deadline });
          dirty = true;
        }
      }
      // A profile-only change does not need to serialize or replace the
      // owner's entire active index. Keep the token write independent.
      if (!dirty) return;
      const sorted = [...updated.values()].sort((a, b) => a.expiresAt - b.expiresAt);
      const ttl = Math.ceil(((sorted.at(-1)?.expiresAt ?? now) - now) / 1000);
      if (ttl > 0) await cache.set(`active-sessions-${owner}`, JSON.stringify(sorted), ttl);
    } catch {
      for (const row of group) failed.add(row.token);
    }
  });
  // An index failure must not prevent refreshing an existing cache entry.
  await pooled(rows, rows.length, async ({ antflySessionVersion: _, ...session }) => {
    const user = owners.get(session.userId);
    if (!user) return;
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
  const changed = new Set<string>();
  for (const token of tokens) {
    const before = byToken.get(token);
    const after = current.get(token);
    if (
      before?.id !== after?.id ||
      before?.userId !== after?.userId ||
      before?.antflySessionVersion !== after?.antflySessionVersion
    )
      changed.add(token);
  }
  return { failed, changed };
}

async function drain(ctx: AuthContext, jobs: Job[], retry: boolean) {
  const cache = ctx.secondaryStorage;
  if (!cache) return;
  const done: string[] = [];
  let pending = false;
  for (const job of jobs) {
    try {
      const entries = await readEntries(ctx, job);
      const failed = new Set<string>();
      for (let i = 0; i < entries.length; i += 100) {
        let batch = entries.slice(i, i + 100);
        // Bound immediate reconciliation under continuous writes. Persist the
        // unresolved keys for the next maintenance pass.
        for (let n = 0; batch.length && n < 3; n++) {
          const result = await publish(ctx, cache, batch);
          for (const token of result.failed) failed.add(token);
          batch = batch.filter(([, token]) => result.changed.has(token) && !failed.has(token));
        }
        for (const [, token] of batch) failed.add(token);
      }
      if (!failed.size) {
        done.push(job.id);
        continue;
      }
      pending = true;
      await saveProgress(
        ctx,
        job,
        entries.filter(([, token]) => failed.has(token)),
        retry
      );
    } catch {
      pending = true;
      if (retry) await saveProgress(ctx, job, undefined, true);
    }
  }
  await completeJobs(ctx, done);
  if (pending) throw new Error("Session publication pending");
}

export async function finishPublications(ctx: AuthContext, jobs: Job[]) {
  try {
    await drain(ctx, jobs, false);
  } catch {
    ctx.logger.error("Better Auth session publication pending, retry via maintain()");
  }
}
export async function retryPublications(ctx: AuthContext, directory: string) {
  if (!ctx.secondaryStorage) return;
  await drain(ctx, await dueJobs(ctx, partition(directory)), true);
}
