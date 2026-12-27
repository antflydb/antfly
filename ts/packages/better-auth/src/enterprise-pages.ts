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

import type { DBTransactionAdapter } from "better-auth";

// Better Auth can sort by only one field. Seek (parent, id) in two stages.
// An IN query ordered by parent gives complete ranges except for its last
// owner. Yield whole pages or a single owner for a dedicated range scan.
// Each caller chooses the cursor appropriate to its covering index.
async function* parentRanges<
  Parent extends string,
  Row extends { id: string } & Record<Parent, string>,
>(
  tx: DBTransactionAdapter,
  model: string,
  parent: Parent,
  ids: string[],
  select: string[],
  pageSize: number,
  where: Parameters<DBTransactionAdapter["findMany"]>[0]["where"] = []
): AsyncGenerator<Row[] | string> {
  const remaining = new Set(ids);
  while (remaining.size) {
    let owner = remaining.values().next().value;
    if (!owner) throw new Error("Invalid parent ID");
    if (remaining.size > 1) {
      // One page of lookahead distinguishes a dense owner from a small
      // tail. Each full probe consumes at least one page or identifies a
      // whole owner to stream, regardless of the distribution.
      const limit = 2 * pageSize;
      const page = await tx.findMany<Row>({
        model,
        select,
        where: [{ field: parent, operator: "in", value: [...remaining] }, ...where],
        sortBy: { field: parent, direction: "asc" },
        limit,
      });
      if (page.length < limit) {
        yield page;
        return;
      }
      const tail = page[page.length - 1];
      if (!tail || !remaining.has(tail[parent])) throw new Error("Invalid child page");
      owner = tail[parent];
      const complete = page.filter((row) => row[parent] !== owner);
      if (complete.length) {
        for (const row of complete) remaining.delete(row[parent]);
        yield complete;
        if (complete.length > pageSize) continue;
      }
    }
    remaining.delete(owner);
    yield owner;
  }
}

export async function* childPages<
  Parent extends string,
  Row extends { id: string } & Record<Parent, string>,
>(
  tx: DBTransactionAdapter,
  model: string,
  parent: Parent,
  ids: string[],
  select: string[],
  pageSize: number
): AsyncGenerator<Row[]> {
  for await (const owner of parentRanges<Parent, Row>(tx, model, parent, ids, select, pageSize)) {
    if (typeof owner !== "string") {
      yield owner;
      continue;
    }
    let cursor: string | undefined;
    for (;;) {
      const page: Row[] = await tx.findMany<Row>({
        model,
        select,
        where: [
          { field: parent, value: owner },
          ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
        ],
        sortBy: { field: "id", direction: "asc" },
        limit: pageSize,
      });
      yield page;
      if (page.length < pageSize) break;
      cursor = page[page.length - 1]?.id;
    }
  }
}

// The adapter has no compound cursor. Seek by expiration for the common
// case, and use an ID cursor only within a timestamp that straddles a
// boundary. This avoids walking preserved history or skipping tied rows.
export async function* livePages<T extends { id: string; expiresAt: Date }>(
  tx: DBTransactionAdapter,
  userId: string,
  now: Date,
  size: number,
  select?: string[]
): AsyncGenerator<T[]> {
  const owner = { field: "userId", value: userId };
  let after = now;
  for (;;) {
    const rows = await tx.findMany<T>({
      model: "session",
      where: [owner, { field: "expiresAt", operator: "gt", value: after }],
      sortBy: { field: "expiresAt", direction: "asc" },
      limit: size + 1,
      select,
    });
    rows.sort(
      (a, b) =>
        a.expiresAt.getTime() - b.expiresAt.getTime() || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0)
    );
    if (rows.length <= size) {
      if (rows.length) yield rows;
      return;
    }
    const last = rows[size - 1];
    const extra = rows[size];
    if (!last || !extra) throw new Error("Invalid session page");
    after = last.expiresAt;
    if (extra.expiresAt.getTime() !== after.getTime()) {
      yield rows.slice(0, size);
      continue;
    }
    const before = rows.filter((r) => r.expiresAt < after);
    if (before.length) yield before;
    let cursor: string | undefined;
    for (;;) {
      const tied: T[] = await tx.findMany<T>({
        model: "session",
        where: [
          owner,
          { field: "expiresAt", value: after },
          ...(cursor ? [{ field: "id", operator: "gt" as const, value: cursor }] : []),
        ],
        sortBy: { field: "id", direction: "asc" },
        limit: size,
        select,
      });
      if (tied.length) yield tied;
      if (tied.length < size) break;
      cursor = tied[tied.length - 1]?.id;
    }
  }
}

export type Reference = { token: string; expiresAt: number };
export type LiveIndex = Map<string, Reference>;
type LiveKey = { id: string; userId: string; token: string; expiresAt: Date };

// Emit complete indexes, including empty ones. Batch sparse owners in one
// read and retain at most one dense index while streaming tied expirations.
export async function* liveIndexes(tx: DBTransactionAdapter, owners: string[], now: Date) {
  const size = 256;
  const select = ["id", "userId", "token", "expiresAt"];
  for (let offset = 0; offset < owners.length; offset += 100) {
    const pending = new Set(owners.slice(offset, offset + 100));
    const ranges = parentRanges<"userId", LiveKey>(
      tx,
      "session",
      "userId",
      [...pending],
      select,
      size,
      [{ field: "expiresAt", operator: "gt", value: now }]
    );
    for await (const range of ranges) {
      const indexes = new Map<string, LiveIndex>();
      function append(row: LiveKey) {
        const entries = indexes.get(row.userId) ?? new Map<string, Reference>();
        entries.set(row.token, { token: row.token, expiresAt: row.expiresAt.getTime() });
        indexes.set(row.userId, entries);
      }
      if (typeof range === "string") {
        for await (const page of livePages<LiveKey>(tx, range, now, size, select))
          for (const row of page) append(row);
      } else {
        for (const row of range) append(row);
      }
      for (const owner of indexes.keys()) pending.delete(owner);
      if (indexes.size) yield indexes;
    }
    if (pending.size)
      yield new Map<string, LiveIndex>([...pending].map((owner) => [owner, new Map()]));
  }
}
