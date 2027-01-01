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

//! Immutable, content-addressed tenant index pages. The membership row is
//! checked by normal SQL and RLS. The grant, never a caller argument,
//! chooses the collection, approved table, generation and root digest.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const engine = local.sql_runtime.tenant_retrieval;
const http = @import("antfly_source_root").antfly_sources.http_server;
const grants = @import("tenant_grant.zig");
const A = std.mem.Allocator;
const S = []const u8;
const Json = std.json.Value;
const Context = local.api_operation.RequestContext;
const live = @import("tenant_knowledge.zig");
const Manifest = struct {
    authority: ?live.Policy = null,
    membership_table_id: u64 = 0,
    version: u8,
    tenant_id: S,
    audience_id: S,
    collection: S,
    generation: u64,
    dimensions: u16,
    rows: u32,
    pages: []const S,
    page_rows: []const u16 = &.{},
    last_ids: []const S = &.{},
};

// Version 3 and later keep the data pages common to the audience. Only the issuer
// may select this immutable bitmap. Its ordinals refer to one exact root,
// credential and lease, including for a read already in progress.
const Visibility = struct {
    bits: S,
    count: usize,

    fn read(a: A, raw: S, cut: grants.Cut, rows: usize) !Visibility {
        if (raw.len > 32 << 10) return error.Forbidden;
        const record = record_reader.parseFromSliceLeaky(struct {
            version: u8,
            grant_key: S,
            revision: u64,
            expires: i64,
            publication: S,
            allow: S,
        }, a, raw, .{}) catch return error.Forbidden;
        if (record.revision != cut.revision or record.expires != cut.access_expires or
            !std.mem.eql(u8, record.grant_key, cut.grant_key) or
            !std.mem.eql(u8, record.publication, (cut.publication orelse return error.Forbidden).digest)) return error.Forbidden;
        const bits = try engine.document_search.decodeVisibility(a, record.version, record.allow, rows);
        var count: usize = 0;
        for (bits) |b| count += @popCount(b);
        return .{ .bits = bits, .count = count };
    }

    fn allows(self: Visibility, index: usize) bool {
        return (self.bits[index / 8] & (@as(u8, 1) << @intCast(index % 8))) != 0;
    }

    fn any(self: Visibility, start: usize, len: usize) bool {
        var i = start;
        const end = start + len;
        while (i < end and i % 8 != 0) : (i += 1) if (self.allows(i)) return true;
        if (i == end) return false;
        const full = end / 8;
        if (!std.mem.allEqual(u8, self.bits[i / 8 .. full], 0)) return true;
        for (full * 8..end) |j| if (self.allows(j)) return true;
        return false;
    }
};
const Block = struct { digest: S, rows: u16 };
const Page = struct {
    owners: []const live.Owner = &.{},
    vectors: []const Block = &.{},
    revisions: []const u64 = &.{},
    tenant_id: S,
    audience_id: S,
    collection: S,
    generation: u64,
    rows: []const [5]S,
    angular: []const struct { bucket: u16, docs: []const u16 },
    terms: []const struct { term: S, docs: []const u16 },
};

fn fetch(a: A, server: *http.ApiHttpServer, table: S, prefix: S, digest: S, ctx: Context) !S {
    try ctx.ensureActive();
    if (digest.len != 64) return error.Forbidden;
    for (digest) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.Forbidden;
    const key = try std.fmt.allocPrint(a, "{s}p1/{s}", .{ prefix, digest });
    const reader = server.table_reads orelse return error.Forbidden;
    const doc = (try reader.lookup(a, table, key, .{ .retry_remote_read_index = true, .execution_deadline_ns = ctx.deadline_ns, .cancellation = ctx.cancellation }, .read_index)) orelse return error.Forbidden;
    if (doc.json.len > 2 << 20) return error.SqlProgramLimitExceeded;
    const envelope = record_reader.parseFromSliceLeaky(struct { index_page: S }, a, doc.json, .{}) catch return error.Forbidden;
    if (envelope.index_page.len > 512 << 10) return error.SqlProgramLimitExceeded;
    var hashed: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(envelope.index_page, &hashed, .{});
    if (!std.mem.eql(u8, &std.fmt.bytesToHex(hashed, .lower), digest)) return error.Forbidden;
    return envelope.index_page;
}

// Version 1 projection, kept in sync with the SDK publisher. Deterministic
// signed planes avoid putting random seeds or platform hashes on the wire.
const queryBits = engine.resolution.queryBits;

fn matchesTerm(text: S, term: S) bool {
    var words = std.mem.tokenizeAny(u8, text, " \t\n\r.,!?;:/()[]{}\"");
    while (words.next()) |word| if (std.ascii.eqlIgnoreCase(word, term)) return true;
    return false;
}

// Only one decoded vector block is live at a time. The immutable
// directory authenticates both the expected row count and the digest.
const BlockReader = struct {
    arena: std.heap.ArenaAllocator,
    blocks: []const Block,
    manifest: *const Manifest,
    table_id: u64,
    server: *http.ApiHttpServer,
    table: S,
    prefix: S,
    ctx: Context,
    remaining: usize,
    base: usize = 0,
    data: ?[]const S = null,
    fetched: usize = 0,

    positions: ?[]const u32,

    fn load(ptr: *anyopaque, visible: usize) ![]const f64 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const ordinal: usize = if (self.positions) |positions| positions[visible] else visible;
        if (ordinal < self.base) return error.Forbidden;
        while (self.blocks.len != 0 and ordinal >= self.base + self.blocks[0].rows) {
            self.base += self.blocks[0].rows;
            self.blocks = self.blocks[1..];
            self.data = null;
        }
        if (self.blocks.len == 0) return error.Forbidden;
        if (self.data == null) {
            _ = self.arena.reset(.free_all);
            const tmp = self.arena.allocator();
            const block = self.blocks[0];
            const body = try fetch(tmp, self.server, self.table, self.prefix, block.digest, self.ctx);
            if (body.len > self.remaining) return error.SqlProgramLimitExceeded;
            self.remaining -= body.len;
            self.fetched += 1;
            const Payload = struct {
                scope: struct { tenant_id: S, audience_id: S, collection: S, generation: u64, table_id: u64, dimensions: u16 },
                start: usize,
                values: []const S,
            };
            const data = record_reader.parseFromSliceLeaky(Payload, tmp, body, .{}) catch return error.Forbidden;
            const scope = data.scope;
            const m = self.manifest;
            if (data.values.len != block.rows or data.start != self.base or scope.table_id != self.table_id or
                scope.dimensions != m.dimensions or scope.generation != m.generation or !std.mem.eql(u8, scope.tenant_id, m.tenant_id) or
                !std.mem.eql(u8, scope.audience_id, m.audience_id) or !std.mem.eql(u8, scope.collection, m.collection)) return error.Forbidden;
            self.data = data.values;
        }
        const raw = self.data.?[ordinal - self.base];
        if (raw.len > 32768) return error.SqlProgramLimitExceeded;
        return record_reader.parseFromSliceLeaky([]const f64, self.arena.allocator(), raw, .{}) catch error.Forbidden;
    }
};

pub fn search(a: A, scratch: A, server: *http.ApiHttpServer, ctx: Context, req: engine.Request, tenant: S, cut: grants.Cut, permissions: []const []const Json, fence: *live.Fence, principal: S, limits: http.ApiHttpServer.TenantLimits) !engine.Response {
    const pub1 = cut.publication orelse return error.Forbidden;
    if (permissions.len != 1 or permissions[0].len != 3) return error.Forbidden;
    for (permissions[0], [_]S{ tenant, cut.audience_id, pub1.collection }) |v, expected| {
        if (v != .string or !std.mem.eql(u8, v.string, expected)) return error.Forbidden;
    }
    const table = try grants.controlTable(a, server, ctx, server.tenantProfile().?.grants_table_id.?);
    // Only the checked grant selects the page layout. A missing page
    // must not fall back to a different physical location.
    const scope = @import("../../../usermgr/mod.zig").row_policy_authority.tenant_scope;
    const prefix = if (pub1.tenant_pages) (try scope.Range.init(a, tenant, null)).from else "";
    const root = try fetch(a, server, table, prefix, pub1.digest, ctx);
    var bytes: usize = root.len;
    var allowance = limits.publicationBytes(0);
    if (bytes > allowance) return error.SqlProgramLimitExceeded;
    const manifest = record_reader.parseFromSliceLeaky(Manifest, a, root, .{}) catch return error.Forbidden;
    const restricted = manifest.version >= 3 and manifest.version <= 7;
    if ((manifest.version >= 4) != (manifest.authority != null)) return error.Forbidden;
    if (manifest.authority) |policy| {
        const expected: u8 = if (policy.score_program.len != 0) 7 else if (policy.curated or policy.similarity_milli != 0) 6 else if (policy.authority_id != 0 or policy.max_edits != 0) 5 else 4;
        if (manifest.version != expected or (policy.score_program.len != 0 and (policy.similarity_milli == 0 or policy.name_weight_milli != 0)) or policy.similarity_milli > 1000 or policy.name_weight_milli > 1000 or (policy.similarity_milli == 0 and policy.name_weight_milli != 0)) return error.Forbidden;
        if (policy.max_edits > 4 or (policy.max_edits != 0 and !policy.fuzzy)) return error.Forbidden;
    }
    if (restricted != (cut.access_digest.len != 0) or
        manifest.last_ids.len != manifest.page_rows.len or
        (if (restricted) manifest.page_rows.len != manifest.pages.len else manifest.page_rows.len != 0)) return error.Forbidden;
    if ((manifest.version != 1 and manifest.version != 2 and !restricted) or manifest.generation != pub1.generation or !std.mem.eql(u8, manifest.collection, pub1.collection) or
        !std.mem.eql(u8, manifest.tenant_id, tenant) or !std.mem.eql(u8, manifest.audience_id, cut.audience_id)) return error.Forbidden;
    if (manifest.membership_table_id != (if (restricted) pub1.table_id else @as(u64, 0))) return error.Forbidden;
    if (manifest.rows > engine.index_limit or manifest.pages.len > 512) return error.SqlProgramLimitExceeded;
    if (manifest.dimensions != req.vector.len) return error.InvalidSqlParameters;
    const access = if (restricted) acl: {
        const payload = try fetch(a, server, table, "", cut.access_digest, ctx);
        allowance = limits.publicationBytes(payload.len);
        if (bytes > allowance) return error.SqlProgramLimitExceeded;
        break :acl try Visibility.read(a, payload, cut, manifest.rows);
    } else null;
    if ((if (access) |v| v.count else manifest.rows) > limits.evidence_rows) return error.SqlProgramLimitExceeded;
    if (manifest.authority) |policy| {
        try fence.init(a, server, ctx, policy, principal);
        if (policy.authority_id != 0) fence.external = try @import("tenant_external.zig").Check.init(server, policy.authority_id, tenant, cut.audience_id, principal, pub1.collection, pub1.digest);
    }
    const rows = try a.alloc([]Json, if (access) |v| v.count else manifest.rows);
    const positions = if (restricted) try a.alloc(u32, rows.len) else null;
    const mask = try a.alloc(engine.Match, rows.len);
    const redirects = if (manifest.version >= 6) try a.alloc(S, rows.len) else null;
    const edges = if (manifest.authority != null) try a.alloc([]const S, rows.len) else null;
    var withdrawn: std.StringHashMapUnmanaged(void) = .empty;
    if (edges != null) for (cut.withdrawn) |id| try withdrawn.put(a, id, {});
    @memset(mask, .{});
    const bits = queryBits(req.vector);
    var blocks: std.ArrayList(Block) = .empty;
    const paged = manifest.version >= 2;
    var at: usize = 0;
    var visible: usize = 0;
    var fetched_pages: usize = 0;
    for (manifest.pages, 0..) |digest, page_index| {
        try ctx.ensureActive();
        if (access) |v| {
            const length = manifest.page_rows[page_index];
            if (length == 0 or length > 2048 or length > manifest.rows - at) return error.Forbidden;
            if (!v.any(at, length)) {
                // Advance the original vector ordinals without fetching any
                // metadata or vectors belonging to this denied page.
                try blocks.append(a, .{ .digest = "", .rows = length });
                at += length;
                continue;
            }
        }
        fetched_pages += 1;
        // Keep only the row data and selected ordinals. Discard the lookup,
        // decoded envelope and postings before fetching the next page.
        var arena = std.heap.ArenaAllocator.init(scratch);
        defer arena.deinit();
        const tmp = arena.allocator();
        const body = try fetch(tmp, server, table, prefix, digest, ctx);
        bytes += body.len;
        if (bytes > allowance) return error.SqlProgramLimitExceeded;
        const page = record_reader.parseFromSliceLeaky(Page, tmp, body, .{}) catch return error.Forbidden;
        if (page.generation != pub1.generation or !std.mem.eql(u8, page.collection, pub1.collection) or
            !std.mem.eql(u8, page.tenant_id, tenant) or !std.mem.eql(u8, page.audience_id, cut.audience_id)) return error.Forbidden;
        const max_rows: usize = if (paged) 2048 else 256;
        if (page.rows.len == 0 or page.rows.len > max_rows or page.rows.len > manifest.rows - at or
            (restricted and page.rows.len != manifest.page_rows[page_index])) return error.Forbidden;
        if (page.owners.len != (if (edges != null) page.rows.len else @as(usize, 0))) return error.Forbidden;
        if (restricted) {
            if (page.revisions.len != page.rows.len or !std.mem.eql(u8, page.rows[page.rows.len - 1][0], manifest.last_ids[page_index])) return error.Forbidden;
            for (page.revisions) |revision| if (revision == 0) return error.Forbidden;
        } else if (page.revisions.len != 0) return error.Forbidden;
        if (paged != (page.vectors.len > 0)) return error.Forbidden;
        var covered: usize = 0;
        for (page.vectors) |block| {
            if (block.rows == 0 or block.rows > 128 or block.digest.len != 64 or blocks.items.len >= 1024) return error.Forbidden;
            for (block.digest) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.Forbidden;
            covered += block.rows;
            try blocks.append(a, .{ .digest = try a.dupe(u8, block.digest), .rows = block.rows });
        }
        if (paged and covered != page.rows.len) return error.Forbidden;
        const matches = try tmp.alloc(engine.Match, page.rows.len);
        @memset(matches, .{});
        if (!req.exact) {
            for (page.angular) |list| {
                if (list.bucket >= 1024) return error.Forbidden;
                const query: u8 = @truncate(bits >> @intCast((list.bucket / 256) * 8));
                if (@popCount(query ^ @as(u8, @truncate(list.bucket))) > 2) continue;
                for (list.docs) |ordinal| {
                    if (ordinal >= matches.len) return error.Forbidden;
                    if (access) |v| if (!v.allows(at + ordinal)) continue;
                    matches[ordinal].angular = true;
                }
            }
            if (req.text) |text| for (page.terms) |list| {
                if (!matchesTerm(text, list.term)) continue;
                for (list.docs) |ordinal| {
                    if (ordinal >= matches.len) return error.Forbidden;
                    if (access) |v| if (!v.allows(at + ordinal)) continue;
                    matches[ordinal].text = true;
                }
            };
        }
        for (page.rows, 0..) |row, i| {
            if (access) |v| if (!v.allows(at + i)) continue;
            if (visible >= rows.len) return error.Forbidden;
            if (edges) |links| {
                if (withdrawn.contains(row[0])) continue;
                const owner = page.owners[i];
                if (!try fence.allows(a, scratch, server, ctx, owner, row[1])) continue;
                if (fence.external) |*check| try check.add(a, row[0], owner);
                if (owner.redirect.len != 0 and !manifest.authority.?.curated) return error.Forbidden;
                if (redirects) |mapping| mapping[visible] = try a.dupe(u8, owner.redirect);
                if (owner.targets.len > 128) return error.Forbidden;
                const targets = try a.alloc(S, owner.targets.len);
                for (owner.targets, targets) |id, *out| out.* = try a.dupe(u8, id);
                links[visible] = targets;
            }
            const cells = try a.alloc(Json, 7);
            cells[0] = .{ .string = tenant };
            cells[1] = .{ .string = cut.audience_id };
            for (cells[2..], row) |*cell, s| cell.* = .{ .string = try a.dupe(u8, s) };
            rows[visible] = cells;
            mask[visible] = matches[i];
            if (positions) |p| p[visible] = @intCast(at + i);
            visible += 1;
        }
        at += page.rows.len;
    }
    if (at != manifest.rows or (edges == null and visible != rows.len)) return error.Forbidden;
    if (!paged) return engine.run(a, req, tenant, cut.audience_id, cut.withdrawn, rows, mask, ctx);
    var reader = BlockReader{ .positions = positions, .arena = .init(scratch), .blocks = blocks.items, .manifest = &manifest, .table_id = pub1.table_id, .server = server, .table = table, .prefix = prefix, .ctx = ctx, .remaining = allowance - bytes };
    defer reader.arena.deinit();
    var query = req;
    // Compact all parallel arrays together. External approval is only a
    // further restriction of the locally allowed set, never a grant.
    if (fence.external) |*check| {
        const approved = try check.capture(a, scratch, server, ctx);
        if (approved.len != visible) return error.Forbidden;
        visible = 0;
        for (approved, 0..) |allow, i| {
            if (!allow) continue;
            rows[visible] = rows[i];
            mask[visible] = mask[i];
            edges.?[visible] = edges.?[i];
            if (redirects) |mapping| mapping[visible] = mapping[i];
            positions.?[visible] = positions.?[i];
            visible += 1;
        }
    }
    const active = rows[0..visible];
    const grouping = if (manifest.authority) |policy| try engine.resolution.resolveWithin(a, scratch, active, @max(policy.max_edits, @as(u8, @intFromBool(policy.fuzzy))), ctx) else null;
    if (grouping) |g| {
        if (redirects) |mapping| {
            const policy = manifest.authority.?;
            try g.refineWith(scratch, active, mapping[0..visible], manifest.dimensions, policy.similarity_milli, policy.name_weight_milli, policy.score_program, ctx);
        }
        // An edge needs the specific target contribution, even when
        // another visible record independently supports the same name.
        var by_id: std.StringHashMapUnmanaged(S) = .empty;
        for (active) |row| {
            const entity = g.key(row[3].string);
            row[3] = .{ .string = entity };
            try by_id.put(a, row[2].string, entity);
        }
        if (req.anchor) |anchor| {
            query.anchor = g.key(anchor);
            for (active, edges.?[0..visible]) |row, targets| {
                var keys: [128]S = undefined;
                var n: usize = 0;
                for (targets) |target| {
                    keys[n] = by_id.get(target) orelse continue;
                    n += 1;
                }
                row[6] = .{ .string = try std.json.Stringify.valueAlloc(a, keys[0..n], .{}) };
            }
        }
    }
    var result = try engine.runPaged(a, query, tenant, cut.audience_id, cut.withdrawn, active, mask[0..visible], .{ .ptr = &reader, .load = BlockReader.load }, ctx);
    if (manifest.authority) |policy| if (policy.promote) {
        const hits = try a.dupe(engine.Hit, result.hits);
        for (hits) |*hit| {
            hit.label = grouping.?.label(hit.entity_id);
            var aliases: std.StringHashMapUnmanaged(void) = .empty;
            for (hit.evidence) |id| {
                const pos = findEvidence(active, id) orelse return error.Forbidden;
                const name = active[pos][4].string;
                if (!std.mem.eql(u8, name, hit.label)) try aliases.put(a, name, {});
            }
            const labels = try a.alloc(S, aliases.count());
            var it = aliases.keyIterator();
            for (labels) |*out| out.* = it.next().?.*;
            stable_sort.sort(S, labels, {}, labelLess);
            hit.aliases = labels;
        }
        result.hits = hits;
    };
    if (@import("builtin").is_test) {
        if (restricted) std.debug.print("tenant_access visible={d} directories={d}/{d}\n", .{ visible, fetched_pages, manifest.pages.len });
        std.debug.print("tenant_vector_blocks exact={} fetched={d} total={d}\n", .{ result.exact, reader.fetched, blocks.items.len });
    }
    return result;
}

fn labelLess(_: void, l: S, r: S) bool {
    return std.mem.lessThan(u8, l, r);
}

fn findEvidence(rows: []const []const Json, id: S) ?usize {
    var lo: usize = 0;
    var hi = rows.len;
    while (lo < hi) {
        const m = lo + (hi - lo) / 2;
        switch (std.mem.order(u8, rows[m][2].string, id)) {
            .lt => lo = m + 1,
            .gt => hi = m,
            .eq => return m,
        }
    }
    return null;
}
