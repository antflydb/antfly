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
const local = @import("antfly_local_sources");
const engine = local.sql_runtime.tenant_retrieval;
const http = @import("../../http_server.zig");
const grants = @import("tenant_grant.zig");
const A = std.mem.Allocator;
const S = []const u8;
const Json = std.json.Value;
const Context = local.api_operation.RequestContext;
const Manifest = struct {
    version: u8,
    tenant_id: S,
    audience_id: S,
    collection: S,
    generation: u64,
    dimensions: u16,
    rows: u32,
    pages: []const S,
};
const Page = struct {
    tenant_id: S,
    audience_id: S,
    collection: S,
    generation: u64,
    rows: []const [5]S,
    angular: []const struct { bucket: u16, docs: []const u16 },
    terms: []const struct { term: S, docs: []const u16 },
};

fn fetch(a: A, server: *http.ApiHttpServer, table: S, digest: S, ctx: Context) !S {
    try ctx.ensureActive();
    if (digest.len != 64) return error.Forbidden;
    for (digest) |c| if (!std.ascii.isDigit(c) and (c < 'a' or c > 'f')) return error.Forbidden;
    const key = try std.fmt.allocPrint(a, "p1/{s}", .{digest});
    const reader = server.table_reads orelse return error.Forbidden;
    const doc = (try reader.lookup(a, table, key, .{ .retry_remote_read_index = true, .execution_deadline_ns = ctx.deadline_ns, .cancellation = ctx.cancellation }, .read_index)) orelse return error.Forbidden;
    if (doc.json.len > 2 << 20) return error.SqlProgramLimitExceeded;
    const envelope = std.json.parseFromSliceLeaky(struct { index_page: S }, a, doc.json, .{}) catch return error.Forbidden;
    var hashed: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(envelope.index_page, &hashed, .{});
    if (!std.mem.eql(u8, &std.fmt.bytesToHex(hashed, .lower), digest)) return error.Forbidden;
    return envelope.index_page;
}

// Version 1 projection, kept in sync with the SDK publisher. Deterministic
// signed planes avoid putting random seeds or platform hashes on the wire.
fn queryBits(vector: []const f64) u32 {
    var sums: [32]f64 = @splat(0);
    for (vector, 1..) |x, n| {
        var v: u32 = @as(u32, @intCast(n)) *% 0x9e3779b9;
        v = (v ^ (v >> 16)) *% 0x85ebca6b;
        v = (v ^ (v >> 13)) *% 0xc2b2ae35;
        v ^= v >> 16;
        for (&sums, 0..) |*sum, bit| sum.* += if ((v >> @intCast(bit)) & 1 == 1) x else -x;
    }
    var bits: u32 = 0;
    for (sums, 0..) |s, i| if (s >= 0) {
        bits |= @as(u32, 1) << @intCast(i);
    };
    return bits;
}

fn matchesTerm(text: S, term: S) bool {
    var words = std.mem.tokenizeAny(u8, text, " \t\n\r.,!?;:/()[]{}\"");
    while (words.next()) |word| if (std.ascii.eqlIgnoreCase(word, term)) return true;
    return false;
}

pub fn search(a: A, scratch: A, server: *http.ApiHttpServer, ctx: Context, req: engine.Request, tenant: S, cut: grants.Cut, permissions: []const []const Json) !engine.Response {
    const pub1 = cut.publication orelse return error.Forbidden;
    if (permissions.len != 1 or permissions[0].len != 3) return error.Forbidden;
    for (permissions[0], [_]S{ tenant, cut.audience_id, pub1.collection }) |v, expected| {
        if (v != .string or !std.mem.eql(u8, v.string, expected)) return error.Forbidden;
    }
    const table = try grants.controlTable(a, server, ctx, server.tenantProfile().?.grants_table_id.?);
    const root = try fetch(a, server, table, pub1.digest, ctx);
    var bytes: usize = root.len;
    const manifest = std.json.parseFromSliceLeaky(Manifest, a, root, .{}) catch return error.Forbidden;
    if (manifest.version != 1 or manifest.generation != pub1.generation or !std.mem.eql(u8, manifest.collection, pub1.collection) or
        !std.mem.eql(u8, manifest.tenant_id, tenant) or !std.mem.eql(u8, manifest.audience_id, cut.audience_id)) return error.Forbidden;
    if (manifest.rows > engine.index_limit or manifest.pages.len > 512) return error.SqlProgramLimitExceeded;
    if (manifest.dimensions != req.vector.len) return error.InvalidSqlParameters;
    const rows = try a.alloc([]const Json, manifest.rows);
    const mask = try a.alloc(engine.Match, rows.len);
    @memset(mask, .{});
    const bits = queryBits(req.vector);
    var at: usize = 0;
    for (manifest.pages) |digest| {
        // Keep only the row data and selected ordinals. Discard the lookup,
        // decoded envelope and postings before fetching the next page.
        var arena = std.heap.ArenaAllocator.init(scratch);
        defer arena.deinit();
        const tmp = arena.allocator();
        const body = try fetch(tmp, server, table, digest, ctx);
        bytes += body.len;
        if (body.len > 512 << 10 or bytes > 24 << 20) return error.SqlProgramLimitExceeded;
        const page = std.json.parseFromSliceLeaky(Page, tmp, body, .{}) catch return error.Forbidden;
        if (page.generation != pub1.generation or !std.mem.eql(u8, page.collection, pub1.collection) or
            !std.mem.eql(u8, page.tenant_id, tenant) or !std.mem.eql(u8, page.audience_id, cut.audience_id)) return error.Forbidden;
        if (page.rows.len == 0 or page.rows.len > 256 or page.rows.len > rows.len - at) return error.Forbidden;
        const matches = mask[at..][0..page.rows.len];
        for (page.rows, 0..) |row, i| {
            const cells = try a.alloc(Json, 7);
            cells[0] = .{ .string = tenant };
            cells[1] = .{ .string = cut.audience_id };
            for (cells[2..], row) |*cell, s| cell.* = .{ .string = try a.dupe(u8, s) };
            rows[at + i] = cells;
        }
        if (!req.exact) {
            for (page.angular) |list| {
                if (list.bucket >= 1024) return error.Forbidden;
                const query: u8 = @truncate(bits >> @intCast((list.bucket / 256) * 8));
                if (@popCount(query ^ @as(u8, @truncate(list.bucket))) > 2) continue;
                for (list.docs) |ordinal| {
                    if (ordinal >= matches.len) return error.Forbidden;
                    matches[ordinal].angular = true;
                }
            }
            if (req.text) |text| for (page.terms) |list| {
                if (!matchesTerm(text, list.term)) continue;
                for (list.docs) |ordinal| {
                    if (ordinal >= matches.len) return error.Forbidden;
                    matches[ordinal].text = true;
                }
            };
        }
        at += page.rows.len;
    }
    if (at != rows.len) return error.Forbidden;
    return engine.run(a, req, tenant, cut.audience_id, cut.withdrawn, rows, mask, ctx);
}
