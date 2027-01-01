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

//! Private per-tenant posting lists. Every writer compares the same stream
//! head in the primary transaction. A query checks that head again after
//! fetching the candidates under the caller's current row policy.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const docs = @import("tenant_documents.zig");
const engine = local.sql_runtime.tenant_retrieval.document_search;
const Stream = docs.Stream;
const Access = docs.Access;
const Json = std.json.Value;
const S = []const u8;
const Set = engine.Terms;
const Changes = std.StringArrayHashMapUnmanaged(Set);
const Writes = std.ArrayList(local.storage_db_types.BatchWrite);
const Directory = struct { entries: []const S };

fn list(x: Access, stream: Stream, key: S) ![]const S {
    const doc = try Stream.read(x, stream.name, key) orelse return &.{};
    const values = try record_reader.parseFromSliceLeaky(Directory, x.a, doc.json, .{});
    if (values.entries.len > 16384) return error.SqlProgramLimitExceeded;
    return values.entries;
}
fn save(x: Access, writes: *Writes, key: S, entries: []const S) !void {
    if (entries.len > 16384) return error.SqlProgramLimitExceeded;
    const value = try std.json.Stringify.valueAlloc(x.a, Directory{ .entries = entries }, .{});
    if (value.len > 2 << 20) return error.SqlProgramLimitExceeded;
    try writes.append(x.a, .{ .key = key, .value = value });
    @import("antfly_local_sources").storage_write_amplification_trace.Process.record(.posting_bytes, key.len + value.len);
}
fn posting(x: Access, stream: Stream, term: S) !S {
    return std.fmt.allocPrint(x.a, "{s}i1/p/{s}", .{ stream.prefix, term });
}
fn touched(x: Access, stream: Stream, delta: *Changes, term: S) !*Set {
    const key = try posting(x, stream, term);
    const item = try delta.getOrPut(x.a, key);
    if (!item.found_existing) {
        if (delta.count() > 512) return error.SqlProgramLimitExceeded;
        item.value_ptr.* = .empty;
        for (try list(x, stream, key)) |id| {
            try x.key(id);
            try item.value_ptr.put(x.a, id, {});
        }
    }
    return item.value_ptr;
}

fn update(x: Access, stream: Stream, writes: *Writes, delta: *Changes, id: S, next: Set) !void {
    const reverse = try std.fmt.allocPrint(x.a, "{s}i1/r/{s}", .{ stream.prefix, id });
    var prior: Set = .empty;
    for (try list(x, stream, reverse)) |term| {
        try prior.put(x.a, term, {});
        if (!next.contains(term)) _ = (try touched(x, stream, delta, term)).swapRemove(id);
    }
    for (next.keys()) |term| {
        if (!prior.contains(term)) try (try touched(x, stream, delta, term)).put(x.a, id, {});
    }
    try save(x, writes, reverse, next.keys());
}

pub fn prepare(x: Access, stream: Stream, writes: *Writes, inserts: Json, deletes: []const S) !void {
    var delta: Changes = .empty;
    for (inserts.object.keys(), inserts.object.values()) |id, doc| {
        try x.context.ensureActive();
        const text = doc.object.get("label");
        if (text) |v| if (v != .string) return error.InvalidQueryRequest;
        const terms = try engine.terms(x.a, if (text) |v| v.string else null, doc.object.get("embedding"));
        try update(x, stream, writes, &delta, id, terms);
    }
    for (deletes) |id| try update(x, stream, writes, &delta, id, .empty);
    for (delta.keys(), delta.values()) |key, ids| try save(x, writes, key, ids.keys());
}

pub fn candidates(x: Access, query: engine.Query) !S {
    if (!x.entry.search_index) return error.Forbidden;
    const stream = try Stream.open(x);
    if (!stream.state.indexed) return error.VersionConflict;
    const terms = try engine.terms(x.a, query.text, query.vector);
    var ids: Set = .empty;
    for (terms.keys()) |term| {
        for (try list(x, stream, try posting(x, stream, term))) |key| {
            try x.key(key);
            try ids.put(x.a, key, {});
            if (ids.count() > x.rule().limits.candidates) return error.SqlProgramLimitExceeded;
        }
    }
    const rows = try hydrate(x, ids.keys());
    try recheck(x, stream);
    return rows;
}

pub fn hydrate(x: Access, keys: []const S) !S {
    var rows: std.ArrayList(u8) = .empty;
    var scratch = std.heap.ArenaAllocator.init(x.scratchAllocator());
    defer scratch.deinit();
    var scoped = x;
    scoped.a = scratch.allocator();
    var n: usize = 0;
    for (keys) |key| {
        defer _ = scratch.reset(.{ .retain_with_limit = 64 << 10 });
        try x.context.ensureActive();
        const current = try scoped.lookup(key, "");
        if (current.status != 200) continue;
        n += 1;
        if (n >= local.sql_runtime.tenant_retrieval.row_limit) return error.SqlProgramLimitExceeded;
        var doc = try std.json.parseFromSliceLeaky(Json, scoped.a, current.body, .{ .parse_numbers = false });
        if (doc != .object) return error.Forbidden;
        try doc.object.put(scoped.a, "_id", .{ .string = key });
        const line = try std.json.Stringify.valueAlloc(scoped.a, doc, .{});
        if (x.entry.adaptive_search and rows.items.len + line.len + 1 > engine.partitions.max_bytes) return error.SqlProgramLimitExceeded;
        try rows.appendSlice(x.a, line);
        try rows.append(x.a, '\n');
    }
    return rows.items;
}

pub fn recheck(x: Access, stream: Stream) !void {
    const after = try Stream.open(x);
    if (stream.state.sequence != after.state.sequence or stream.version != after.version or !std.meta.eql(stream.digest, after.digest)) return error.VersionConflict;
}
