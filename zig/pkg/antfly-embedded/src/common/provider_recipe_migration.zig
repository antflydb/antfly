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

//! Admission-only comparison against the previously admitted declaration. A
//! successful comparison retains the exact old bytes (including legacy JSON
//! ordering) used by storage, content fingerprints and downstream consumers.
//! A node-local transport setting must never participate in replicated hashing.
const std = @import("std");
const Value = std.json.Value;
const eq = std.mem.eql;
const coverage_policy = @import("../api/coverage_policy.zig");
const jsonEqual = @import("../api/json_helpers.zig").jsonValuesEqual;

pub const Binding = struct {
    logical: []const u8,
    transport: []const u8,
};

fn stringField(v: Value, key: []const u8) ?[]const u8 {
    if (v != .object) return null;
    const val = v.object.get(key) orelse return null;
    return if (val == .string) val.string else null;
}

fn modelIsPinned(adapter: Value, embedding: bool) bool {
    const model = stringField(adapter, "model") orelse return false;
    // A leading @ names a connection. It is a separate credential and routing
    // scope, even when that connection serves the same revision.
    if (model.len == 0 or model[0] == '@' or std.mem.startsWith(u8, model, "connections/")) return false;
    // The embedding adapter also enforces an independently pinned model digest.
    if (embedding) if (stringField(adapter, "model_identity")) |digest| {
        if (digest.len != 64) return false;
        for (digest) |c| if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return false;
        return true;
    };
    const pos = std.mem.lastIndexOfScalar(u8, model, '@') orelse return false;
    const revision = model[pos + 1 ..];
    if (pos == 0 or (revision.len != 40 and revision.len != 64)) return false;
    for (revision) |c| if (!std.ascii.isHex(c)) return false;
    return true;
}

// Only visit adapter-owned configuration. An object describing a schema,
// remote source, or a prompt may itself contain `provider`, `model` and `url`.
fn endpointField(value: Value) []const u8 {
    return if (value == .object and value.object.contains("url")) "url" else "api_url";
}

fn compareProvider(prior: *Value, next: Value, binding: Binding, url_key: []const u8, embedding: bool) bool {
    if (!eq(u8, stringField(prior.*, "provider") orelse return false, "antfly") or
        !modelIsPinned(prior.*, embedding) or
        !eq(u8, stringField(prior.*, url_key) orelse return false, binding.logical) or next != .object) return false;
    // Removing the leading URL cannot expose a different fallback URL or a
    // named connection. Each adapter uses different precedence for aliases.
    for ([_][]const u8{ "url", "api_url", "base_url", "endpoint", "connection", "connection_id", "gateway_id" }) |key| {
        if (!eq(u8, key, url_key) and (prior.object.contains(key) or next.object.contains(key))) return false;
    }
    if (next.object.get(url_key)) |url| {
        if (url != .string or !eq(u8, url.string, binding.transport)) return false;
        prior.object.getPtr(url_key).?.* = url;
    } else {
        _ = prior.object.orderedRemove(url_key);
    }
    return true;
}

fn adjust(prior: *Value, next: Value, kind: []const u8, binding: Binding) bool {
    if (eq(u8, kind, "embedding")) return compareProvider(prior, next, binding, if (prior.* == .object and prior.object.contains("endpoint")) "endpoint" else endpointField(prior.*), true);
    if (eq(u8, kind, "chunk")) return compareProvider(prior, next, binding, "api_url", false);
    if (!eq(u8, kind, "asset") or prior.* != .object or next != .object) return false;
    const producer_type = stringField(prior.*, "type") orelse return false;
    const before = prior.object.getPtr("config") orelse return false;
    const after = next.object.get("config") orelse return false;
    if (eq(u8, producer_type, "document_extraction")) {
        if (before.* != .object or after != .object) return false;
        var changed = false;
        for ([_][2][]const u8{ .{ "ocr", "reader" }, .{ "ocr", "generator" }, .{ "transcription", "transcriber" } }) |path| {
            const previous = before.object.getPtr(path[0]) orelse continue;
            const updated = after.object.get(path[0]) orelse continue;
            if (previous.* != .object or updated != .object) continue;
            const old_provider = previous.object.getPtr(path[1]) orelse continue;
            const new_provider = updated.object.get(path[1]) orelse continue;
            changed = compareProvider(old_provider, new_provider, binding, endpointField(old_provider.*), false) or changed;
        }
        return changed;
    }
    if (eq(u8, producer_type, "generator") and before.* == .object and after == .object) {
        if (before.object.getPtr("generator")) |generator| {
            return compareProvider(generator, after.object.get("generator") orelse return false, binding, endpointField(generator.*), false);
        }
    }
    for ([_][]const u8{ "reader", "generator", "extractor", "transcriber" }) |tag| {
        if (eq(u8, tag, producer_type)) return compareProvider(before, after, binding, endpointField(before.*), false);
    }
    return false;
}

/// Compare against a private view of the installed index and reuse its original
/// declaration if every user-controlled setting matches. A changed dimension,
/// source or index option must still go through ordinary DDL admission.
pub fn sameEmbeddingOwner(alloc: std.mem.Allocator, index_name: []const u8, installed: Value, requested: Value, binding: Binding) !bool {
    if (installed != .object or requested != .object) return false;
    if (!eq(u8, stringField(installed, "type") orelse return false, "embeddings")) return false;
    const current = requested.object.get("embedder") orelse return false;
    const prior = installed.object.get("embedder") orelse return false;
    if (prior != .object or prior.object.get(endpointField(prior)) == null) return false;
    // Only the index and adapter field maps are edited. All nested values
    // remain borrowed from the request and catalog throughout the comparison.
    var index = try installed.object.clone(alloc);
    defer index.deinit(alloc);
    var adapter = Value{ .object = try prior.object.clone(alloc) };
    defer adapter.object.deinit(alloc);
    if (!compareProvider(&adapter, current, binding, endpointField(prior), true)) return false;
    index.getPtr("embedder").?.* = adapter;
    // These are assigned by catalog admission. Public callers cannot supply
    // them, and the original installed object retains them after comparison.
    for ([_][]const u8{ "semantic_producer", coverage_policy.incarnation_field, coverage_policy.legacy_coverage_incarnation_field }) |key| {
        if (requested.object.contains(key)) return false;
        _ = index.orderedRemove(key);
    }
    // Older catalogs can carry the name solely in the enclosing map. The
    // public index endpoint also inserts that same name in the declaration.
    if (!index.contains("name")) if (requested.object.get("name")) |name| {
        if (name != .string or !eq(u8, name.string, index_name)) return false;
        try index.put(alloc, "name", name);
    };
    // Admission can materialize a dimension omitted from the public request.
    // With an unchanged pinned computation and no new dimension declaration,
    // its previously measured value remains authoritative.
    if (!requested.object.contains("dimension")) _ = index.orderedRemove("dimension");
    return jsonEqual(.{ .object = index }, requested);
}

pub fn equivalent(alloc: std.mem.Allocator, kind: []const u8, old: []const u8, new: []const u8, binding: Binding) !bool {
    if (eq(u8, old, new)) return false;
    var prior = @import("antfly-json").parseValueLossless(alloc, old) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer prior.deinit();
    var next = @import("antfly-json").parseValueLossless(alloc, new) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer next.deinit();
    return adjust(&prior.value, next.value, kind, binding) and jsonEqual(prior.value, next.value);
}

test "pinned route migration compares only typed adapter fields and every output setting" {
    const a = std.testing.allocator;
    const binding = Binding{ .logical = "https://public.test/ai/v1", .transport = "https://private.test/ai/v1" };
    const model = "org/reader@0123456789012345678901234567890123456789";
    const old = "{\"type\":\"document_extraction\",\"config\":{\"ocr\":{\"reader\":{\"provider\":\"antfly\",\"model\":\"" ++ model ++ "\",\"url\":\"https://public.test/ai/v1\",\"prompt\":\"read\"}}}}";
    const new = "{\"config\":{\"ocr\":{\"reader\":{\"prompt\":\"read\",\"model\":\"" ++ model ++ "\",\"provider\":\"antfly\"}}},\"type\":\"document_extraction\"}";
    try std.testing.expect(try equivalent(a, "asset", old, new, binding));
    for ([_][2][]const u8{
        .{ "\"prompt\":\"read\"", "\"prompt\":\"summarize\"" },
        .{ "\"provider\":\"antfly\"", "\"provider\":\"antfly\",\"api_key\":\"another-scope\"" },
        .{ "\"provider\":\"antfly\"", "\"provider\":\"antfly\",\"url\":\"https://third-party.test/ai/v1\"" },
        .{ model, "org/reader@ffffffffffffffffffffffffffffffffffffffff" },
    }) |change| {
        const altered = try std.mem.replaceOwned(u8, a, new, change[0], change[1]);
        defer a.free(altered);
        try std.testing.expect(!try equivalent(a, "asset", old, altered, binding));
    }
    const mutable_old = try std.mem.replaceOwned(u8, a, old, model, "latest");
    defer a.free(mutable_old);
    const mutable_new = try std.mem.replaceOwned(u8, a, new, model, "latest");
    defer a.free(mutable_new);
    try std.testing.expect(!try equivalent(a, "asset", mutable_old, mutable_new, binding));
}

test "equivalent embedding owner preserves catalog identity only for an unchanged consumer" {
    const a = std.testing.allocator;
    const m = "embed@0123456789012345678901234567890123456789";
    const raw = "{\"type\":\"embeddings\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"" ++ m ++ "\",\"url\":\"https://public.test/ai/v1\"},\"semantic_producer\":\"legacy\",\"_index_incarnation\":981}";
    const new = "{\"type\":\"embeddings\",\"dimension\":3,\"embedder\":{\"provider\":\"antfly\",\"model\":\"" ++ m ++ "\"}}";
    var old = try std.json.parseFromSlice(Value, a, raw, .{});
    defer old.deinit();
    var next = try std.json.parseFromSlice(Value, a, new, .{});
    defer next.deinit();
    const route = Binding{ .logical = "https://public.test/ai/v1", .transport = "https://private.test/ai/v1" };
    try std.testing.expect(try sameEmbeddingOwner(a, "vectors", old.value, next.value, route));
    const alias_raw = try std.mem.replaceOwned(u8, a, raw, "\"url\"", "\"api_url\"");
    defer a.free(alias_raw);
    var alias = try std.json.parseFromSlice(Value, a, alias_raw, .{});
    defer alias.deinit();
    try std.testing.expect(try sameEmbeddingOwner(a, "vectors", alias.value, next.value, route));
    const shadowed = try std.mem.replaceOwned(u8, a, raw, "\"url\"", "\"api_url\":\"https://other.test/ai/v1\",\"url\"");
    defer a.free(shadowed);
    var ambiguous = try std.json.parseFromSlice(Value, a, shadowed, .{});
    defer ambiguous.deinit();
    try std.testing.expect(!try sameEmbeddingOwner(a, "vectors", ambiguous.value, next.value, route));

    try next.value.object.put(next.arena.allocator(), "name", .{ .string = "vectors" });
    try std.testing.expect(try sameEmbeddingOwner(a, "vectors", old.value, next.value, route));
    try std.testing.expect(!try sameEmbeddingOwner(a, "other", old.value, next.value, route));
    next.value.object.getPtr("dimension").?.* = .{ .integer = 4 };
    try std.testing.expect(!try sameEmbeddingOwner(a, "vectors", old.value, next.value, route));
}

test "embedding digest and nested generator endpoint alias preserve pinned recipes" {
    const a = std.testing.allocator;
    const route = Binding{ .logical = "https://public.test/ai/v1", .transport = "https://private.test/ai/v1" };
    const digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const pin = "\"model_identity\":\"" ++ digest ++ "\"";
    const adapter = "\"provider\":\"antfly\",\"model\":\"latest\"," ++ pin;
    const old = "{" ++ adapter ++ ",\"url\":\"https://public.test/ai/v1\"}";
    const new = "{" ++ adapter ++ "}";
    try std.testing.expect(try equivalent(a, "embedding", old, new, route));
    const changed = try std.mem.replaceOwned(u8, a, new, digest, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    defer a.free(changed);
    try std.testing.expect(!try equivalent(a, "embedding", old, changed, route));
    const generator = "{\"type\":\"generator\",\"config\":{\"generator\":{\"provider\":\"antfly\",\"model\":\"m@" ++ "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" ++ "\"";
    try std.testing.expect(try equivalent(a, "asset", generator ++ ",\"api_url\":\"https://public.test/ai/v1\"}}}", generator ++ "}}}", route));
}
