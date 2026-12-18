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

//! Reserved namespaces produced by the source knowledge preset. Curation
//! authority survives resolver removal, so validate the durable template
//! even when there is no longer a live candidate provider.
const std = @import("std");
const root = "audience/v1/";

// Shared recipes use an invalid legacy prefix so that old writers refuse
// the declaration. A trusted source writer assigns the record key, never
// the extractor or a field in the acquired document.
const shared = "knowledge/v1/";
const marker = "{domain}/";
const source = "source://job/";
const segment = "/records/k1/";
const S = []const u8;

fn hex(value: S) bool {
    if (value.len != 64) return false;
    for (value) |c| if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return false;
    return true;
}

pub const Owner = struct { id: S, digest: S };

pub fn owner(key: S) !?Owner {
    if (!std.mem.startsWith(u8, key, source)) return null;
    const suffix = key[source.len..];
    if (suffix.len < 36 or !std.mem.startsWith(u8, suffix[36..], segment)) return null;
    for (suffix[0..36], 0..) |c, i| {
        if (i == 8 or i == 13 or i == 18 or i == 23) {
            if (c != '-') return error.InvalidResolverConfig;
        } else if (!std.ascii.isDigit(c) and !(c >= 'a' and c <= 'f')) return error.InvalidResolverConfig;
    }
    const parts = suffix[36 + segment.len ..];
    if (parts.len != 129 or !hex(parts[0..64]) or parts[64] != '/' or !hex(parts[65..])) return error.InvalidResolverConfig;
    return .{ .id = suffix[0..36], .digest = parts[0..64] };
}

pub fn isShared(prefix: S) bool {
    return std.mem.startsWith(u8, prefix, shared);
}

fn base(key: S) !S {
    const name = key[shared.len..];
    const n = std.mem.indexOfScalar(u8, name, '/') orelse return error.InvalidResolverConfig;
    if (n == 0 or n > 128) return error.InvalidResolverConfig;
    for (name[0..n]) |ch| if (!std.ascii.isAlphanumeric(ch) and ch != '-' and ch != '_') return error.InvalidResolverConfig;
    return key[0 .. shared.len + n + 1];
}

pub const Binding = struct { prefix: S, template: S };

pub fn bind(a: std.mem.Allocator, prefix: S, template: S, document: S) !Binding {
    if (!isShared(prefix)) return .{ .prefix = prefix, .template = template };
    const record = try owner(document) orelse return error.InvalidResolverConfig;
    const start = try base(prefix);
    if (!std.mem.eql(u8, prefix[start.len..], marker) or !std.mem.startsWith(u8, template, prefix)) return error.InvalidResolverConfig;
    const expanded = try std.mem.concat(a, u8, &.{ start, record.digest, "/", template[prefix.len..] });
    return .{ .template = expanded, .prefix = expanded[0 .. start.len + 65] };
}

pub fn validateEntity(prefix: S, table: S, entity: anytype) !void {
    if (!isShared(prefix)) return;
    if (!std.mem.eql(u8, table, entity.doc_ref.table)) return error.InvalidResolverConfig;
    if (entity.doc_ref.key.len > 0) try require(prefix, entity.doc_ref.key);
    if (entity.rendered_key.len > 0) try require(prefix, entity.rendered_key);
    if (entity.redirected_from) |from| try require(prefix, from);
    for (entity.alternatives) |ref| {
        if (!std.mem.eql(u8, table, ref.table)) return error.InvalidResolverConfig;
        try require(prefix, ref.key);
    }
}

pub fn domain(key: []const u8) !?[]const u8 {
    if (isShared(key)) {
        const start = try base(key);
        const suffix = key[start.len..];
        if (suffix.len <= 65 or suffix[64] != '/' or !hex(suffix[0..64])) return error.InvalidResolverConfig;
        return key[0 .. start.len + 65];
    }
    if (!std.mem.startsWith(u8, key, "audience/")) return null;
    const end = root.len + 64;
    if (!std.mem.startsWith(u8, key, root) or key.len <= end or key[end] != '/') return error.InvalidResolverConfig;
    for (key[root.len..end]) |ch| if (!std.ascii.isDigit(ch) and !(ch >= 'a' and ch <= 'f')) return error.InvalidResolverConfig;
    if (!std.mem.startsWith(u8, key[end..], "/source/")) return error.InvalidResolverConfig;
    return key[0 .. end + 1];
}

// A concrete entity key has exactly one recipe, domain and local key.
pub fn requireOwner(record: Owner, key: S) !void {
    if (!isShared(key)) return error.InvalidResolverConfig;
    const prefix = try domain(key) orelse return error.InvalidResolverConfig;
    if (!std.mem.eql(u8, prefix[prefix.len - 65 .. prefix.len - 1], record.digest)) return error.InvalidResolverConfig;
}

pub fn templatePrefix(template: []const u8) !?[]const u8 {
    if (isShared(template)) {
        const start = try base(template);
        if (!std.mem.startsWith(u8, template[start.len..], marker)) return error.InvalidResolverConfig;
        const end = start.len + marker.len;
        const tail = template[end..];
        if (!std.mem.eql(u8, tail, "{{ slug _entity.label }}/{{ slug _entity.text }}") and !std.mem.eql(u8, tail, "{{ slug _entity.text }}")) return error.InvalidResolverConfig;
        return template[0..end];
    }
    _ = try domain(template) orelse return null;
    const end = std.mem.indexOf(u8, template, "{{") orelse return error.InvalidResolverConfig;
    const prefix = template[0..end];
    if (!std.mem.endsWith(u8, prefix, "/") or end <= root.len + 64 + "/source/".len) return error.InvalidResolverConfig;
    return prefix;
}

pub fn require(prefix: []const u8, key: []const u8) !void {
    if (isShared(prefix) and std.mem.endsWith(u8, prefix, marker)) {
        const expected = try base(prefix);
        const actual = try domain(key) orelse return error.InvalidResolverConfig;
        if (!std.mem.startsWith(u8, actual, expected)) return error.InvalidResolverConfig;
        return;
    }
    if (key.len <= prefix.len or !std.mem.startsWith(u8, key, prefix)) return error.InvalidResolverConfig;
}

pub fn requireRedirect(from: []const u8, to: []const u8) !void {
    const left = try domain(from);
    const right = try domain(to);
    if (!std.mem.eql(u8, left orelse "", right orelse "")) return error.InvalidResolverConfig;
}

pub fn validateState(prefix: []const u8, state: anytype) !void {
    if (isShared(prefix) and (state.suppress.texts.len != 0 or state.suppress.text_entries.len != 0 or state.suppress.min_text_chars != 0)) return error.InvalidResolverConfig;
    for (state.distinct) |pair| {
        if (isShared(prefix)) try requireRedirect(pair.from, pair.to);
        try require(prefix, pair.from);
        try require(prefix, pair.to);
    }
    for (state.redirect_origins) |item| {
        try require(prefix, item.key);
        try require(prefix, item.target);
        if (isShared(prefix)) try requireRedirect(item.key, item.target);
    }
    for (state.suppress.keys) |key| try require(prefix, key);
    for (state.suppress.entries) |entry| {
        try require(prefix, entry.key);
        if (isShared(prefix)) if (entry.origin.cascade_from) |from| try requireRedirect(entry.key, from);
    }
    for (state.removed_aliases) |key| try require(prefix, key);
    for (state.proposals) |item| {
        try require(prefix, item.key);
        if (item.into) |target| {
            try require(prefix, target);
            if (isShared(prefix)) try requireRedirect(item.key, target);
        }
    }
}

test "audience-qualified resolver identities stay in their domain across curation and edge rewrites" {
    const a = root ++ "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" ++ "/source/s/people/";
    const b = root ++ "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" ++ "/source/s/people/";
    try std.testing.expectEqualStrings(a, (try templatePrefix(a ++ "{{ slug _entity.text }}")).?);
    try requireRedirect(a ++ "john", a ++ "john-smith");
    try std.testing.expectError(error.InvalidResolverConfig, requireRedirect(a ++ "john", b ++ "john"));
    try std.testing.expectError(error.InvalidResolverConfig, requireRedirect("legacy", b ++ "john"));
    try std.testing.expectError(error.InvalidResolverConfig, requireRedirect(a ++ "john", "legacy"));
    try std.testing.expectError(error.InvalidResolverConfig, templatePrefix("audience/v1/short/source/s/{{ slug _entity.text }}"));
    try std.testing.expectError(error.InvalidResolverConfig, require(a, a));
    try std.testing.expectError(error.InvalidResolverConfig, require(a, b ++ "john"));
    try requireRedirect("legacy", "legacy-2");
}
