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

pub fn domain(key: []const u8) !?[]const u8 {
    if (!std.mem.startsWith(u8, key, "audience/")) return null;
    const end = root.len + 64;
    if (!std.mem.startsWith(u8, key, root) or key.len <= end or key[end] != '/') return error.InvalidResolverConfig;
    for (key[root.len..end]) |ch| if (!std.ascii.isDigit(ch) and !(ch >= 'a' and ch <= 'f')) return error.InvalidResolverConfig;
    if (!std.mem.startsWith(u8, key[end..], "/source/")) return error.InvalidResolverConfig;
    return key[0 .. end + 1];
}

pub fn templatePrefix(template: []const u8) !?[]const u8 {
    _ = try domain(template) orelse return null;
    const end = std.mem.indexOf(u8, template, "{{") orelse return error.InvalidResolverConfig;
    const prefix = template[0..end];
    if (!std.mem.endsWith(u8, prefix, "/") or end <= root.len + 64 + "/source/".len) return error.InvalidResolverConfig;
    return prefix;
}

pub fn require(prefix: []const u8, key: []const u8) !void {
    if (key.len <= prefix.len or !std.mem.startsWith(u8, key, prefix)) return error.InvalidResolverConfig;
}

pub fn requireRedirect(from: []const u8, to: []const u8) !void {
    const left = try domain(from);
    const right = try domain(to);
    if (!std.mem.eql(u8, left orelse "", right orelse "")) return error.InvalidResolverConfig;
}

pub fn validateState(prefix: []const u8, state: anytype) !void {
    for (state.distinct) |pair| {
        try require(prefix, pair.from);
        try require(prefix, pair.to);
    }
    for (state.redirect_origins) |item| {
        try require(prefix, item.key);
        try require(prefix, item.target);
    }
    for (state.suppress.keys) |key| try require(prefix, key);
    for (state.suppress.entries) |entry| try require(prefix, entry.key);
    for (state.removed_aliases) |key| try require(prefix, key);
    for (state.proposals) |item| {
        try require(prefix, item.key);
        if (item.into) |target| try require(prefix, target);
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
