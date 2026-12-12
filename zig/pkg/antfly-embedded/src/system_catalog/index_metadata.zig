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

//! Control state stored beside index declarations is opaque to configuration
//! discovery, authorization and rewriting. Do not descend into evidence: its
//! user-defined keys can look exactly like live configuration.
const std = @import("std");

/// Shared classification for catalog identity, discovery and configuration.
/// Enrichment/resolver arrays and opaque evidence are never index objects.
pub fn isReservedEntry(name: []const u8) bool {
    return std.mem.eql(u8, name, "indexes") or std.mem.eql(u8, name, "resolvers") or std.mem.eql(u8, name, "enrichments") or isOpaqueEntry(name);
}

pub fn isOpaqueEntry(name: []const u8) bool {
    return std.mem.eql(u8, name, "_index_aliases") or std.mem.eql(u8, name, "_index_alias_receipts") or std.mem.eql(u8, name, "_index_alias_epoch") or std.mem.eql(u8, name, "_privacy") or std.mem.eql(u8, name, "_resolver_record_store") or std.mem.eql(u8, name, "_resolver_record_owners") or
        std.mem.eql(u8, name, "_resolver_curation") or
        std.mem.eql(u8, name, "_resolver_namespaces") or
        std.mem.eql(u8, name, "_curation_proposals");
}

/// A native index name is also a storage path component. SQL quoted names
/// must satisfy the same contract as native API names before publication.
pub fn isValidIndexName(name: []const u8) bool {
    return name.len != 0 and name.len <= 255 and std.unicode.utf8ValidateSlice(name) and
        std.mem.indexOfAny(u8, name, "/\\\x00") == null and !std.mem.eql(u8, name, ".") and
        !std.mem.eql(u8, name, "..") and !isReservedEntry(name);
}

/// Read declarations from an authenticated archive without resolving
/// providers that may be absent on the recovery host. The caller owns the names.
pub fn contextProducerNamesFromIndexesJson(alloc: std.mem.Allocator, indexes_json: []const u8) ![][]const u8 {
    if (indexes_json.len == 0) return alloc.alloc([]const u8, 0);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    var names: std.ArrayList([]const u8) = .empty;
    errdefer {
        for (names.items) |name| alloc.free(name);
        names.deinit(alloc);
    }
    try appendContextProducerNames(alloc, parsed.value, &names);
    return names.toOwnedSlice(alloc);
}

fn appendContextProducerNames(alloc: std.mem.Allocator, value: std.json.Value, names: *std.ArrayList([]const u8)) (std.mem.Allocator.Error || error{InvalidEnrichmentConfig})!void {
    switch (value) {
        .object => |object| {
            if (object.get("enrichments")) |enrichments| {
                if (enrichments == .array) for (enrichments.array.items) |item| {
                    if (item != .object) continue;
                    const public = item.object.get("context_sources") orelse .null;
                    const stored = item.object.get("context_sources_json") orelse .null;
                    if (public == .null and (stored == .null or (stored == .string and stored.string.len == 0))) continue;
                    const name = item.object.get("name") orelse return error.InvalidEnrichmentConfig;
                    if (name != .string or name.string.len == 0) return error.InvalidEnrichmentConfig;
                    const copy = try alloc.dupe(u8, name.string);
                    errdefer alloc.free(copy);
                    try names.append(alloc, copy);
                };
            }
            var fields = object.iterator();
            while (fields.next()) |field| {
                if (std.mem.eql(u8, field.key_ptr.*, "enrichments") or isOpaqueEntry(field.key_ptr.*)) continue;
                try appendContextProducerNames(alloc, field.value_ptr.*, names);
            }
        },
        .array => |array| for (array.items) |item| try appendContextProducerNames(alloc, item, names),
        else => {},
    }
}

test "restore reads context declarations without resolving the archived provider" {
    const alloc = std.testing.allocator;
    const names = try contextProducerNamesFromIndexesJson(alloc,
        \\{
        \\  "vector":{"type":"embeddings","embedder":{"provider":"retired-provider"},"enrichments":[
        \\    {"name":"summary","context_sources":{"related":{}}},
        \\    {"name":"plain","context_sources_json":""}
        \\  ]},
        \\  "enrichments":[{"name":"stored","context_sources_json":"{\"sources\":{}}"}],
        \\  "_privacy":{"enrichments":[{"name":"evidence","context_sources":{"related":{}}}]}
        \\}
    );
    defer {
        for (names) |name| alloc.free(name);
        alloc.free(names);
    }
    try std.testing.expectEqual(2, names.len);
    try std.testing.expectEqualStrings("stored", names[0]);
    try std.testing.expectEqualStrings("summary", names[1]);
    try std.testing.expectError(error.InvalidEnrichmentConfig, contextProducerNamesFromIndexesJson(alloc,
        \\{"enrichments":[{"context_sources":{"related":{}}}]}
    ));
}

test "native index names reject metadata slots and path traversal without restricting Unicode components" {
    for ([_][]const u8{ "indexes", "resolvers", "enrichments", "_resolver_record_store", "_curation_proposals", "_index_aliases", "_index_alias_receipts", "_index_alias_epoch", "../outside", "a/b", "a\\b", ".", "..", "", "a\x00b" }) |name| try std.testing.expect(!isValidIndexName(name));
    for ([_][]const u8{ "status_fts", "quoted index", "索引", "index.v2", "index-v3" }) |name| try std.testing.expect(isValidIndexName(name));
}

test "privacy metadata stays opaque and reserved through the shared index owner" {
    try std.testing.expect(isOpaqueEntry("_privacy"));
    try std.testing.expect(isReservedEntry("_privacy"));
    try std.testing.expect(!isValidIndexName("_privacy"));
    try std.testing.expect(isValidIndexName("privacy_index"));
}
