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

//! Catalog capabilities are application features, independent of the
//! protocol that proves a read or orders a mutation. Bit assignments are
//! stable on the wire. Unrecognized bits are never enabled by negotiation.
const std = @import("std");

pub const Feature = enum(u5) {
    query_definitions = 0,
    index_annotations = 1,
    sql_views = 2,
    sql_sequences = 3,
    sql_routines = 4,
    sql_casts = 5,
    sql_types = 6,
    sql_authorization = 7,
    sql_command_ownership = 8,
    graph_authority_probe = 9,
    object_tables = 10,
    resolver_catalog_read = 11,
    resolver_authority = 12,
    tracks_sql_submission = 13,
    published_native_inventory = 14,
};

pub fn fieldName(comptime feature: Feature) []const u8 {
    return if (feature == .tracks_sql_submission) @tagName(feature) else "supports_" ++ @tagName(feature);
}

pub fn bit(feature: Feature) u32 {
    return @as(u32, 1) << @backingInt(feature);
}

pub const all: u32 = blk: {
    var bits: u32 = 0;
    for (@typeInfo(Feature).@"enum".field_names) |field| bits |= bit(@field(Feature, field));
    break :blk bits;
};

/// Advertise the actual public source, including configuration-dependent
/// capabilities. A new feature participates in both directions automatically.
pub fn advertised(source: anytype) u32 {
    var bits: u32 = 0;
    inline for (@typeInfo(Feature).@"enum".field_names) |name| {
        const feature = @field(Feature, name);
        if (source.supports(feature)) bits |= bit(feature);
    }
    return bits;
}

pub fn hosted(command_ownership: bool) u32 {
    return if (command_ownership) all else all & ~bit(.sql_command_ownership);
}

/// Previously released metadata servers advertised the routing version
/// alone. Keep the existing remote surface until peers advertise features.
/// Never infer support for future features from an absent field.
pub const legacy: u32 = 0x79ff;

pub const Surface = enum { service, hosted, gateway };

/// Each new optional application callback must be present on every production
/// surface. Exceptions are transport or deployment hooks with different roles.
fn required(comptime surface: Surface, comptime name: []const u8) bool {
    // Standalone may migrate a local vector store or wait for HA replay.
    inline for (.{ "begin_vector_migration_command", "end_vector_migration_command", "publish_vector_migration_table", "replication_sources_supported", "acknowledge_catalog_replay" }) |local| {
        if (std.mem.eql(u8, name, local)) return false;
    }
    // A data gateway forwards the request. Only the catalog executes a
    // privacy job, checks its authority and drives local maintenance.
    if (std.mem.eql(u8, name, "privacy_mutation")) return surface == .gateway;
    inline for (.{ "privacy_authority", "privacy_work", "replace_privacy_definition", "run_round" }) |local| {
        if (std.mem.eql(u8, name, local)) return surface != .gateway;
    }
    // The in-process test/service adapter has no public control listener.
    if (std.mem.eql(u8, name, "control_snapshot")) return surface != .service;
    return true;
}

/// Both the remote client and local services bind this same vtable. Test
/// doubles can continue to declare just the capabilities they implement.
pub fn bind(comptime VTable: type, comptime surface: Surface, comptime bits: u32, comptime callbacks: VTable) VTable {
    @setEvalBranchQuota(80_000);
    var result = @import("catalog_client.zig").complete(callbacks);
    inline for (@typeInfo(VTable).@"struct".field_names) |field| {
        if (comptime std.mem.startsWith(u8, field, "supports_") or std.mem.eql(u8, field, "tracks_sql_submission")) {
            const key = if (comptime std.mem.startsWith(u8, field, "supports_")) field["supports_".len..] else field;
            if (!@hasField(Feature, key)) @compileError("unregistered catalog capability: " ++ field);
        } else if (comptime @typeInfo(@FieldType(VTable, field)) == .optional and required(surface, field)) {
            if (@field(result, field) == null) @compileError(@tagName(surface) ++ " missing catalog callback: " ++ field);
        }
    }
    inline for (@typeInfo(Feature).@"enum".field_names) |field| {
        const key = fieldName(@field(Feature, field));
        if (@field(callbacks, key)) @compileError("catalog capability must come from the shared contract: " ++ field);
        @field(result, key) = (bits & bit(@field(Feature, field))) != 0;
    }
    return result;
}

/// Only a successfully probed endpoint contributes a contract. Unknown
/// endpoints have no proof of optional features. A failed refresh keeps
/// the last successful result until the next negotiation.
pub fn common(endpoints: anytype) u32 {
    if (endpoints.len == 0) return legacy;
    var bits = all;
    for (endpoints) |endpoint| bits &= endpoint.catalog_features orelse legacy;
    return bits;
}

test "catalog capabilities intersect peers, honor session ownership, and ignore unknown wire bits" {
    const Peer = struct { catalog_features: ?u32 = null };
    var peers: [2]Peer = @splat(.{});
    try std.testing.expectEqual(legacy, common(&peers));
    peers[0].catalog_features = hosted(true);
    try std.testing.expectEqual(legacy, common(&peers));
    peers[1].catalog_features = hosted(false) | 0x80000000;
    try std.testing.expectEqual(hosted(false), common(&peers));
    try std.testing.expectEqual(@as(u32, 0), common(&peers) & bit(.sql_command_ownership));
    peers[1].catalog_features = hosted(true);
    try std.testing.expectEqual(all, common(&peers));
    peers[1].catalog_features = 0;
    try std.testing.expectEqual(@as(u32, 0), common(&peers));
}
