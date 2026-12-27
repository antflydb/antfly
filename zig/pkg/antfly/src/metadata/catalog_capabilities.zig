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
    changefeed_pressure = 15,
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

/// A gateway may stop sending pressure hints only when every member
/// advertises a worker with the credentials needed to probe data voters.
pub fn forPeerMaintenance(bits: u32, enabled: bool) u32 {
    return if (enabled) bits else bits & ~bit(.changefeed_pressure);
}

pub fn peerMaintenanceReady(secret: ?[]const u8, issuer: ?[]const u8) bool {
    return (secret orelse return false).len != 0 and (issuer orelse return false).len != 0;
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

pub const Protocol = enum {
    unknown,
    legacy_v1,
    compact_v2,
    incompatible,

    pub fn requireSupported(self: Protocol) !Protocol {
        return switch (self) {
            .incompatible => error.MetadataRoutingProtocolIncompatible,
            .unknown => error.MetadataSnapshotUnavailable,
            else => self,
        };
    }
};

/// Probe transitions run under the gateway cache lock. The network
/// request runs outside the lock. A token can complete only the probe
/// that issued it, even after a downgrade and another refresh.
pub const Peer = struct {
    const Probe = union(enum) { cached: Protocol, wait, query: u64 };
    const metadata = @import("api.zig");
    const retry_ns = 5 * std.time.ns_per_s;
    const refresh_ns = 60 * std.time.ns_per_s;

    catalog_features: ?u32 = null,
    protocol: Protocol = .unknown,
    checked_at_ns: u64 = 0,
    generation: u64 = 0,
    probe_in_flight: bool = false,
    peer_view_unsupported_until_ns: u64 = 0,
    planning_view_unsupported_until_ns: u64 = 0,

    pub fn begin(self: *Peer, now: u64) Probe {
        const ttl_ns: u64 = if (self.protocol == .compact_v2) refresh_ns else retry_ns;
        if (self.protocol != .unknown and now -| self.checked_at_ns < ttl_ns)
            return .{ .cached = self.protocol };
        if (self.probe_in_flight) return .wait;
        self.generation +%= 1;
        self.probe_in_flight = true;
        return .{ .query = self.generation };
    }

    pub fn abort(self: *Peer, generation: u64) void {
        if (self.generation == generation) self.probe_in_flight = false;
    }

    pub fn accept(self: *Peer, generation: u64, now: u64, response: metadata.MetadataCapabilities) bool {
        if (!self.probe_in_flight or self.generation != generation) return false;
        self.protocol = if (response.supportsCatalogRouting(metadata.catalog_routing_protocol_current))
            .compact_v2
        else if (response.supportsCatalogRouting(1))
            .legacy_v1
        else
            .incompatible;
        self.catalog_features = if (self.protocol == .incompatible) 0 else (response.catalog_features orelse legacy) & all;
        self.checked_at_ns = now;
        self.probe_in_flight = false;
        return true;
    }

    pub fn downgrade(self: *Peer, now: u64) void {
        self.protocol = .legacy_v1;
        // An unsupported routing RPC cannot grant command ownership that
        // this host explicitly withheld. Require a new capability response.
        self.catalog_features = (self.catalog_features orelse legacy) & legacy;
        self.checked_at_ns = now;
        self.probe_in_flight = false;
    }
};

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
    var peers: [2]Peer = @splat(.{});
    try std.testing.expectEqual(legacy, common(&peers));
    try std.testing.expect(!peerMaintenanceReady(null, "metadata"));
    try std.testing.expect(!peerMaintenanceReady("key", ""));
    try std.testing.expect(peerMaintenanceReady("key", "metadata"));
    try std.testing.expectEqual(@as(u32, 0), legacy & bit(.changefeed_pressure));
    peers[0].catalog_features = hosted(true);
    try std.testing.expectEqual(legacy, common(&peers));
    peers[1].catalog_features = forPeerMaintenance(hosted(true), false);
    try std.testing.expectEqual(@as(u32, 0), common(&peers) & bit(.changefeed_pressure));
    peers[1].catalog_features = hosted(false) | 0x80000000;
    try std.testing.expect(common(&peers) & bit(.changefeed_pressure) != 0);
    try std.testing.expectEqual(hosted(false), common(&peers));
    try std.testing.expectEqual(@as(u32, 0), common(&peers) & bit(.sql_command_ownership));
    peers[1].catalog_features = hosted(true);
    try std.testing.expectEqual(all, common(&peers));
    peers[1].catalog_features = 0;
    try std.testing.expectEqual(@as(u32, 0), common(&peers));
}

test "catalog negotiation ignores a superseded probe and preserves denied features across fallback" {
    var peer: Peer = .{};
    const first = peer.begin(0).query;
    try std.testing.expect(peer.begin(1) == .wait);
    try std.testing.expect(peer.accept(first, 2, .{ .catalog_features = hosted(false) }));
    try std.testing.expectEqual(Protocol.compact_v2, peer.begin(3).cached);
    const now = 65 * std.time.ns_per_s;
    const interrupted = peer.begin(now).query;
    peer.downgrade(now + 1);
    try std.testing.expectEqual(Protocol.legacy_v1, peer.begin(now + 2).cached);
    try std.testing.expectEqual(legacy & hosted(false), peer.catalog_features.?);
    try std.testing.expect(!peer.accept(interrupted, now + 3, .{ .catalog_features = hosted(true) }));
    const current = peer.begin(now * 2).query;
    peer.abort(interrupted);
    try std.testing.expect(peer.begin(now * 2) == .wait);
    try std.testing.expect(!peer.accept(interrupted, now * 2, .{ .catalog_features = all }));
    try std.testing.expect(peer.accept(current, now * 2, .{ .catalog_features = all }));
    try std.testing.expectEqual(all, peer.catalog_features.?);
    const unavailable = peer.begin(now * 3).query;
    peer.abort(unavailable);
    try std.testing.expectEqual(all, peer.catalog_features.?);
    const retry = peer.begin(now * 3).query;
    try std.testing.expect(peer.accept(retry, now * 3, .{ .catalog_routing_protocol_min = 99, .catalog_routing_protocol_max = 99 }));
    try std.testing.expectError(error.MetadataRoutingProtocolIncompatible, peer.protocol.requireSupported());
    try std.testing.expectEqual(@as(u32, 0), peer.catalog_features.?);
}
