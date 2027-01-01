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

//! CAS-backed exclusion between HA seed publication and namespace deletion.
//!
//! The control object deliberately lives beside, rather than beneath, the
//! generation prefix. Cleanup can therefore prove the data prefix empty while
//! retaining a durable tombstone that prevents a paused writer from recreating
//! objects after a successful deletion receipt has been emitted.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const object_storage = @import("antfly_local_sources").storage_object_storage;

pub const version: u16 = 1;
const max_control_bytes = 16 * 1024 * 1024;

pub const Store = struct {
    client: *object_storage.ObjectStorage,
    bucket: []const u8,
    prefix: []const u8,
};

pub const Binding = struct {
    topology_id: []const u8,
    topology_generation: u64,
};

const Phase = enum { active, publishing, deleting, deleted };

const State = struct {
    version: u16,
    revision: u64,
    phase: Phase,
    topology_id: []const u8,
    topology_generation: u64,
    owner: []const u8,
    final_receipt_json: ?[]const u8 = null,
    /// Written only when soft delete is active, so that other control objects
    /// stay readable by releases without this field.
    retained_until_ms: ?u64 = null,
};

const json_options: std.json.Stringify.Options = .{ .emit_null_optional_fields = false };

pub const Lease = struct {
    key: []u8,
    etag: []u8,
    revision: u64,
    /// Soft delete may still hold objects that this deletion removed.
    retained_until_ms: u64 = 0,

    pub fn deinit(self: *Lease, alloc: Allocator) void {
        alloc.free(self.key);
        alloc.free(self.etag);
        self.* = undefined;
    }
};

pub const DeleteAcquisition = union(enum) {
    lease: Lease,
    complete: []u8,

    pub fn deinit(self: *DeleteAcquisition, alloc: Allocator) void {
        switch (self.*) {
            .lease => |*lease| lease.deinit(alloc),
            .complete => |body| alloc.free(body),
        }
        self.* = undefined;
    }
};

pub fn acquirePublish(alloc: Allocator, store: Store, binding: Binding, owner: []const u8) !Lease {
    const key = try controlKeyAlloc(alloc, store.prefix);
    errdefer alloc.free(key);
    var current = store.client.getObject(store.bucket, key, .{}) catch |err| switch (err) {
        error.FileNotFound => {
            return try createLease(alloc, store, key, .{
                .version = version,
                .revision = 1,
                .phase = .publishing,
                .topology_id = binding.topology_id,
                .topology_generation = binding.topology_generation,
                .owner = owner,
            });
        },
        else => return err,
    };
    defer current.deinit(alloc);
    const etag = current.metadata.etag orelse return error.SeedNamespaceControlMissingEtag;
    var parsed = record_reader.parseFromSlice(State, alloc, current.body, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidSeedNamespaceControl;
    defer parsed.deinit();
    const state = parsed.value;
    try validateState(state);
    if (state.phase == .publishing and sameAuthority(state, binding) and std.mem.eql(u8, state.owner, owner)) {
        return .{ .key = key, .etag = try alloc.dupe(u8, etag), .revision = state.revision };
    }
    // One stable namespace serves the whole HA topology. Once a publication is
    // active, permit only a strictly monotonic generation handoff for that
    // same topology; foreign topology IDs and generation rollback remain
    // fail-closed under the same object-store CAS.
    if (state.phase != .active or
        (!sameAuthority(state, binding) and !sameTopologyNewerGeneration(state, binding)))
        return error.SeedNamespaceUnavailable;
    return try replaceWithLease(alloc, store, key, etag, .{
        .version = version,
        .revision = try std.math.add(u64, state.revision, 1),
        .phase = .publishing,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .owner = owner,
    });
}

pub fn releasePublish(alloc: Allocator, store: Store, binding: Binding, owner: []const u8, lease: Lease) !void {
    const body = try std.json.Stringify.valueAlloc(alloc, State{
        .version = version,
        .revision = try std.math.add(u64, lease.revision, 1),
        .phase = .active,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .owner = owner,
    }, json_options);
    defer alloc.free(body);
    var result = store.client.putObject(store.bucket, lease.key, body, .{
        .content_type = "application/json",
        .if_match_etag = lease.etag,
    }) catch |err| switch (err) {
        error.PreconditionFailed => return error.SeedNamespaceControlLost,
        else => return err,
    };
    result.deinit(alloc);
}

/// `writers_stopped` asserts that no publication can still be running, which
/// only the controller that runs them can know. Deletion then replaces a lease
/// that a failed publication never released.
pub fn acquireDelete(alloc: Allocator, store: Store, binding: Binding, owner: []const u8, writers_stopped: bool) !DeleteAcquisition {
    const key = try controlKeyAlloc(alloc, store.prefix);
    errdefer alloc.free(key);
    var current = store.client.getObject(store.bucket, key, .{}) catch |err| switch (err) {
        error.FileNotFound => return .{ .lease = try createLease(alloc, store, key, .{
            .version = version,
            .revision = 1,
            .phase = .deleting,
            .topology_id = binding.topology_id,
            .topology_generation = binding.topology_generation,
            .owner = owner,
        }) },
        else => return err,
    };
    defer current.deinit(alloc);
    const etag = current.metadata.etag orelse return error.SeedNamespaceControlMissingEtag;
    var parsed = record_reader.parseFromSlice(State, alloc, current.body, .{ .ignore_unknown_fields = false }) catch
        return error.InvalidSeedNamespaceControl;
    defer parsed.deinit();
    const state = parsed.value;
    try validateState(state);
    if (state.phase == .publishing and !writers_stopped) return error.SeedPrefixCleanupWriterActive;
    if (state.phase == .deleted) {
        if (!sameAuthority(state, binding) or !std.mem.eql(u8, state.owner, owner))
            return error.SeedNamespaceUnavailable;
        const receipt = state.final_receipt_json orelse return error.InvalidSeedNamespaceControl;
        alloc.free(key);
        return .{ .complete = try alloc.dupe(u8, receipt) };
    }
    if (state.phase == .deleting) {
        if (!sameAuthority(state, binding) or !std.mem.eql(u8, state.owner, owner))
            return error.SeedNamespaceUnavailable;
        return .{ .lease = .{ .key = key, .etag = try alloc.dupe(u8, etag), .revision = state.revision, .retained_until_ms = state.retained_until_ms orelse 0 } };
    }
    if (!sameAuthority(state, binding)) return error.SeedNamespaceUnavailable;
    return .{ .lease = try replaceWithLease(alloc, store, key, etag, .{
        .version = version,
        .revision = try std.math.add(u64, state.revision, 1),
        .phase = .deleting,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .owner = owner,
    }) };
}

/// Records under the delete lease how long soft delete may hold objects, so a
/// later attempt still knows after the bucket's policy is turned off.
pub fn recordRetention(alloc: Allocator, store: Store, binding: Binding, owner: []const u8, lease: *Lease, retained_until_ms: u64) !void {
    if (lease.retained_until_ms == retained_until_ms) return;
    const revision = try std.math.add(u64, lease.revision, 1);
    const next = replaceWithLease(alloc, store, lease.key, lease.etag, .{
        .version = version,
        .revision = revision,
        .phase = .deleting,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .owner = owner,
        .retained_until_ms = retained_until_ms,
    }) catch |err| return if (err == error.SeedNamespaceControlConflict) error.SeedNamespaceControlLost else err;
    alloc.free(lease.etag);
    lease.* = next;
    lease.retained_until_ms = retained_until_ms;
}

pub fn finishDelete(alloc: Allocator, store: Store, binding: Binding, owner: []const u8, lease: Lease, receipt_json: []const u8) !void {
    if (receipt_json.len > max_control_bytes) return error.SeedNamespaceControlTooLarge;
    const body = try std.json.Stringify.valueAlloc(alloc, State{
        .version = version,
        .revision = try std.math.add(u64, lease.revision, 1),
        .phase = .deleted,
        .topology_id = binding.topology_id,
        .topology_generation = binding.topology_generation,
        .owner = owner,
        .final_receipt_json = receipt_json,
    }, json_options);
    defer alloc.free(body);
    var result = store.client.putObject(store.bucket, lease.key, body, .{
        .content_type = "application/json",
        .if_match_etag = lease.etag,
    }) catch |err| switch (err) {
        error.PreconditionFailed => return error.SeedNamespaceControlLost,
        else => return err,
    };
    result.deinit(alloc);
}

fn createLease(alloc: Allocator, store: Store, key: []u8, state: State) !Lease {
    const body = try std.json.Stringify.valueAlloc(alloc, state, json_options);
    defer alloc.free(body);
    var result = store.client.putObject(store.bucket, key, body, .{
        .content_type = "application/json",
        .if_none_match = true,
    }) catch |err| switch (err) {
        error.PreconditionFailed => return error.SeedNamespaceControlConflict,
        else => return err,
    };
    defer result.deinit(alloc);
    const etag = result.etag orelse return error.SeedNamespaceControlMissingEtag;
    return .{ .key = key, .etag = try alloc.dupe(u8, etag), .revision = state.revision };
}

fn replaceWithLease(alloc: Allocator, store: Store, key: []u8, etag: []const u8, state: State) !Lease {
    const body = try std.json.Stringify.valueAlloc(alloc, state, json_options);
    defer alloc.free(body);
    var result = store.client.putObject(store.bucket, key, body, .{
        .content_type = "application/json",
        .if_match_etag = etag,
    }) catch |err| switch (err) {
        error.PreconditionFailed => return error.SeedNamespaceControlConflict,
        else => return err,
    };
    defer result.deinit(alloc);
    const next_etag = result.etag orelse return error.SeedNamespaceControlMissingEtag;
    return .{ .key = key, .etag = try alloc.dupe(u8, next_etag), .revision = state.revision };
}

fn controlKeyAlloc(alloc: Allocator, prefix: []const u8) ![]u8 {
    const normalized = std.mem.trim(u8, prefix, "/");
    if (normalized.len == 0) return try alloc.dupe(u8, ".antfly-ha-seeds.control.json");
    return try std.fmt.allocPrint(alloc, "{s}.control.json", .{normalized});
}

test "storage.hot_standby seed namespace control normalizes remote URI prefixes beside the data namespace" {
    const alloc = std.testing.allocator;
    const without_separator = try controlKeyAlloc(alloc, "instances/instance-a/ha-seeds");
    defer alloc.free(without_separator);
    const with_separator = try controlKeyAlloc(alloc, "/instances/instance-a/ha-seeds/");
    defer alloc.free(with_separator);

    try std.testing.expectEqualStrings("instances/instance-a/ha-seeds.control.json", without_separator);
    try std.testing.expectEqualStrings(without_separator, with_separator);
}

fn sameAuthority(state: State, binding: Binding) bool {
    return state.topology_generation == binding.topology_generation and
        std.mem.eql(u8, state.topology_id, binding.topology_id);
}

fn sameTopologyNewerGeneration(state: State, binding: Binding) bool {
    return binding.topology_generation > state.topology_generation and
        std.mem.eql(u8, state.topology_id, binding.topology_id);
}

test "storage.hot_standby seed namespace permits only monotonic same-topology generation handoff" {
    const state = State{
        .version = version,
        .revision = 2,
        .phase = .active,
        .topology_id = "topology-a",
        .topology_generation = 1,
        .owner = "initial-generation",
    };
    try std.testing.expect(sameTopologyNewerGeneration(state, .{ .topology_id = "topology-a", .topology_generation = 2 }));
    try std.testing.expect(!sameTopologyNewerGeneration(state, .{ .topology_id = "topology-a", .topology_generation = 1 }));
    try std.testing.expect(!sameTopologyNewerGeneration(state, .{ .topology_id = "topology-a", .topology_generation = 0 }));
    try std.testing.expect(!sameTopologyNewerGeneration(state, .{ .topology_id = "topology-b", .topology_generation = 2 }));
}

fn validateState(state: State) !void {
    if (state.version != version or state.revision == 0 or state.topology_id.len == 0 or
        state.topology_generation == 0 or state.owner.len == 0)
        return error.InvalidSeedNamespaceControl;
    if (state.phase == .deleted and state.final_receipt_json == null)
        return error.InvalidSeedNamespaceControl;
    if (state.phase != .deleted and state.final_receipt_json != null)
        return error.InvalidSeedNamespaceControl;
    if (state.phase != .deleting and state.retained_until_ms != null)
        return error.InvalidSeedNamespaceControl;
}
