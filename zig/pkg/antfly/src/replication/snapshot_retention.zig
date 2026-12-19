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

//! Local ownership of an immutable application checkpoint. The caller
//! validates the protocol's checkpoint proof and authorizes retirement.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;

pub const RetainedReader = @import("../raft/storage/snapshot_payload_store.zig").RetainedReader;

pub const Position = struct { index: u64 = 0, term: u64 = 0 };

pub const CapturedPayload = struct { payload_len: u64, digest: [32]u8 };

/// A local retention reference and its immutable image description.
pub const RetainedSnapshot = struct {
    reference: [32]u8,
    identity: Position,
    payload_len: u64,
    digest: [32]u8,
    application_manifest: []u8,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.application_manifest);
        self.* = undefined;
    }
};

/// Synchronous durable capture barrier, before source quorum certification or
/// signing. Implementations must release their file guard before returning.
pub const Witness = @import("antfly_local_sources").storage_db_native_raft_snapshot_contract.MaterializationWitness;

pub const CaptureObserver = struct {
    ptr: *anyopaque,
    record: *const fn (*anyopaque, RetainedSnapshot) anyerror!void,
    record_managed: ?*const fn (*anyopaque, RetainedSnapshot, Witness) anyerror!void = null,
};

pub const Enrollment = @import("../metadata/store_root_enrollment.zig").Identity;
const policy = @import("antfly_local_sources").common_config.primary_key_policy;

/// Signed with the source intent. A policy identifier cannot supply a path,
/// wrapping key, or a replacement for this node's administrative enrollment.
pub const ManagedBinding = struct {
    policy_id: [16]u8,
    metadata_group_id: u64,
    namespace: [24]u8,
    enrollment: Enrollment,

    /// A source proof may be issued only from the separately encrypted grant
    /// checkpoint. Omit this field for exact ASPO2 custody compatibility.
    source_grant: bool = false,

    pub fn jsonStringify(self: ManagedBinding, jw: anytype) !void {
        try jw.beginObject();
        inline for (.{ "policy_id", "metadata_group_id", "namespace", "enrollment" }) |name| {
            try jw.objectField(name);
            try jw.write(@field(self, name));
        }
        if (self.source_grant) {
            try jw.objectField("source_grant");
            try jw.write(true);
        }
        try jw.endObject();
    }

    /// The bounded response comes from the administrative, linearizable
    /// store_root_enrollment_status operation, independently of this disk.
    pub fn requireEnrolled(self: ManagedBinding, a: std.mem.Allocator, actual: Enrollment, bytes: []const u8) !void {
        if (!std.meta.eql(actual, self.enrollment)) return error.StoreRootEnrollmentChanged;
        try actual.requireEnrolled(a, bytes);
    }

    pub fn physicalNamespace(self: ManagedBinding) policy.Namespace {
        return .{ .table_id = std.mem.readInt(u64, self.namespace[0..8], .big), .shard_id = std.mem.readInt(u64, self.namespace[8..16], .big), .range_id = std.mem.readInt(u64, self.namespace[16..24], .big) };
    }

    pub fn resolve(self: ManagedBinding, a: std.mem.Allocator, io: std.Io, registry: policy.Registry, actual: Enrollment, group: u64) !policy.Resolved {
        try actual.validate();
        if (!std.meta.eql(self.enrollment, actual)) return error.InvalidPrimaryKeyPolicyBinding;
        return registry.resolve(a, io, .{ .bytes = self.policy_id }, .{
            .metadata_incarnation = actual.metadata_incarnation,
            .replica_root_incarnation = actual.root_incarnation,
            .group_id = group,
            .role = .{ .consensus_wal = .{ .raft_node_id = actual.node_id, .namespace = self.physicalNamespace() } },
        });
    }

    pub fn requireLive(resolved: *const policy.Resolved, live: ?@import("../raft/storage/snapshot_payload_store.zig").Keyring) !void {
        const keys = live orelse return error.InvalidPrimaryKeyPolicyBinding;
        if (!std.mem.eql(u8, keys.owner, &resolved.owner) or !std.mem.eql(u8, keys.keyring_path, resolved.keyring_path)) return error.InvalidPrimaryKeyPolicyBinding;
    }
};

pub const Request = struct {
    group_id: u64,
    index: u64,
    term: u64,
    reference: [32]u8,
    /// Present for a signed producer intent. The actual provider checks it
    /// before pinning; recovery uses the metadata saved with that exact intent.
    metadata_digest: ?[32]u8 = null,

    managed: ?ManagedBinding = null,

    pub fn jsonStringify(self: @This(), jw: anytype) !void {
        // Preserve the signed legacy shape for clear obligations and readers.
        try jw.beginObject();
        inline for (.{ "group_id", "index", "term", "reference", "metadata_digest" }) |name| {
            try jw.objectField(name);
            try jw.write(@field(self, name));
        }
        if (self.managed) |binding| {
            try jw.objectField("managed");
            try jw.write(binding);
        }
        try jw.endObject();
    }

    pub fn validate(self: @This()) !void {
        if (self.managed) |binding| {
            try binding.enrollment.validate();
            if (binding.metadata_group_id == 0 or self.metadata_digest == null) return error.InvalidSnapshotRetention;
        }
        if (self.group_id == 0 or self.index == 0 or self.term == 0 or std.mem.allEqual(u8, &self.reference, 0)) return error.InvalidSnapshotRetention;
    }
};

pub const Source = struct {
    ptr: *anyopaque,
    retain: *const fn (*anyopaque, std.mem.Allocator, Request, operation.RequestContext) anyerror!RetainedSnapshot,
    /// Authenticate the retained application envelope through its native footer.
    verify_witness: ?*const fn (*anyopaque, std.mem.Allocator, Request, RetainedSnapshot, operation.RequestContext) anyerror!std.json.Parsed(Witness) = null,
    /// Compare the node policy to the published WAL before its first reservation.
    verify_managed: ?*const fn (*anyopaque, std.mem.Allocator, Request, operation.RequestContext) anyerror!void = null,
    /// Opens only. The callback releases replica serialization before returning;
    /// its IO runtime must outlive the returned descriptor. No replica-state
    /// pointer may escape that serialization.
    reopen: ?*const fn (*anyopaque, std.mem.Allocator, Request, operation.RequestContext) anyerror!RetainedReader = null,
    /// Only the producer's durably authorized retirement lane may call this.
    /// It remains available after leadership loss and replica removal.
    release: ?*const fn (*anyopaque, std.mem.Allocator, Request, ?CapturedPayload, operation.RequestContext) anyerror!void = null,

    pub fn releaseRetained(self: @This(), alloc: std.mem.Allocator, request: Request, expected: ?CapturedPayload, context: operation.RequestContext) !void {
        try context.ensureActive();
        try request.validate();
        const release = self.release orelse return error.NativeSnapshotRequired;
        try release(self.ptr, alloc, request, expected, context);
    }

    pub fn retainPublished(self: @This(), alloc: std.mem.Allocator, request: Request, context: operation.RequestContext) !RetainedSnapshot {
        try context.ensureActive();
        try request.validate();
        return self.retain(self.ptr, alloc, request, context);
    }

    pub fn recoverCaptured(self: @This(), alloc: std.mem.Allocator, request: Request, expected: CapturedPayload, context: operation.RequestContext) !RetainedSnapshot {
        try context.ensureActive();
        try request.validate();
        const reopen = self.reopen orelse return error.NativeSnapshotRequired;
        var reader = try reopen(self.ptr, alloc, request, context);
        defer reader.deinit();
        return reader.readCaptured(alloc, expected, context);
    }

    pub fn recoverRetained(self: @This(), alloc: std.mem.Allocator, request: Request, context: operation.RequestContext) !RetainedSnapshot {
        try context.ensureActive();
        try request.validate();
        const reopen = self.reopen orelse return error.NativeSnapshotRequired;
        var reader = try reopen(self.ptr, alloc, request, context);
        defer reader.deinit();
        return reader.readWithContext(alloc, context);
    }
};
