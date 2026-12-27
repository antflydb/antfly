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

//! Control-facing two-phase snapshot publication contract. Physical staging
//! and namespace exchange stay behind an opaque compiled-kernel handle while
//! catalog validation and generation admission remain in distributed control.

const std = @import("std");
const cancellation = @import("antfly_cancellation");

const descriptor_contract = @import("../storage/kernel_owner_descriptor.zig");
const backup_contract = @import("antfly_local_sources").api_backup_contract;

pub const PrepareRequest = struct {
    /// Trusted compiled raw-store handle. Native snapshots prepare both stores
    /// from the same unpublished checkpoint extraction before publication.
    projection_store: ?*anyopaque = null,
    expected_applied_index: u64 = 0,
    import_origin: ?[32]u8 = null,
    /// Local recipient policy. A transferred primary contains no LEANN file.
    replicated_leann: bool = false,
    raft_bounds: ?struct { start: []const u8, end: []const u8 } = null,
    quepaxa_enrollment: ?struct {
        range_start: []const u8,
        range_end: []const u8,
        witness: []const u8,
        committed_term: u64,
    } = null,
    path: []const u8,
    table_name: []const u8,
    group_id: u64,
    lsm_root_generation: u64,
    identity: descriptor_contract.Identity,
    schema_json: []const u8,
    indexes_json: []const u8,
    encoded_snapshot: []const u8,
};

pub const RestoreRequest = struct {
    cancellation: @import("antfly_cancellation").CancellationToken = .none,
    path: []const u8,
    table_name: []const u8,
    group_id: u64,
    lsm_root_generation: u64,
    identity: ?descriptor_contract.Identity,
    backup_root: []const u8,
    artifact_backup_id: []const u8,
    source_identity: []const u8,
    manifest: *const backup_contract.TableBackupManifest,
    shard: *const backup_contract.ShardSnapshot,
};

/// Admission stays closed until the caller has committed or rolled back the
/// namespace and catalog changes, including destruction of staged snapshots.
pub const PublicationRequest = struct {
    io: std.Io,
    group_id: u64,
    table_name: []const u8,
    cancellation: cancellation.CancellationToken = .none,
    drain_timeout_ns: u64 = 5 * std.time.ns_per_s,
};

pub const Publication = struct {
    source: Source,
    handle: *anyopaque,
    active: bool = true,

    pub fn deinit(self: *Publication) void {
        if (!self.active) return;
        self.source.vtable.end_publication(self.source.ptr, self.handle);
        self.active = false;
    }
};

pub const Source = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        begin_publication: *const fn (ptr: *anyopaque, request: PublicationRequest) anyerror!*anyopaque,
        end_publication: *const fn (ptr: *anyopaque, publication: *anyopaque) void,
        prepare: *const fn (
            ptr: *anyopaque,
            request: PrepareRequest,
        ) anyerror!*anyopaque,
        prepare_restore: *const fn (
            ptr: *anyopaque,
            request: RestoreRequest,
        ) anyerror!RestorePreparation,
        reconcile_restore: *const fn (
            ptr: *anyopaque,
            request: RestoreRequest,
        ) anyerror!void,
        repair_published_restore: *const fn (
            ptr: *anyopaque,
            request: RestoreRequest,
        ) anyerror!void,
        promote: *const fn (ptr: *anyopaque, snapshot: *anyopaque) anyerror!void,
        publish_prepared: *const fn (
            ptr: *anyopaque,
            snapshot: *anyopaque,
        ) anyerror!bool,
        commit: *const fn (ptr: *anyopaque, snapshot: *anyopaque) anyerror!void,
        rollback: *const fn (ptr: *anyopaque, snapshot: *anyopaque) anyerror!void,
        destroy: *const fn (ptr: *anyopaque, snapshot: *anyopaque) void,
    };

    pub fn beginPublication(self: Source, request: PublicationRequest) !Publication {
        return .{ .source = self, .handle = try self.vtable.begin_publication(self.ptr, request) };
    }

    pub fn prepare(self: Source, request: PrepareRequest) !Prepared {
        return .{
            .source = self,
            .handle = try self.vtable.prepare(self.ptr, request),
        };
    }

    pub fn prepareRestore(self: Source, request: RestoreRequest) !RestorePreparation {
        return try self.vtable.prepare_restore(self.ptr, request);
    }

    pub fn reconcileRestore(self: Source, request: RestoreRequest) !void {
        try self.vtable.reconcile_restore(self.ptr, request);
    }

    pub fn repairPublishedRestore(self: Source, request: RestoreRequest) !void {
        try self.vtable.repair_published_restore(self.ptr, request);
    }
};

pub const RestorePreparation = union(enum) {
    prepared: Prepared,
    already_imported,
};

pub const Prepared = struct {
    source: Source,
    handle: *anyopaque,
    active: bool = true,

    pub fn promote(self: *Prepared) !void {
        try self.source.vtable.promote(self.source.ptr, self.handle);
    }

    pub fn publishPrepared(self: *Prepared) !bool {
        return try self.source.vtable.publish_prepared(self.source.ptr, self.handle);
    }

    pub fn commit(self: *Prepared) !void {
        return try self.source.vtable.commit(self.source.ptr, self.handle);
    }

    pub fn rollback(self: *Prepared) !void {
        return try self.source.vtable.rollback(self.source.ptr, self.handle);
    }

    pub fn deinit(self: *Prepared) void {
        if (!self.active) return;
        self.source.vtable.destroy(self.source.ptr, self.handle);
        self.active = false;
    }
};
