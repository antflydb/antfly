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

//! Complete local-metadata hot-standby capability. Distributed metadata is replicated
//! by its own Raft group and deliberately does not expose this port.
const std = @import("std");
const db = @import("antfly_local_sources").storage_db_replication_contract;
const record = @import("antfly_local_sources").storage_db_replication_record;
const staging = @import("../metadata/restore_provisioning_contract.zig");
const runtime_callback_abi = @import("antfly_local_sources").runtime_callback_abi;

pub const Checkpoint = struct {
    size_bytes: u64,
    sha256: [32]u8,
};
pub const CatalogCheckpoint = @import("../system_catalog/projection.zig").CatalogCheckpoint;

/// One target per generation for both the paired catalog cut and the
/// checkpoint-only callback. Neither callback may silently drop protection.
pub const CaptureTarget = union(enum) {
    plaintext: []const u8,
    protected: @import("../metadata/storage/raft_apply_contract.zig").ProtectedCheckpointTarget,

    pub fn init(path: []const u8, generation: []const u8, keyring_path: ?[]const u8) !CaptureTarget {
        const ring = keyring_path orelse return .{ .plaintext = path };
        const target: CaptureTarget = .{ .protected = .{
            .path = path,
            .generation = generation,
            .keyring_path = ring,
        } };
        if (!target.protected.valid()) return error.InvalidHASeedCaptureTarget;
        return target;
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub const VTable = struct {
        /// Prepared binding only: promotion already owns the transition mutex.
        bind_mirror: *const fn (*anyopaque, ?db.WriteGate, ?db.AsyncEffectMirror) anyerror!void,
        /// Flush durable metadata effects before entering the exclusive seed
        /// boundary. Never call this while holding the hot-standby transition mutex.
        prepare_checkpoint: *const fn (*anyopaque) anyerror!void,
        apply_record: *const fn (*anyopaque, record.RecordView) anyerror!void,
        capture_checkpoint: *const fn (*anyopaque, std.Io, CaptureTarget) anyerror!Checkpoint,
        capture_catalog_checkpoint: ?*const fn (*anyopaque, std.mem.Allocator, std.Io, CaptureTarget) anyerror!CatalogCheckpoint = null,
        capture_private: *const fn (*anyopaque, std.mem.Allocator, u64) anyerror!?std.json.Parsed(staging.ProvisioningProjection),
    };

    pub fn bindMirror(self: Port, gate: ?db.WriteGate, mirror: ?db.AsyncEffectMirror) !void {
        try BoundaryAbi.call("bind_mirror", self.boundary_dispatch, self.vtable.bind_mirror, .{ self.ptr, gate, mirror });
    }

    pub fn applyRecord(self: Port, value: record.RecordView) !void {
        try BoundaryAbi.call("apply_record", self.boundary_dispatch, self.vtable.apply_record, .{ self.ptr, value });
    }

    pub fn prepareCheckpoint(self: Port) !void {
        try BoundaryAbi.call("prepare_checkpoint", self.boundary_dispatch, self.vtable.prepare_checkpoint, .{self.ptr});
    }

    pub fn captureCheckpoint(self: Port, io: std.Io, target: CaptureTarget) !Checkpoint {
        return BoundaryAbi.call("capture_checkpoint", self.boundary_dispatch, self.vtable.capture_checkpoint, .{ self.ptr, io, target });
    }

    pub fn captureCatalogCheckpoint(self: Port, alloc: std.mem.Allocator, io: std.Io, target: CaptureTarget) !?CatalogCheckpoint {
        const callback = self.vtable.capture_catalog_checkpoint orelse {
            // A separately exported catalog cannot prove that its native
            // authority was captured at exactly the same cut.
            if (target == .protected) return error.InvalidStandaloneMetadataCheckpoint;
            return null;
        };
        return try BoundaryAbi.call("capture_catalog_checkpoint", self.boundary_dispatch, callback, .{ self.ptr, alloc, io, target });
    }

    pub fn capturePrivate(self: Port, alloc: std.mem.Allocator, expected_epoch: u64) !?std.json.Parsed(staging.ProvisioningProjection) {
        return BoundaryAbi.call("capture_private", self.boundary_dispatch, self.vtable.capture_private, .{ self.ptr, alloc, expected_epoch });
    }
};

test "standalone checkpoint target retains generation and rejects malformed protection" {
    const t = std.testing;
    const plain = try CaptureTarget.init("legacy.bin", "generation-8", null);
    try t.expectEqualStrings("legacy.bin", plain.plaintext);
    const target = try CaptureTarget.init("checkpoint.afe", "generation-8", "metadata.keys");
    try t.expectEqualStrings("checkpoint.afe", target.protected.path);
    try t.expectEqualStrings("generation-8", target.protected.generation);
    try t.expectEqualStrings("metadata.keys", target.protected.keyring_path);
    try t.expectError(error.InvalidHASeedCaptureTarget, CaptureTarget.init("checkpoint.afe", "generation-8", ""));
    try t.expectError(error.InvalidHASeedCaptureTarget, CaptureTarget.init("checkpoint.afe", "../g", "metadata.keys"));
    try t.expectError(error.InvalidHASeedCaptureTarget, CaptureTarget.init("", "generation-8", "metadata.keys"));
    try t.expectError(error.InvalidHASeedCaptureTarget, CaptureTarget.init("checkpoint.afe", "generation-8", "metadata\x00.keys"));
}
