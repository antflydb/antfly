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

//! Own the same sealed projection and primary for local compaction and
//! donor transfer. A written artifact is provisional until its WAL operation
//! completes. Neither the receiving voter nor recovery can use scratch files.
const std = @import("std");
const snapshot_files = @import("../storage/snapshot_files.zig");
const local = @import("antfly_local_sources");
const Capture = @import("managed_replica.zig").Replica.CohortCheckpoint;
const checkpoint = @import("storage/managed_apply_snapshot.zig");
const payload_store = @import("runtime_root.zig").raft.storage.snapshot_payload_store;

pub const Scratch = struct {
    path: []u8,

    pub fn init(a: std.mem.Allocator, io: std.Io, root: []const u8) !Scratch {
        var nonce: [16]u8 = undefined;
        try io.randomSecure(&nonce);
        const path = try std.fmt.allocPrint(a, "{s}/.cohort-transfer-{x}", .{ root, &nonce });
        errdefer a.free(path);
        try std.Io.Dir.cwd().createDir(io, path, .fromMode(0o700));
        return .{ .path = path };
    }

    pub fn deinit(self: Scratch, a: std.mem.Allocator, io: std.Io) void {
        snapshot_files.discardScratch(io, self.path);
        a.free(self.path);
    }
};

pub const Prepared = struct {
    scratch: Scratch,
    materialized: Capture.Materialized,
    payload: checkpoint.CohortPayload,

    pub fn init(
        a: std.mem.Allocator,
        io: std.Io,
        root: []const u8,
        capture: *Capture,
        operator_secret: []const u8,
        transfer: local.common_config.primary_key_policy.SnapshotKeyring,
    ) !Prepared {
        const stage = try Scratch.init(a, io, root);
        errdefer stage.deinit(a, io);
        const primary_path = try std.fs.path.join(a, &.{ stage.path, "primary.afe" });
        defer a.free(primary_path);
        var materialized = try capture.materialize(a, io, operator_secret, primary_path, transfer);
        errdefer materialized.deinit(a, io);
        var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = transfer.keyring_path };
        const authority: checkpoint.Authority = .{ .scope = transfer.scope, .provider = ring.provider() };
        const files = try authority.openCohortFiles(a, io, capture.cut, materialized.sealed_manifest, materialized.projection.path, primary_path);
        return .{
            .scratch = stage,
            .materialized = materialized,
            .payload = .{ .io = io, .files = files, .sealed_manifest = materialized.sealed_manifest },
        };
    }

    pub fn deinit(self: *Prepared, a: std.mem.Allocator) void {
        const io = self.payload.io;
        self.payload.files.deinit(io);
        self.materialized.deinit(a, io);
        self.scratch.deinit(a, io);
        self.* = undefined;
    }
};

pub const Staged = struct {
    manifest: checkpoint.CohortManifest,
    payload: payload_store.StagedArtifact,

    /// Transfer the contents into the durable payload store before the
    /// second voter probe. No open staging handles cross WAL admission.
    pub fn write(a: std.mem.Allocator, io: std.Io, root: []const u8, capture: *Capture, operator_secret: []const u8, transfer: local.common_config.primary_key_policy.SnapshotKeyring, directory: []const u8, keyring: ?payload_store.Keyring) !Staged {
        const keys = keyring orelse return error.ManagedApplySnapshotProtectionRequired;
        var prepared = try Prepared.init(a, io, root, capture, operator_secret, transfer);
        defer prepared.deinit(a);
        return .{
            .manifest = prepared.payload.files.manifest,
            .payload = try payload_store.stageArtifact(a, io, directory, capture.cut.index, capture.cut.term, prepared.payload, keys),
        };
    }

    pub fn discard(self: Staged, a: std.mem.Allocator, io: std.Io, directory: []const u8) void {
        self.payload.discard(a, io, directory);
    }
};
