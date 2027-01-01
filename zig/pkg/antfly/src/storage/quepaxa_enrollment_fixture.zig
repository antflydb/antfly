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

const std = @import("std");
const abi = @import("kernel_owner_abi");
const client = @import("kernel_owner_client.zig");
const data_apply_client = @import("data_raft_apply_client.zig");
const Transfer = @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring;

pub fn install(scratch: std.mem.Allocator, donor: *client.Owner, donor_context: ?*anyopaque, source_projection: []const u8, transfer: Transfer, destination: []const u8, target_path: []const u8, disk_keyring: []const u8) !void {
    const image = try checkpoint(scratch, donor, donor_context, source_projection, transfer, null);
    try installCheckpoint(scratch, image, transfer, destination, target_path, disk_keyring, .{}, null);
}

// Return only the wire image and witness in the caller's arena. The learner
// must finish installation after the capture and donor provider are gone.
pub const Image = struct { bytes: []const u8, witness: []const u8, encrypted: bool };

pub fn checkpoint(scratch: std.mem.Allocator, donor: *client.Owner, donor_context: ?*anyopaque, source_projection: []const u8, transfer: Transfer, source_keyring: ?[]const u8) !Image {
    var released = false;
    const image = try materialize(scratch, donor, donor_context, source_projection, transfer, source_keyring, &released);
    try std.testing.expectEqual(image.encrypted, released);
    return image;
}

fn materialize(scratch: std.mem.Allocator, donor: *client.Owner, donor_context: ?*anyopaque, source_projection: []const u8, transfer: Transfer, source_keyring: ?[]const u8, released: *bool) !Image {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var source = try data_apply_client.RaftApplyStore.initNodeWithSnapshot(a, .{ .root_dir = source_projection, .context = donor_context }, source_keyring, transfer);
    defer source.deinit();
    const protocol = @import("../common/data_raft_protocol.zig");
    const floor = if (source_keyring != null) protocol.quepaxa_portable_native_snapshot_protocol_version else protocol.native_managed_snapshot_protocol_version;
    const barrier = try @import("../data/raft_batch.zig").encodeProtocolBarrier(a, "docs", floor);
    defer a.free(barrier);
    const log = try @import("../replication/application.zig").encodeCommittedEntries(a, &.{.{ .term = 2, .index = 7, .entry_type = .normal, .data = barrier }});
    defer a.free(log);
    try source.applyBatch(8181, 7, log);
    var pinned = (try source.prepareSnapshotWithHistory(8181, 7, if (source_keyring != null) .quepaxa else .prune)) orelse return error.TestExpectedEqual;
    defer pinned.deinit();
    var capture = try donor.captureNativeRaftSnapshot(8181, 7);
    defer capture.deinit();
    if (source_keyring != null) {
        const Release = struct {
            fn call(raw: ?*anyopaque) callconv(.c) void {
                const flag: *bool = @ptrCast(@alignCast(raw.?));
                flag.* = true;
            }
        };
        try capture.bindLease(released, Release.call);
    }
    try pinned.attachNative(capture.handle.?);
    capture.handle = null;
    try std.testing.expect(!released.*);
    var artifact = try pinned.materializeFile(a);
    defer artifact.deinit(a);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, artifact.path, scratch, .limited(artifact.size + 1));
    try std.testing.expectEqual(artifact.size, bytes.len);
    return .{ .bytes = bytes, .witness = try scratch.dupe(u8, artifact.application_manifest), .encrypted = source_keyring != null };
}

pub const Interruption = struct {
    pub const Stage = enum { short_read, abandoned_prepare };
    context: *anyopaque,
    observe: *const fn (*anyopaque, Stage) anyerror!void,
};

pub fn installCheckpoint(scratch: std.mem.Allocator, image: Image, transfer: Transfer, destination: []const u8, target_path: []const u8, disk_keyring: []const u8, schema_json: abi.BorrowedBytes, interruption: ?Interruption) !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const bytes = image.bytes;
    var target_context: client.Context = .{};
    try target_context.ensure();
    defer target_context.deinit();
    try client.Context.configureTableDirectoryKeys(target_context.handle, destination, disk_keyring);
    var target = try data_apply_client.RaftApplyStore.initNodeWithSnapshot(a, .{ .root_dir = destination, .context = target_context.handle, .native_source_delegate = true }, disk_keyring, transfer);
    defer target.deinit();
    var request: abi.QuePaxaEnrollmentPrepareRequest = .{
        .snapshot = .{ .path = .fromSlice(target_path), .table_name = .fromSlice("docs"), .group_id = 8181, .identity_table_id = 81, .identity_shard_id = 8181, .identity_range_id = 8181, .schema_json = schema_json, .encoded_snapshot = .fromSlice(bytes), .projection_store = target.handle, .expected_applied_index = 7 },
        .context = target_context.handle,
        .witness = .fromSlice(image.witness),
        .committed_term = 1,
    };
    var rejected: ?*anyopaque = null;
    try std.testing.expectEqual(abi.Status.invalid_snapshot, abi.antfly_storage_snapshot_prepare_quepaxa_enrollment(&request, &rejected));
    try std.testing.expect(rejected == null);
    try std.testing.expect((try target.latestBatch(8181)) == null);
    request.committed_term = 2;
    request.range_end = .fromSlice("stale-bound");
    try std.testing.expectEqual(abi.Status.snapshot_range_mismatch, abi.antfly_storage_snapshot_prepare_quepaxa_enrollment(&request, &rejected));
    try std.testing.expect(rejected == null);
    try std.testing.expect((try target.latestBatch(8181)) == null);
    request.range_end = .{};
    request.snapshot.replicated_leann = 2;
    try std.testing.expectEqual(abi.Status.invalid_argument, abi.antfly_storage_snapshot_prepare_quepaxa_enrollment(&request, &rejected));
    try std.testing.expect(rejected == null);
    try std.testing.expect((try target.latestBatch(8181)) == null);
    // The enrollment operation itself selects the QuePaxa recipient even
    // when the caller leaves the ordinary snapshot flag at its default.
    request.snapshot.replicated_leann = 0;
    if (image.encrypted) {
        const probe = interruption orelse return error.MissingInterruptedReader;
        // Drop the last byte of the authenticated terminator. Even a valid
        // inner footer must not publish either generation on a short read.
        request.snapshot.encoded_snapshot = .fromSlice(bytes[0 .. bytes.len - 1]);
        try std.testing.expectEqual(abi.Status.end_of_stream, abi.antfly_storage_snapshot_prepare_quepaxa_enrollment(&request, &rejected));
        try std.testing.expect(rejected == null);
        try std.testing.expect((try target.latestBatch(8181)) == null);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, target_path, .{}));
        try probe.observe(probe.context, .short_read);
        request.snapshot.encoded_snapshot = .fromSlice(bytes);

        // A fully verified prepare publishes its projection separately.
        // Interrupt before promoting the primary and retry the same cut.
        {
            var abandoned = try client.Snapshot.prepareQuePaxaEnrollment(request);
            defer abandoned.deinit();
        }
        try std.testing.expectEqual(@as(u64, 7), (try target.latestBatch(8181)).?.commit_index);
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, target_path, .{}));
        try probe.observe(probe.context, .abandoned_prepare);
    }
    {
        var snapshot = try client.Snapshot.prepareQuePaxaEnrollment(request);
        defer snapshot.deinit();
        try snapshot.promote();
        try std.testing.expect(!(try snapshot.publishPrepared()));
        try snapshot.commit();
    }
    const journal_key = try std.fs.path.join(scratch, &.{ target_path, "change_journal", "directory.key" });
    try std.Io.Dir.cwd().access(io, journal_key, .{});
    const Installation = @import("antfly_local_sources").storage_db_native_backup_origin.Installation;
    const path = try std.fs.path.join(scratch, &.{ target_path, Installation.file_name });
    const installed = try std.Io.Dir.cwd().readFileAlloc(io, path, scratch, .limited(Installation.encoded_len + 1));
    try std.testing.expect((try Installation.decode(installed)).replicated_leann);
    try std.Io.Dir.cwd().access(io, try std.fs.path.join(scratch, &.{ destination, "group-8181/table-directory-key.enrolled" }), .{});
    try std.testing.expectEqual(@as(u64, 7), (try target.latestBatch(8181)).?.commit_index);
}
